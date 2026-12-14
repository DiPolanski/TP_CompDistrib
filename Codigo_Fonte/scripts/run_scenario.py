"""
run_scenario.py  –  Orquestrador de cenários de teste (localhost multiprocesso).

Sobe réplica (opcional) + mestre + N workers com um hash alvo conhecido, e
opcionalmente injeta falhas (mata o mestre e/ou um worker no meio da execução).
Enquanto roda, pode consultar `FetchState` na réplica para registrar o estado
replicado. Ao final, salva todos os logs e um `resultado.json` no diretório de
saída, servindo como evidência reproduzível para os testes de tolerância a
falhas e para o fechamento fim-a-fim.

Uso:
    python scripts/run_scenario.py --password abc --workers 3 \
        --outdir docs/resultados/cenario-x [opções]

Opções de falha:
    --replica                Sobe uma réplica hot standby (bind REPLICA_BIND).
    --kill-master-after N    Mata o mestre N segundos após o início (failover).
    --kill-worker ID         Mata o worker de ID informado...
    --kill-worker-after N    ...N segundos após o início.
    --probe-replica          Faz FetchState periódico na réplica e registra.
    --timeout N              Tempo máximo de espera pela senha (default 180s).

Este script roda a partir da raiz do projeto para resolver os imports dos stubs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import time

# Raiz do projeto = diretório pai de scripts/
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

REPLICA_BIND = "[::]:50052"
REPLICA_ADDR = "localhost:50052"


def md5(password: str) -> str:
    return hashlib.md5(password.encode()).hexdigest()


def _popen(args: list[str], log_path: str, env: dict) -> subprocess.Popen:
    fh = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-u", *args],
        stdout=fh, stderr=subprocess.STDOUT, env=env, cwd=ROOT,
    )
    proc._logfh = fh  # type: ignore[attr-defined]
    return proc


def _kill(proc: subprocess.Popen | None):
    if proc is None:
        return
    try:
        proc.kill()
    except Exception:
        pass


def _read(path: str) -> str:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except FileNotFoundError:
        return ""


def probe_replica_once() -> dict | None:
    """Consulta FetchState na réplica e devolve um resumo do snapshot, ou None."""
    try:
        import grpc
        import cracker_pb2
        import cracker_pb2_grpc
        with grpc.insecure_channel(REPLICA_ADDR) as ch:
            stub = cracker_pb2_grpc.StateReplicationStub(ch)
            snap = stub.FetchState(cracker_pb2.FetchRequest(), timeout=3.0)
        return {
            "tasks": len(snap.tasks),
            "completed_tasks": len(snap.completed_tasks),
            "in_progress": len(snap.in_progress),
            "current_length": snap.current_length,
            "target_hash": snap.target_hash,
            "password_found": snap.password_found,
        }
    except Exception as exc:  # grpc indisponível / réplica fora
        return {"error": str(exc)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--password", required=True)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--outdir", required=True)
    ap.add_argument("--replica", action="store_true")
    ap.add_argument("--kill-master-after", type=float, default=None)
    ap.add_argument("--kill-worker", type=int, default=None)
    ap.add_argument("--kill-worker-after", type=float, default=None)
    ap.add_argument("--probe-replica", action="store_true")
    ap.add_argument("--replication-interval", type=float, default=1.0)
    ap.add_argument("--task-timeout", type=int, default=None,
                    help="Sobrepõe TASK_TIMEOUT do watchdog (s) para testes.")
    ap.add_argument("--timeout", type=float, default=180.0)
    args = ap.parse_args()

    outdir = os.path.join(ROOT, args.outdir) if not os.path.isabs(args.outdir) else args.outdir
    os.makedirs(outdir, exist_ok=True)

    target_hash = md5(args.password)
    worker_ids = ",".join(str(i) for i in range(1, args.workers + 1))

    env = os.environ.copy()
    env["BENCHMARK_HASH"] = target_hash
    env["PYTHONUNBUFFERED"] = "1"
    # Repassado a todos os processos (workers eleitos como mestre também usarão).
    env["REPLICATION_INTERVAL"] = str(args.replication_interval)
    if args.task_timeout is not None:
        env["TASK_TIMEOUT"] = str(args.task_timeout)
    if args.replica:
        env["REPLICA_ADDRS"] = REPLICA_ADDR

    procs: dict[str, subprocess.Popen] = {}
    timeline: list[dict] = []
    probes: list[dict] = []

    def mark(event: str, **extra):
        entry = {"t": round(time.time() - t0, 2), "event": event, **extra}
        timeline.append(entry)
        print(f"[CENÁRIO] +{entry['t']:>6}s  {event}  {extra if extra else ''}")

    t0 = time.time()
    print(f"[CENÁRIO] senha='{args.password}'  hash={target_hash}  "
          f"workers={args.workers}  réplica={args.replica}")

    # 1. Réplica (opcional)
    if args.replica:
        procs["replica"] = _popen(
            ["master.py", "--role", "replica", "--bind", REPLICA_BIND],
            os.path.join(outdir, "replica.log"), env,
        )
        mark("replica_up", addr=REPLICA_ADDR)
        time.sleep(1.5)

    # 2. Mestre
    master_args = ["master.py", "--bind", "[::]:50051",
                   "--replication-interval", str(args.replication_interval)]
    if args.replica:
        master_args += ["--replicas", REPLICA_ADDR]
    procs["master"] = _popen(master_args, os.path.join(outdir, "master.log"), env)
    mark("master_up")
    time.sleep(2.0)

    # 3. Workers
    for i in range(1, args.workers + 1):
        wargs = ["worker.py", str(i), worker_ids]
        if args.replica:
            wargs += ["--replicas", REPLICA_ADDR]
        procs[f"worker_{i}"] = _popen(
            wargs, os.path.join(outdir, f"worker_{i}.log"), env,
        )
        time.sleep(0.4)
    mark("workers_up", n=args.workers)

    killed_master = False
    killed_worker = False
    password_found = None

    try:
        while time.time() - t0 < args.timeout:
            elapsed = time.time() - t0

            # Injeção de falha: mestre
            if (args.kill_master_after is not None and not killed_master
                    and elapsed >= args.kill_master_after):
                _kill(procs.get("master"))
                killed_master = True
                mark("master_killed")

            # Injeção de falha: worker
            if (args.kill_worker is not None and args.kill_worker_after is not None
                    and not killed_worker and elapsed >= args.kill_worker_after):
                _kill(procs.get(f"worker_{args.kill_worker}"))
                killed_worker = True
                mark("worker_killed", worker=args.kill_worker)

            # Probe da réplica
            if args.probe_replica and args.replica:
                snap = probe_replica_once()
                if snap and "error" not in snap:
                    probes.append({"t": round(elapsed, 2), **snap})

            # Senha encontrada? procura em todos os logs
            for name in list(procs):
                content = _read(os.path.join(outdir, f"{name}.log"))
                if "SENHA QUEBRADA:" in content:
                    for line in content.splitlines():
                        if "SENHA QUEBRADA:" in line:
                            password_found = line.split("SENHA QUEBRADA:")[-1].strip()
                    mark("password_found", password=password_found, source=name)
                    break
            if password_found:
                break

            time.sleep(0.5)
    finally:
        for p in procs.values():
            _kill(p)
        time.sleep(0.5)
        for p in procs.values():
            try:
                p._logfh.close()  # type: ignore[attr-defined]
            except Exception:
                pass

    result = {
        "password_target": args.password,
        "target_hash": target_hash,
        "password_found": password_found,
        "match": password_found == args.password,
        "workers": args.workers,
        "replica": args.replica,
        "kill_master_after": args.kill_master_after,
        "kill_worker": args.kill_worker,
        "kill_worker_after": args.kill_worker_after,
        "elapsed_total": round(time.time() - t0, 2),
        "timeline": timeline,
        "replica_probes": probes,
    }
    with open(os.path.join(outdir, "resultado.json"), "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2, ensure_ascii=False)

    print(f"\n[CENÁRIO] FIM — senha_encontrada={password_found!r} "
          f"(alvo={args.password!r}, match={result['match']}) "
          f"em {result['elapsed_total']}s")
    print(f"[CENÁRIO] Evidências salvas em: {outdir}")
    return 0 if result["match"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

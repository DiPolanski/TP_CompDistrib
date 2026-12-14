"""
lan_benchmark.py  --  Mede o desempenho do sistema em uma LAN real com 2+ máquinas.

Diferente de `benchmark.py` (que sobe mestre + workers na mesma máquina), este
utilitário NÃO altera o sistema: ele apenas orquestra e cronometra um cluster
distribuído entre máquinas distintas, para preencher a Tabela 3 do artigo
(docs/artigo/main.tex) com números de LAN real.

Uso típico (senha "zebra", mestre em 192.168.0.10, workers 1-2 na máquina A e
workers 3-4 na máquina B):

  # --- Máquina A (mestre + workers locais + cronômetro) ---
  python scripts/lan_benchmark.py master --password zebra \
         --bind "[::]:50051" --expect-workers 4

  # (ainda na máquina A, em outro terminal) sobe os workers locais:
  python scripts/lan_benchmark.py worker --ids 1,2 --all-ids 1,2,3,4 \
         --master-addr localhost:50051

  # --- Máquina B (só workers, apontando para o IP do mestre) ---
  python scripts/lan_benchmark.py worker --ids 3,4 --all-ids 1,2,3,4 \
         --master-addr 192.168.0.10:50051 --advertise-host 192.168.0.11

O modo `master` roda a baseline single (sequencial, sem rede) na própria máquina,
sobe o mestre, cronometra da conexão dos workers até a vitória e grava/anexa uma
linha em docs/resultados/benchmark_lan_<senha>.csv, imprimindo a tabela.

O tempo distribuído é medido entre o instante em que `--expect-workers` workers
distintos receberam a primeira tarefa e o instante da vitória (exclui o tempo de
subida dos processos). O nº de tentativas usado para o throughput vem da baseline
single (o espaço de busca até a senha é essencialmente o mesmo); por isso o
throughput distribuído é uma estimativa (= tentativas_single / tempo_distribuido).
"""

import argparse
import csv
import hashlib
import os
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_OUTDIR = os.path.join("docs", "resultados")
# Linha de atribuição de tarefa do mestre: "... Worker N  (restam K tarefas)".
# Casamos por "(restam" para não depender da seta "->" (encoding no Windows).
RE_TASK = re.compile(r"Worker (\d+)\s+\(restam")
RE_WIN = "SENHA QUEBRADA:"


def _child_env() -> dict:
    """Garante UTF-8 na saída dos processos filhos (mestre/worker)."""
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def md5(password: str) -> str:
    return hashlib.md5(password.encode()).hexdigest()


# ── Modo WORKER: sobe os workers desta máquina e transmite seus logs ──────────
def run_workers(args) -> int:
    ids = [int(x) for x in args.ids.split(",")]
    all_ids = args.all_ids or args.ids
    outdir = os.path.join(ROOT, DEFAULT_OUTDIR, "lan")
    os.makedirs(outdir, exist_ok=True)

    procs = []
    for wid in ids:
        cmd = [sys.executable, "-u", os.path.join(ROOT, "worker.py"),
               str(wid), all_ids, "--master-addr", args.master_addr]
        if args.advertise_host:
            cmd += ["--advertise-host", args.advertise_host]
        if args.peers:
            cmd += ["--peers", args.peers]
        if args.replicas:
            cmd += ["--replicas", args.replicas]
        log = open(os.path.join(outdir, f"worker_{wid}.log"), "w",
                   encoding="utf-8")
        print(f"[LAN] subindo worker {wid} -> mestre {args.master_addr}")
        procs.append((subprocess.Popen(cmd, cwd=ROOT, stdout=log,
                                       stderr=subprocess.STDOUT,
                                       env=_child_env()), log))
        time.sleep(0.3)

    print(f"[LAN] {len(procs)} worker(s) ativos. Ctrl+C para encerrar.")
    try:
        while True:
            time.sleep(1)
            if all(p.poll() is not None for p, _ in procs):
                print("[LAN] todos os workers encerraram.")
                break
    except KeyboardInterrupt:
        pass
    finally:
        for p, log in procs:
            try:
                p.terminate()
            except Exception:
                pass
            log.close()
    return 0


# ── Modo MASTER: baseline single + mestre cronometrado ────────────────────────
def run_master(args) -> int:
    target_hash = md5(args.password)
    print(f"[LAN] senha alvo='{args.password}'  hash={target_hash}")

    # 1) Baseline single (sequencial, sem rede) — reusa benchmark.py.
    sys.path.insert(0, ROOT)
    import benchmark
    print("[LAN] rodando baseline single (sequencial)...")
    pw_s, attempts_s, time_s = benchmark.single_force_brute(target_hash)
    hps_s = attempts_s / time_s if time_s > 0 else 0
    print(f"[LAN] single: {time_s:.2f}s  ({attempts_s:,} tentativas, "
          f"{hps_s:,.0f} H/s) -> '{pw_s}'")

    # 2) Sobe o mestre e cronometra da conexão dos workers até a vitória.
    cmd = [sys.executable, "-u", os.path.join(ROOT, "master.py"),
           "--hash", target_hash, "--bind", args.bind]
    if args.replicas:
        cmd += ["--replicas", args.replicas]
    if args.replication_interval is not None:
        cmd += ["--replication-interval", str(args.replication_interval)]

    outdir = os.path.join(ROOT, args.outdir)
    os.makedirs(outdir, exist_ok=True)
    master_log_path = os.path.join(outdir, f"lan_master_{args.password}.log")
    master_log = open(master_log_path, "w", encoding="utf-8")

    print(f"[LAN] subindo mestre ({args.bind}). "
          f"Aguardando {args.expect_workers} worker(s) conectarem...")
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True,
                            encoding="utf-8", errors="replace", bufsize=1,
                            env=_child_env())

    seen_workers: set[int] = set()
    t_start = None
    t_win = None
    winner = None
    try:
        for line in proc.stdout:
            master_log.write(line)
            master_log.flush()
            m = RE_TASK.search(line)
            if m:
                seen_workers.add(int(m.group(1)))
                if t_start is None and len(seen_workers) >= args.expect_workers:
                    t_start = time.time()
                    print(f"[LAN] {args.expect_workers} workers conectados — "
                          f"cronômetro iniciado.")
            if RE_WIN in line:
                t_win = time.time()
                winner = line.split(RE_WIN)[-1].strip()
                break
    except KeyboardInterrupt:
        pass
    finally:
        proc.terminate()
        master_log.close()

    if t_start is None or t_win is None:
        print("[LAN] ERRO: vitória não detectada ou workers insuficientes. "
              f"Veja {master_log_path}.")
        return 1

    elapsed = t_win - t_start
    hps_d = attempts_s / elapsed if elapsed > 0 else 0
    speedup = time_s / elapsed if elapsed > 0 else 0
    print(f"\n[LAN] distribuído: {elapsed:.2f}s  (senha encontrada: '{winner}')  "
          f"throughput~{hps_d:,.0f} H/s  speedup={speedup:.2f}")

    # 3) Grava/anexa o CSV da LAN.
    csv_path = os.path.join(outdir, f"benchmark_lan_{args.password}.csv")
    new = not os.path.exists(csv_path)
    with open(csv_path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["cenario", "senha", "hash", "modo", "num_workers",
                        "tempo_s", "tentativas", "throughput_hps", "speedup"])
            w.writerow(["lan", args.password, target_hash, "single", 1,
                        round(time_s, 3), attempts_s, round(hps_s, 1), 1.0])
        w.writerow(["lan", args.password, target_hash, "distribuido",
                    args.expect_workers, round(elapsed, 3), attempts_s,
                    round(hps_d, 1), round(speedup, 3)])
    print(f"[LAN] resultado salvo em {csv_path}")
    return 0


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    p = argparse.ArgumentParser(description="Benchmark de LAN real (2+ máquinas).")
    sub = p.add_subparsers(dest="mode", required=True)

    pm = sub.add_parser("master", help="Baseline single + mestre cronometrado.")
    pm.add_argument("--password", required=True, help="Senha alvo (ex.: zebra).")
    pm.add_argument("--bind", default="[::]:50051", help="Bind do mestre.")
    pm.add_argument("--expect-workers", type=int, required=True,
                    help="Nº total de workers do cluster (inicia o cronômetro).")
    pm.add_argument("--replicas", help="Endereços de réplica (host:50052,...).")
    pm.add_argument("--replication-interval", type=float)
    pm.add_argument("--outdir", default=DEFAULT_OUTDIR)

    pw = sub.add_parser("worker", help="Sobe os workers desta máquina.")
    pw.add_argument("--ids", required=True, help="IDs locais (ex.: 3,4).")
    pw.add_argument("--all-ids", dest="all_ids",
                    help="IDs de TODO o cluster (ex.: 1,2,3,4).")
    pw.add_argument("--master-addr", dest="master_addr", required=True,
                    help="host:porta do mestre (ex.: 192.168.0.10:50051).")
    pw.add_argument("--advertise-host", dest="advertise_host",
                    help="IP desta máquina (anunciado na eleição).")
    pw.add_argument("--peers", help="Mapa de eleição: 1=host:porta,...")
    pw.add_argument("--replicas", help="Endereços de réplica (para failover).")

    args = p.parse_args()
    if args.mode == "master":
        return run_master(args)
    return run_workers(args)


if __name__ == "__main__":
    raise SystemExit(main())

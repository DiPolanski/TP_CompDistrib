"""
benchmark.py  –  Compara o desempenho do modo single-thread vs distribuído,
variando o número de workers.

Uso:
    python benchmark.py <senha> [--workers 1,2,3,4] [--outdir docs/resultados]

Exemplos:
    python benchmark.py abc
    python benchmark.py zebra --workers 1,2,3,4

O script:
  1. Calcula o MD5 da senha fornecida.
  2. Roda o modo single: força bruta sequencial em um único processo.
  3. Para cada valor de --workers, sobe Mestre + N Workers e mede o tempo.
  4. Extrai tentativas e throughput dos logs dos Workers.
  5. Calcula o speedup (tempo single ÷ tempo distribuído) de cada configuração.
  6. Imprime a tabela comparativa e grava um CSV em --outdir identificando
     senha alvo, hash, nº de workers e cenário.
"""

import argparse
import csv
import hashlib
import itertools
import os
import re
import string
import subprocess
import sys
import time

# ── Configuração ──────────────────────────────────────────────────────────────
MASTER_ADDR  = "localhost:50051"
LOG_DIR      = "logs_benchmark"
DEFAULT_WORKERS = [1, 2, 3, 4]
DEFAULT_OUTDIR  = os.path.join("docs", "resultados")
# ─────────────────────────────────────────────────────────────────────────────


def compute_hash(password: str) -> str:
    return hashlib.md5(password.encode()).hexdigest()


# ══════════════════════════════════════════════════════════════════════════════
#  MODO SINGLE  –  força bruta sequencial sem distribuição
# ══════════════════════════════════════════════════════════════════════════════

def single_force_brute(target_hash: str) -> tuple[str | None, int, float]:
    """
    Varre todas as senhas de 1 a N caracteres sequencialmente,
    sem prefixos, sem Workers, sem gRPC.
    Retorna (senha, total_tentativas, tempo_segundos).
    """
    chars = string.ascii_lowercase
    counter = 0
    t0 = time.time()
    length = 1

    while True:
        for candidate in itertools.product(chars, repeat=length):
            attempt = "".join(candidate)
            counter += 1
            if hashlib.md5(attempt.encode()).hexdigest() == target_hash:
                return attempt, counter, time.time() - t0
        length += 1


# ══════════════════════════════════════════════════════════════════════════════
#  MODO DISTRIBUÍDO  –  sobe o sistema distribuído e monitora os logs
# ══════════════════════════════════════════════════════════════════════════════

def parse_worker_stats(log_dir: str, num_workers: int) -> tuple[int, float]:
    """
    Extrai o total de tentativas e throughput médio dos logs dos Workers.
    Retorna (total_tentativas, throughput_total_hps).
    """
    total_attempts = 0
    speeds = []

    re_esgotado = re.compile(r"esgotado \(([\d,]+) tentativas, ([\d,]+) H/s\)")
    re_sucesso_attempts = re.compile(r"Tentativas: ([\d,]+)")
    re_sucesso_speed    = re.compile(r"Velocidade: ([\d,]+) H/s")

    for i in range(1, num_workers + 1):
        log_path = f"{log_dir}/worker_{i}.log"
        if not os.path.exists(log_path):
            continue
        with open(log_path, encoding="utf-8", errors="replace") as f:
            content = f.read()

        for match in re_esgotado.finditer(content):
            total_attempts += int(match.group(1).replace(",", ""))
            speeds.append(int(match.group(2).replace(",", "")))

        m_attempts = re_sucesso_attempts.search(content)
        m_speed    = re_sucesso_speed.search(content)
        if m_attempts:
            total_attempts += int(m_attempts.group(1).replace(",", ""))
        if m_speed:
            speeds.append(int(m_speed.group(1).replace(",", "")))

    avg_speed = sum(speeds) / len(speeds) if speeds else 0
    total_speed = avg_speed * num_workers
    return total_attempts, total_speed


def run_distributed(target_hash: str, num_workers: int
                    ) -> tuple[str | None, float, int, float]:
    """
    Sobe Mestre + `num_workers` Workers com o hash alvo e monitora os logs até
    encontrar a senha.
    Retorna (senha, tempo_segundos, total_tentativas, throughput_hps).
    """
    os.makedirs(LOG_DIR, exist_ok=True)
    worker_ids = ",".join(str(i) for i in range(1, num_workers + 1))
    pids = []

    env = os.environ.copy()
    env["BENCHMARK_HASH"] = target_hash

    master_log = open(f"{LOG_DIR}/master.log", "w", encoding="utf-8")
    master_proc = subprocess.Popen(
        [sys.executable, "-u", "master.py"],
        stdout=master_log, stderr=master_log, env=env,
    )
    pids.append(master_proc)
    time.sleep(1.5)  # aguarda o Mestre subir

    worker_logs = []
    for i in range(1, num_workers + 1):
        wlog = open(f"{LOG_DIR}/worker_{i}.log", "w", encoding="utf-8")
        worker_logs.append(wlog)
        proc = subprocess.Popen(
            [sys.executable, "-u", "worker.py", str(i), worker_ids],
            stdout=wlog, stderr=wlog,
            env={**env, "MASTER_ADDR": MASTER_ADDR},
        )
        pids.append(proc)
        time.sleep(0.3)

    # Monitora o log do Mestre aguardando a linha de vitória
    t0 = time.time()
    password_found = None
    elapsed = 0.0
    try:
        while True:
            time.sleep(0.5)
            with open(f"{LOG_DIR}/master.log", encoding="utf-8", errors="replace") as f:
                content = f.read()
            if "SENHA QUEBRADA:" in content:
                elapsed = time.time() - t0
                for line in content.splitlines():
                    if "SENHA QUEBRADA:" in line:
                        password_found = line.split("SENHA QUEBRADA:")[-1].strip()
                break
    finally:
        for proc in pids:
            try:
                proc.terminate()
            except Exception:
                pass
        for f in worker_logs:
            f.close()
        master_log.close()

    time.sleep(0.5)  # garante flush dos logs
    total_attempts, throughput = parse_worker_stats(LOG_DIR, num_workers)
    return password_found, elapsed, total_attempts, throughput


# ══════════════════════════════════════════════════════════════════════════════
#  RELATÓRIO E PERSISTÊNCIA
# ══════════════════════════════════════════════════════════════════════════════

def write_csv(outdir: str, password: str, target_hash: str,
              rows: list[dict]) -> str:
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, f"benchmark_{password}.csv")
    fields = ["cenario", "senha", "hash", "modo", "num_workers",
              "tempo_s", "tentativas", "throughput_hps", "speedup"]
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for r in rows:
            writer.writerow(r)
    return path


def print_report(password: str, target_hash: str, rows: list[dict]):
    print()
    print("=" * 72)
    print("  BENCHMARK  –  Single vs Distribuído (variando nº de workers)")
    print("=" * 72)
    print(f"  Senha alvo : {password}")
    print(f"  Hash MD5   : {target_hash}")
    print("-" * 72)
    print(f"  {'Modo':<14}{'Workers':>8}{'Tempo (s)':>12}"
          f"{'Tentativas':>14}{'H/s':>12}{'Speedup':>10}")
    print("-" * 72)
    for r in rows:
        print(f"  {r['modo']:<14}{str(r['num_workers']):>8}"
              f"{r['tempo_s']:>12.2f}{r['tentativas']:>14,}"
              f"{r['throughput_hps']:>12,.0f}{r['speedup']:>9.2f}x")
    print("=" * 72)
    print()


# ══════════════════════════════════════════════════════════════════════════════
#  PONTO DE ENTRADA
# ══════════════════════════════════════════════════════════════════════════════

def main() -> int:
    ap = argparse.ArgumentParser(description="Benchmark single vs distribuído.")
    ap.add_argument("password", help="Senha alvo (minúsculas a-z).")
    ap.add_argument("--workers", default=None,
                    help="Lista de nº de workers, ex.: 1,2,3,4 (default 1,2,3,4).")
    ap.add_argument("--outdir", default=DEFAULT_OUTDIR,
                    help="Diretório para salvar o CSV (default docs/resultados).")
    args = ap.parse_args()

    password    = args.password
    target_hash = compute_hash(password)
    workers_list = ([int(x) for x in args.workers.split(",")]
                    if args.workers else DEFAULT_WORKERS)

    print(f"\n[BENCHMARK] Senha alvo  : '{password}'")
    print(f"[BENCHMARK] Hash MD5    : {target_hash}")
    print(f"[BENCHMARK] Workers     : {workers_list}\n")

    rows: list[dict] = []

    # ── 1. Modo single ────────────────────────────────────────────────────────
    print("[BENCHMARK] ── Rodando modo SINGLE ──────────────────────────")
    pwd_s, attempts_s, time_s = single_force_brute(target_hash)
    hps_s = attempts_s / time_s if time_s > 0 else 0
    print(f"[BENCHMARK] Single concluído em {time_s:.2f}s "
          f"({attempts_s:,} tentativas) → '{pwd_s}'\n")
    rows.append({
        "cenario": "single_vs_distribuido", "senha": password, "hash": target_hash,
        "modo": "single", "num_workers": 1, "tempo_s": round(time_s, 3),
        "tentativas": attempts_s, "throughput_hps": round(hps_s, 1), "speedup": 1.0,
    })

    # ── 2. Modo distribuído para cada nº de workers ───────────────────────────
    for w in workers_list:
        print(f"[BENCHMARK] ── Rodando DISTRIBUÍDO com {w} worker(s) ──────")
        pwd_d, time_d, attempts_d, hps_d = run_distributed(target_hash, w)
        speedup = time_s / time_d if time_d > 0 else 0.0
        print(f"[BENCHMARK] {w} worker(s): {time_d:.2f}s "
              f"({attempts_d:,} tentativas, {hps_d:,.0f} H/s) "
              f"speedup={speedup:.2f}x → '{pwd_d}'\n")
        rows.append({
            "cenario": "single_vs_distribuido", "senha": password, "hash": target_hash,
            "modo": "distribuido", "num_workers": w, "tempo_s": round(time_d, 3),
            "tentativas": attempts_d, "throughput_hps": round(hps_d, 1),
            "speedup": round(speedup, 3),
        })

    # ── 3. Relatório + CSV ────────────────────────────────────────────────────
    print_report(password, target_hash, rows)
    csv_path = write_csv(args.outdir, password, target_hash, rows)
    print(f"[BENCHMARK] CSV salvo em: {csv_path}")
    print(f"[BENCHMARK] Logs do último run distribuído em: ./{LOG_DIR}/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

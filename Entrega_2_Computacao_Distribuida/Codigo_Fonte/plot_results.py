"""
plot_results.py  –  Gera as figuras de resultados do benchmark.

Lê o CSV produzido por `benchmark.py` e gera dois gráficos:
  • speedup × nº de workers
  • throughput (H/s) × nº de workers

Uso:
    python plot_results.py docs/resultados/benchmark_<senha>.csv [--outdir docs/resultados]

Requer `matplotlib`. Se ausente, o script avisa como instalá-lo e sai sem erro
fatal (os dados já estão no CSV).
"""

import argparse
import csv
import os
import sys


def load_rows(csv_path: str) -> list[dict]:
    with open(csv_path, encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("csv_path", help="CSV gerado por benchmark.py.")
    ap.add_argument("--outdir", default=None,
                    help="Diretório de saída (default: o mesmo do CSV).")
    args = ap.parse_args()

    if not os.path.exists(args.csv_path):
        print(f"ERRO: CSV não encontrado: {args.csv_path}")
        return 1

    outdir = args.outdir or os.path.dirname(os.path.abspath(args.csv_path))
    os.makedirs(outdir, exist_ok=True)

    rows = load_rows(args.csv_path)
    dist = [r for r in rows if r["modo"] == "distribuido"]
    if not dist:
        print("ERRO: nenhuma linha 'distribuido' no CSV.")
        return 1

    dist.sort(key=lambda r: int(r["num_workers"]))
    workers    = [int(r["num_workers"]) for r in dist]
    speedup    = [float(r["speedup"]) for r in dist]
    throughput = [float(r["throughput_hps"]) for r in dist]
    senha      = dist[0]["senha"]

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib não instalado — pulei as figuras.")
        print("Instale com:  pip install matplotlib")
        print(f"Os dados estão em: {args.csv_path}")
        return 0

    # ── Speedup × nº de workers ───────────────────────────────────────────────
    fig1, ax1 = plt.subplots(figsize=(6, 4))
    ax1.plot(workers, speedup, marker="o", label="Speedup medido")
    ax1.plot(workers, workers, linestyle="--", color="gray", label="Speedup ideal")
    ax1.set_xlabel("Nº de workers")
    ax1.set_ylabel("Speedup (tempo single ÷ distribuído)")
    ax1.set_title(f"Speedup × nº de workers (senha '{senha}')")
    ax1.set_xticks(workers)
    ax1.grid(True, alpha=0.3)
    ax1.legend()
    p1 = os.path.join(outdir, "speedup_vs_workers.png")
    fig1.tight_layout()
    fig1.savefig(p1, dpi=120)

    # ── Throughput × nº de workers ────────────────────────────────────────────
    fig2, ax2 = plt.subplots(figsize=(6, 4))
    ax2.plot(workers, throughput, marker="s", color="#2a9d8f")
    ax2.set_xlabel("Nº de workers")
    ax2.set_ylabel("Throughput (H/s)")
    ax2.set_title(f"Throughput × nº de workers (senha '{senha}')")
    ax2.set_xticks(workers)
    ax2.grid(True, alpha=0.3)
    p2 = os.path.join(outdir, "throughput_vs_workers.png")
    fig2.tight_layout()
    fig2.savefig(p2, dpi=120)

    print(f"Figuras salvas em:\n  {p1}\n  {p2}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

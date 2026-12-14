#!/bin/bash
# ─────────────────────────────────────────────────────────────────────────────
#  stop.sh  –  Encerra todos os processos do sistema distribuído
#
#  USO
#    ./stop.sh
#
#  Encerra todos os processos cujos PIDs foram salvos em ./logs/*.pid pelo
#  start.sh (mestre, réplica e workers), independentemente do nº de workers
#  ou dos endereços de rede usados.
# ─────────────────────────────────────────────────────────────────────────────

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

LOG_DIR="logs"

echo -e "${RED}Encerrando processos...${NC}"

for pidfile in "$LOG_DIR"/*.pid; do
    if [ -f "$pidfile" ]; then
        PID=$(cat "$pidfile")
        NAME=$(basename "$pidfile" .pid)
        if kill -0 "$PID" 2>/dev/null; then
            kill "$PID"
            echo -e "  ${RED}✗ $NAME (PID $PID) encerrado${NC}"
        else
            echo -e "  (${NAME} já estava parado)"
        fi
        rm "$pidfile"
    fi
done

echo -e "${GREEN}Pronto.${NC}"

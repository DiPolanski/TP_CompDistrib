#!/bin/bash
# ─────────────────────────────────────────────────────────────────────────────
#  start.sh  –  Inicializa o sistema distribuído de quebra de senha
#
#  USO
#    ./start.sh [NUM_WORKERS]
#
#  PARÂMETROS DE REDE (via variáveis de ambiente — consumidos por config.py)
#    NUM_WORKERS    Nº de workers a subir (padrão: 3). Também aceito como $1.
#    CONFIG         Caminho de um arquivo JSON de configuração (opcional); se
#                   definido, é repassado a mestre/réplica/workers via --config.
#    MASTER_BIND    Endereço/porta de bind do mestre (padrão: [::]:50051).
#    MASTER_ADDR    Endereço do mestre visto pelos workers (padrão: localhost:50051).
#    REPLICA_ADDRS  Lista de réplicas (ex.: "localhost:50052") para o mestre
#                   replicar e para os workers consultarem no failover.
#    START_REPLICA  Se "1", sobe também um processo réplica localmente.
#    REPLICA_BIND   Bind da réplica local quando START_REPLICA=1 (padrão: [::]:50052).
#    ELECTION_HOST  Host usado para resolver endereços de eleição dos peers.
#    PEERS          Mapa explícito de eleição "1=host:porta,2=host:porta" (LAN).
#    ADVERTISE_HOST Host que cada worker anuncia ao se eleger mestre (LAN).
#
#  EXEMPLOS
#    # Localhost, 3 workers (comportamento padrão da Entrega 1)
#    ./start.sh
#
#    # Localhost com réplica hot standby e 2 workers
#    START_REPLICA=1 REPLICA_ADDRS=localhost:50052 ./start.sh 2
#
#    # LAN: mestre nesta máquina acessível externamente
#    MASTER_BIND="[::]:50051" ./start.sh 2
#    # (nos outros hosts, suba workers com MASTER_ADDR=<ip-do-mestre>:50051)
# ─────────────────────────────────────────────────────────────────────────────

WORKERS="${1:-${NUM_WORKERS:-3}}"
LOG_DIR="logs"

# IDs de todos os workers: 1,2,...,WORKERS
WORKER_IDS="$(seq -s, 1 "$WORKERS")"

# Argumento --config repassado a todos os processos, se CONFIG estiver definido
CONFIG_ARG=""
if [ -n "$CONFIG" ]; then
    CONFIG_ARG="--config $CONFIG"
fi

# Prefere o Python do venv, se existir
if [ -x ".venv/bin/python" ]; then
    PY=".venv/bin/python"
elif [ -x ".venv/Scripts/python.exe" ]; then
    PY=".venv/Scripts/python.exe"
else
    PY="python3"
fi

# ── Cores para output ────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${BLUE}   Sistema Distribuído de Quebra de Senha               ${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "   Workers=${WORKERS}  Master=${MASTER_ADDR:-localhost:50051}  Réplicas=${REPLICA_ADDRS:-nenhuma}"

# ── 1. Verifica dependências ─────────────────────────────────────────────────
echo -e "\n${YELLOW}[1/3] Verificando dependências...${NC}"

if ! $PY -c "import grpc" 2>/dev/null; then
    echo -e "${RED}grpcio não encontrado. Instalando...${NC}"
    $PY -m pip install grpcio grpcio-tools -q
fi

echo -e "${GREEN}✓ Dependências OK${NC}"

# ── 2. Gera arquivos pb2 a partir do .proto ──────────────────────────────────
echo -e "\n${YELLOW}[2/3] Gerando arquivos gRPC (pb2)...${NC}"

if [ ! -f "cracker.proto" ]; then
    echo -e "${RED}ERRO: cracker.proto não encontrado na pasta atual!${NC}"
    exit 1
fi

$PY -m grpc_tools.protoc \
    -I. \
    --python_out=. \
    --grpc_python_out=. \
    cracker.proto

if [ $? -ne 0 ]; then
    echo -e "${RED}ERRO: Falha ao gerar arquivos pb2.${NC}"
    exit 1
fi

echo -e "${GREEN}✓ cracker_pb2.py e cracker_pb2_grpc.py gerados${NC}"

# ── 3. Cria pasta de logs ────────────────────────────────────────────────────
mkdir -p "$LOG_DIR"

# ── 4. Sobe a Réplica (opcional) ─────────────────────────────────────────────
echo -e "\n${YELLOW}[3/3] Iniciando processos...${NC}"

if [ "$START_REPLICA" = "1" ]; then
    RBIND="${REPLICA_BIND:-[::]:50052}"
    echo -e "${BLUE}► Subindo Réplica (bind $RBIND)...${NC}"
    $PY -u master.py --role replica --bind "$RBIND" $CONFIG_ARG \
        > "$LOG_DIR/replica.log" 2>&1 &
    echo $! > "$LOG_DIR/replica.pid"
    sleep 1
fi

# ── 5. Sobe o Mestre ─────────────────────────────────────────────────────────
MBIND="${MASTER_BIND:-[::]:50051}"
echo -e "${BLUE}► Subindo Mestre (bind $MBIND)...${NC}"
$PY -u master.py --bind "$MBIND" $CONFIG_ARG \
    > "$LOG_DIR/master.log" 2>&1 &
MASTER_PID=$!
echo $MASTER_PID > "$LOG_DIR/master.pid"

sleep 1  # aguarda o mestre subir antes dos workers

# ── 6. Sobe os Workers ───────────────────────────────────────────────────────
for i in $(seq 1 "$WORKERS"); do
    echo -e "${BLUE}► Subindo Worker $i (eleição na porta $((50060 + i)))...${NC}"
    $PY -u worker.py "$i" "$WORKER_IDS" $CONFIG_ARG \
        > "$LOG_DIR/worker_$i.log" 2>&1 &
    echo $! > "$LOG_DIR/worker_$i.pid"
    sleep 0.5
done

# ── 7. Instruções finais ─────────────────────────────────────────────────────
echo -e "\n${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${GREEN}  Todos os processos iniciados! PIDs salvos em ./logs/  ${NC}"
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""
echo -e "  Logs individuais:"
echo -e "    tail -f $LOG_DIR/master.log"
[ "$START_REPLICA" = "1" ] && echo -e "    tail -f $LOG_DIR/replica.log"
echo -e "    tail -f $LOG_DIR/worker_1.log"
echo ""
echo -e "  Para ver TODOS os logs ao mesmo tempo:"
echo -e "${YELLOW}    tail -f $LOG_DIR/*.log${NC}"
echo ""
echo -e "  Para encerrar tudo:"
echo -e "${RED}    ./stop.sh${NC}"
echo ""

# ── 8. Exibe logs ao vivo ────────────────────────────────────────────────────
echo -e "${YELLOW}── Logs ao vivo (Ctrl+C para sair dos logs; processos continuam) ──${NC}\n"
sleep 1
tail -f "$LOG_DIR"/*.log

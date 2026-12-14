# Encontrar Senha — Quebra distribuída de hash MD5 via gRPC

Sistema **mestre–trabalhador** em Python: um servidor (**mestre**) divide o espaço de
busca em tarefas `(prefixo, comprimento_alvo)` e vários processos (**workers**) fazem
força bruta localmente sobre um MD5 alvo, comunicando-se por **gRPC**. Se o mestre cair,
os workers elegem automaticamente um novo líder via **Algoritmo Valentão (Bully)** e o
novo líder **recupera o estado completo** a partir de uma **réplica hot standby**.

> Esta pasta contém o código-fonte e as instruções de execução. O artigo e a
> apresentação acompanham o ZIP nas pastas `../Artigo/` e `../Apresentacao/`.
> As tabelas transcritas estão em `../Resultados_Documentados/`. Os logs e
> resultados brutos originais não acompanharam esta entrega consolidada.

---

## Funcionalidades

- **Distribuição de trabalho:** o mestre fatia o espaço de senhas em tarefas
  `(prefixo, comprimento_alvo)` e as entrega aos workers sob demanda (`GetTask`),
  expandindo o comprimento indefinidamente quando a fila esgota.
- **Controle de réplicas do mestre (hot standby):** o mestre ativo replica
  periodicamente seu estado (`tasks`, `completed_tasks`, `in_progress`,
  `password_found`, `current_length`, `target_hash`) para uma ou mais réplicas. No
  failover, o líder eleito faz `FetchState` e herda o estado real — em vez de apenas
  *estimar* as tarefas restantes.
- **Configurabilidade de rede:** endereços e portas de mestre, workers e réplicas são
  configuráveis via **CLI, variáveis de ambiente ou arquivo JSON** (precedência
  `CLI > env > arquivo > default`), sem editar código. Suporta **localhost
  multiprocesso** e **LAN real**.
- **Tolerância a falhas:** failover do mestre com recuperação de estado, reenfileiramento
  por watchdog na falha de worker e cobertura completa do espaço de senhas.
- **Análise de desempenho:** `benchmark.py` varia o número de workers e persiste tempo,
  tentativas, throughput (H/s) e speedup em CSV/figuras.

---

## Requisitos

| Item | Detalhe |
|------|---------|
| **Python** | **3.10 a 3.13** (desenvolvido/testado em 3.12). |
| **Dependências** | `grpcio==1.71.0` e `grpcio-tools==1.71.0` (em `requirements.txt`). |
| **Rede** | Portas **50051** (mestre), **50052** (réplica, opcional), **50061+** (eleição dos workers) livres. |

---

## Instalação (venv)

No diretório do projeto:

```bash
python -m venv .venv
```

Ative o ambiente virtual:

```powershell
# Windows PowerShell
.\.venv\Scripts\Activate.ps1
```

```bash
# Linux/macOS
source .venv/bin/activate
```

Instale as dependências e **verifique o grpcio**:

```bash
pip install -r requirements.txt
python -c "import grpc; print(grpc.__version__)"   # deve imprimir 1.71.0
```

### Regenerar os stubs gRPC

Os stubs `cracker_pb2.py` e `cracker_pb2_grpc.py` já acompanham o repositório, então o
sistema roda sem passo extra. Regenere-os apenas após alterar `cracker.proto`:

```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. cracker.proto
```

O `start.sh` faz essa regeneração automaticamente a cada execução.

---

## Configuração de rede

Todos os endereços são resolvidos por `config.py` na precedência
**CLI > variável de ambiente > arquivo JSON > default**. Os defaults reproduzem o
comportamento localhost original.

| Parâmetro | CLI | Env | Default |
|-----------|-----|-----|---------|
| Bind do mestre/réplica | `--bind` | `MASTER_BIND` | `[::]:50051` |
| Mestre visto pelos workers | `--master-addr` | `MASTER_ADDR` | `localhost:50051` |
| Lista de réplicas | `--replicas` | `REPLICA_ADDRS` | *(vazio)* |
| Papel do processo mestre | `--role` | `ROLE` | `master` |
| Intervalo de replicação (s) | `--replication-interval` | `REPLICATION_INTERVAL` | `2.0` |
| Porta base de eleição | `--election-base-port` | `ELECTION_BASE_PORT` | `50060` |
| Host dos peers (eleição) | `--election-host` | `ELECTION_HOST` | `localhost` |
| Mapa explícito de peers | `--peers` | `PEERS` | *(derivado)* |
| Host anunciado por este nó | `--advertise-host` | `ADVERTISE_HOST` | `localhost` |
| Arquivo de configuração | `--config` | `CRACKER_CONFIG` | *(nenhum)* |

Formatos: `--replicas host:50052,host2:50052`; `--peers 1=host:50061,2=host2:50062`.
Exemplo de arquivo JSON (`cluster.json`):

```json
{
  "master_bind": "[::]:50051",
  "master_addr": "192.168.0.10:50051",
  "replicas": ["192.168.0.10:50052"],
  "peers": {"1": "192.168.0.11:50061", "2": "192.168.0.12:50062"}
}
```

> **Senha/hash alvo:** por padrão o mestre busca o MD5 de `"distrib"`. Para outro alvo,
> passe `--hash <md5>` ao `master.py` (ou defina a env `BENCHMARK_HASH`). O `benchmark.py`
> e os scripts de teste cuidam disso automaticamente a partir da senha informada.

---

## Como rodar — dois cenários

### Cenário 1 — Localhost multiprocesso

**Via script** (gera stubs, sobe mestre + N workers, exibe logs ao vivo):

```bash
chmod +x start.sh stop.sh    # apenas na primeira vez
./start.sh 3                 # 3 workers (padrão)
./stop.sh                    # encerra tudo
```

**Com réplica hot standby:**

```bash
START_REPLICA=1 REPLICA_ADDRS=localhost:50052 ./start.sh 2
```

**Manualmente** (um terminal por processo):

```bash
# Terminal 1 — Mestre
python master.py

# (opcional) Terminal 2 — Réplica hot standby
python master.py --role replica --bind "[::]:50052"
# e suba o mestre apontando para ela:
python master.py --replicas localhost:50052

# Terminais seguintes — Workers (2º argumento = todos os IDs do cluster)
python worker.py 1 1,2,3 --replicas localhost:50052
python worker.py 2 1,2,3 --replicas localhost:50052
python worker.py 3 1,2,3 --replicas localhost:50052
```

Inicie sempre o **mestre (e a réplica) antes dos workers**.

> **Windows:** os scripts `start.sh`/`stop.sh` são Bash (use Git Bash/WSL). No PowerShell
> puro, prefira o modo manual acima, abrindo um terminal por processo.

### Cenário 2 — LAN real (duas ou mais máquinas)

Suponha o mestre em `192.168.0.10` e workers em outras máquinas.

**Máquina do mestre** (bind acessível externamente):

```bash
python master.py --bind "[::]:50051" --replicas 192.168.0.10:50052
# opcional, mesma ou outra máquina — réplica:
python master.py --role replica --bind "[::]:50052"
```

**Cada máquina de worker** (aponta para o IP do mestre; anuncia o próprio IP):

```bash
python worker.py 1 1,2 \
    --master-addr 192.168.0.10:50051 \
    --replicas    192.168.0.10:50052 \
    --advertise-host 192.168.0.11 \
    --peers "1=192.168.0.11:50061,2=192.168.0.12:50062"
```

> O mapa `--peers` garante que, em LAN, a eleição Bully contacte os peers em seus IPs
> reais, não em `localhost`.

---

## Benchmark — Single vs Distribuído

O `benchmark.py` compara o modo single-thread com o distribuído, **variando o número de
workers**, e persiste os resultados.

```bash
python benchmark.py <senha> [--workers 1,2,3,4] [--outdir docs/resultados]
```

Exemplos:

```bash
python benchmark.py abc
python benchmark.py distrib --workers 1,2,3,4
```

Para cada nº de workers coleta tempo, tentativas, throughput (H/s) e speedup, grava um
**CSV** no diretório de saída (identificando senha alvo, hash, nº de workers e cenário)
e imprime a tabela comparativa. Os logs detalhados ficam em `./logs_benchmark/`.

### Gerar figuras

```bash
python plot_results.py docs/resultados/benchmark_<senha>.csv
```

Gera `speedup_vs_workers.png` e `throughput_vs_workers.png`.
(Requer `matplotlib`; se ausente, o script salva os dados e avisa como instalá-lo.)

---

## Reproduzir os testes de tolerância a falhas

O orquestrador `scripts/run_scenario.py` sobe réplica (opcional) + mestre + N workers com
um hash alvo conhecido e **injeta falhas** no meio da execução, salvando todos os logs e
um `resultado.json` no diretório de saída. Rode-o **a partir da raiz do projeto**.

```bash
# Queda do mestre no meio da execução (failover + recuperação de estado via réplica)
python scripts/run_scenario.py --password distrib --workers 3 --replica \
    --kill-master-after 4 --probe-replica --outdir docs/resultados/cenario-failover

# Queda de um worker no meio de uma tarefa (watchdog reenfileira e outro conclui)
python scripts/run_scenario.py --password distrib --workers 3 \
    --kill-worker 2 --kill-worker-after 3 --task-timeout 10 \
    --outdir docs/resultados/cenario-queda-worker
```

Principais opções: `--replica`, `--kill-master-after N`, `--kill-worker ID`,
`--kill-worker-after N`, `--probe-replica` (consulta `FetchState` na réplica),
`--task-timeout N` (reduz o timeout do watchdog para testes) e `--timeout N`.

Para medir desempenho em **LAN real** entre máquinas, use `scripts/lan_benchmark.py`
(veja o cabeçalho do arquivo para o fluxo `master`/`worker`).

---

## Tolerância a falhas (mecanismos)

1. **Detecção de falha do mestre — Heartbeat.** Cada worker chama `GetTask` no mestre a
   cada `HEARTBEAT_INTERVAL`s; após `HEARTBEAT_FAILURES_MAX` falhas consecutivas, dispara
   uma eleição.
2. **Recuperação de liderança — Algoritmo Valentão (Bully).** O worker de maior ID vivo
   assume. O novo líder **faz `FetchState` numa réplica** e sobe o mestre com o estado
   herdado; sem réplica acessível, cai na estimativa via `pending_tasks` (degradação
   graciosa).
3. **Replicação de estado (hot standby).** O mestre ativo faz push periódico (e após
   eventos: senha encontrada, expansão de comprimento) do snapshot completo às réplicas.
   Falha de réplica é registrada em log e **não** interrompe o atendimento aos workers.
4. **Recuperação de tarefas perdidas — Watchdog.** Tarefas em `in_progress` que excedem
   `TASK_TIMEOUT` voltam para a fila.
5. **Prevenção de retrabalho — `completed_tasks`.** Tarefas concluídas são registradas e
   puladas no `GetTask` e na herança de estado, garantindo cobertura sem reprocessamento.

### Política de consistência (réplica atrasada)

A replicação é **snapshot best-effort**: a réplica pode estar levemente atrasada. Ao
herdar, o novo líder **reenfileira** as tarefas de `in_progress` e confia em
`completed_tasks` para não refazer trabalho. No pior caso reexecuta-se um pequeno número
de tarefas concluídas entre o último snapshot e a queda — aceitável, pois a prioridade é
**nunca** deixar faixa de senhas sem cobertura.

---

## Protocolo gRPC (`cracker.proto`)

### `DistributedCracker` (mestre)
| RPC | Direção | Função |
|-----|---------|--------|
| `GetTask` | Worker → Mestre | Entrega tarefa `(prefix, target_hash, target_length)`. |
| `SendResult` | Worker → Mestre | Reporta senha / devolve pendências. |
| `AnnounceLeader` | Worker → Mestre | Notifica novo líder. |

### `WorkerElection` (worker)
| RPC | Direção | Função |
|-----|---------|--------|
| `Election` / `Coordinator` / `Ping` | Worker → Worker | Eleição Bully e heartbeat entre peers. |

### `StateReplication` (réplica)
| RPC | Direção | Função |
|-----|---------|--------|
| `ReplicateState` | Mestre → Réplica | Push do `StateSnapshot` completo. |
| `FetchState` | Líder eleito → Réplica | Pull do último snapshot no failover. |

---

## Arquivos do projeto

| Arquivo | Descrição |
|---------|-----------|
| `cracker.proto` | Contrato gRPC (`DistributedCracker`, `WorkerElection`, `StateReplication`). |
| `cracker_pb2.py` / `cracker_pb2_grpc.py` | Stubs gerados. **Não editar manualmente.** |
| `config.py` | Resolução de configuração de rede (CLI > env > arquivo > default). |
| `master.py` | Mestre/réplica: fila, watchdog, replicação de estado. |
| `worker.py` | Worker: força bruta, heartbeat, Bully, recuperação de estado. |
| `benchmark.py` | Benchmark single vs distribuído com nº variável de workers. |
| `plot_results.py` | Gera figuras (speedup/throughput × nº de workers) a partir do CSV. |
| `start.sh` / `stop.sh` | Sobem/encerram o sistema (parametrizáveis por env). |
| `scripts/run_scenario.py` | Orquestra cenários de teste de tolerância a falhas (localhost). |
| `scripts/lan_benchmark.py` | Mede desempenho em LAN real com 2+ máquinas. |

---

## Limitações e observações

- **Segurança:** `add_insecure_port` — sem TLS; adequado a laboratório/rede confiável.
- **Hash:** apenas MD5 com alfabeto minúsculo (`a-z`).
- **Split-brain:** partição de rede pode eleger dois líderes; resolver exigiria consenso
  (Raft/Paxos) — fora de escopo.
- **Réplica caindo junto com o mestre:** degradação graciosa para a estimativa anterior.
- **Benchmark:** o modo distribuído inclui overhead de inicialização (~2s); para senhas
  muito curtas o single pode ser mais rápido.

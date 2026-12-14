"""
master.py  –  Mestre do sistema distribuído de quebra de senha.

Responsabilidades:
  • Distribuir tarefas para os Workers via gRPC (GetTask / SendResult).
  • Cada tarefa é um par (prefixo, comprimento_alvo):
      - O Worker testa APENAS senhas de exatamente `comprimento_alvo`
        caracteres que comecem com `prefixo`.
      - Para comprimentos <= PREFIX_LEN, o prefixo já É a senha completa.
  • Expandir a busca indefinidamente quando a fila esgota, incrementando
    o comprimento alvo (sem um limite superior).
  • Manter o registro dos Workers conhecidos para que, se o Mestre cair,
    os Workers possam eleger um novo líder pelo Algoritmo Valentão (Bully).
  • Expor AnnounceLeader para receber (e repassar) anúncios de liderança
    caso este nó seja reiniciado como Mestre secundário.
  • Detectar Workers que pararam de responder durante uma tarefa e
    recolocar a tarefa na fila automaticamente (Watchdog).
  • Rastrear tarefas já concluídas para evitar retrabalho caso o watchdog
    reinsira uma tarefa que já foi processada com sucesso.
  • Replicar o estado autoritativo (tasks, completed_tasks, in_progress,
    password_found, current_length, target_hash) para réplica(s) hot standby,
    e — quando iniciado como réplica (--role replica) — armazenar o último
    snapshot recebido e respondê-lo via FetchState ao líder eleito.

Endereços e portas são resolvidos por `config.py` (CLI > env > arquivo > default),
sem hardcode de `localhost`.
"""

import grpc
import threading
import itertools
import os
import time
import string
import cracker_pb2
import cracker_pb2_grpc
import config as config_module

from concurrent import futures

# ── Configuração ─────────────────────────────────────────────────────────────
TARGET_HASH         = "33c897592bde09d3a3ea8e8d1bbf8ee1"  # MD5 de "distrib"
INITIAL_MAX_LENGTH  = 8   # comprimento máximo pré-gerado na inicialização
PREFIX_LEN          = 2   # tamanho do prefixo usado para dividir o trabalho
TASK_TIMEOUT        = 120 # segundos sem resposta antes de recolocar tarefa na fila
TARGET_HASH = os.environ.get("BENCHMARK_HASH", TARGET_HASH) # para uso em teste de benchmark
# Permite reduzir o timeout do watchdog em testes (ex.: TASK_TIMEOUT=10)
TASK_TIMEOUT = int(os.environ.get("TASK_TIMEOUT", TASK_TIMEOUT))
# ─────────────────────────────────────────────────────────────────────────────


def generate_tasks(max_len: int = INITIAL_MAX_LENGTH,
                   prefix_len: int = PREFIX_LEN) -> list[tuple[str, int]]:
    """
    Pré-gera tarefas (prefixo, comprimento_alvo) cobrindo senhas de
    1 a max_len caracteres. Quando essa fila esgotar, _expand_tasks_if_needed
    continua a partir de max_len+1 indefinidamente.
    """
    chars = string.ascii_lowercase
    tasks = []
    for target_len in range(1, max_len + 1):
        actual_prefix_len = min(prefix_len, target_len)
        for p in itertools.product(chars, repeat=actual_prefix_len):
            tasks.append(("".join(p), target_len))
    return tasks


class MasterService(cracker_pb2_grpc.DistributedCrackerServicer,
                    cracker_pb2_grpc.StateReplicationServicer):
    """Implementação do serviço gRPC do Mestre (e da réplica, em modo passivo)."""

    def __init__(self, target_hash: str,
                 tasks: list[tuple[str, int]] | None = None,
                 role: str = "master",
                 replicas: list[str] | None = None,
                 replication_interval: float = config_module.DEFAULT_REPLICATION_INTERVAL):
        self._lock          = threading.Lock()
        self.target_hash    = target_hash
        self.role           = role
        self.replicas       = list(replicas or [])
        self.replication_interval = replication_interval
        self.tasks: list[tuple[str, int]] = \
            tasks if tasks is not None else generate_tasks()
        self.password_found: str = ""
        # Mapa worker_id → endereço gRPC do worker (para eleição)
        self.known_workers: dict[int, str] = {}

        # Rastreia até qual comprimento já foram geradas tarefas,
        # para que _expand_tasks_if_needed saiba onde continuar.
        self.current_length: int = INITIAL_MAX_LENGTH

        # Rastreia tarefas em andamento: worker_id → (prefix, target_length, timestamp)
        # Usado pelo watchdog para detectar Workers que pararam de responder.
        self.in_progress: dict[int, tuple[str, int, float]] = {}

        # Conjunto de tarefas já concluídas com sucesso.
        # Evita retrabalho caso o watchdog reinsira uma tarefa cujo SendResult
        # chegou com atraso ou após o timeout.
        self.completed_tasks: set[tuple[str, int]] = set()

        # Sinaliza o loop de replicação para fazer um push imediato após
        # eventos relevantes (senha encontrada, expansão de comprimento).
        self._snapshot_event = threading.Event()
        # Marca de tempo do último snapshot recebido (relevante para a réplica).
        self._last_snapshot_ts: float = 0.0

        if self.role == "master":
            # Papel ATIVO: distribui tarefas, monitora workers e replica estado.
            threading.Thread(target=self._watchdog, daemon=True).start()
            if self.replicas:
                threading.Thread(target=self._replication_loop, daemon=True).start()
        # Papel RÉPLICA (passivo): não distribui tarefas nem monitora workers;
        # apenas armazena snapshots recebidos e os devolve via FetchState.

    # ── Watchdog ──────────────────────────────────────────────────────────────
    def _watchdog(self):
        """
        Monitora tarefas em andamento e recoloca na fila aquelas cujo
        Worker não respondeu dentro de TASK_TIMEOUT segundos.

        Isso trata o caso de falha de Worker durante uma tarefa: sem o
        watchdog, a tarefa simplesmente desapareceria da fila e aquela
        faixa de senhas nunca seria testada.
        """
        while True:
            time.sleep(TASK_TIMEOUT // 2)  # verifica a cada metade do timeout
            now = time.time()
            with self._lock:
                if self.password_found:
                    break
                for wid, (prefix, length, ts) in list(self.in_progress.items()):
                    if now - ts > TASK_TIMEOUT:
                        print(f"[MESTRE] Worker {wid} não respondeu em "
                              f"{TASK_TIMEOUT}s — recolocando "
                              f"('{prefix}', len={length}) na fila.")
                        self.tasks.insert(0, (prefix, length))
                        del self.in_progress[wid]

    # ── Expansão dinâmica da fila ─────────────────────────────────────────────
    def _expand_tasks_if_needed(self):
        """
        Chamado dentro do lock quando a fila esvazia sem senha encontrada.
        Incrementa current_length e gera todas as tarefas do próximo
        comprimento, expandindo a busca indefinidamente.
        """
        self.current_length += 1
        actual_prefix_len = min(PREFIX_LEN, self.current_length)
        new_tasks = [
            ("".join(p), self.current_length)
            for p in itertools.product(string.ascii_lowercase,
                                       repeat=actual_prefix_len)
        ]
        self.tasks.extend(new_tasks)
        print(f"[MESTRE] Fila vazia — expandindo busca para comprimento "
              f"{self.current_length} ({len(new_tasks)} novas tarefas).")
        # Evento relevante → replica o estado imediatamente.
        self._snapshot_event.set()

    # ── GetTask ───────────────────────────────────────────────────────────────
    def GetTask(self, request, context):
        worker_id = request.worker_id

        # Registra o worker (endereço informado no metadata, se houver)
        meta = dict(context.invocation_metadata())
        worker_addr = meta.get("worker-addr", "")
        if worker_addr:
            with self._lock:
                self.known_workers[worker_id] = worker_addr

        with self._lock:
            # Senha já achada → manda parar
            if self.password_found:
                return cracker_pb2.TaskResponse(
                    prefix="", target_hash="", target_length=0,
                    wait=False, stop=True
                )

            # Fila vazia → expande para o próximo comprimento
            if not self.tasks:
                self._expand_tasks_if_needed()

            # Pula tarefas já concluídas que possam ter sido reinseridas
            # pelo watchdog após um SendResult com atraso
            while self.tasks:
                prefix, target_length = self.tasks.pop(0)
                if (prefix, target_length) not in self.completed_tasks:
                    break
                print(f"[MESTRE] Tarefa ('{prefix}', len={target_length}) "
                      f"já concluída — ignorando.")
            else:
                # Todas as tarefas disponíveis já foram concluídas,
                # expande para o próximo comprimento
                self._expand_tasks_if_needed()
                prefix, target_length = self.tasks.pop(0)

            # Registra a tarefa como em andamento para o watchdog monitorar
            self.in_progress[worker_id] = (prefix, target_length, time.time())

        print(f"[MESTRE] ('{prefix}', len={target_length}) → "
              f"Worker {worker_id}  (restam {len(self.tasks)} tarefas)")

        return cracker_pb2.TaskResponse(
            prefix=prefix,
            target_hash=self.target_hash,
            target_length=target_length,
            wait=False,
            stop=False,
        )

    # ── SendResult ────────────────────────────────────────────────────────────
    def SendResult(self, request, context):
        if request.password_found:
            with self._lock:
                self.password_found = request.password_found
            print(f"\n{'='*40}")
            print(f"[VITÓRIA] SENHA QUEBRADA: {self.password_found}")
            print(f"[FONTE]   Worker {request.worker_id}")
            print(f"{'='*40}\n")
            # Evento relevante → replica o estado final imediatamente.
            self._snapshot_event.set()

        # Reinsere tarefas pendentes devolvidas por um worker que assumiu a liderança
        with self._lock:
            # Marca tarefa como concluída e remove do monitoramento do watchdog
            task_done = self.in_progress.pop(request.worker_id, None)
            if task_done:
                prefix, length, _ = task_done
                self.completed_tasks.add((prefix, length))

            # Reinsere tarefas pendentes devolvidas por um worker que assumiu a liderança
            for item in request.pending_tasks:
                task = (item.prefix, item.target_length)
                if task not in self.tasks and task not in self.completed_tasks:
                    self.tasks.insert(0, task)

        return cracker_pb2.Ack(success=True)

    # ── AnnounceLeader ────────────────────────────────────────────────────────
    def AnnounceLeader(self, request, context):
        """
        Recebido quando um Worker se elege novo líder e notifica todos os nós.
        Neste ponto o Mestre original pode já estar fora do ar; este handler
        existe para quando o nó é reiniciado como Mestre secundário.
        """
        print(f"[MESTRE] Novo líder anunciado: Worker {request.leader_id} "
              f"em {request.leader_addr}")
        return cracker_pb2.Ack(success=True)

    # ══════════════════════════════════════════════════════════════════════════
    #  REPLICAÇÃO DE ESTADO
    # ══════════════════════════════════════════════════════════════════════════

    def export_snapshot(self) -> cracker_pb2.StateSnapshot:
        """Serializa o estado corrente num StateSnapshot (proto montado fora do lock)."""
        with self._lock:
            tasks     = list(self.tasks)
            completed = list(self.completed_tasks)
            in_prog   = dict(self.in_progress)
            pwd       = self.password_found
            clen      = self.current_length
            thash     = self.target_hash

        snap = cracker_pb2.StateSnapshot(
            password_found=pwd,
            current_length=clen,
            target_hash=thash,
        )
        snap.tasks.extend(
            cracker_pb2.PendingTask(prefix=p, target_length=l) for p, l in tasks
        )
        snap.completed_tasks.extend(
            cracker_pb2.PendingTask(prefix=p, target_length=l) for p, l in completed
        )
        snap.in_progress.extend(
            cracker_pb2.InProgressEntry(
                worker_id=wid, prefix=t[0], target_length=t[1], timestamp=t[2]
            )
            for wid, t in in_prog.items()
        )
        return snap

    def import_snapshot(self, snapshot: cracker_pb2.StateSnapshot,
                        requeue_in_progress: bool = False) -> tuple[int, int, int]:
        """
        Carrega o estado a partir de um StateSnapshot.

        requeue_in_progress=False (réplica armazenando): preserva `in_progress`.
        requeue_in_progress=True  (líder eleito herdando): reenfileira as tarefas
          de `in_progress` não concluídas e esvazia `in_progress`, priorizando
          cobertura total do espaço de senhas (política best-effort da D4).

        Retorna (reenfileiradas, total_completed, total_tasks) para fins de log.
        """
        tasks     = [(t.prefix, t.target_length) for t in snapshot.tasks]
        completed = {(t.prefix, t.target_length) for t in snapshot.completed_tasks}
        in_prog   = {
            e.worker_id: (e.prefix, e.target_length, e.timestamp)
            for e in snapshot.in_progress
        }
        requeued = 0

        with self._lock:
            self.completed_tasks = completed
            if snapshot.password_found:
                self.password_found = snapshot.password_found
            if snapshot.current_length:
                self.current_length = snapshot.current_length
            if snapshot.target_hash:
                self.target_hash = snapshot.target_hash

            if requeue_in_progress:
                existing = set(tasks)
                for (prefix, length, _ts) in in_prog.values():
                    task = (prefix, length)
                    if task not in completed and task not in existing:
                        tasks.insert(0, task)
                        existing.add(task)
                        requeued += 1
                self.in_progress = {}
            else:
                self.in_progress = in_prog

            self.tasks = tasks
            self._last_snapshot_ts = time.time()
            return requeued, len(completed), len(tasks)

    def _replication_loop(self):
        """Push periódico (intervalo configurável) + sob demanda do snapshot às réplicas."""
        print(f"[MESTRE] Replicação ativa → réplicas: {', '.join(self.replicas)} "
              f"(intervalo {self.replication_interval}s)")
        while True:
            self._snapshot_event.wait(timeout=self.replication_interval)
            self._snapshot_event.clear()
            self._push_snapshot()
            with self._lock:
                if self.password_found:
                    break
        print("[MESTRE] Replicação encerrada (senha encontrada).")

    def _push_snapshot(self):
        """Envia o snapshot atual a cada réplica; falha de réplica não interrompe o mestre."""
        if not self.replicas:
            return
        snap = self.export_snapshot()
        for addr in self.replicas:
            try:
                with grpc.insecure_channel(addr) as channel:
                    stub = cracker_pb2_grpc.StateReplicationStub(channel)
                    stub.ReplicateState(snap, timeout=3.0)
            except grpc.RpcError as e:
                # Réplica inacessível: registra e segue atendendo os workers.
                print(f"[MESTRE] Falha ao replicar estado para {addr}: "
                      f"{e.code()} — seguindo sem interromper.")

    # ── StateReplication (lado da réplica / pull do líder eleito) ─────────────
    def ReplicateState(self, request, context):
        """Recebe um snapshot do mestre ativo e o armazena como estado corrente."""
        _, completed, pending = self.import_snapshot(request, requeue_in_progress=False)
        print(f"[RÉPLICA] Snapshot recebido — pending={pending}, "
              f"completed={completed}, in_progress={len(request.in_progress)}, "
              f"len={request.current_length}.")
        return cracker_pb2.Ack(success=True)

    def FetchState(self, request, context):
        """Devolve o último snapshot armazenado ao líder eleito (pull)."""
        snap = self.export_snapshot()
        print(f"[RÉPLICA] FetchState solicitado — enviando snapshot "
              f"(tasks={len(snap.tasks)}, completed={len(snap.completed_tasks)}, "
              f"in_progress={len(snap.in_progress)}, len={snap.current_length}).")
        return snap

    # ── Utilitário: snapshot de workers conhecidos ──────────────────────────
    def get_known_workers(self) -> dict[int, str]:
        with self._lock:
            return dict(self.known_workers)

    def get_remaining_tasks(self) -> list[tuple[str, int]]:
        with self._lock:
            return list(self.tasks)


# ── Ponto de entrada ──────────────────────────────────────────────────────────

def serve(target_hash: str = TARGET_HASH,
          bind: str = config_module.DEFAULT_MASTER_BIND,
          tasks: list[tuple[str, int]] | None = None,
          role: str = "master",
          replicas: list[str] | None = None,
          replication_interval: float = config_module.DEFAULT_REPLICATION_INTERVAL,
          snapshot: "cracker_pb2.StateSnapshot | None" = None):

    service = MasterService(target_hash, tasks, role=role,
                            replicas=replicas,
                            replication_interval=replication_interval)

    # Estado herdado de uma réplica (líder eleito): importa com reenfileiramento
    # das tarefas em andamento; para o papel réplica isso não se aplica.
    if snapshot is not None:
        requeued, completed, pending = service.import_snapshot(
            snapshot, requeue_in_progress=(role == "master")
        )
        print(f"[MESTRE] Estado herdado da réplica: {pending} tarefas pendentes, "
              f"{completed} concluídas, {requeued} reenfileiradas de in_progress.")

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
    cracker_pb2_grpc.add_DistributedCrackerServicer_to_server(service, server)
    cracker_pb2_grpc.add_StateReplicationServicer_to_server(service, server)

    server.add_insecure_port(bind)

    label = "RÉPLICA" if role == "replica" else "MESTRE"
    print(f"[{label}] Servidor gRPC online em {bind}")
    print(f"[{label}] Alvo: {service.target_hash}")
    if role == "replica":
        print(f"[{label}] Modo passivo: aguardando snapshots de replicação.\n")
    else:
        print(f"[{label}] Tarefas na fila: {len(service.tasks)} "
              f"(senhas de 1 a {INITIAL_MAX_LENGTH} caracteres por padrão)")
        print(f"[{label}] Busca expande automaticamente se necessário")
        if service.replicas:
            print(f"[{label}] Réplicas configuradas: {', '.join(service.replicas)}")
        print()

    server.start()
    server.wait_for_termination()


def _parse_cli():
    import argparse
    parser = argparse.ArgumentParser(
        description="Mestre / Réplica do sistema distribuído de quebra de senha."
    )
    parser.add_argument("--config", help="Caminho do arquivo JSON de configuração.")
    parser.add_argument("--bind", dest="master_bind",
                        help="Endereço/porta de bind (ex.: [::]:50051).")
    parser.add_argument("--role", choices=["master", "replica"],
                        help="Papel do processo: master (ativo) ou replica (passivo).")
    parser.add_argument("--replicas",
                        help="Endereços de réplica separados por vírgula (ex.: host:50052).")
    parser.add_argument("--replication-interval", dest="replication_interval",
                        type=float, help="Intervalo (s) do push periódico de estado.")
    parser.add_argument("--hash", dest="target_hash",
                        help="Hash MD5 alvo (sobrepõe o default e BENCHMARK_HASH).")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli()
    cli = {k: v for k, v in vars(args).items() if v is not None and k != "target_hash"}
    cfg = config_module.load_config(cli)
    target = args.target_hash or TARGET_HASH
    serve(
        target_hash=target,
        bind=cfg.master_bind,
        role=cfg.role,
        replicas=cfg.replicas,
        replication_interval=cfg.replication_interval,
    )

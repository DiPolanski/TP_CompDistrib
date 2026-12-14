"""
worker.py  –  Worker do sistema distribuído + Algoritmo Valentão (Bully).

Fluxo normal
────────────
  1. Conecta ao Mestre e solicita tarefas (GetTask).
  2. Cada tarefa é (prefixo, comprimento_alvo):
       • Se len(prefixo) == comprimento_alvo: testa apenas aquele candidato.
       • Caso contrário: gera todos os sufixos de tamanho
         (comprimento_alvo - len(prefixo)) e testa prefixo + sufixo (abordagem de força-bruta).
  3. Ao encontrar a senha, envia via SendResult e encerra.

  Dessa forma o espaço de busca é coberto EXAUSTIVAMENTE para qualquer
  senha, sem assumir nada sobre o valor real da senha. O Mestre controla
  até qual comprimento a busca já foi feita e expande automaticamente
  quando necessário.

Eleição de líder (Bully Algorithm)
────────────────────────────────────
  Cada Worker expõe um serviço gRPC WorkerElection nas portas
  election_base_port + worker_id (default localhost; em LAN os endereços
  dos peers vêm da configuração — ver config.py).

  Quando o Mestre não responde (RpcError no GetTask):
    a) O worker inicia uma ELEIÇÃO enviando Election() para todos os
       workers com ID *maior* que o seu.
    b) Se algum deles responder OK, o iniciador desiste e aguarda o
       anúncio de COORDINATOR.
    c) Se ninguém responder (todos com ID maior estão fora), o worker
       se proclama líder: RECUPERA o estado completo de uma réplica
       (FetchState) e sobe o servidor Mestre com esse estado herdado;
       se nenhuma réplica responder, cai na estimativa via pending_tasks
       (degradação graciosa). Depois envia Coordinator() aos IDs menores.
    d) O novo Mestre continua distribuindo tarefas e os outros Workers
       reconectam ao novo endereço.

  Detecção de falha contínua
    Uma thread de heartbeat faz Ping() no Mestre a cada
    HEARTBEAT_INTERVAL segundos. Se HEARTBEAT_FAILURES_MAX pings
    consecutivos falharem, dispara a eleição.

Endereços e portas são resolvidos por `config.py` (CLI > env > arquivo > default),
sem hardcode de `localhost`.
"""

import grpc
import hashlib
import itertools
import string
import threading
import time
from concurrent import futures

import cracker_pb2
import cracker_pb2_grpc
import config as config_module

# ── Configuração temporal (não é de rede) ────────────────────────────────────
HEARTBEAT_INTERVAL:     float = 5.0
HEARTBEAT_FAILURES_MAX: int   = 3
ELECTION_TIMEOUT:       float = 4.0
# ─────────────────────────────────────────────────────────────────────────────


# ══════════════════════════════════════════════════════════════════════════════
#  Serviço gRPC de eleição exposto por cada Worker para comunicação entre peers
# ══════════════════════════════════════════════════════════════════════════════

class WorkerElectionServicer(cracker_pb2_grpc.WorkerElectionServicer):
    """Recebe mensagens de eleição de outros Workers."""

    def __init__(self, node: "WorkerNode"):
        self.node = node

    def Election(self, request, context):
        """
        Outro worker (com ID menor) pede eleição.
        Respondemos OK e, se ainda não estivermos em eleição, iniciamos a nossa.
        """
        print(f"[WORKER {self.node.wid}] Recebeu ELECTION de Worker "
              f"{request.candidate_id}")
        # Inicia eleição própria em background (não bloqueia a resposta)
        if not self.node.in_election:
            threading.Thread(
                target=self.node.start_election, daemon=True
            ).start()
        return cracker_pb2.Ack(success=True)

    def Coordinator(self, request, context):
        """Novo líder se anuncia."""
        print(f"[WORKER {self.node.wid}] Novo LÍDER: "
              f"Worker {request.leader_id} em {request.leader_addr}")
        self.node.set_master(
            request.leader_id,
            request.leader_addr,
            list(request.remaining_tasks),
            request.target_hash,
        )
        return cracker_pb2.Ack(success=True)

    def Ping(self, request, context):
        return cracker_pb2.Ack(success=True)


# ══════════════════════════════════════════════════════════════════════════════
#  Nó Worker  –  lógica principal
# ══════════════════════════════════════════════════════════════════════════════

class WorkerNode:
    def __init__(self, wid: int, all_ids: list[int], cfg: config_module.ClusterConfig):
        self.cfg:          config_module.ClusterConfig = cfg
        self.wid:          int   = wid
        self.all_ids:      list  = sorted(all_ids)
        self.master_addr:  str   = cfg.master_addr
        self.master_id:    int   = -1          # -1 = original (externo)
        self.in_election:  bool  = False
        self.is_leader:    bool  = False
        self.target_hash:  str   = ""
        # tarefas pendentes guardadas para repassar ao novo mestre na eleição
        self.pending_tasks: list[cracker_pb2.PendingTask] = []

        self._lock         = threading.Lock()
        self._master_event = threading.Event()  # sinaliza mudança de mestre

        # Inicia servidor de eleição
        self._election_server = self._start_election_server()
        print(f"[WORKER {self.wid}] Servidor de eleição em "
              f"{self.cfg.election_bind(self.wid)} "
              f"(anunciado como {self.cfg.election_addr(self.wid)})")

    # ── Resolução de endereços de eleição ─────────────────────────────────────
    def election_addr(self, wid: int) -> str:
        return self.cfg.election_addr(wid)

    # ── Servidor gRPC de eleição ──────────────────────────────────────────────
    def _start_election_server(self):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
        cracker_pb2_grpc.add_WorkerElectionServicer_to_server(
            WorkerElectionServicer(self), server
        )
        server.add_insecure_port(self.cfg.election_bind(self.wid))
        server.start()
        return server

    # ── Utilitários de conexão ────────────────────────────────────────────────
    def _master_stub(self):
        channel = grpc.insecure_channel(self.master_addr)
        return cracker_pb2_grpc.DistributedCrackerStub(channel)

    def _peer_stub(self, peer_id: int):
        channel = grpc.insecure_channel(self.election_addr(peer_id))
        return cracker_pb2_grpc.WorkerElectionStub(channel)

    # ── Atualiza referência ao mestre ─────────────────────────────────────────
    def set_master(self, leader_id: int, leader_addr: str,
                   remaining: list, target_hash: str):
        with self._lock:
            self.master_id   = leader_id
            self.master_addr = leader_addr
            self.target_hash = target_hash
            self.in_election = False
        self._master_event.set()   # acorda threads bloqueadas aguardando novo mestre

    # ══════════════════════════════════════════════════════════════════════════
    #  ALGORITMO VALENTÃO (BULLY)
    # ══════════════════════════════════════════════════════════════════════════

    def start_election(self):
        """
        Passo 1 – envia Election() para todos os workers com ID maior.
        Se algum responder, aguarda Coordinator().
        Se nenhum responder, este nó se torna líder.
        """
        with self._lock:
            if self.in_election:
                return           # eleição já em andamento
            self.in_election = True

        print(f"\n[WORKER {self.wid}] ── INICIANDO ELEIÇÃO ──────────────────")

        higher_ids = [wid for wid in self.all_ids if wid > self.wid]
        got_ok = False

        for peer_id in higher_ids:
            try:
                stub = self._peer_stub(peer_id)
                stub.Election(
                    cracker_pb2.ElectionMsg(candidate_id=self.wid),
                    timeout=ELECTION_TIMEOUT,
                )
                print(f"[WORKER {self.wid}] Worker {peer_id} respondeu OK "
                      f"– aguardando Coordinator...")
                got_ok = True
                break   # basta um superior vivo responder
            except grpc.RpcError:
                print(f"[WORKER {self.wid}] Worker {peer_id} não respondeu.")

        if not got_ok:
            # Nenhum superior está vivo → este nó vence a eleição
            self._become_leader()
        else:
            # Aguarda anúncio do novo Coordinator com timeout
            self._master_event.clear()
            notified = self._master_event.wait(timeout=ELECTION_TIMEOUT * 2)
            if not notified:
                # O superior que respondeu também falhou → tentar de novo
                print(f"[WORKER {self.wid}] Timeout aguardando Coordinator. "
                      f"Reiniciando eleição...")
                with self._lock:
                    self.in_election = False
                self.start_election()

    def _fetch_state_from_replica(self) -> "cracker_pb2.StateSnapshot | None":
        """
        Tenta recuperar o estado completo do mestre a partir de uma réplica
        configurada (pull via FetchState). Retorna o snapshot ou None se
        nenhuma réplica estiver configurada/acessível (degradação graciosa).
        """
        replicas = self.cfg.replicas
        if not replicas:
            print(f"[WORKER {self.wid}] Nenhuma réplica configurada — "
                  f"usando estimativa via pending_tasks (degradação graciosa).")
            return None

        for addr in replicas:
            try:
                with grpc.insecure_channel(addr) as channel:
                    stub = cracker_pb2_grpc.StateReplicationStub(channel)
                    snap = stub.FetchState(
                        cracker_pb2.FetchRequest(), timeout=4.0
                    )
                print(f"[WORKER {self.wid}] FetchState OK em {addr} — herdando "
                      f"estado: tasks={len(snap.tasks)}, "
                      f"completed={len(snap.completed_tasks)}, "
                      f"in_progress={len(snap.in_progress)}, "
                      f"len={snap.current_length}.")
                return snap
            except grpc.RpcError as e:
                print(f"[WORKER {self.wid}] FetchState falhou em {addr}: "
                      f"{e.code()}.")

        print(f"[WORKER {self.wid}] Nenhuma réplica respondeu — degradação "
              f"graciosa para estimativa via pending_tasks.")
        return None

    def _become_leader(self):
        """
        Passo 2 – proclama-se líder:
          a) Recupera o estado completo de uma réplica (FetchState); se não
             houver réplica acessível, estima via pending_tasks.
          b) Sobe o servidor Mestre com o estado herdado.
          c) Envia Coordinator() para todos os peers com ID menor.
        """
        print(f"\n[WORKER {self.wid}] ══ SOU O NOVO LÍDER ══════════════════")
        self.is_leader = True

        with self._lock:
            fallback_remaining = list(self.pending_tasks)
            target             = self.target_hash or ""

        new_master_bind = self.cfg.new_master_bind(self.wid)
        new_master_addr = self.cfg.new_master_addr(self.wid)

        # (a) Recupera estado da réplica, se possível.
        snapshot = self._fetch_state_from_replica()
        if snapshot is not None:
            target          = snapshot.target_hash or target
            inherited_tasks = None   # serve() usará o snapshot herdado
        else:
            inherited_tasks = fallback_remaining  # degradação graciosa

        # (b) Sobe o servidor Mestre em thread separada
        threading.Thread(
            target=self._run_master_server,
            args=(target, inherited_tasks, new_master_bind, snapshot),
            daemon=True,
        ).start()

        time.sleep(1)   # aguarda o servidor subir

        # (c) Anuncia para workers com ID menor
        lower_ids = [wid for wid in self.all_ids if wid < self.wid]
        for peer_id in lower_ids:
            try:
                stub = self._peer_stub(peer_id)
                stub.Coordinator(
                    cracker_pb2.LeaderInfo(
                        leader_id       = self.wid,
                        leader_addr     = new_master_addr,
                        remaining_tasks = fallback_remaining,
                        target_hash     = target,
                    ),
                    timeout=ELECTION_TIMEOUT,
                )
                print(f"[WORKER {self.wid}] Coordinator enviado → "
                      f"Worker {peer_id}")
            except grpc.RpcError:
                print(f"[WORKER {self.wid}] Worker {peer_id} indisponível.")

        # Atualiza o próprio nó
        self.set_master(self.wid, new_master_addr, fallback_remaining, target)
        print(f"[WORKER {self.wid}] Novo Mestre ativo em {new_master_addr}\n")

    def _run_master_server(self, target_hash: str, tasks: list | None,
                           bind: str, snapshot):
        """Sobe uma instância do servidor Mestre neste processo."""
        # Importação local para evitar dependência circular
        import master as master_module

        # Converte PendingTask proto → tuplas Python para o Mestre (fallback)
        task_tuples = [(t.prefix, t.target_length) for t in tasks] \
                      if tasks else None
        master_module.serve(
            target_hash=target_hash,
            bind=bind,
            tasks=task_tuples,
            role="master",
            replicas=self.cfg.replicas,
            replication_interval=self.cfg.replication_interval,
            snapshot=snapshot,
        )

    # ══════════════════════════════════════════════════════════════════════════
    #  HEARTBEAT
    # ══════════════════════════════════════════════════════════════════════════

    def _heartbeat_loop(self):
        """Pinga o Mestre periodicamente; inicia eleição se falhar."""
        failures = 0
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            if self.is_leader:
                failures = 0
                continue
            try:
                stub = self._master_stub()
                # Usamos GetTask como ping (não há custo real: retorna wait=True
                # se não houver prefixos, ou stop=True se a senha já foi achada)
                stub.GetTask(
                    cracker_pb2.WorkerInfo(worker_id=self.wid),
                    timeout=3.0,
                )
                failures = 0
            except grpc.RpcError:
                failures += 1
                print(f"[WORKER {self.wid}] Heartbeat falhou "
                      f"({failures}/{HEARTBEAT_FAILURES_MAX})")
                if failures >= HEARTBEAT_FAILURES_MAX and not self.in_election:
                    threading.Thread(
                        target=self.start_election, daemon=True
                    ).start()

    # ══════════════════════════════════════════════════════════════════════════
    #  FORÇA BRUTA
    # ══════════════════════════════════════════════════════════════════════════

    def force_brute(self, prefix: str, target_length: int,
                    target_hash: str) -> tuple[str | None, int]:
        """
        Testa todas as senhas de exatamente `target_length` caracteres
        que começam com `prefix`.

        Casos:
          • len(prefix) == target_length → testa apenas o próprio prefixo.
          • len(prefix) <  target_length → gera sufixos de tamanho
            (target_length - len(prefix)) e testa prefixo+sufixo.

        O comprimento alvo é sempre ditado pelo Mestre para eliminar
        bug de loop infinito
        """
        chars = string.ascii_lowercase
        target_hash = target_hash.strip().lower()
        counter = 0
        suffix_len = target_length - len(prefix)

        if suffix_len < 0:
            # prefixo maior que o alvo: tarefa inválida, ignora
            return None, 0

        if suffix_len == 0:
            # O prefixo já é a senha completa
            counter += 1
            if hashlib.md5(prefix.encode()).hexdigest() == target_hash:
                return prefix, counter
            return None, counter

        # Gera exatamente as combinações do sufixo
        for suffix in itertools.product(chars, repeat=suffix_len):
            attempt = prefix + "".join(suffix)
            counter += 1
            if hashlib.md5(attempt.encode()).hexdigest() == target_hash:
                return attempt, counter

        return None, counter

    # ══════════════════════════════════════════════════════════════════════════
    #  LOOP PRINCIPAL
    # ══════════════════════════════════════════════════════════════════════════

    def run(self):
        print(f"--- [WORKER {self.wid}] INICIADO | peers: {self.all_ids} "
              f"| mestre: {self.master_addr} ---")

        # Inicia heartbeat em background
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

        while True:
            if self.is_leader:
                # Nó virou líder; a força-bruta continua abaixo normalmente
                # (o novo Mestre distribui tarefas para os outros)
                print(f"[WORKER {self.wid}] Sou líder; aguardando workers "
                      f"reconectarem...")
                time.sleep(5)
                continue

            try:
                stub = self._master_stub()

                # Metadata informa nosso endereço de eleição ao Mestre
                metadata = [("worker-addr", self.election_addr(self.wid))]

                response = stub.GetTask(
                    cracker_pb2.WorkerInfo(worker_id=self.wid),
                    metadata=metadata,
                    timeout=10.0,
                )

                if response.stop:
                    print(f"[WORKER {self.wid}] Mestre sinalizou encerramento.")
                    break

                if response.wait:
                    print(f"[WORKER {self.wid}] Aguardando tarefas...")
                    time.sleep(5)
                    continue

                prefix        = response.prefix
                target_length = response.target_length
                target_hash   = response.target_hash

                with self._lock:
                    self.target_hash  = target_hash
                    # Guarda tarefa atual como pendente (caso haja eleição)
                    self.pending_tasks = [
                        cracker_pb2.PendingTask(
                            prefix=prefix,
                            target_length=target_length,
                        )
                    ]

                print(f"[WORKER {self.wid}] Atacando "
                      f"('{prefix}', len={target_length})...")
                t0 = time.time()
                result, total = self.force_brute(prefix, target_length,
                                                 target_hash)
                dt    = time.time() - t0
                speed = total / dt if dt > 0 else 0

                # Tarefa concluída — limpa pendente
                with self._lock:
                    self.pending_tasks = []

                if result:
                    print(f"\n[!!!] SUCESSO – Worker {self.wid}!")
                    print(f"      Senha: {result}")
                    print(f"      Tentativas: {total:,} | "
                          f"Velocidade: {speed:,.0f} H/s")
                    stub.SendResult(cracker_pb2.ResultData(
                        worker_id=self.wid,
                        password_found=result,
                    ))
                    break
                else:
                    print(f"[WORKER {self.wid}] ('{prefix}', len={target_length}) "
                          f"esgotado ({total:,} tentativas, {speed:,.0f} H/s)")

            except grpc.RpcError as e:
                print(f"[WORKER {self.wid}] Erro de conexão: {e.code()}")
                # Heartbeat detectará e iniciará eleição; aguardamos
                self._master_event.clear()
                print(f"[WORKER {self.wid}] Aguardando novo Mestre...")
                self._master_event.wait(timeout=30)
                if not self._master_event.is_set():
                    # Ninguém assumiu → inicia eleição diretamente
                    if not self.in_election:
                        threading.Thread(
                            target=self.start_election, daemon=True
                        ).start()


# ── Ponto de entrada ──────────────────────────────────────────────────────────

def _parse_cli():
    import argparse
    parser = argparse.ArgumentParser(
        description="Worker do sistema distribuído de quebra de senha."
    )
    parser.add_argument("worker_id", type=int, help="ID numérico deste worker.")
    parser.add_argument("all_ids", nargs="?", default=None,
                        help="IDs de todos os workers do cluster (ex.: 1,2,3).")
    parser.add_argument("--config", help="Caminho do arquivo JSON de configuração.")
    parser.add_argument("--master-addr", dest="master_addr",
                        help="Endereço do mestre (host:porta).")
    parser.add_argument("--replicas",
                        help="Endereços de réplica separados por vírgula (para FetchState).")
    parser.add_argument("--election-base-port", dest="election_base_port", type=int,
                        help="Porta base das eleições (peer wid escuta em base+wid).")
    parser.add_argument("--election-host", dest="election_host",
                        help="Host usado para resolver o endereço de eleição dos peers.")
    parser.add_argument("--peers",
                        help="Mapa explícito de eleição: 1=host:porta,2=host:porta.")
    parser.add_argument("--advertise-host", dest="advertise_host",
                        help="Host que este nó anuncia aos demais ao se eleger mestre.")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli()
    cli = {
        k: v for k, v in vars(args).items()
        if v is not None and k not in ("worker_id", "all_ids")
    }
    cfg = config_module.load_config(cli)
    all_ids = ([int(x) for x in args.all_ids.split(",")]
               if args.all_ids else [args.worker_id])
    WorkerNode(args.worker_id, all_ids, cfg).run()

"""
config.py  –  Configuração centralizada de rede do sistema distribuído.

Centraliza todos os endereços/portas antes codificados em `localhost`, permitindo
executar o sistema tanto em (i) localhost multiprocesso quanto em (ii) LAN real
com dois ou mais nós, sem editar o código-fonte.

Precedência de resolução (maior → menor):

    CLI  >  variável de ambiente  >  arquivo de configuração (JSON)  >  default

O arquivo de configuração é um JSON apontado por `--config <caminho>` (CLI) ou pela
variável de ambiente `CRACKER_CONFIG`. Qualquer chave ausente cai para o nível
seguinte; os defaults reproduzem exatamente o comportamento localhost da Entrega 1.

Parâmetros:

    master_bind           Endereço/porta de bind do servidor mestre (ex.: "[::]:50051").
    master_addr           Endereço do mestre visto pelos workers (ex.: "localhost:50051").
    replicas              Lista de endereços de réplica hot standby (ex.: ["localhost:50052"]).
    election_base_port    Porta base das eleições: peer wid escuta em base+wid.
    election_host         Host usado para resolver o endereço de eleição dos peers.
    peers                 Mapa explícito worker_id → "host:porta" de eleição (sobrepõe
                          election_host/base para cada worker; mecanismo recomendado em LAN).
    advertise_host        Host que ESTE nó anuncia aos demais ao se eleger mestre.
    replication_interval  Intervalo (s) do push periódico de estado às réplicas.
    new_master_offset     Deslocamento de porta do mestre que um worker eleito sobe
                          (porta = election_base_port + worker_id + offset).
    role                  Papel do processo mestre: "master" (ativo) ou "replica" (passivo).

Formatos aceitos:
    replicas : lista JSON  OU  string "a:1,b:2"
    peers    : objeto JSON {"1":"host:porta"}  OU  string "1=host:porta,2=host:porta"
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field


# ── Defaults (reproduzem o comportamento localhost da Entrega 1) ──────────────
DEFAULT_MASTER_BIND          = "[::]:50051"
DEFAULT_MASTER_ADDR          = "localhost:50051"
DEFAULT_ELECTION_BASE_PORT   = 50060
DEFAULT_ELECTION_HOST        = "localhost"
DEFAULT_ADVERTISE_HOST       = "localhost"
DEFAULT_REPLICATION_INTERVAL = 2.0
DEFAULT_NEW_MASTER_OFFSET    = 100
DEFAULT_ROLE                 = "master"


def _parse_replicas(value) -> list[str]:
    """Aceita lista JSON ou string separada por vírgulas."""
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if str(v).strip()]
    return [p.strip() for p in str(value).split(",") if p.strip()]


def _parse_peers(value) -> dict[int, str]:
    """Aceita objeto JSON {"1":"host:porta"} ou string "1=host:porta,2=host:porta"."""
    if value is None:
        return {}
    result: dict[int, str] = {}
    if isinstance(value, dict):
        for k, v in value.items():
            result[int(k)] = str(v).strip()
        return result
    for part in str(value).split(","):
        part = part.strip()
        if not part:
            continue
        wid, addr = part.split("=", 1)
        result[int(wid)] = addr.strip()
    return result


@dataclass
class ClusterConfig:
    master_bind:          str            = DEFAULT_MASTER_BIND
    master_addr:          str            = DEFAULT_MASTER_ADDR
    replicas:             list[str]      = field(default_factory=list)
    election_base_port:   int            = DEFAULT_ELECTION_BASE_PORT
    election_host:        str            = DEFAULT_ELECTION_HOST
    peers:                dict[int, str] = field(default_factory=dict)
    advertise_host:       str            = DEFAULT_ADVERTISE_HOST
    replication_interval: float          = DEFAULT_REPLICATION_INTERVAL
    new_master_offset:    int            = DEFAULT_NEW_MASTER_OFFSET
    role:                 str            = DEFAULT_ROLE

    # ── Resolução de endereços ────────────────────────────────────────────────
    def election_addr(self, wid: int) -> str:
        """Endereço gRPC de eleição do worker `wid` (onde conectar para contactá-lo)."""
        if wid in self.peers:
            return self.peers[wid]
        return f"{self.election_host}:{self.election_base_port + wid}"

    def election_bind(self, wid: int) -> str:
        """Endereço de bind do servidor de eleição deste worker.

        Em localhost usa o próprio host; em LAN deve aceitar conexões externas,
        então faz bind em todas as interfaces (`[::]`), mantendo a porta do peer.
        """
        addr = self.election_addr(wid)
        port = addr.rsplit(":", 1)[-1]
        if self.advertise_host in ("localhost", "127.0.0.1", "::1"):
            return addr
        return f"[::]:{port}"

    def new_master_port(self, wid: int) -> int:
        return self.election_base_port + wid + self.new_master_offset

    def new_master_bind(self, wid: int) -> str:
        """Bind do mestre que o worker `wid` sobe ao se eleger líder."""
        port = self.new_master_port(wid)
        if self.advertise_host in ("localhost", "127.0.0.1", "::1"):
            return f"localhost:{port}"
        return f"[::]:{port}"

    def new_master_addr(self, wid: int) -> str:
        """Endereço anunciado aos demais para o mestre que o worker `wid` sobe."""
        return f"{self.advertise_host}:{self.new_master_port(wid)}"


def load_config(cli: dict | None = None) -> ClusterConfig:
    """
    Monta a configuração resolvendo a precedência CLI > env > arquivo > default.

    `cli` é um dicionário de sobreposições vindas da linha de comando (valores
    `None` são ignorados). O caminho do arquivo pode vir de `cli["config"]` ou da
    env `CRACKER_CONFIG`.
    """
    cli = {k: v for k, v in (cli or {}).items() if v is not None}
    cfg = ClusterConfig()

    # Nível 3: arquivo de configuração
    path = cli.get("config") or os.environ.get("CRACKER_CONFIG")
    file_data: dict = {}
    if path:
        if not os.path.exists(path):
            raise FileNotFoundError(f"Arquivo de configuração não encontrado: {path}")
        with open(path, encoding="utf-8") as fh:
            file_data = json.load(fh)

    def pick(key: str, env: str | None, cast=lambda x: x):
        if key in cli:
            return cast(cli[key])
        if env and os.environ.get(env) is not None:
            return cast(os.environ[env])
        if key in file_data and file_data[key] is not None:
            return cast(file_data[key])
        return getattr(cfg, key)

    cfg.master_bind          = pick("master_bind", "MASTER_BIND")
    cfg.master_addr          = pick("master_addr", "MASTER_ADDR")
    cfg.replicas             = pick("replicas", "REPLICA_ADDRS", _parse_replicas)
    cfg.election_base_port   = pick("election_base_port", "ELECTION_BASE_PORT", int)
    cfg.election_host        = pick("election_host", "ELECTION_HOST")
    cfg.peers                = pick("peers", "PEERS", _parse_peers)
    cfg.advertise_host       = pick("advertise_host", "ADVERTISE_HOST")
    cfg.replication_interval = pick("replication_interval", "REPLICATION_INTERVAL", float)
    cfg.new_master_offset    = pick("new_master_offset", "NEW_MASTER_OFFSET", int)
    cfg.role                 = pick("role", "ROLE")
    return cfg

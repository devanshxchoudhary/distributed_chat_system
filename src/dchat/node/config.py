"""Read one node's TOML file (infrastructure, blueprint section 3).

Every address and port comes from this file, so the same code runs on one
laptop or on two. Wrong values stop the node at start-up with a clear message.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

_ID_PATTERN = r"^[A-Za-z0-9_.-]{1,40}$"


class ConfigError(ValueError):
    """The TOML file is missing a value or has a wrong one."""


def split_addr(addr: str) -> tuple[str, int]:
    """Split "host:port" into its two parts, or raise ConfigError."""
    host, sep, port = addr.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ConfigError(f"bad address {addr!r}, expected host:port")
    return host, int(port)


class Timeouts(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    connect_ms: int = Field(default=3000, ge=100)
    backoff_start_ms: int = Field(default=100, ge=10)
    backoff_max_ms: int = Field(default=2000, ge=10)
    discover_ms: int = Field(default=3000, ge=100)  # how long a new node waits for answers
    heartbeat_ms: int = Field(default=500, ge=50)  # leader sends HEARTBEAT this often
    delayed_ms: int = Field(default=1000, ge=50)  # silence after which a peer is "delayed"
    leader_timeout_ms: int = Field(default=2000, ge=100)  # ... and after which it is "suspected"
    election_answer_ms: int = Field(default=1000, ge=50)  # Bully: wait this long for an ANSWER
    coordinator_wait_ms: int = Field(default=3000, ge=50)  # ... then this long for COORDINATOR
    retransmit_ms: int = Field(default=1000, ge=50)  # phase 4: resend a message unacked this long

    @model_validator(mode="after")
    def _ordered(self) -> Timeouts:
        if not self.heartbeat_ms < self.delayed_ms < self.leader_timeout_ms:
            raise ValueError("need heartbeat_ms < delayed_ms < leader_timeout_ms")
        return self


class NodeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    cluster: str = Field(default="distributed-chat", min_length=1, max_length=64)
    node_id: str = Field(pattern=_ID_PATTERN)
    rank: int = Field(ge=1)
    bind_host: str = "0.0.0.0"
    advertise_host: str
    tcp_port: int = Field(ge=0, le=65535)  # 0 = any free port (tests only)
    udp_port: int = Field(default=9100, ge=1, le=65535)  # the same on every node
    udp_discovery: bool = True  # false = never broadcast; find the cluster through seeds only
    broadcast_addr: str = "255.255.255.255"
    api_port: int = Field(default=0, ge=0, le=65535)  # HTTP API of this node; 0 = off
    db_path: str
    log_dir: str = "data/logs"
    seeds: tuple[str, ...] = ()
    timeouts: Timeouts = Timeouts()

    @field_validator("advertise_host")
    @classmethod
    def _real_address(cls, value: str) -> str:
        if value in ("", "0.0.0.0"):
            raise ValueError("advertise_host must be an address other nodes can reach")
        return value

    @field_validator("seeds")
    @classmethod
    def _seed_format(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for seed in value:
            split_addr(seed)
        return value

    @property
    def tcp_addr(self) -> str:
        """The "host:port" other nodes dial to reach us."""
        return f"{self.advertise_host}:{self.tcp_port}"


def parse_config(raw: dict[str, Any]) -> NodeConfig:
    try:
        return NodeConfig.model_validate(raw)
    except (ValidationError, ConfigError) as exc:
        raise ConfigError(f"invalid node config: {exc}") from exc


def load_config(path: str | Path) -> NodeConfig:
    with open(path, "rb") as fh:
        return parse_config(tomllib.load(fh))


def is_valid_node_id(node_id: str) -> bool:
    return re.match(_ID_PATTERN, node_id) is not None

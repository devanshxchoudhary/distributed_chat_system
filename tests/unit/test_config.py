"""The shipped TOML files load, and wrong values stop the node with a clear error."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from dchat.node.config import ConfigError, load_config, parse_config, split_addr

CONFIG_DIR = Path(__file__).resolve().parents[2] / "config"


def base(**changes: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "node_id": "node-a",
        "rank": 1,
        "advertise_host": "127.0.0.1",
        "tcp_port": 9001,
        "db_path": "data/node-a.db",
    }
    raw.update(changes)
    return raw


def test_all_shipped_configs_load_with_unique_ranks_and_ports() -> None:
    configs = [load_config(p) for p in sorted(CONFIG_DIR.glob("node-*.toml"))]
    assert [c.node_id for c in configs] == ["node-a", "node-b", "node-c", "node-d"]
    assert [c.rank for c in configs] == [1, 2, 3, 4]
    assert len({c.tcp_port for c in configs}) == 4
    assert len({c.api_port for c in configs}) == 4
    for c in configs:
        assert c.tcp_addr not in c.seeds, f"{c.node_id} lists itself as a seed"


def test_defaults_are_filled_in() -> None:
    cfg = parse_config(base())
    assert cfg.cluster == "distributed-chat"
    assert cfg.timeouts.heartbeat_ms == 500
    assert cfg.tcp_addr == "127.0.0.1:9001"


@pytest.mark.parametrize(
    "changes",
    [
        {"advertise_host": "0.0.0.0"},
        {"rank": 0},
        {"node_id": "bad id!"},
        {"seeds": ["no-port"]},
        {"tcp_port": 70000},
        {"unknown_key": 1},
    ],
)
def test_bad_values_are_refused(changes: dict[str, Any]) -> None:
    with pytest.raises(ConfigError):
        parse_config(base(**changes))


def test_missing_required_key() -> None:
    raw = base()
    del raw["rank"]
    with pytest.raises(ConfigError, match="rank"):
        parse_config(raw)


def test_split_addr() -> None:
    assert split_addr("10.0.0.5:9001") == ("10.0.0.5", 9001)
    for bad in ("10.0.0.5", ":9001", "host:0", "host:abc"):
        with pytest.raises(ConfigError):
            split_addr(bad)

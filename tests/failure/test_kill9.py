"""R18 and total order with real processes: ``kill -9`` a backup in the middle of the traffic.

Runs ``scripts/order_check.py`` (three node processes, real TCP, real SQLite
files) with 30 messages per sender. The killed node's database must open,
agree with the others, and after a restart catch up to the same 90 messages.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_three_real_nodes_agree_after_a_backup_is_killed() -> None:
    result = subprocess.run(
        [sys.executable, "scripts/order_check.py", "--messages", "30", "--kill", "node-a"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "killed node-a with SIGKILL" in result.stdout
    assert "ok: all three nodes stored and delivered the same 90 messages" in result.stdout

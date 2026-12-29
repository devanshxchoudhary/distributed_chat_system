"""R23 and the phase 5 acceptance with real processes: every failure scenario once.

Runs ``scripts/simulate_failure.py``: three node processes, real TCP, real
time-outs, kill -9. ``leader-crash`` is "kill -9 the leader mid-burst: no committed
message lost"; ``partition`` is "the single node delivers nothing".
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("scenario", ["leader-crash", "backup-crash", "partition", "all-crash"])
def test_scenario(scenario: str) -> None:
    result = subprocess.run(
        [sys.executable, "scripts/simulate_failure.py", scenario],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"ok: {scenario}" in result.stdout

"""R7 acceptance with real processes: kill the leader, a new Bully leader within 5 s.

This runs the same code as ``scripts/failover_trial.py`` (which does 20 runs and
prints a table). Here it runs once by default, so CI stays fast; set
DCHAT_FAILOVER_RUNS=20 to repeat it 20 times under pytest.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

from scripts.failover_trial import LIMIT_S, run_trial

RUNS = int(os.environ.get("DCHAT_FAILOVER_RUNS", "1"))


@pytest.mark.parametrize("run", range(1, RUNS + 1))
def test_killing_the_leader_gives_a_new_leader_within_5_s(tmp_path: Path, run: int) -> None:
    trial = run_trial(tmp_path, f"takeover-{uuid.uuid4().hex[:8]}")
    assert trial.new_leader == "node-b"  # the highest rank still alive
    assert trial.new_epoch > trial.old_epoch
    assert trial.seconds <= LIMIT_S, f"failover took {trial.seconds:.2f} s"

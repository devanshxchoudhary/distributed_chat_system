"""Fixtures shared by the tests that start in-process nodes."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from dchat.node.node_manager import NodeManager
from tests.support.cluster import new_cluster_name


@pytest.fixture
async def nodes() -> AsyncIterator[dict[str, NodeManager]]:
    """The nodes a test started; all of them are stopped when the test ends."""
    started: dict[str, NodeManager] = {}
    yield started
    for node in started.values():
        await node.stop()


@pytest.fixture
def cluster() -> str:
    """A fresh cluster name, so tests running together never hear each other."""
    return new_cluster_name()

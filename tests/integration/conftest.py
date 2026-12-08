"""The marker of the integration tests that need a service container of their CI job."""

from __future__ import annotations

import pytest


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "mysql_service: needs the MySQL service container of the relational integration job",
    )

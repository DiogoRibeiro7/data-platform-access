"""Markers of the integration tests, one per CI service job."""

from __future__ import annotations

import pytest


def pytest_configure(config: pytest.Config) -> None:
    # A8 relational reads: CI's relational integration job runs these against a mysql:8.4
    # service container.
    config.addinivalue_line(
        "markers",
        "mysql_service: needs the MySQL service container of the relational integration job "
        "(skipped without DATA_PLATFORM_ACCESS_MYSQL_SERVICE=1)",
    )
    # A9 document reads: CI's mongodb job runs these against a mongo:7 service container.
    config.addinivalue_line(
        "markers",
        "mongodb_service: needs the local MongoDB service of CI's mongodb job (skipped without "
        "DATA_PLATFORM_ACCESS_MONGODB_SERVICE=1 and MONGODB_URI)",
    )

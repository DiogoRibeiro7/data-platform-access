"""Markers of the integration tests, one per CI service job."""

from __future__ import annotations

import pytest


def pytest_configure(config: pytest.Config) -> None:
    # A9 document reads: CI's mongodb job runs these against a mongo:7 service container.
    config.addinivalue_line(
        "markers",
        "mongodb_service: needs the local MongoDB service of CI's mongodb job (skipped without "
        "DATA_PLATFORM_ACCESS_MONGODB_SERVICE=1 and MONGODB_URI)",
    )

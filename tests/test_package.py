"""Package surface: every module imports, the pins and extras are the planned ones."""

from __future__ import annotations

import importlib
import importlib.metadata
import json
import pkgutil
import subprocess
import sys
import textwrap
import tomllib
from pathlib import Path

import pytest

import data_platform_access

DISTRIBUTION = "data-platform-access"
REPOSITORY = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = Path(data_platform_access.__file__ or "").parent
MODULES = sorted(
    info.name
    for info in pkgutil.walk_packages(
        data_platform_access.__path__, f"{data_platform_access.__name__}."
    )
)
SUBPACKAGES = ("contracts", "transports")
CORE_PIN = "data-platform-core.git@v0.2.1"
CONNECTORS_PIN = "data-platform-connectors.git@v0.2.1"
DRIVERS = (
    "pandas",
    "polars",
    "boto3",
    "botocore",
    "s3transfer",
    "requests",
    "httpx",
    "urllib3",
    "aiohttp",
    "duckdb",
    "pyiceberg",
)
"""Output libraries (optional extras), the S3 SDK (reached through connectors only), network
clients and the lakehouse's drivers: no module loads any of them at import time."""
LOCKED = {"pyarrow": "26.0.1"}
"""The version in the lab's lock."""


def _requirements(distribution: str = DISTRIBUTION) -> list[str]:
    return importlib.metadata.requires(distribution) or []


def _requirement(name: str, distribution: str = DISTRIBUTION) -> str:
    found = [
        item
        for item in _requirements(distribution)
        if item.lower().replace("_", "-").startswith((f"{name} ", f"{name}[", f"{name}("))
    ]
    assert len(found) == 1, (name, found)
    return found[0]


def _run(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *MODULES],
        capture_output=True,
        text=True,
        check=False,
    )


def test_version_matches_the_distribution() -> None:
    assert data_platform_access.__version__ == importlib.metadata.version(DISTRIBUTION)


def test_the_distribution_requires_core_connectors_with_s3_dataexcept_and_pyarrow() -> None:
    assert CORE_PIN in _requirement("data-platform-core")
    connectors = _requirement("data-platform-connectors")
    assert connectors.startswith("data-platform-connectors[s3] @ "), connectors
    assert CONNECTORS_PIN in connectors and "extra ==" not in connectors
    assert _requirement("dataexcept") == "DataExcept (==1.2.0)"
    assert _requirement("pyarrow") == "pyarrow (>=17.0.0)"


def test_the_core_pin_agrees_with_connectors() -> None:
    """Two tags of one package cannot be installed together, so both name the same core tag."""
    ours = _requirement("data-platform-core")
    theirs = _requirement("data-platform-core", "data-platform-connectors")
    assert ours.split(" @ ", 1)[1] == theirs.split(" @ ", 1)[1]


LAKEHOUSE = "data-platform-lakehouse"
LAKEHOUSE_TAG = "v0.5.0"
"""The lakehouse's release tag (A3 pinned commit b2eb75a and A4 commit 73645f4 of its main
branch, before it was tagged; A6 moved the pin to the tag v0.1.0, which adds the partitioned
archive; the move to connectors v0.2.0 brought tag v0.2.0, v0.3.0 adds XLSX curation, v0.3.1
is that code under the PolyForm Noncommercial License, v0.4.0 adds the Oil Bulletin and AMECO
adapters, and v0.5.0 adds the recipe's omit_rows_without, with no reader change)."""
LAKEHOUSE_COMMIT = "cb2440187e3562dea4f16d768259884d35e8377c"
"""The commit the tag names, which the lock and the environment record."""


def test_the_distribution_requires_the_lakehouse_at_its_tag_without_extras() -> None:
    assert _requirement(LAKEHOUSE) == (
        f"{LAKEHOUSE} @ git+https://github.com/DiogoRibeiro7/{LAKEHOUSE}.git@{LAKEHOUSE_TAG}"
    )


def test_the_lock_and_the_environment_hold_the_tagged_lakehouse_commit() -> None:
    lock = tomllib.loads((REPOSITORY / "poetry.lock").read_text(encoding="utf-8"))
    (package,) = [package for package in lock["package"] if package["name"] == LAKEHOUSE]
    assert package["source"]["reference"] == LAKEHOUSE_TAG
    assert package["source"]["resolved_reference"] == LAKEHOUSE_COMMIT
    installed = importlib.metadata.distribution(LAKEHOUSE).read_text("direct_url.json")
    assert installed is not None
    vcs = json.loads(installed)["vcs_info"]
    assert (vcs["requested_revision"], vcs["commit_id"]) == (LAKEHOUSE_TAG, LAKEHOUSE_COMMIT)


@pytest.mark.parametrize("name", ["data-platform-core", "data-platform-connectors"])
def test_the_core_and_connectors_pins_agree_with_the_lakehouse(name: str) -> None:
    """The lakehouse requires the same core and connectors tags (and extras) as access."""
    assert _requirement(name) == _requirement(name, LAKEHOUSE)


def test_the_distribution_offers_the_pandas_and_polars_extras() -> None:
    assert _requirement("pandas") == 'pandas (>=2.2,<4.0) ; extra == "pandas"'
    assert _requirement("polars") == 'polars (>=1.0,<3.0) ; extra == "polars"'
    extras = importlib.metadata.metadata(DISTRIBUTION).get_all("Provides-Extra")
    # duckdb: A10a (tests/test_analytical.py); mongodb: A9 (tests/test_documents.py); mysql: A8
    # (tests/test_relational.py).
    assert extras == ["duckdb", "mongodb", "mysql", "pandas", "polars"]
    # A9 document reads: the mongodb extra (PyMongo, with connectors' own constraint).
    assert _requirement("pymongo") == 'pymongo (>=4.10,<5.0) ; extra == "mongodb"'
    # A8 relational reads: the mysql extra (PyMySQL, with connectors' own constraint).
    assert _requirement("pymysql") == 'pymysql (>=1.1,<2.0) ; extra == "mysql"'


def test_the_lock_keeps_the_lab_s_pyarrow() -> None:
    lock = tomllib.loads((REPOSITORY / "poetry.lock").read_text(encoding="utf-8"))
    versions = {package["name"]: package["version"] for package in lock["package"]}
    assert {name: versions.get(name) for name in LOCKED} == LOCKED


def test_the_scaffold_ships_every_subpackage_and_the_typing_marker() -> None:
    assert {f"{data_platform_access.__name__}.{name}" for name in SUBPACKAGES} <= set(MODULES)
    assert (PACKAGE_ROOT / "py.typed").is_file()


@pytest.mark.parametrize("name", MODULES)
def test_every_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_importing_every_module_loads_no_driver_or_network_client() -> None:
    """Optional libraries are imported on first use, never at module import."""
    result = _run(
        f"""
        import importlib, sys
        for name in sys.argv[1:]:
            importlib.import_module(name)
        loaded = {{name.split(".")[0] for name in sys.modules}}
        assert not loaded & set({DRIVERS!r}), sorted(loaded)
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_any_optional_library() -> None:
    """With no extra installed at all, every module still imports."""
    result = _run(
        f"""
        import importlib, sys
        for driver in {DRIVERS!r}:
            sys.modules[driver] = None  # as if no extra were installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        """
    )
    assert result.returncode == 0, result.stderr

"""Access imports the standard library, core, connectors, the lakehouse, DataExcept and pyarrow.

Every module under ``src/data_platform_access`` is parsed, not imported, so an import inside a
function, under ``TYPE_CHECKING``, behind ``try`` or through ``importlib`` is checked as well.
Each output library (pandas, polars) is allowed only in the modules of its optional extra, and
every other third-party package is refused, as is any package added later without changing this
test. Network clients, from the standard library or not, are allowed only in ``transports``:
access reads pinned, verified locations and never acquires data from a provider, so provider
fetchers and upstream clients have no place here. The lab, the pipelines package, the public
registry's own code and the private deployment repository are refused, and so are relative
imports. Package ``__init__`` modules import nothing.

The maps below have one section per planned pull request, so that parallel pull requests each
edit their own lines only.
"""

from __future__ import annotations

import ast
import sys
import tomllib
from pathlib import Path

import pytest

PACKAGE = "data_platform_access"
REPOSITORY = Path(__file__).resolve().parents[1]
SOURCE_ROOT = REPOSITORY / "src" / PACKAGE
SKELETON = (PACKAGE, f"{PACKAGE}.contracts", f"{PACKAGE}.transports")
"""The packages of the scaffold; each pull request's own tests name the modules it adds."""
ALLOWED = frozenset(
    {
        PACKAGE,
        "data_platform_core",
        "data_platform_connectors",
        # Below access in the import direction. A dependency since A3 (contracts), pinned by
        # its tag since A6 (v0.2.0 since the move to connectors v0.2.0).
        "data_platform_lakehouse",
        "dataexcept",
        "pyarrow",
    }
)
"""Top-level packages every module may import, besides the standard library."""
OPTIONAL_IMPORTS: dict[str, frozenset[str]] = {
    # Keyed by module, not by driver as in data-platform-connectors, so that each planned pull
    # request adds its modules in its own section and none edits another's line.
    #
    # A1 cache, policy, result and errors: no extra.
    #
    # A2 registry transport: no extra.
    #
    # A3 contracts: no extra.
    #
    # A4 client: the conversions of Arrow results to the optional output libraries, each
    # imported by ``outputs`` (``import_module`` with a constant name) only for its own output.
    # ``client`` needs no extra.
    f"{PACKAGE}.outputs": frozenset({"pandas", "polars"}),
    #
    # A5 raw facade: no extra. ``raw`` reaches the network only through
    # ``transports.registry`` and the lakehouse's raw mirror (boto3 through connectors).
    #
    # A6 partitions: no extra. ``Tables`` is in ``client``, and reads through the lakehouse's
    # ``archive.partitioned``, which needs no driver.
    #
    # A7 placements, targets and router: no extra. ``targets`` reaches object storage only
    # through connectors (``resolve_object_store`` and its stores; boto3 through connectors),
    # and ``router`` reads connectors' provider registry and core's threshold policy.
    #
    # A7b content and serving: no extra. ``content`` reads Parquet with pyarrow and connectors'
    # ``read_parquet_rows`` and hashes with core; ``serving`` reaches no service itself (a row
    # reader is given to it), and registers no reader.
    #
    # A8 relational reads: no import of its own. ``relational`` reaches TiDB and MySQL only
    # through connectors (``resolve_tidb``, ``pymysql_connector``, ``MySQLClient``,
    # ``MySQLVerifier``); connectors' ``pymysql_connector`` imports PyMySQL, access's and
    # connectors' ``mysql`` extra, when a reader first connects. ``relational`` only asks
    # whether it is installed (``importlib.util.find_spec``), so that its error names the extra.
    #
    # A10a analytical: no import of its own. ``analytical`` reaches DuckDB (the ``duckdb``
    # extra) and MotherDuck only through connectors' ``analytical.engine``, which imports DuckDB
    # when a session opens; it checks that DuckDB is installed with ``importlib.util.find_spec``,
    # which imports nothing.
    #
    # A9 documents: no import of the mongodb extra. ``documents`` reaches PyMongo only through
    # connectors' ``MongoDocumentStore`` (which imports it on first use) and checks that it is
    # installed with ``importlib.util.find_spec``, which imports nothing.
    #
    # A10b federated queries: ``analytics`` imports DuckDB (``import_module`` with a constant
    # name) only when a query runs, through the ``duckdb`` extra; connectors'
    # ``analytical.engine`` imports it lazily as well.
    f"{PACKAGE}.analytics": frozenset({"duckdb"}),
}
"""Third-party top-level packages each named module may import, as an optional extra."""
EXTRAS = {"pandas": "pandas", "polars": "polars", "duckdb": "duckdb"}
"""The extra in ``pyproject.toml`` that installs each output library or driver (it has its
name)."""
TRANSPORTS = f"{PACKAGE}.transports"
NETWORK_CLIENTS = ("urllib.request", "http.client", "requests", "httpx", "urllib3", "aiohttp")
"""Modules that open network connections: allowed only in ``transports``, and the third-party
ones only once a pull request declares them as dependencies."""
INIT_IMPORTS: frozenset[tuple[str, str]] = frozenset(
    (
        # (package, module) pairs: the ``__init__`` of the package may import the module, named
        # as the scan records it (``x`` for ``from x import y``).
        #
        # A4 client: no re-export. ``DataClient`` is imported from ``data_platform_access.client``;
        # the package root stays empty, so importing it loads neither pyarrow nor the lakehouse.
        # The specification's ``from data_platform_access import DataClient`` would add the pair
        # ("data_platform_access", "data_platform_access.client") here.
    )
)
"""What a package ``__init__`` may import; every other one imports nothing."""
REFUSED = (
    "data_platform_lab",
    "data_platform_pipelines",
    "data_platform",
    "data_registry",
)
"""Packages that must never be imported: the lab, pipelines (which acquire data from providers),
the public registry's code and the private deployment repository."""


def _module_name(path: Path) -> str:
    parts = path.relative_to(SOURCE_ROOT.parent).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _imported_names(tree: ast.AST) -> list[tuple[int, str]]:
    """Return ``(line, module name)`` for every import, including dynamic and relative ones.

    ``from x import y`` is recorded as ``x`` and as ``x.y``, so that ``from urllib import
    request`` is seen as ``urllib.request``.
    """
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend((node.lineno, alias.name) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                found.append((node.lineno, "." * node.level + (node.module or "")))
            elif node.module is not None:
                found.append((node.lineno, node.module))
                found.extend((node.lineno, f"{node.module}.{alias.name}") for alias in node.names)
        elif isinstance(node, ast.Call) and node.args:
            function = node.func
            name = (
                function.attr
                if isinstance(function, ast.Attribute)
                else function.id
                if isinstance(function, ast.Name)
                else None
            )
            target = node.args[0]
            if name in {"import_module", "__import__"}:
                if isinstance(target, ast.Constant) and isinstance(target.value, str):
                    found.append((node.lineno, target.value))
                else:
                    found.append((node.lineno, "<dynamic import>"))
    return found


def _is_network_client(name: str) -> bool:
    return any(name == client or name.startswith(f"{client}.") for client in NETWORK_CLIENTS)


def _in_transports(module: str) -> bool:
    return module == TRANSPORTS or module.startswith(f"{TRANSPORTS}.")


def violations(source: str, module: str) -> list[str]:
    """Describe every import in ``source`` (the text of ``module``) that access may not make."""
    problems: list[str] = []
    for line, name in _imported_names(ast.parse(source)):
        if name.startswith("."):
            problems.append(f"{module}:{line} uses a relative import ({name})")
            continue
        if _is_network_client(name) and not _in_transports(module):
            problems.append(f"{module}:{line} imports the network client {name}")
            continue
        top = name.split(".", 1)[0]
        if top in ALLOWED or top in sys.stdlib_module_names:
            continue
        if top in OPTIONAL_IMPORTS.get(module, frozenset()):
            continue
        problems.append(f"{module}:{line} imports {name}")
    return problems


def init_violations(source: str, package: str) -> list[str]:
    """Describe what a package ``__init__`` holds beyond its docstring and permitted imports."""
    tree = ast.parse(source)
    allowed = {name for owner, name in INIT_IMPORTS if owner == package}
    problems = [
        f"{package}:{line} imports {name}"
        for line, name in _imported_names(tree)
        if name not in allowed
    ]
    if not ast.get_docstring(tree):
        problems.append(f"{package} has no docstring")
    if package != PACKAGE and not allowed and len(tree.body) != 1:
        problems.append(f"{package} holds more than its docstring")
    return problems


def _sources() -> list[Path]:
    return sorted(SOURCE_ROOT.rglob("*.py"))


def test_the_scan_sees_the_whole_package() -> None:
    modules = {_module_name(path) for path in _sources()}
    assert set(SKELETON) <= modules


@pytest.mark.parametrize("path", _sources(), ids=_module_name)
def test_module_imports_only_what_its_layer_allows(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    assert violations(source, _module_name(path)) == []


@pytest.mark.parametrize(
    "path", sorted(SOURCE_ROOT.rglob("__init__.py")), ids=lambda path: _module_name(path)
)
def test_package_init_modules_import_nothing(path: Path) -> None:
    assert init_violations(path.read_text(encoding="utf-8"), _module_name(path)) == []


@pytest.mark.parametrize("package", REFUSED)
def test_the_check_refuses_the_lab_pipelines_and_the_registry_code(package: str) -> None:
    for source in (
        f"import {package}\n",
        f"from {package}.config import settings\n",
        f"import importlib\nimportlib.import_module('{package}.storage')\n",
    ):
        assert violations(source, f"{PACKAGE}.client")
        assert violations(source, f"{TRANSPORTS}.registry")


@pytest.mark.parametrize(
    ("source", "module"),
    [
        ("import requests\n", f"{PACKAGE}.client"),
        ("import httpx\n", f"{PACKAGE}.cache"),
        ("from urllib.request import urlopen\n", f"{PACKAGE}.client"),
        ("from urllib import request\n", f"{PACKAGE}.contracts.raw"),
        ("import http.client\n", f"{PACKAGE}.cache"),
        ("from http import client\n", f"{PACKAGE}.router"),
        ("import importlib\nimportlib.import_module('urllib.request')\n", PACKAGE),
        ("def f():\n    import urllib3\n", f"{PACKAGE}.placements"),
        ("import aiohttp\n", f"{PACKAGE}.contracts"),
        # In transports a third-party client still needs a declared dependency.
        ("import requests\n", f"{TRANSPORTS}.registry"),
        ("import httpx\n", TRANSPORTS),
    ],
)
def test_the_check_refuses_network_clients_outside_transports(source: str, module: str) -> None:
    assert violations(source, module)


@pytest.mark.parametrize(
    ("source", "module"),
    [
        ("import pandas\n", f"{PACKAGE}.client"),
        ("import polars\n", f"{PACKAGE}.cache"),
        ("def f():\n    import pandas\n", f"{TRANSPORTS}.registry"),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import polars\n", PACKAGE),
        ("import boto3\n", f"{PACKAGE}.client"),
        ("from botocore.config import Config\n", f"{PACKAGE}.client"),
        ("import duckdb\n", f"{PACKAGE}.client"),
        ("import pyiceberg\n", f"{PACKAGE}.outputs"),
        ("import pymongo\n", f"{PACKAGE}.router"),
        ("__import__(name)\n", PACKAGE),
        ("from . import policy\n", PACKAGE),
        ("from .registry import RegistryTransport\n", f"{TRANSPORTS}.http"),
    ],
)
def test_the_check_refuses_drivers_outside_their_extra_and_relative_imports(
    source: str, module: str
) -> None:
    assert violations(source, module)


def test_the_check_allows_the_standard_library_and_the_layers_below() -> None:
    source = (
        "from __future__ import annotations\n"
        "import hashlib, json, os.path, tempfile\n"
        "from urllib.parse import quote\n"
        "from collections.abc import Mapping\n"
        "import pyarrow\n"
        "import pyarrow.compute as pc\n"
        "from data_platform_core.tables import canonical_sha256\n"
        "from data_platform_connectors.object_storage.roles import StorageRole\n"
        "from data_platform_lakehouse.archive.catalogue import DataCatalog\n"
        "from data_platform_access.policy import Policy\n"
        "from dataexcept import StorageError\n"
    )
    assert violations(source, f"{PACKAGE}.client") == []


def test_the_check_allows_network_clients_of_the_standard_library_in_transports() -> None:
    source = (
        "from urllib.error import HTTPError, URLError\n"
        "from urllib.request import HTTPRedirectHandler, Request, build_opener\n"
        "from urllib import request\n"
        "import http.client\n"
    )
    assert violations(source, f"{TRANSPORTS}.registry") == []


@pytest.mark.parametrize(
    ("module", "library"),
    sorted((module, name) for module, names in OPTIONAL_IMPORTS.items() for name in names),
)
def test_the_check_allows_each_output_library_in_its_own_module(module: str, library: str) -> None:
    source = (
        "from importlib import import_module\n"
        f"library = import_module({library!r})\n"
        f"from {library} import anything\n"
        "import pyarrow\n"
    )
    assert violations(source, module) == []


def test_every_output_library_is_installed_by_an_optional_extra() -> None:
    project = tomllib.loads((REPOSITORY / "pyproject.toml").read_text(encoding="utf-8"))
    poetry = project["tool"]["poetry"]
    libraries = set().union(*OPTIONAL_IMPORTS.values())
    assert libraries <= set(EXTRAS), sorted(libraries - set(EXTRAS))
    for library in libraries:
        assert poetry["dependencies"][library]["optional"] is True, library
        assert library in poetry["extras"][EXTRAS[library]], library


@pytest.mark.parametrize(
    ("source", "package"),
    [
        ("import pyarrow\n", f"{PACKAGE}.contracts"),
        ('"""Docs."""\nfrom data_platform_access.client import DataClient\n', PACKAGE),
        ('"""Docs."""\ndef f():\n    from urllib import request\n', TRANSPORTS),
        ('"""Docs."""\nVALUE = 1\n', f"{PACKAGE}.contracts"),
        ("VALUE = 1\n", TRANSPORTS),
    ],
)
def test_the_init_check_refuses_imports_and_code(source: str, package: str) -> None:
    assert init_violations(source, package)

"""Federated queries: one SELECT over pinned datasets, in a locked-down local DuckDB (ADR 0007).

Phase 1 of ADR 0007. :meth:`Analytics.query` (``client.analytics.query``) names each dataset it
reads by an alias, and runs one ``SELECT`` over them in a fresh in-memory DuckDB connection:

1. **Arguments.** Every alias is an identifier (:data:`ALIAS`), every dataset a
   :class:`DatasetRef` and the limits a :class:`QueryLimits`. The policy is the call's, or the
   client's; ``hybrid`` (several named locations in one query, phase 2) is
   :class:`~data_platform_access.errors.PolicyNotSupported`, never replaced by another policy.
2. **The connection** is a fresh in-memory DuckDB database, opened locked down: external
   access, extension auto-install and auto-load, community and unsigned extensions, persistent
   secrets and Python replacement scans are off, memory, threads and temporary disk come from
   the limits (no temporary directory at all unless ``max_temp_bytes`` allows one: then a
   private one, removed afterwards), and then the configuration is locked. The settings are
   read back before anything else happens; a connection that is not locked down is refused.
3. **The statement** is checked by DuckDB's own parser before any dataset is read: exactly one
   statement of type ``SELECT`` (a ``WITH`` is one), through data-platform-connectors'
   ``AnalyticalEngine.statement_types``. Its parse tree (DuckDB's ``json_serialize_sql``) must
   then hold only ``SELECT`` query nodes (no data-modifying or ``COPY`` statement in a CTE),
   read only its datasets and its own CTEs (unqualified; a CTE may not take the name of a
   relation of DuckDB's catalogue), call no table function but :data:`TABLE_FUNCTIONS`, and
   call none of :data:`REFUSED_FUNCTIONS`. ``SHOW``, ``DESCRIBE`` and ``SUMMARIZE`` are refused.
4. **The inputs' limits** are checked from the pins before any table is fetched: each table's
   catalogue entry (``TableEntry.rows`` and ``size_bytes``), read verified as ``load`` reads it,
   against ``max_input_rows`` and ``max_input_bytes``, together.
5. **The datasets** are read through the client, each with :meth:`~data_platform_access.client.
   DataClient.load` under the query's policy: verified, from the cache or the location the
   policy allows, as Arrow. A dataset named by several aliases (the same dataset, version and
   provider) is read once. The materialised tables are checked against the same input limits
   (their rows, and their Arrow bytes).
6. **Registration.** Each table is registered under its alias (DuckDB's ``register``, never
   interpolated into SQL), and read back by its quoted name.
7. **Execution**, with a wall-time limit (a timer interrupts the connection), fetching at most
   ``max_result_rows + 1`` rows: more is refused, never truncated.
8. The connection is closed, and its temporary directory removed, whatever happened.

Exceeding a limit, or a statement that is refused, raises :class:`~data_platform_access.errors.
QueryRefused`, which names the limit or the rule, never the SQL text, a file path or a value; an
error DuckDB raises is named by its category and class only. Errors of the reads are the
client's own (:class:`~data_platform_access.errors.NotInCache`, ``VerificationFailed``...).

The lock-down is the boundary: with external access disabled DuckDB refuses every file, URL,
extension and database before reading it, whether or not the statement check saw it coming. The
statement check makes the refusal early and explicit, and keeps a query to its own datasets.
"""

from __future__ import annotations

import json
import math
import re
import shutil
import tempfile
import threading
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from importlib import import_module
from typing import TYPE_CHECKING, Any

import pyarrow as pa
from data_platform_connectors.analytical.engine import AnalyticalEngine, AnalyticalError, quote
from data_platform_connectors.analytical.engine import Policy as EnginePolicy
from data_platform_connectors.analytical.engine import sanitise as engine_error
from dataexcept import DependencyError

from data_platform_access import outputs
from data_platform_access.client import DataClient, _check_provider, _dataset, _version
from data_platform_access.errors import PolicyNotSupported, QueryRefused
from data_platform_access.policy import Policy, parse_policy
from data_platform_access.result import RetrievalMetadata, Retrieved

if TYPE_CHECKING:
    from data_platform_lakehouse.archive.catalogue import TableEntry

ALIAS = re.compile(r"[a-z_][a-z0-9_]{0,62}")
"""What a dataset's alias in a query is: a lowercase SQL identifier of at most 63 characters."""
EXTRA = "duckdb"
"""The extra that installs DuckDB."""
LOCKED_DOWN: Mapping[str, bool] = {
    "enable_external_access": False,
    "autoinstall_known_extensions": False,
    "autoload_known_extensions": False,
    "allow_community_extensions": False,
    "allow_unsigned_extensions": False,
    "allow_persistent_secrets": False,
    "python_enable_replacements": False,
}
"""The DuckDB settings every query connection is opened with, before anything is registered.
The limits' settings (``memory_limit``, ``threads``, ``max_temp_directory_size``,
``temp_directory``) come from :class:`QueryLimits`; then ``lock_configuration`` is set."""
QUERY_NODES = frozenset({"SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE", "CTE_NODE"})
"""The query nodes a statement may hold: a ``SELECT`` with CTEs, set operations and recursion."""
TABLE_FUNCTIONS = frozenset({"range", "generate_series", "unnest", "json_each", "json_tree"})
"""The only table functions a query may call: they generate or unnest values, and read nothing."""
REFUSED_FUNCTIONS: Mapping[str, str] = {
    "current_setting": "reads DuckDB's settings, which hold local paths",
    "getenv": "reads the process environment",
}
"""Scalar functions a query may not call, with the reason."""

_TABLE_REFS = frozenset({"BASE_TABLE", "SUBQUERY", "JOIN", "TABLE_FUNCTION", "EXPRESSION_LIST"})
_TABLE_REFS_EMPTY = "EMPTY"
_TEMPORARY_PREFIX = "data-platform-access-query-"
_INTERRUPTED = "InterruptException"
_OUT_OF_MEMORY = "OutOfMemoryException"


def _positive(value: object, name: str, *, zero: bool = False) -> None:
    if type(value) is not int:
        raise TypeError(f"{name} is an integer.")
    if value < (0 if zero else 1):
        raise ValueError(f"{name} is {'a nonnegative' if zero else 'a positive'} integer.")


@dataclass(frozen=True, slots=True, kw_only=True)
class QueryLimits:
    """The limits of one federated query. Exceeding any fails the query with ``QueryRefused``.

    The defaults are conservative: a query reads at most 2,000,000 input rows and 256 MiB of
    input (both measured over every input together), returns at most 100,000 rows, and runs in
    at most 256 MiB of memory on 2 threads, with no temporary disk, for at most 30 seconds.
    """

    max_input_rows: int = 2_000_000
    """The most rows of every input together: from the pins before any fetch, then the tables."""
    max_input_bytes: int = 256 * 1024 * 1024
    """The most bytes of every input together: the pinned Parquet sizes before any fetch, then
    the materialised Arrow tables."""
    max_result_rows: int = 100_000
    """The most rows the query may return; at most one more is ever fetched."""
    memory_limit: int = 256 * 1024 * 1024
    """DuckDB's ``memory_limit``, in bytes."""
    threads: int = 2
    """DuckDB's ``threads``."""
    max_temp_bytes: int = 0
    """DuckDB's ``max_temp_directory_size``, in bytes. 0 (the default) gives the connection no
    temporary directory at all, so nothing spills to disk; otherwise a private temporary
    directory, removed when the query ends."""
    timeout_seconds: float = 30.0
    """The wall-time limit of the statement's execution, in seconds."""

    def __post_init__(self) -> None:
        for name in ("max_input_rows", "max_input_bytes", "max_result_rows", "memory_limit"):
            _positive(getattr(self, name), name)
        _positive(self.threads, "threads")
        _positive(self.max_temp_bytes, "max_temp_bytes", zero=True)
        timeout = self.timeout_seconds
        if type(timeout) not in (int, float):
            raise TypeError("timeout_seconds is a number of seconds.")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout_seconds is a positive, finite number of seconds.")


DEFAULT_LIMITS = QueryLimits()
"""The limits of a query that names none."""


@dataclass(frozen=True, slots=True)
class DatasetRef:
    """One dataset a query reads: a table at a pinned version, as ``load`` takes it.

    ``version`` is the catalogue's (or the placement catalogue's) full SHA-256, ``columns``
    projects the table (all of its columns when empty) and ``provider`` names the one location
    ``remote`` reads, under ``remote`` only.
    """

    dataset: str
    version: str
    columns: Sequence[str] = ()
    provider: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.dataset, str) or not self.dataset:
            raise TypeError("dataset is a dataset ID, such as 'example.counts'.")
        if not isinstance(self.version, str) or not self.version:
            raise TypeError("version is the catalogue's full SHA-256.")
        object.__setattr__(self, "columns", outputs.check_columns(self.columns))
        if self.provider is not None and (not isinstance(self.provider, str) or not self.provider):
            raise TypeError("provider is a provider ID or None.")

    @property
    def key(self) -> tuple[str, str, str | None]:
        """What identifies the read: two references with the same key are read once."""
        return (self.dataset, self.version, self.provider)


def _duckdb() -> Any:
    """Import DuckDB, or name the extra that installs it."""
    try:
        return import_module("duckdb")
    except ImportError as error:
        raise DependencyError(
            "duckdb",
            f"Federated queries need the {EXTRA} extra, which is not installed: install "
            f"data-platform-access[{EXTRA}]. Nothing was read.",
        ) from error


def _config(limits: QueryLimits, temporary: str) -> dict[str, object]:
    """Every setting a query connection is opened with, except the lock itself."""
    return {
        **LOCKED_DOWN,
        "memory_limit": f"{limits.memory_limit}B",
        "threads": limits.threads,
        "max_temp_directory_size": f"{limits.max_temp_bytes}B",
        "temp_directory": temporary,
    }


def _connector(duckdb: Any, config: Mapping[str, object]) -> Callable[[], Any]:
    """Open a fresh in-memory database with ``config``, then lock its configuration."""

    def connect() -> Any:
        connection = duckdb.connect(":memory:", config=dict(config))
        try:
            connection.execute("SET lock_configuration = true")
        except BaseException:
            connection.close()
            raise
        return connection

    return connect


def _refused(message: str, policy: Policy, *, limit: str | None = None) -> QueryRefused:
    return QueryRefused(message, limit=limit, policy=policy)


def _verify_locked(connection: Any, limits: QueryLimits, temporary: str, policy: Policy) -> None:
    """Read the settings back: a connection that is not locked down is refused."""
    expected = {name: "true" if value else "false" for name, value in LOCKED_DOWN.items()}
    expected |= {
        "lock_configuration": "true",
        "threads": str(limits.threads),
        "temp_directory": temporary,
    }
    rows = connection.execute(
        "SELECT name, value FROM duckdb_settings() WHERE list_contains(?, name)",
        [sorted(expected)],
    ).fetchall()
    found = {str(name): str(value) for name, value in rows}
    for name, value in expected.items():
        if found.get(name) != value:
            raise _refused(
                f"The DuckDB connection is not locked down: its {name} setting is not the one "
                "required. Nothing was registered or run.",
                policy,
            )


def _catalogue(connection: Any) -> frozenset[str]:
    """The names of the relations in DuckDB's catalogue (lowercase), which no CTE may take."""
    rows = connection.execute(
        "SELECT lower(view_name) FROM duckdb_views() "
        "UNION SELECT lower(table_name) FROM duckdb_tables()"
    ).fetchall()
    return frozenset(str(name) for (name,) in rows)


def _check_tree(tree: object, aliases: frozenset[str], catalogue: frozenset[str]) -> str | None:
    """Why the parse tree of one SELECT is refused, or ``None``; it never quotes the SQL."""
    ctes: set[str] = set()
    relations: set[str] = set()
    pending: list[object] = [tree]
    while pending:
        node = pending.pop()
        if isinstance(node, list):
            pending.extend(node)
            continue
        if not isinstance(node, dict):
            continue
        pending.extend(node.values())
        name = node.get("function_name")
        if isinstance(name, str) and name.lower() in REFUSED_FUNCTIONS:
            return f"it calls {name.lower()}, which {REFUSED_FUNCTIONS[name.lower()]}"
        cte_map = node.get("cte_map")
        if isinstance(cte_map, dict):
            for item in cte_map.get("map") or ():
                if isinstance(item, dict) and isinstance(item.get("key"), str):
                    ctes.add(item["key"].lower())
        kind = node.get("type")
        if "class" in node or not isinstance(kind, str):
            continue
        if kind.endswith("_NODE"):
            if kind not in QUERY_NODES:
                statement = kind.removesuffix("_NODE").removesuffix("_QUERY")
                return f"it holds a statement of type {statement} inside the SELECT"
            continue
        if "sample" not in node or "alias" not in node:
            continue
        if kind == "BASE_TABLE":
            if node.get("catalog_name") or node.get("schema_name"):
                return "it names a relation by its catalogue or schema"
            relations.add(str(node.get("table_name", "")).lower())
        elif kind == "TABLE_FUNCTION":
            function = node.get("function")
            called = function.get("function_name") if isinstance(function, dict) else None
            if not isinstance(called, str) or called.lower() not in TABLE_FUNCTIONS:
                allowed = ", ".join(sorted(TABLE_FUNCTIONS))
                return f"it calls a table function other than {allowed}"
        elif kind == "SHOW_REF":
            return "it is a SHOW, DESCRIBE or SUMMARIZE, not a query over its datasets"
        elif kind not in _TABLE_REFS and kind != _TABLE_REFS_EMPTY:
            return f"it reads a {kind.lower().replace('_', ' ')} reference"
    if ctes & catalogue:
        return "one of its CTEs takes the name of a relation of DuckDB's catalogue"
    if relations - aliases - ctes:
        return "it reads a relation that is neither one of its datasets nor one of its CTEs"
    return None


def _check_statement(
    engine: AnalyticalEngine, sql: str, aliases: frozenset[str], policy: Policy
) -> None:
    """Refuse, before anything is read or run, a statement that is not one permitted SELECT."""
    rule = (
        "A federated query is exactly one SELECT (a WITH is one) over its datasets. Nothing was "
        "read or run."
    )
    try:
        types = engine.statement_types(sql)
    except AnalyticalError as error:
        raise _refused(
            f"The query was refused: DuckDB's parser refused it ({error.kind}). {rule}", policy
        ) from None
    if len(types) != 1:
        raise _refused(f"The query was refused: it holds {len(types)} statements. {rule}", policy)
    if types[0] != "SELECT":
        raise _refused(
            f"The query was refused: it is a statement of type {types[0]}, not SELECT. {rule}",
            policy,
        )
    connection = engine.connection
    try:
        ((serialised,),) = connection.execute("SELECT json_serialize_sql(?)", [sql]).fetchall()
        tree = json.loads(serialised)
    except Exception as error:
        raise _refused(
            f"The query was refused: its parse tree could not be inspected "
            f"({type(error).__name__}). {rule}",
            policy,
        ) from None
    if not isinstance(tree, dict) or tree.get("error") is not False:
        reason = tree.get("error_type") if isinstance(tree, dict) else None
        raise _refused(
            f"The query was refused: DuckDB could not serialise its parse tree for inspection "
            f"({reason if isinstance(reason, str) else 'unknown'}). {rule}",
            policy,
        )
    reason = _check_tree(tree, aliases, _catalogue(connection))
    if reason is not None:
        raise _refused(f"The query was refused: {reason}. {rule}", policy)


def _declared(client: DataClient, ref: DatasetRef, policy: Policy) -> TableEntry:
    """The table's catalogue entry, read verified as ``load`` reads it; no table is fetched."""
    session = client._call(policy, ref.version)
    _dataset(ref.dataset, session.policy)
    _version(ref.version, session.policy)
    _check_provider(ref.provider, session.policy)
    session = client._recognise(session, ref.version, ref.provider)
    if session.routed:
        entry = client._placement(session, ref.dataset, ref.version).entry
    else:
        entry = client._entry(session, ref.dataset, ref.version)
    DataClient._check_columns(session, entry, ref.columns)
    return entry


def _check_inputs(rows: int, size: int, limits: QueryLimits, policy: Policy, when: str) -> None:
    if rows > limits.max_input_rows:
        raise _refused(
            f"The query was refused: its inputs {when} {rows} rows, over max_input_rows "
            f"({limits.max_input_rows}).",
            policy,
            limit="max_input_rows",
        )
    if size > limits.max_input_bytes:
        raise _refused(
            f"The query was refused: its inputs {when} {size} bytes, over max_input_bytes "
            f"({limits.max_input_bytes}).",
            policy,
            limit="max_input_bytes",
        )


def _columns(refs: Sequence[DatasetRef]) -> tuple[str, ...]:
    """The columns one read of several references needs: every column when one needs them."""
    if any(not ref.columns for ref in refs):
        return ()
    return tuple(dict.fromkeys(name for ref in refs for name in ref.columns))


class _Deadline:
    """Interrupt the connection when the wall-time limit passes."""

    def __init__(self, connection: Any, seconds: float) -> None:
        self.passed = threading.Event()
        self._connection = connection
        self._timer = threading.Timer(seconds, self._interrupt)
        self._timer.daemon = True

    def _interrupt(self) -> None:
        self.passed.set()
        with suppress(Exception):
            self._connection.interrupt()

    def __enter__(self) -> _Deadline:
        self._timer.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._timer.cancel()
        self._timer.join()


def _failure(error: BaseException, limits: QueryLimits, policy: Policy) -> QueryRefused:
    """What a DuckDB error while the statement ran means: a limit, or its category."""
    kind = type(error).__name__
    if kind == _OUT_OF_MEMORY:
        spilled = "max_temp_directory_size" in str(error)
        limit = "max_temp_bytes" if spilled else "memory_limit"
        value = limits.max_temp_bytes if spilled else limits.memory_limit
        return _refused(
            f"The query was refused: it needed more than {limit} ({value} bytes).",
            policy,
            limit=limit,
        )
    category = engine_error(EnginePolicy.LOCAL, "query", error).category
    return _refused(f"The query was refused: DuckDB refused it, {category} ({kind}).", policy)


def _run(connection: Any, duckdb: Any, sql: str, limits: QueryLimits, policy: Policy) -> Any:
    """Run the checked statement within the wall-time limit; at most one row over the limit."""
    limit = limits.max_result_rows
    batches: list[Any] = []
    count = 0
    reader = None
    with _Deadline(connection, limits.timeout_seconds) as deadline:
        try:
            reader = connection.sql(sql).to_arrow_reader(limit + 1)
            schema = reader.schema
            while count <= limit:
                try:
                    batch = reader.read_next_batch()
                except StopIteration:
                    break
                batches.append(batch)
                count += batch.num_rows
        except (duckdb.Error, pa.ArrowException) as error:
            if deadline.passed.is_set():
                raise _timeout(limits, policy) from error
            raise _failure(error, limits, policy) from error
        finally:
            if reader is not None:
                with suppress(Exception):
                    reader.close()
    if deadline.passed.is_set():
        raise _timeout(limits, policy)
    if count > limit:
        raise _refused(
            f"The query was refused: it returns more than max_result_rows ({limit}) rows; "
            f"{limit + 1} were fetched, and nothing is returned.",
            policy,
            limit="max_result_rows",
        )
    return pa.Table.from_batches(batches, schema=schema)


def _timeout(limits: QueryLimits, policy: Policy) -> QueryRefused:
    return _refused(
        f"The query was refused: it ran longer than timeout_seconds ({limits.timeout_seconds}) "
        "and was interrupted.",
        policy,
        limit="timeout_seconds",
    )


class Analytics:
    """Federated queries over a client's pinned datasets, in a locked-down local DuckDB.

    Made by :class:`~data_platform_access.client.DataClient`, as ``client.analytics``; every
    dataset is read through that client, under its cache, archive, router and policy.
    """

    def __init__(self, client: DataClient) -> None:
        if not isinstance(client, DataClient):
            raise TypeError("Analytics reads through a DataClient.")
        self._client = client

    @property
    def client(self) -> DataClient:
        """The client every dataset is read through."""
        return self._client

    def query(
        self,
        sql: str,
        *,
        datasets: Mapping[str, DatasetRef],
        limits: QueryLimits = DEFAULT_LIMITS,
        policy: Policy | str | None = None,
    ) -> Retrieved[Any]:
        """Run one SELECT over ``datasets`` in a locked-down local DuckDB; return Arrow.

        ``datasets`` maps each alias the SQL reads (an identifier, :data:`ALIAS`) to a
        :class:`DatasetRef`; ``limits`` bounds the inputs, the result, memory, threads,
        temporary disk and wall time; ``policy`` is the reads' policy (the client's when
        ``None``): ``offline``, ``canonical``, ``local``, ``preferred`` or ``remote``, as for
        ``load``; ``hybrid`` is :class:`~data_platform_access.errors.PolicyNotSupported`. The
        steps are the module's. The value is a ``pyarrow.Table``; the metadata is the
        :class:`~data_platform_access.result.RetrievalMetadata` of every alias's input, in the
        order of ``datasets`` (one read's record for each alias that shares it).
        """
        if not isinstance(sql, str):
            raise TypeError("sql is the text of one SELECT statement.")
        if not isinstance(datasets, Mapping) or not datasets:
            raise TypeError("datasets maps each alias the SQL reads to a DatasetRef.")
        for alias, ref in datasets.items():
            if not isinstance(alias, str) or ALIAS.fullmatch(alias) is None:
                raise ValueError(
                    "Every alias is a lowercase SQL identifier: a letter or '_', then up to 62 "
                    "letters, digits or '_'."
                )
            if not isinstance(ref, DatasetRef):
                raise TypeError(f"The dataset of {alias} is a DatasetRef.")
        if not isinstance(limits, QueryLimits):
            raise TypeError("limits is a QueryLimits.")
        selected = parse_policy(self._client.policy if policy is None else policy)
        if selected is Policy.HYBRID:
            raise PolicyNotSupported(
                "Retrieval policy hybrid (several named locations in one query) needs explicit "
                "authorisation and is not implemented in this version; it is refused rather "
                "than replaced by another policy. Nothing was read.",
                policy=selected,
            )
        aliases = dict(datasets)
        duckdb = _duckdb()
        temporary = ""
        if limits.max_temp_bytes:
            temporary = tempfile.mkdtemp(prefix=_TEMPORARY_PREFIX)
        engine = AnalyticalEngine(
            EnginePolicy.LOCAL,
            _connector(duckdb, _config(limits, temporary)),
            read_only=True,
        )
        try:
            return self._query(engine, duckdb, sql, aliases, limits, selected, temporary)
        finally:
            engine.close()
            if temporary:
                shutil.rmtree(temporary, ignore_errors=True)

    def _query(
        self,
        engine: AnalyticalEngine,
        duckdb: Any,
        sql: str,
        aliases: dict[str, DatasetRef],
        limits: QueryLimits,
        policy: Policy,
        temporary: str,
    ) -> Retrieved[Any]:
        try:
            connection = engine.connection
        except AnalyticalError as error:
            raise _refused(
                f"The locked-down DuckDB connection could not be opened ({error.kind}). Nothing "
                "was read.",
                policy,
            ) from None
        _verify_locked(connection, limits, temporary, policy)
        _check_statement(engine, sql, frozenset(aliases), policy)
        groups: dict[tuple[str, str, str | None], list[DatasetRef]] = {}
        for ref in aliases.values():
            groups.setdefault(ref.key, []).append(ref)
        # The pins first: every input's declared rows and size, before any table is fetched.
        entries = {key: _declared(self._client, refs[0], policy) for key, refs in groups.items()}
        _check_inputs(
            sum(entry.rows for entry in entries.values()),
            sum(entry.size_bytes for entry in entries.values()),
            limits,
            policy,
            "declare",
        )
        reads: dict[tuple[str, str, str | None], Retrieved[Any]] = {}
        for key, refs in groups.items():
            first = refs[0]
            reads[key] = self._client.load(
                first.dataset,
                version=first.version,
                columns=_columns(refs),
                policy=policy,
                provider=first.provider,
            )
        _check_inputs(
            sum(read.value.num_rows for read in reads.values()),
            sum(read.value.nbytes for read in reads.values()),
            limits,
            policy,
            "hold",
        )
        records: list[RetrievalMetadata] = []
        for alias, ref in aliases.items():
            read = reads[ref.key]
            table = read.value.select(list(ref.columns)) if ref.columns else read.value
            try:
                engine.register(alias, table)
            except AnalyticalError as error:
                raise _refused(
                    f"The table of {alias} could not be registered ({error.kind}); nothing was "
                    "run.",
                    policy,
                ) from None
            ((count,),) = connection.execute(f"SELECT count(*) FROM {quote(alias)}").fetchall()
            if count != table.num_rows:
                raise _refused(
                    f"The table registered as {alias} does not read back whole under the "
                    "lock-down; nothing was run.",
                    policy,
                )
            records.append(read.records[0])
        return Retrieved(_run(connection, duckdb, sql, limits, policy), tuple(records))

from contextlib import closing
from decimal import Decimal
from unittest.mock import Mock

from adbc_driver_manager import NotSupportedError
import pyarrow as pa
import pytest

from source_redis_adbc.backend import AdbcBackend, ConnectorError, connect, quote, validate_config
from source_redis_adbc.conversion import schema_to_json
from source_redis_adbc.source import SourceRedisAdbc


CONFIG = {"uri": "redis://user:secret@localhost:6379/0"}
SCHEMA = pa.schema([pa.field("id", pa.int64()), pa.field("label", pa.string())])


class Reader:
    def __init__(self, batches, schema=SCHEMA, late_error=None):
        self.schema = schema
        self.batches = list(batches)
        self.late_error = late_error
        self.consumed = 0
        self.closed = False

    def __iter__(self):
        for batch in self.batches:
            self.consumed += 1
            yield batch
        if self.late_error:
            raise self.late_error

    def close(self):
        self.closed = True


def metadata(catalog="redis", namespace="public", name="items"):
    return {"catalog_name": catalog, "catalog_db_schemas": [{"db_schema_name": namespace,
        "db_schema_tables": [{"table_name": name, "table_type": "TABLE"}]}]}


def backend(reader, rows=None):
    connection = Mock()
    cursor = connection.cursor.return_value
    cursor.fetch_record_batch.return_value = reader
    connection.adbc_get_objects.side_effect = lambda **kw: Reader([pa.RecordBatch.from_pylist(rows or [metadata()])])
    connection.adbc_get_table_schema.return_value = SCHEMA
    factory = Mock(return_value=connection)
    return AdbcBackend(CONFIG, factory), connection, cursor


def selection(schema=SCHEMA):
    return [("public", "items", schema_to_json(schema)["properties"])]


def test_multibatch_is_lazy_and_closes():
    batches = [pa.record_batch([[n], [str(n)]], schema=SCHEMA) for n in range(3)]
    reader = Reader(batches)
    source, connection, cursor = backend(reader)
    gen = source.read(selection())
    assert next(gen)[1] == {"id": "0", "label": "0"}
    assert reader.consumed == 1  # backpressure: later batches are not requested
    assert [record for _, record in gen] == [{"id": "1", "label": "1"}, {"id": "2", "label": "2"}]
    assert reader.closed
    cursor.close.assert_called_once()
    connection.close.assert_called_once()
    cursor.adbc_cancel.assert_not_called()


def test_early_consumer_cancellation_closes_and_cancels():
    reader = Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)])
    source, connection, cursor = backend(reader)
    with closing(source.read(selection())) as gen:
        next(gen)
    assert reader.closed
    cursor.adbc_cancel.assert_called_once()
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


def test_read_takes_decimal_precision_and_scale_from_the_rows():
    # GetTableSchema describes a value-dependent NUMERIC column with a fallback type.
    declared = pa.schema([pa.field("id", pa.int64()), pa.field("third", pa.decimal256(76, 16))])
    returned = pa.schema([pa.field("id", pa.int64()), pa.field("third", pa.decimal128(21, 20))])
    batch = pa.record_batch([[1, 2], [Decimal("0.00333333333333333333"), None]], schema=returned)
    source, connection, _ = backend(Reader([batch], schema=returned))
    connection.adbc_get_table_schema.return_value = declared
    assert [record for _, record in source.read(selection(declared))] == [
        {"id": "1", "third": "0.00333333333333333333"}, {"id": "2", "third": None}]


@pytest.mark.parametrize("declared,returned", [
    (pa.decimal128(12, 2), pa.string()),
    (pa.decimal256(76, 16), pa.float64()),
    (pa.string(), pa.decimal128(12, 2)),
    (pa.int64(), pa.int32()),
])
def test_read_refuses_other_column_type_changes(declared, returned):
    source, connection, _ = backend(Reader([], schema=pa.schema([pa.field("value", returned)])))
    connection.adbc_get_table_schema.return_value = pa.schema([pa.field("value", declared)])
    with pytest.raises(ConnectorError, match="Query schema changed"):
        list(source.read(selection(connection.adbc_get_table_schema.return_value)))


def test_late_error_sanitized_after_partial_output():
    reader = Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)], late_error=RuntimeError(CONFIG["uri"]))
    source, connection, cursor = backend(reader)
    gen = source.read(selection())
    next(gen)
    with pytest.raises(ConnectorError) as exc:
        next(gen)
    assert "secret" not in str(exc.value)
    assert exc.value.__suppress_context__
    assert reader.closed
    cursor.adbc_cancel.assert_called_once()
    connection.close.assert_called_once()


def test_check_consumes_late_error():
    reader = Reader([], late_error=RuntimeError("password=secret"))
    source, connection, cursor = backend(reader)
    with pytest.raises(ConnectorError):
        source.check()
    assert reader.closed
    connection.close.assert_called_once()


def test_empty_result_has_no_records_and_closes():
    reader = Reader([])
    source, connection, _ = backend(reader)
    assert list(source.read(selection())) == []
    assert reader.closed
    connection.close.assert_called_once()


def test_selected_field_and_quoted_identifiers():
    projected = pa.schema([SCHEMA.field("id")])
    reader = Reader([pa.record_batch([[1]], schema=projected)], schema=projected)
    source, _, cursor = backend(reader, [metadata(name='items"; DROP TABLE t;--')])
    selected = [("public", 'items"; DROP TABLE t;--', schema_to_json(projected)["properties"])]
    assert list(source.read(selected))[0][1] == {"id": "1"}
    cursor.execute.assert_called_once_with('SELECT "id" FROM "redis"."public"."items""; DROP TABLE t;--"')
    assert quote('a"b') == '"a""b"'


@pytest.mark.parametrize("selections", [
    [("public", "missing", {"id": {"type": "string"}})],
    [("public", "items", {"gone": {"type": "string"}})],
    [("public", "items", {"id": {"type": "integer"}})],
    [("public", "items", {})],
    selection() * 2,
])
def test_invalid_selection_fails_before_query(selections):
    source, connection, cursor = backend(Reader([]))
    with pytest.raises(ConnectorError):
        list(source.read(selections))
    cursor.execute.assert_not_called()
    connection.close.assert_called_once()


def test_ambiguous_catalog_fails():
    source, _, _ = backend(Reader([]), [metadata("one"), metadata("two")])
    with pytest.raises(ConnectorError, match="Ambiguous"):
        source.discover()
    source.config = {**CONFIG, "catalog": "two"}
    assert source.discover()[0][0].catalog == "two"


def test_discovery_respects_exact_schema_allowlist():
    source, _, _ = backend(Reader([]), [metadata(namespace="public"), metadata(namespace="private")])
    assert [table.namespace for table, _ in source.discover()] == ["public"]


def test_connection_failures_are_safe():
    factory = Mock(side_effect=RuntimeError(CONFIG["uri"]))
    source = AdbcBackend(CONFIG, factory)
    with pytest.raises(ConnectorError) as exc:
        source.check()
    assert "secret" not in str(exc.value)


def test_shared_snapshot_covers_metadata_and_two_queries_until_cleanup():
    reader = Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)])
    source, connection, cursor = backend(reader, [metadata(), metadata(name="other")])
    source.config = {**CONFIG, "read_consistency": "shared_snapshot", "snapshot_retention_ms": 120000}
    events = []
    options = connection.adbc_connection
    options.set_options.side_effect = lambda **kw: events.append(kw)
    original_metadata = connection.adbc_get_objects.side_effect
    def objects(**kw):
        assert events[-1] == {"adbc.redis.read_snapshot_action": "acquire"}
        return original_metadata(**kw)
    connection.adbc_get_objects.side_effect = objects
    connection.adbc_get_table_schema.side_effect = lambda *a, **kw: (
        events[-1] == {"adbc.redis.read_snapshot_action": "acquire"} and SCHEMA
    )
    selections = selection() + [("public", "other", schema_to_json(SCHEMA)["properties"])]
    records = source.read(selections)
    assert next(records)[0].name == "items"
    assert events == [
        {"adbc.redis.read_snapshot_retention_ms": 120000},
        {"adbc.redis.read_snapshot_action": "acquire"},
    ]
    assert [table.name for table, _ in records] == ["other"]
    assert events[-1] == {"adbc.redis.read_snapshot_action": "release"}
    assert cursor.execute.call_count == 2
    connection.close.assert_called_once()


@pytest.mark.parametrize("action", ["check", "discover", "read"])
def test_shared_snapshot_acquisition_failure_is_terminal_and_safe(action):
    source, connection, cursor = backend(Reader([]))
    source.config = {**CONFIG, "read_consistency": "shared_snapshot"}
    def options(**kw):
        if kw.get("adbc.redis.read_snapshot_action") == "acquire":
            raise RuntimeError(CONFIG["uri"])
    connection.adbc_connection.set_options.side_effect = options
    with pytest.raises(ConnectorError, match="Could not acquire") as error:
        if action == "read":
            list(source.read(selection()))
        else:
            getattr(source, action)()
    assert "secret" not in str(error.value)
    connection.adbc_get_objects.assert_not_called()
    cursor.execute.assert_not_called()
    connection.adbc_connection.set_options.assert_any_call(**{"adbc.redis.read_snapshot_action": "release"})
    source.connect_fn.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize("failure", ["cancel", "expired", "schema"])
def test_shared_snapshot_failure_releases_after_reader_cleanup_without_retry(failure):
    reader = Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)],
                    late_error=RuntimeError("expired " + CONFIG["uri"]) if failure == "expired" else None)
    source, connection, cursor = backend(reader)
    source.config = {**CONFIG, "read_consistency": "shared_snapshot"}
    if failure == "schema":
        reader.schema = pa.schema([pa.field("changed", pa.int64())])
    def options(**kw):
        if kw.get("adbc.redis.read_snapshot_action") == "release":
            assert reader.closed
            assert cursor.close.called
    connection.adbc_connection.set_options.side_effect = options
    with closing(source.read(selection())) as records:
        if failure == "schema":
            with pytest.raises(ConnectorError, match="Query schema changed"):
                next(records)
        else:
            next(records)
            if failure == "expired":
                with pytest.raises(ConnectorError) as error:
                    next(records)
                assert "secret" not in str(error.value)
    connection.adbc_connection.set_options.assert_any_call(**{"adbc.redis.read_snapshot_action": "release"})
    source.connect_fn.assert_called_once()
    connection.close.assert_called_once()


def test_snapshot_release_error_does_not_hide_primary_error():
    source, connection, _ = backend(Reader([]))
    source.config = {**CONFIG, "read_consistency": "shared_snapshot"}
    def options(**kw):
        if kw.get("adbc.redis.read_snapshot_action") == "release":
            raise RuntimeError(CONFIG["uri"])
    connection.adbc_connection.set_options.side_effect = options
    with pytest.raises(ConnectorError, match="Selected stream"):
        list(source.read([("public", "missing", {})]))
    connection.close.assert_called_once()
    with pytest.raises(ConnectorError) as error:
        source.discover()
    assert "secret" not in str(error.value)


def test_connection_modes_share_generic_backend(monkeypatch):
    manager = Mock()
    monkeypatch.setattr("source_redis_adbc.backend.dbapi.connect", manager)
    monkeypatch.setenv("REDIS_ADBC_LIBRARY", "/driver.so")
    connect(CONFIG)
    args = manager.call_args.kwargs
    assert args["autocommit"] is True
    assert args["entrypoint"] == "AdbcDriverRedisInit"
    assert args["db_kwargs"]["adbc.redis.stream_results"] == "true"
    assert args["db_kwargs"]["adbc.redis.client_integration"] == "airbyte"
    import adbc_driver_flightsql.dbapi as flight
    gateway = Mock()
    monkeypatch.setattr(flight, "connect", gateway)
    connect({"uri": "grpc+tls://localhost:1234", "connection_type": "flight_sql", "database_options": {"username": "test"}})
    gateway.assert_called_once_with("grpc+tls://localhost:1234", db_kwargs={"username": "test"}, autocommit=True)


@pytest.mark.parametrize("option, explicit_integration, retries", [
    ("adbc.redis.client_integration", False, True),
    ("adbc.redis.client_integration", True, False),
    ("adbc.redis.stream_results", False, False),
])
def test_native_connection_retries_only_when_implicit_integration_is_unsupported(
    monkeypatch, option, explicit_integration, retries,
):
    error = NotSupportedError(f"NOT_IMPLEMENTED: [Redis] Unknown database option '{option}'")
    connection = Mock()
    manager = Mock(side_effect=[error, connection])
    monkeypatch.setattr("source_redis_adbc.backend.dbapi.connect", manager)
    monkeypatch.setenv("REDIS_ADBC_LIBRARY", "/driver.so")
    config = dict(CONFIG)
    if explicit_integration:
        config["database_options"] = {"adbc.redis.client_integration": "custom"}

    if retries:
        assert connect(config) is connection
        first, second = [call.kwargs for call in manager.call_args_list]
        assert "adbc.redis.client_integration" not in second["db_kwargs"]
        assert first == {
            **second, "db_kwargs": {**second["db_kwargs"], "adbc.redis.client_integration": "airbyte"},
        }
    else:
        with pytest.raises(NotSupportedError) as raised:
            connect(config)
        assert raised.value is error
        assert manager.call_count == 1


def test_default_connection_uses_bundled_native_driver(monkeypatch):
    from pathlib import Path

    monkeypatch.delenv("REDIS_ADBC_LIBRARY", raising=False)
    monkeypatch.setattr(Path, "is_file", lambda path: path.name == "libadbc_driver_redis.so")
    manager = Mock()
    monkeypatch.setattr("source_redis_adbc.backend.dbapi.connect", manager)
    connect(CONFIG)
    args = manager.call_args.kwargs
    assert args["driver"].endswith("source_redis_adbc/libadbc_driver_redis.so")
    assert args["autocommit"] is True
    assert args["db_kwargs"]["uri"] == CONFIG["uri"]
    assert args["db_kwargs"]["adbc.redis.stream_results"] == "true"
    assert args["db_kwargs"]["adbc.redis.default_schema"] == "public"
    assert args["db_kwargs"]["adbc.redis.schema_ownership"] == "managed"
    assert args["db_kwargs"]["adbc.redis.live_tables"] == "false"


def test_native_connection_honors_explicit_schema_options(monkeypatch):
    manager = Mock()
    monkeypatch.setattr("source_redis_adbc.backend.dbapi.connect", manager)
    monkeypatch.setenv("REDIS_ADBC_LIBRARY", "/driver.so")
    options = {
        "adbc.redis.default_schema": "redis_live",
        "adbc.redis.schema_ownership": "live",
        "adbc.redis.live_tables": "true",
    }
    connect({**CONFIG, "database_options": options})
    assert options.items() <= manager.call_args.kwargs["db_kwargs"].items()


def test_missing_native_library_has_actionable_error(monkeypatch):
    from pathlib import Path

    monkeypatch.delenv("REDIS_ADBC_LIBRARY", raising=False)
    monkeypatch.setattr(Path, "is_file", lambda path: False)
    with pytest.raises(ConnectorError, match="Install a supported platform wheel"):
        connect(CONFIG)


@pytest.mark.parametrize("config", [
    {}, {"uri": "http://localhost"}, {**CONFIG, "batch_size": 0},
    {**CONFIG, "schemas": []}, {**CONFIG, "database_options": {"uri": "redis://other"}},
    {**CONFIG, "connection_type": "flight_sql"}, {**CONFIG, "database_options": {"option": 123}},
    {**CONFIG, "snapshot_retention_ms": 119999}, {**CONFIG, "snapshot_retention_ms": 3600001},
    {**CONFIG, "database_options": {"adbc.redis.read_snapshot_action": "release"}},
    {**CONFIG, "database_options": {"adbc.redis.read_snapshot_retention_ms": "120000"}},
])
def test_invalid_config_is_safe(config):
    with pytest.raises(ConnectorError) as exc:
        validate_config(config, SourceRedisAdbc().spec(None).connectionSpecification)
    assert "secret" not in str(exc.value)


LIVE = {"adbc.redis.live_tables": "true"}
UNMANAGED_FOREIGN = {"adbc.redis.foreign_indexes": "true", "adbc.redis.foreign_indexes_mode": "unmanaged"}


@pytest.mark.parametrize("options", [LIVE, UNMANAGED_FOREIGN, {**LIVE, **UNMANAGED_FOREIGN}])
def test_shared_snapshot_refuses_application_owned_table_options(options):
    config = {**CONFIG, "read_consistency": "shared_snapshot", "database_options": options}
    with pytest.raises(ConnectorError, match="managed tables and views only") as exc:
        validate_config(config, SourceRedisAdbc().spec(None).connectionSpecification)
    assert "secret" not in str(exc.value)


@pytest.mark.parametrize("options", [
    {"adbc.redis.live_tables": "false"},
    {"adbc.redis.foreign_indexes": "true"},
    {"adbc.redis.foreign_indexes": "true", "adbc.redis.foreign_indexes_mode": "managed"},
    {"adbc.redis.foreign_indexes": "false", "adbc.redis.foreign_indexes_mode": "unmanaged"},
])
def test_shared_snapshot_allows_managed_table_options(options):
    config = {**CONFIG, "read_consistency": "shared_snapshot", "database_options": options}
    validate_config(config, SourceRedisAdbc().spec(None).connectionSpecification)


@pytest.mark.parametrize("consistency", [{}, {"read_consistency": "best_effort"}])
@pytest.mark.parametrize("options", [LIVE, UNMANAGED_FOREIGN])
def test_best_effort_passes_table_mode_options_to_driver(monkeypatch, options, consistency):
    config = {**CONFIG, **consistency, "schemas": ["redis_live", "redis_foreign", "public"], "database_options": options}
    validate_config(config, SourceRedisAdbc().spec(None).connectionSpecification)
    manager = Mock()
    monkeypatch.setattr("source_redis_adbc.backend.dbapi.connect", manager)
    monkeypatch.setenv("REDIS_ADBC_LIBRARY", "/driver.so")
    connect(config)
    assert manager.call_args.kwargs["db_kwargs"].items() >= options.items()


@pytest.mark.parametrize("consistency", ["best_effort", "shared_snapshot"])
def test_driver_not_supported_error_is_safe_and_explains_shared_snapshot(consistency):
    from adbc_driver_manager.dbapi import NotSupportedError

    source, connection, cursor = backend(Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)]))
    source.config = {**CONFIG, "read_consistency": consistency}
    connection.adbc_get_table_schema.side_effect = NotSupportedError(
        "NOT_IMPLEMENTED: shared read snapshots is not supported for unmanaged tables " + CONFIG["uri"])
    records = source.read(selection())
    with pytest.raises(ConnectorError) as exc:
        next(records)
    message = str(exc.value)
    assert "secret" not in message and "NOT_IMPLEMENTED" not in message
    if consistency == "shared_snapshot":
        assert "cannot be read with shared_snapshot; use best_effort" in message
        connection.adbc_connection.set_options.assert_any_call(**{"adbc.redis.read_snapshot_action": "release"})
    else:
        assert message.startswith("ADBC operation failed.")
    cursor.execute.assert_not_called()
    connection.close.assert_called_once()


def unreadable(names, at="plan"):
    """Refuse named tables as a bound view does: at ExecuteSchema, or at GetTableSchema in v0.0.32."""
    from adbc_driver_manager.dbapi import NotSupportedError

    error = NotSupportedError("NOT_IMPLEMENTED: SELECT is not supported for unmanaged tables " + CONFIG["uri"])
    def plan(sql):
        if at == "plan" and any(quote(name) in sql for name in names):
            raise error
        return SCHEMA
    def schema(name, **kw):
        if at == "schema" and name in names:
            raise error
        return SCHEMA
    return plan, schema


def test_shared_snapshot_plans_every_selected_read_before_the_first_record():
    reader = Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)])
    source, connection, cursor = backend(reader, [metadata(), metadata(name="other")])
    source.config = {**CONFIG, "read_consistency": "shared_snapshot"}
    events = []
    cursor.adbc_execute_schema.side_effect = lambda sql: events.append(("plan", sql))
    cursor.execute.side_effect = lambda sql: events.append(("execute", sql))
    selections = selection() + [("public", "other", schema_to_json(SCHEMA)["properties"])]
    assert [table.name for table, _ in source.read(selections)] == ["items", "other"]
    items, other = ('SELECT "id", "label" FROM "redis"."public"."items"',
                    'SELECT "id", "label" FROM "redis"."public"."other"')
    # Planning describes exactly the statement later executed, without returning rows: from
    # v0.0.33 a row-returning ExecuteSchema refuses value-dependent NUMERIC columns.
    assert events == [("plan", items + " LIMIT 0"), ("plan", other + " LIMIT 0"), ("execute", items), ("execute", other)]


def test_shared_snapshot_refuses_described_but_unreadable_table_before_any_record():
    source, connection, cursor = backend(Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)]),
                                         [metadata(), metadata(name="unmanaged")])
    source.config = {**CONFIG, "read_consistency": "shared_snapshot"}
    # Driver #820: the bound view describes the unmanaged table, but refuses to plan its SELECT.
    cursor.adbc_execute_schema.side_effect, _ = unreadable(["unmanaged"])
    selections = selection() + [("public", "unmanaged", schema_to_json(SCHEMA)["properties"])]
    records = source.read(selections)
    with pytest.raises(ConnectorError, match="cannot be read with shared_snapshot; use best_effort") as exc:
        next(records)
    assert "secret" not in str(exc.value) and "NOT_IMPLEMENTED" not in str(exc.value)
    cursor.execute.assert_not_called()
    connection.adbc_connection.set_options.assert_any_call(**{"adbc.redis.read_snapshot_action": "release"})
    connection.close.assert_called_once()


@pytest.mark.parametrize("at", ["plan", "schema"])
def test_shared_snapshot_discovery_omits_tables_the_view_cannot_read(at):
    source, connection, cursor = backend(Reader([]), [metadata(), metadata(name="unmanaged")])
    source.config = {**CONFIG, "read_consistency": "shared_snapshot"}
    cursor.adbc_execute_schema.side_effect, connection.adbc_get_table_schema.side_effect = unreadable(["unmanaged"], at)
    logger = Mock()
    assert [table.name for table, _ in source.discover(logger)] == ["items"]
    message = logger.warning.call_args.args[0] % logger.warning.call_args.args[1:]
    assert "omitted 1 table(s)" in message and "public.unmanaged" in message and "secret" not in message
    if at == "plan":
        planned = [call.args[0] for call in cursor.adbc_execute_schema.call_args_list]
        assert planned == ['SELECT "id", "label" FROM "redis"."public"."items" LIMIT 0',
                           'SELECT "id", "label" FROM "redis"."public"."unmanaged" LIMIT 0']
    connection.adbc_connection.set_options.assert_any_call(**{"adbc.redis.read_snapshot_action": "release"})
    # Without a logger, the omission is silent rather than an error.
    assert [table.name for table, _ in source.discover()] == ["items"]


def test_best_effort_does_not_plan_and_reports_unsupported_metadata():
    source, connection, cursor = backend(Reader([pa.record_batch([[1], ["a"]], schema=SCHEMA)]))
    assert [record for _, record in source.read(selection())] == [{"id": "1", "label": "a"}]
    _, connection.adbc_get_table_schema.side_effect = unreadable(["items"], "schema")
    with pytest.raises(ConnectorError, match="^ADBC operation failed"):
        source.discover(Mock())
    cursor.adbc_execute_schema.assert_not_called()


def test_inline_ca_lifetime_and_cleanup(monkeypatch):
    from pathlib import Path
    from unittest.mock import Mock
    import source_redis_adbc.backend as backend

    native = Mock()
    paths = []
    def opened(config):
        path = Path(config['database_options']['adbc.redis.tls_ca_file'])
        assert path.read_text() == 'test CA'
        assert path.stat().st_mode & 0o777 == 0o600
        paths.append(path)
        return native
    monkeypatch.setattr(backend, '_connect', opened)
    with backend.connect({'uri': 'rediss://example', 'tls_ca_certificate': 'test CA'}) as connection:
        assert connection.cursor() is native.cursor.return_value
        assert paths[0].exists()
    native.close.assert_called_once()
    assert not paths[0].exists()


def test_inline_ca_cleanup_on_open_failure(monkeypatch):
    from pathlib import Path
    import source_redis_adbc.backend as backend

    paths = []
    def failed(config):
        paths.append(Path(config['database_options']['adbc.redis.tls_ca_file']))
        raise RuntimeError('test connection failure')
    monkeypatch.setattr(backend, '_connect', failed)
    with pytest.raises(RuntimeError, match='test connection failure'):
        backend.connect({'uri': 'rediss://example', 'tls_ca_certificate': 'test CA'})
    assert not paths[0].exists()


@pytest.mark.parametrize('config', [
    {'uri': 'redis://example'},
    {'uri': 'rediss://example', 'database_options': {'adbc.redis.tls_ca_file': '/other'}},
    {'uri': 'grpc+tls://example', 'connection_type': 'flight_sql'},
])
def test_inline_ca_rejects_conflicting_modes(config):
    from source_redis_adbc.backend import connect
    with pytest.raises(ConnectorError, match='Inline Redis CA'):
        connect({**config, 'tls_ca_certificate': 'test CA'})


def test_flight_shared_snapshot_lifecycle_and_guard():
    import json
    source, conn, cursor = backend(Reader([pa.record_batch([[1], ["old"]], schema=SCHEMA)]))
    source.config = {"uri": "grpc+tls://localhost:8815", "connection_type": "flight_sql", "read_consistency": "shared_snapshot"}
    session = "adbc.flight.sql.session.option."
    conn.adbc_connection.get_option.side_effect = lambda key: (
        "1" if key == session + "redis.read_snapshot_protocol" else
        json.dumps({"state": "active", "handle": "owned"})
    )
    events = []
    conn.adbc_connection.set_options.side_effect = lambda **kwargs: events.append(kwargs)
    rows = list(source.read(selection()))
    assert rows[0][1] == {"id": "1", "label": "old"}
    assert json.loads(events[0][session + "redis.read_snapshot"]) == {"action": "acquire", "retention_ms": 900000}
    assert events[1] == {"adbc.flight.sql.rpc.call_header.x-redis-read-snapshot": "owned"}
    assert events[2] == {session + "redis.read_snapshot": '{"action":"release"}'}
    assert conn.close.called and cursor.close.called
    # The gateway's statement schema request is not validated inside its binding.
    cursor.adbc_execute_schema.assert_not_called()


@pytest.mark.parametrize("extra", [
    {"adbc.flight.sql.session.option.redis.read_snapshot": "{}"},
    {"adbc.flight.sql.rpc.call_header.x-redis-read-snapshot": "foreign"},
    {"adbc.flight.sql.rpc.with_cookie_middleware": "false"},
    {"adbc.flight.sql.client_option.tls_skip_verify": "true"},
])
def test_flight_snapshot_rejects_unsafe_overrides(extra):
    config = {"uri": "grpc+tls://localhost", "connection_type": "flight_sql", "read_consistency": "shared_snapshot", "database_options": extra}
    with pytest.raises(ConnectorError, match="cannot override"):
        validate_config(config, SourceRedisAdbc().spec(None).connectionSpecification)


def test_flight_snapshot_unknown_protocol_fails_without_live_read():
    source, conn, cursor = backend(Reader([]))
    source.config = {"uri": "grpc+tls://localhost", "connection_type": "flight_sql", "read_consistency": "shared_snapshot"}
    conn.adbc_connection.get_option.return_value = "unknown"
    with pytest.raises(ConnectorError, match="Could not acquire"):
        list(source.read(selection()))
    cursor.execute.assert_not_called()
    conn.close.assert_called_once()


def test_flight_snapshot_late_error_releases_without_retry():
    reader = Reader([pa.record_batch([[1], ["old"]], schema=SCHEMA)], late_error=RuntimeError("secret driver failure"))
    source, conn, cursor = backend(reader)
    source.config = {"uri": "grpc+tls://localhost", "connection_type": "flight_sql", "read_consistency": "shared_snapshot"}
    session = "adbc.flight.sql.session.option."
    conn.adbc_connection.get_option.side_effect = lambda key: "1" if key.endswith("protocol") else '{"state":"active","handle":"owned"}'
    events = []
    conn.adbc_connection.set_options.side_effect = lambda **kwargs: events.append(kwargs)
    records = source.read(selection())
    assert next(records)[1]["id"] == "1"
    with pytest.raises(ConnectorError) as raised:
        list(records)
    assert "secret" not in str(raised.value)
    assert events[-1] == {session + "redis.read_snapshot": '{"action":"release"}'}
    assert sum('"action": "acquire"' in str(event) for event in events) == 1
    cursor.adbc_cancel.assert_called_once()
    cursor.close.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize('consistency', ['best_effort', 'shared_snapshot'])
def test_materialized_views_are_discovered(consistency):
    row = metadata(name='summary')
    row['catalog_db_schemas'][0]['db_schema_tables'][0]['table_type'] = 'MATERIALIZED VIEW'
    source, connection, _ = backend(Reader([]), [row])
    source.config['read_consistency'] = consistency
    assert ('public', 'summary') in source.tables(connection)

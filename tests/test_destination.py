import io
import json
import re
import subprocess
import sys
from contextlib import contextmanager
from unittest.mock import Mock

import pyarrow as pa
import pytest
from airbyte_cdk.models import (
    AirbyteMessageSerializer,
    ConfiguredAirbyteCatalogSerializer,
)

from destination_redis_adbc.destination import DestinationRedisAdbc
from destination_redis_adbc.protocol import message_to_json
from destination_redis_adbc.writer import RedisWriter, plans_for
from source_redis_adbc.backend import ConnectorError, Table

CONFIG = {"uri": "redis://localhost", "batch_size": 2}


def catalog(mode="append", name="items", namespace="public", properties=None):
    return ConfiguredAirbyteCatalogSerializer.load(
        {
            "streams": [
                {
                    "stream": {
                        "name": name,
                        "namespace": namespace,
                        "json_schema": {"type": "object", "properties": properties or {"id": {"type": "integer"}}},
                        "supported_sync_modes": ["full_refresh"],
                    },
                    "sync_mode": "full_refresh",
                    "destination_sync_mode": mode,
                }
            ]
        }
    )


def record(n, stream="items", namespace="public"):
    return AirbyteMessageSerializer.load(
        {"type": "RECORD", "record": {"stream": stream, "namespace": namespace, "data": {"id": n}, "emitted_at": 1}}
    )


def state(n=1):
    return AirbyteMessageSerializer.load({"type": "STATE", "state": {"data": {"cursor": n, "nullable": None}}})


class Backend:
    def __init__(self, config, existing=None):
        self.config = config
        self.conn = Mock()
        self.cursor = self.conn.cursor.return_value
        self.cursor.adbc_ingest.side_effect = self.ingest
        self.cursor.execute.side_effect = self.execute
        self.closed = False
        self.existing = existing or {}
        self.data = {key: ["previous"] for key in self.existing}

    def ingest(self, name, data, **kw):
        key = (kw["db_schema_name"], name)
        self.existing[key] = Table("redis", *key)
        self.data.setdefault(key, []).extend(data.to_pylist())
        return data.num_rows

    def execute(self, sql):
        identifier = r'"((?:[^"]|"")*)"'
        rename = re.fullmatch(rf'ALTER TABLE {identifier}\.{identifier} RENAME TO {identifier}', sql)
        drop = re.fullmatch(rf'DROP TABLE (?:IF EXISTS )?{identifier}\.{identifier}', sql)
        if rename:
            namespace, source, target = (part.replace('""', '"') for part in rename.groups())
            key, new_key = (namespace, source), (namespace, target)
            assert key in self.existing and new_key not in self.existing
            del self.existing[key]
            self.existing[new_key] = Table("redis", *new_key)
            self.data[new_key] = self.data.pop(key)
        elif drop:
            key = tuple(part.replace('""', '"') for part in drop.groups())
            self.existing.pop(key, None)
            self.data.pop(key, None)

    @contextmanager
    def connection(self):
        try:
            yield self.conn
        finally:
            self.closed = True

    def tables(self, connection):
        return self.existing

    def schema(self, connection, table):
        return pa.schema([("id", pa.int64())])


def writer(existing=False, **config):
    backend = Backend(
        {**CONFIG, **config}, {("airbyte", "items"): Table("redis", "airbyte", "items")} if existing else None
    )
    return RedisWriter(backend.config, lambda conf: backend), backend


def test_append_flushes_before_state_and_bounds_batches():
    w, b = writer()
    inputs = iter([record(1), state(1), record(2), record(3), state(3), record(4)])
    output = w.write(catalog(), inputs)
    assert next(output).state.data["cursor"] == 1
    calls = b.cursor.adbc_ingest.call_args_list
    assert [(call.kwargs["mode"], call.args[1].num_rows) for call in calls] == [("create_append", 0), ("append", 1)]
    assert [m.state.data["cursor"] for m in output] == [3]
    assert [call.args[1].num_rows for call in b.cursor.adbc_ingest.call_args_list] == [0, 1, 2, 1]
    assert b.closed


def test_ingest_failure_never_acknowledges_state():
    w, b = writer()
    b.cursor.adbc_ingest.side_effect = [0, RuntimeError("write failed")]
    gen = w.write(catalog(), [record(1), state()])
    with pytest.raises(RuntimeError):
        next(gen)
    assert b.closed


def test_partial_batch_count_fails_without_ack():
    w, b = writer()
    b.cursor.adbc_ingest.return_value = 0
    b.cursor.adbc_ingest.side_effect = None
    with pytest.raises(ConnectorError, match="complete batch"):
        list(w.write(catalog(), [record(1), state()]))


def test_overwrite_defers_all_states_until_eof_and_promotion():
    w, b = writer(existing=True)
    events = []

    def inputs():
        yield record(1)
        yield state(1)
        events.append("after-state")
        # No target rename may happen before the input is exhausted.
        assert not any("ALTER TABLE" in call.args[0] for call in b.cursor.execute.call_args_list)
        yield record(2)
        yield state(2)
        events.append("eof")

    output = w.write(catalog("overwrite"), inputs())
    first = next(output)
    assert first.state.data["cursor"] == 1
    assert events == ["after-state", "eof"]
    sql = [call.args[0] for call in b.cursor.execute.call_args_list]
    assert any('ALTER TABLE "airbyte"."items" RENAME TO "airbyte_backup_' in command for command in sql)
    assert any('RENAME TO "items"' in command for command in sql)
    assert [m.state.data["cursor"] for m in output] == [2]


def test_bad_overwrite_record_keeps_existing_target_and_cleans_stage():
    w, b = writer(existing=True)
    with pytest.raises(ConnectorError):
        list(w.write(catalog("overwrite"), [record(1), state(), record("secret-invalid")]))
    sql = [call.args[0] for call in b.cursor.execute.call_args_list]
    assert not any("ALTER TABLE" in command for command in sql)
    assert any("DROP TABLE IF EXISTS" in command and "airbyte_stage_" in command for command in sql)
    assert b.closed


def test_failed_promotion_restores_backup_and_does_not_ack():
    w, b = writer(existing=True)
    failed = False

    def execute(sql):
        nonlocal failed
        if "airbyte_stage_" in sql and 'RENAME TO "items"' in sql and not failed:
            failed = True
            raise RuntimeError("injected rename failure")
        b.execute(sql)

    b.cursor.execute.side_effect = execute
    with pytest.raises(RuntimeError):
        list(w.write(catalog("overwrite"), [record(1), state()]))
    sql = [call.args[0] for call in b.cursor.execute.call_args_list]
    assert any("airbyte_backup_" in command and 'RENAME TO "items"' in command for command in sql)
    assert not any(command.startswith("DROP TABLE ") and "airbyte_backup_" in command for command in sql)


def test_empty_overwrite_creates_and_promotes_empty_table():
    w, b = writer(existing=True)
    assert list(w.write(catalog("overwrite"), [])) == []
    assert b.cursor.adbc_ingest.call_args_list[0].args[1].num_rows == 0
    assert any('RENAME TO "items"' in c.args[0] for c in b.cursor.execute.call_args_list)


def test_max_state_spool_and_unknown_stream_rejected():
    w, _ = writer(max_state_bytes=1)
    with pytest.raises(ConnectorError, match="max_state_bytes"):
        list(w.write(catalog("overwrite"), [state()]))
    w, _ = writer()
    with pytest.raises(ConnectorError, match="unconfigured"):
        list(w.write(catalog(), [record(1, stream="wrong")]))


def test_collision_and_dedup_rejected_before_writes():
    c = catalog()
    c.streams += catalog(namespace="other").streams
    with pytest.raises(ConnectorError, match="target"):
        plans_for(CONFIG, c)
    assert len(plans_for({**CONFIG, "use_stream_namespace": True}, c)) == 2
    with pytest.raises(ConnectorError, match="deduplication"):
        plans_for(CONFIG, catalog("append_dedup"))


@pytest.mark.parametrize(
    "wire",
    [
        {"type": "STATE", "state": {"data": {"x": None, "nested": {"null": None}}}},
        {
            "type": "STATE",
            "state": {
                "type": "STREAM",
                "stream": {"stream_descriptor": {"name": "items"}, "stream_state": {"x": None}},
            },
        },
        {
            "type": "STATE",
            "state": {
                "type": "GLOBAL",
                "global": {
                    "shared_state": {"x": None},
                    "stream_states": [{"stream_descriptor": {"name": "items"}, "stream_state": {"x": None}}],
                },
            },
        },
    ],
)
def test_state_acknowledgements_preserve_nulls(wire):
    message = AirbyteMessageSerializer.load(wire)
    assert json.loads(message_to_json(message)) == wire


@pytest.mark.parametrize("mode", ["append", "overwrite"])
@pytest.mark.parametrize("kind", ["LEGACY", "STREAM", "GLOBAL"])
def test_platform_checkpoint_envelope_survives_parse_write_and_spool(mode, kind):
    payload = {
        "LEGACY": {"data": {"cursor": None}},
        "STREAM": {"stream": {"stream_descriptor": {"name": "items"}, "stream_state": {"cursor": None}}},
        "GLOBAL": {"global": {"shared_state": {"cursor": None}, "stream_states": []}},
    }[kind]
    wire = {"type": "STATE", "state": {"type": kind, "id": 42, "future_field": {"value": None}, **payload}}
    inputs = DestinationRedisAdbc()._parse_input_stream(io.StringIO(json.dumps(wire) + "\n"))
    w, backend = writer()
    acknowledged = list(w.write(catalog(mode), inputs))
    assert [json.loads(message_to_json(message)) for message in acknowledged] == [wire]
    assert backend.cursor.adbc_ingest.called


@pytest.mark.parametrize(
    "line",
    [
        "not-json\n",
        '{"type":"UNKNOWN"}\n',
        '{"type":"RECORD"}\n',
        '{"type":"RECORD","record":{"stream":"items","data":{"bad":NaN},"emitted_at":1}}\n',
    ],
)
def test_malformed_input_is_never_silently_discarded(line):
    with pytest.raises(ConnectorError, match="Malformed"):
        list(DestinationRedisAdbc()._parse_input_stream(io.StringIO(line)))


@pytest.mark.parametrize(
    "payload", [{}, {"type": "STREAM", "data": {"cursor": 1}}, {"type": "GLOBAL", "data": {"cursor": 1}}]
)
def test_empty_and_mismatched_states_rejected(payload):
    with pytest.raises(ConnectorError):
        list(
            DestinationRedisAdbc()._parse_input_stream(
                io.StringIO(json.dumps({"type": "STATE", "state": payload}) + "\n")
            )
        )


def test_append_schema_mismatch_fails_before_any_write():
    w, b = writer(existing=True)
    b.schema = lambda connection, table: pa.schema([("id", pa.string())])
    with pytest.raises(ConnectorError, match="schema differs"):
        list(w.write(catalog(), [record(1)]))
    b.cursor.adbc_ingest.assert_not_called()
    b.cursor.execute.assert_not_called()


def test_multitable_promotion_failure_rolls_back_previously_promoted_table():
    w, b = writer(existing=True)
    b.existing[("airbyte", "other")] = Table("redis", "airbyte", "other")
    b.data[("airbyte", "other")] = ["previous"]
    c = catalog("overwrite")
    c.streams += catalog("overwrite", name="other").streams
    failed = False

    def execute(sql):
        nonlocal failed
        if "airbyte_stage_" in sql and 'RENAME TO "other"' in sql and not failed:
            failed = True
            raise RuntimeError("injected second-table promotion failure")
        b.execute(sql)

    b.cursor.execute.side_effect = execute
    with pytest.raises(RuntimeError):
        list(w.write(c, [record(1), record(2, stream="other"), state()]))
    sql = [call.args[0] for call in b.cursor.execute.call_args_list]
    for name in ("items", "other"):
        assert any("airbyte_backup_" in command and f'RENAME TO "{name}"' in command for command in sql)
    assert not any(command.startswith("DROP TABLE ") and "airbyte_backup_" in command for command in sql)


def test_incomplete_recovery_retains_backup_and_fails_safely():
    w, b = writer(existing=True)

    def execute(sql):
        if 'RENAME TO "items"' in sql:
            raise RuntimeError("password=secret")
        b.execute(sql)

    b.cursor.execute.side_effect = execute
    with pytest.raises(ConnectorError, match="backup") as exc:
        list(w.write(catalog("overwrite"), [record(1), state()]))
    assert "secret" not in str(exc.value)
    assert not any(
        c.args[0].startswith("DROP TABLE ") and "airbyte_backup_" in c.args[0] for c in b.cursor.execute.call_args_list
    )


@pytest.mark.parametrize("forward_failure", [1, 2, 3, 4])
@pytest.mark.parametrize("applied", [False, True])
def test_forward_rename_failure_reconciles_actual_data(forward_failure, applied):
    w, b = writer(existing=True)
    b.existing[("airbyte", "other")] = Table("redis", "airbyte", "other")
    b.data[("airbyte", "other")] = ["other previous"]
    previous = dict(b.data)
    c = catalog("overwrite")
    c.streams += catalog("overwrite", name="other").streams
    count = 0

    def execute(sql):
        nonlocal count
        if sql.startswith("ALTER TABLE"):
            count += 1
            if count == forward_failure:
                if applied:
                    b.execute(sql)
                raise RuntimeError("lost forward reply")
        b.execute(sql)

    b.cursor.execute.side_effect = execute
    output = w.write(c, [record(1), record(2, stream="other"), state()])
    with pytest.raises(RuntimeError, match="lost forward reply"):
        next(output)
    assert b.data == previous


@pytest.mark.parametrize("forward_failure,recovery_failure", [
    (forward, recovery) for forward in range(1, 5) for recovery in range(1, forward + 1)
])
def test_applied_recovery_rename_with_lost_reply_is_not_replayed(forward_failure, recovery_failure):
    w, b = writer(existing=True)
    b.existing[("airbyte", "other")] = Table("redis", "airbyte", "other")
    b.data[("airbyte", "other")] = ["other previous"]
    previous = dict(b.data)
    c = catalog("overwrite")
    c.streams += catalog("overwrite", name="other").streams
    forward = recovery = 0
    recovering = False

    def execute(sql):
        nonlocal forward, recovery, recovering
        b.execute(sql)
        if sql.startswith("ALTER TABLE"):
            if recovering:
                recovery += 1
                if recovery == recovery_failure:
                    raise RuntimeError("lost recovery reply")
            else:
                forward += 1
                if forward == forward_failure:
                    recovering = True
                    raise RuntimeError("lost forward reply")

    b.cursor.execute.side_effect = execute
    with pytest.raises(RuntimeError, match="lost forward reply"):
        next(w.write(c, [record(1), record(2, stream="other"), state()]))
    assert recovery == forward_failure
    assert b.data == previous


@pytest.mark.parametrize("applied", [False, True])
def test_new_target_lost_reply_restores_absence(applied):
    w, b = writer()
    failed = False

    def execute(sql):
        nonlocal failed
        if sql.startswith("ALTER TABLE") and not failed:
            failed = True
            if applied:
                b.execute(sql)
            raise RuntimeError("lost forward reply")
        b.execute(sql)

    b.cursor.execute.side_effect = execute
    with pytest.raises(RuntimeError):
        next(w.write(catalog("overwrite"), [record(1), state()]))
    assert b.data == {}


@pytest.mark.parametrize("recovery_applied", [False, True])
def test_new_target_recovery_error_preserves_data_unless_restoration_is_confirmed(recovery_applied):
    w, b = writer()
    renames = 0

    def execute(sql):
        nonlocal renames
        if sql.startswith("ALTER TABLE"):
            renames += 1
            if renames == 1 or recovery_applied:
                b.execute(sql)
            raise RuntimeError("lost reply")
        b.execute(sql)

    b.cursor.execute.side_effect = execute
    error = RuntimeError if recovery_applied else ConnectorError
    with pytest.raises(error):
        next(w.write(catalog("overwrite"), [record(1), state()]))
    if recovery_applied:
        assert b.data == {}
    else:
        assert b.data == {("airbyte", "items"): [{"id": 1}]}


def test_multistream_metadata_outage_preserves_all_previous_and_staged_data():
    w, b = writer(existing=True)
    b.existing[("airbyte", "other")] = Table("redis", "airbyte", "other")
    b.data[("airbyte", "other")] = ["other previous"]
    c = catalog("overwrite")
    c.streams += catalog("overwrite", name="other").streams
    original_tables = b.tables
    renames = 0

    def tables(connection):
        if renames == 3:
            raise RuntimeError("metadata unavailable")
        return original_tables(connection)

    def execute(sql):
        nonlocal renames
        b.execute(sql)
        if sql.startswith("ALTER TABLE"):
            renames += 1
            if renames == 3:
                raise RuntimeError("lost reply")

    b.tables = tables
    b.cursor.execute.side_effect = execute
    with pytest.raises(ConnectorError, match="Stop writers"):
        next(w.write(c, [record(1), record(2, stream="other"), state()]))
    assert len(b.data) == 4
    for contents in (["previous"], ["other previous"], [{"id": 1}], [{"id": 2}]):
        assert contents in b.data.values()
    assert not any(call.args[0].startswith("DROP TABLE") for call in b.cursor.execute.call_args_list)


@pytest.mark.parametrize("failure", ["metadata", "unexpected", "recovery-before", "recovery-unknown"])
def test_uncertain_recovery_preserves_previous_and_staged_data(failure):
    w, b = writer(existing=True)
    original_tables = b.tables
    failed = False
    metadata_failed = False

    def tables(connection):
        if metadata_failed:
            raise RuntimeError("password=secret-metadata")
        return original_tables(connection)

    def execute(sql):
        nonlocal failed, metadata_failed
        if sql.startswith("ALTER TABLE"):
            if not failed:
                failed = True
                b.execute(sql)
                if failure == "metadata":
                    metadata_failed = True
                elif failure == "unexpected":
                    b.existing[("airbyte", "items")] = Table("redis", "airbyte", "items")
                    b.data[("airbyte", "items")] = ["unexpected"]
                raise RuntimeError("password=secret-forward")
            if failure == "recovery-unknown":
                b.execute(sql)
                metadata_failed = True
            raise RuntimeError("password=secret-recovery")
        b.execute(sql)

    b.tables = tables
    b.cursor.execute.side_effect = execute
    with pytest.raises(ConnectorError, match="Stop writers") as exc:
        next(w.write(catalog("overwrite"), [record(1), state()]))
    assert "secret" not in str(exc.value)
    assert ["previous"] in b.data.values()
    assert [{"id": 1}] in b.data.values()
    assert not any(call.args[0].startswith("DROP TABLE") for call in b.cursor.execute.call_args_list)


def test_source_error_trace_prevents_overwrite_publication():
    w, b = writer(existing=True)
    error = AirbyteMessageSerializer.load(
        {"type": "TRACE", "trace": {"type": "ERROR", "emitted_at": 1, "error": {"message": "source-secret"}}}
    )
    with pytest.raises(ConnectorError, match="source reported") as exc:
        list(w.write(catalog("overwrite"), [record(1), state(), error]))
    assert "source-secret" not in str(exc.value)
    assert not any("ALTER TABLE" in c.args[0] for c in b.cursor.execute.call_args_list)


def stream_status(status):
    return AirbyteMessageSerializer.load({
        "type": "TRACE",
        "trace": {"type": "STREAM_STATUS", "emitted_at": 1,
                  "stream_status": {"stream_descriptor": {"name": "items", "namespace": "public"},
                                    "status": status}},
    })


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_incomplete_source_stream_fails_without_acknowledgement(mode):
    w, b = writer(existing=True)
    with pytest.raises(ConnectorError, match="incomplete"):
        list(w.write(catalog(mode), [record(1), stream_status("INCOMPLETE"), state()]))
    assert b.closed
    assert not any("ALTER TABLE" in c.args[0] for c in b.cursor.execute.call_args_list)
    if mode == "overwrite":
        assert any("DROP TABLE IF EXISTS" in c.args[0] and "airbyte_stage_" in c.args[0]
                   for c in b.cursor.execute.call_args_list)


def test_successful_source_stream_status_traces_allow_overwrite():
    w, b = writer(existing=True)
    output = list(w.write(catalog("overwrite"), [stream_status("STARTED"), record(1),
                                               stream_status("RUNNING"), stream_status("COMPLETE"), state()]))
    assert len(output) == 1
    assert any('RENAME TO "items"' in c.args[0] for c in b.cursor.execute.call_args_list)


FLEX = {"adbc.redis.flex": "true"}


def streams_catalog(*modes):
    return ConfiguredAirbyteCatalogSerializer.load({"streams": [
        {
            "stream": {"name": f"stream_{index}", "namespace": "public",
                       "json_schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
                       "supported_sync_modes": ["full_refresh"]},
            "sync_mode": "full_refresh",
            "destination_sync_mode": mode,
        }
        for index, mode in enumerate(modes)
    ]})


@pytest.mark.parametrize("options", [FLEX, {**FLEX, "adbc.redis.rename_rekey": "true"}])
@pytest.mark.parametrize("modes", [("overwrite",), ("append", "overwrite")])
def test_flex_mode_refuses_overwrite_before_connecting_or_reading(options, modes):
    def unreachable(config):
        raise AssertionError("Flex Overwrite must be refused before connecting")

    def inputs():
        raise AssertionError("Flex Overwrite must be refused before reading input")
        yield

    config = {**CONFIG, "database_options": options}
    configured = streams_catalog(*modes)
    with pytest.raises(ConnectorError, match="Overwrite is unsupported in Redis Flex mode") as exc:
        next(RedisWriter(config, unreachable).write(configured, inputs()))
    assert "Use Append" in str(exc.value)


def test_flex_mode_refusal_through_destination_writes_nothing():
    backend_factory = Mock(side_effect=AssertionError("no backend may be created"))
    destination = DestinationRedisAdbc(backend_factory)
    config = {**CONFIG, "database_options": FLEX}
    with pytest.raises(ConnectorError, match="Flex mode"):
        list(destination.write(config, catalog("overwrite"), iter([record(1), state()])))
    backend_factory.assert_not_called()


def test_flex_mode_allows_append():
    w, b = writer(database_options=FLEX)
    output = list(w.write(catalog("append"), [record(1), state()]))
    assert [m.state.data["cursor"] for m in output] == [1]
    assert b.data[("airbyte", "items")] == [{"id": 1}]
    assert not any("ALTER TABLE" in c.args[0] for c in b.cursor.execute.call_args_list)


def test_explicit_non_flex_mode_keeps_overwrite():
    w, b = writer(existing=True, database_options={"adbc.redis.flex": "false"})
    output = list(w.write(catalog("overwrite"), [record(1), state()]))
    assert len(output) == 1
    assert b.data[("airbyte", "items")] == [{"id": 1}]


def resolved_flex(backend, value):
    """Report the connection's mode as the driver does; an exception means the option is unknown."""
    def get_option(key):
        assert key == "adbc.redis.flex"
        if isinstance(value, Exception):
            raise value
        return value
    backend.conn.adbc_connection.get_option.side_effect = get_option


@pytest.mark.parametrize("options", [{}, {"adbc.redis.flex": "auto"}])
@pytest.mark.parametrize("modes", [("overwrite",), ("append", "overwrite")])
def test_detected_flex_refuses_overwrite_before_any_table_or_input(options, modes):
    w, b = writer(existing=True, database_options=options)
    resolved_flex(b, "true")

    def inputs():
        raise AssertionError("Flex Overwrite must be refused before reading input")
        yield

    with pytest.raises(ConnectorError, match=r"Redis Flex mode \(detected by the driver\).*Use Append") as exc:
        next(w.write(streams_catalog(*modes), inputs()))
    assert "No tables were changed" in str(exc.value)
    b.cursor.adbc_ingest.assert_not_called()
    b.cursor.execute.assert_not_called()
    assert b.data == {("airbyte", "items"): ["previous"]}


def test_detected_flex_allows_append():
    w, b = writer()
    resolved_flex(b, "true")
    assert [m.state.data["cursor"] for m in w.write(catalog("append"), [record(1), state()])] == [1]
    assert b.data[("airbyte", "items")] == [{"id": 1}]


@pytest.mark.parametrize("value", ["false", None])
def test_default_mode_or_older_driver_keeps_overwrite(value):
    from adbc_driver_manager import AdbcStatusCode
    from adbc_driver_manager.dbapi import ProgrammingError

    w, b = writer(existing=True)
    # v0.0.32 and earlier report NOT_FOUND for the option; the configured value was checked already.
    unknown = ProgrammingError("NOT_FOUND: Unknown connection option", status_code=AdbcStatusCode.NOT_FOUND)
    resolved_flex(b, value if value else unknown)
    assert len(list(w.write(catalog("overwrite"), [record(1), state()]))) == 1
    assert b.data[("airbyte", "items")] == [{"id": 1}]


def test_destination_cli_spec():
    result = subprocess.run([sys.executable, "-m", "destination_redis_adbc", "spec"], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    spec = next(json.loads(line)["spec"] for line in result.stdout.splitlines() if json.loads(line)["type"] == "SPEC")
    assert spec["supported_destination_sync_modes"] == ["append", "overwrite"]


@pytest.mark.parametrize('mode,namespace', [('live', 'redis_live'), ('unmanaged', 'airbyte')])
def test_application_hash_append_sets_options_and_maps_explicit_keys(mode, namespace):
    source = {'mode': mode, 'prefix': 'app:', 'index': 'app_index', 'key_field': 'redis_key'}
    config = {**CONFIG, 'schema': namespace, 'table_sources': [{**source, 'schema': namespace, 'table': 'items'}]}
    b = Backend(config)
    w = RedisWriter(config, lambda _: b)
    cat = catalog(properties={'id': {'type': 'integer'}, 'redis_key': {'type': 'string'}})
    message = record(1)
    message.record.data['redis_key'] = 'app:1'
    assert len(list(w.write(cat, [message, state()]))) == 1
    batch = b.cursor.adbc_ingest.call_args.args[1]
    assert batch.to_pylist() == [{'id': 1, 'redis_key': 'app:1', '__key': 'app:1'}]
    options = b.cursor.adbc_statement.set_options.call_args.kwargs
    assert json.loads(options[f'adbc.redis.ingest.{mode}_source'])['prefix'] == 'app:'
    assert options[f'adbc.redis.ingest.{"unmanaged" if mode == "live" else "live"}_source'] == ''


@pytest.mark.parametrize('mode,namespace', [('live', 'redis_live'), ('unmanaged', 'airbyte')])
def test_application_hash_overwrite_refused_before_connecting(mode, namespace):
    w = RedisWriter({'schema': namespace, 'table_sources': [{
        'schema': namespace, 'table': 'items',
        'mode': mode, 'prefix': 'app:', 'index': 'idx', 'key_field': 'key',
    }]}, lambda _: pytest.fail('must not connect'))
    with pytest.raises(ConnectorError, match='Append only'):
        list(w.write(catalog('overwrite'), []))


def test_live_append_can_generate_keys():
    config = {**CONFIG, 'schema': 'redis_live', 'table_sources': [
        {'schema': 'redis_live', 'table': 'items', 'mode': 'live', 'prefix': 'app:'}]}
    b = Backend(config)
    w = RedisWriter(config, lambda _: b)
    list(w.write(catalog(), [record(1)]))
    assert '__key' not in b.cursor.adbc_ingest.call_args.args[1].schema.names
    assert not b.cursor.execute.called


def test_application_source_options_clear_before_managed_target():
    config = {'schema': 'redis_live', 'table_sources': [
        {'schema': 'redis_live', 'table': 'items', 'mode': 'live', 'prefix': 'app:'}]}
    app = next(iter(plans_for(config, catalog()).values()))
    managed = next(iter(plans_for(CONFIG, catalog()).values()))
    cursor = Mock()
    RedisWriter._source_options(cursor, app)
    RedisWriter._source_options(cursor, managed)
    assert cursor.adbc_statement.set_options.call_args.kwargs == {
        'adbc.redis.ingest.live_source': '', 'adbc.redis.ingest.unmanaged_source': ''}


@pytest.mark.parametrize('value', [None, 1, 'other:1'])
def test_invalid_application_key_never_acknowledges_state(value):
    config = {**CONFIG, 'schema': 'redis_live', 'table_sources': [
        {'schema': 'redis_live', 'table': 'items', 'mode': 'live', 'prefix': 'app:', 'key_field': 'key'}]}
    b = Backend(config)
    w = RedisWriter(config, lambda _: b)
    msg = record(1)
    msg.record.data['key'] = value
    cat = catalog(properties={'id': {'type': 'integer'}, 'key': {'type': 'string'}})
    with pytest.raises(ConnectorError):
        list(w.write(cat, [msg, state()]))
    assert all(call.args[1].num_rows == 0 for call in b.cursor.adbc_ingest.call_args_list)

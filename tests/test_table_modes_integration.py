"""Full-refresh reads of live HASH and unmanaged tables through the native driver."""

import json
import socket
import ssl
import uuid
from contextlib import closing
from unittest.mock import Mock
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pytest
from airbyte_cdk.models import ConfiguredAirbyteCatalogSerializer, Status

from scripts.integration_config import enterprise_config
from source_redis_adbc.backend import ConnectorError, connect, quote
from source_redis_adbc.source import SourceRedisAdbc


pytestmark = pytest.mark.integration

LIVE = {"adbc.redis.live_tables": "true"}
FOREIGN = {"adbc.redis.foreign_indexes": "true", "adbc.redis.foreign_indexes_mode": "unmanaged"}
ROWS = [{"id": "1", "label": "one"}, {"id": "2", "label": None}, {"id": "3", "label": "three"}]


def configure(config, schemas, options=None, **settings):
    return {**config, **settings, "schemas": schemas,
            "database_options": {**config.get("database_options", {}), **(options or {})}}


def redis_command(config, *parts):
    """Write application-owned keys and indexes directly, as an application would."""
    uri = urlsplit(config["uri"])
    context = ssl.create_default_context(
        cafile=config.get("database_options", {}).get("adbc.redis.tls_ca_file"),
        cadata=config.get("tls_ca_certificate"))
    with socket.create_connection((uri.hostname, uri.port or 6379), timeout=30) as raw:
        with context.wrap_socket(raw, server_hostname=uri.hostname) as connection:
            replies = connection.makefile("rb")

            def send(values):
                encoded = [str(value).encode() for value in values]
                connection.sendall(b"*%d\r\n" % len(encoded) + b"".join(
                    b"$%d\r\n" % len(value) + value + b"\r\n" for value in encoded))
                reply = replies.readline()
                if reply.startswith(b"-"):
                    # Never echo arguments: AUTH carries the password.
                    raise RuntimeError(f"Redis refused {values[0]}")
                return reply

            send(("AUTH", unquote(uri.username), unquote(uri.password)))
            return send(parts)


@pytest.fixture
def owned_tables():
    """One managed table, one live table and two unmanaged tables with identical rows."""
    config = enterprise_config()
    tag = uuid.uuid4().hex[:12]
    names = {kind: f"airbyte_{kind}_{tag}" for kind in ("managed", "live", "unmanaged", "foreign", "unmanaged_index")}
    prefixes = {kind: f"airbyte_it:{kind}:{tag}:" for kind in ("live", "unmanaged", "foreign")}
    managed, live, unmanaged = quote(names["managed"]), quote(names["live"]), quote(names["unmanaged"])
    # Steps run in reverse: SQL unregisters, then FT.DROPINDEX DD removes HASHes.
    cleanup = []

    def clean(strict):
        failures = []
        for step in reversed(cleanup):
            try:
                if isinstance(step, tuple):
                    redis_command(config, *step)
                else:
                    cursor.execute(step)
            except Exception as error:
                failures.append(error)
        if strict and failures:
            raise failures[0]

    with closing(connect(configure(config, ["public"], LIVE))) as connection, closing(connection.cursor()) as cursor:
        try:
            # Connect through the driver first: it initializes its catalog only
            # while the database has no application Search indexes.
            cursor.execute(f"CREATE TABLE {managed} (id BIGINT, label TEXT)")
            cleanup.append(f"DROP TABLE IF EXISTS {managed}")
            cursor.execute(f"INSERT INTO {managed} VALUES (1, 'one'), (2, NULL), (3, 'three')")

            # Live: the application owns the HASHes; the driver owns the index.
            key = prefixes["live"]
            cursor.execute(f"CREATE TABLE redis_live.{live} (id BIGINT, label TEXT) WITH (prefix = '{key}')")
            cleanup.append(f"DROP TABLE IF EXISTS redis_live.{live}")
            cleanup.append(f"DELETE FROM redis_live.{live}")  # DROP keeps live HASHes.
            cursor.execute(f"INSERT INTO redis_live.{live} (__key, id, label) VALUES "
                           f"('{key}1', 1, 'one'), ('{key}2', 2, NULL), ('{key}3', 3, 'three')")

            # Unmanaged registration in public: the application owns HASHes and index.
            cursor.adbc_statement.set_options(**{"adbc.redis.ingest.unmanaged_source": json.dumps(
                {"prefix": prefixes["unmanaged"], "index": names["unmanaged_index"]})})
            cleanup.append(("FT.DROPINDEX", names["unmanaged_index"], "DD"))
            cleanup.append(f"DROP TABLE IF EXISTS {unmanaged}")
            cursor.adbc_ingest(names["unmanaged"], pa.table({
                "__key": [prefixes["unmanaged"] + str(n) for n in (1, 2, 3)],
                "id": pa.array([1, 2, 3], pa.int64()), "label": ["one", None, "three"],
            }), mode="create", db_schema_name="public")
            cursor.adbc_statement.set_options(**{"adbc.redis.ingest.unmanaged_source": ""})

            # Foreign index: created and populated entirely outside the driver.
            redis_command(config, "FT.CREATE", names["foreign"], "ON", "HASH", "PREFIX", "1", prefixes["foreign"],
                          "SCHEMA", "id", "NUMERIC", "label", "TAG")
            cleanup.append(("FT.DROPINDEX", names["foreign"], "DD"))
            for n, label in ((1, "one"), (2, None), (3, "three")):
                redis_command(config, "HSET", prefixes["foreign"] + str(n), "id", n, *(("label", label) if label else ()))
        except BaseException:
            clean(strict=False)  # Keep the setup failure visible.
            raise
        yield config, names, prefixes
        clean(strict=True)


def catalog(source, config, names):
    streams = {stream.name: stream for stream in source.discover(None, config).streams}
    return ConfiguredAirbyteCatalogSerializer.load({"streams": [
        {"stream": {"name": name, "namespace": streams[name].namespace, "json_schema": streams[name].json_schema,
                    "supported_sync_modes": ["full_refresh"]},
         "sync_mode": "full_refresh", "destination_sync_mode": "overwrite"}
        for name in names
    ]})


def rows(source, config, configured):
    return sorted((message.record.data for message in source.read(None, config, configured)), key=lambda row: row["id"])


@pytest.mark.parametrize("kind, schema, options", [
    ("live", "redis_live", LIVE),
    ("unmanaged", "public", None),
    ("foreign", "redis_foreign", FOREIGN),
])
def test_application_owned_table_full_refresh_reads_current_hashes(owned_tables, kind, schema, options):
    base, names, prefixes = owned_tables
    config = configure(base, [schema], options)
    source = SourceRedisAdbc()
    assert source.check(None, config).status == Status.SUCCEEDED
    configured = catalog(source, config, [names[kind]])
    stream = configured.streams[0].stream
    assert stream.namespace == schema
    assert set(stream.json_schema["properties"]) == {"id", "label"}  # The virtual __key is not a column.
    assert rows(source, config, configured) == ROWS
    # A later full refresh observes direct application writes; nothing was copied.
    redis_command(base, "HSET", prefixes[kind] + "1", "label", "changed")
    assert rows(source, config, configured)[0] == {"id": "1", "label": "changed"}


def test_mode_options_select_where_application_owned_tables_appear(owned_tables):
    base, names, _ = owned_tables
    source = SourceRedisAdbc()

    def discovered(schemas, options=None):
        return {stream.name for stream in source.discover(None, configure(base, schemas, options)).streams}

    assert not discovered(["redis_live", "redis_foreign"]) & {names["live"], names["foreign"]}
    assert names["live"] in discovered(["redis_live"], LIVE)
    # Foreign discovery lists every application index, including the registered one.
    assert {names["foreign"], names["unmanaged_index"]} <= discovered(["redis_foreign"], FOREIGN)
    assert {names["managed"], names["unmanaged"]} <= discovered(["public"])


@pytest.mark.parametrize("options", [LIVE, FOREIGN])
def test_shared_snapshot_refuses_mode_options_before_connecting(options):
    config = configure(enterprise_config(), ["public"], options, read_consistency="shared_snapshot")
    status = SourceRedisAdbc().check(None, config)
    assert status.status == Status.FAILED
    assert "managed tables and views only" in status.message


def test_shared_snapshot_refuses_unmanaged_registration_before_any_record(owned_tables):
    base, names, _ = owned_tables
    source = SourceRedisAdbc()
    shared = configure(base, ["public"], read_consistency="shared_snapshot")
    # A bound view may describe the registration (driver #820) yet refuses its
    # SELECT. The managed stream comes first, so a refusal found only at its
    # SELECT would follow managed records.
    for order in ([names["managed"], names["unmanaged"]], [names["unmanaged"], names["managed"]]):
        configured = catalog(source, configure(base, ["public"]), order)
        emitted = []
        with pytest.raises(ConnectorError, match="cannot be read with shared_snapshot; use best_effort"):
            for message in source.read(None, shared, configured):
                emitted.append(message)
        assert emitted == []
    # Shared discovery omits the registration it cannot read, and says so.
    logger = Mock()
    streams = {stream.name: stream for stream in source.discover(logger, shared).streams}
    assert names["managed"] in streams and names["unmanaged"] not in streams
    warning = logger.warning.call_args.args[0] % logger.warning.call_args.args[1:]
    assert "public." + names["unmanaged"] in warning
    best_effort = catalog(source, configure(base, ["public"]), [names["managed"]]).streams[0].stream
    assert streams[names["managed"]].json_schema == best_effort.json_schema
    # A managed table beside the registration still reads in one shared view.
    managed_only = catalog(source, shared, [names["managed"]])
    assert rows(source, shared, managed_only) == ROWS

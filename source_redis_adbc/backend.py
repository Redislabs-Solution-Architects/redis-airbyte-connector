"""The extraction layer is independent of Airbyte and the particular ADBC driver."""

import os
import json
from pathlib import Path
import tempfile
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass

import adbc_driver_manager.dbapi as dbapi
from adbc_driver_manager import NotSupportedError
import jsonschema

from .conversion import ConversionError, batch_records, compatible, schema_to_json


CLIENT_INTEGRATION_OPTION = "adbc.redis.client_integration"


class ConnectorError(RuntimeError):
    """Safe to show to users; never contains raw driver exception text."""


@dataclass(frozen=True)
class Table:
    catalog: str | None
    namespace: str | None
    name: str


def validate_config(config, spec):
    try:
        jsonschema.Draft7Validator(spec).validate(config)
    except jsonschema.ValidationError:
        raise ConnectorError("Invalid connector configuration; check the connection specification.") from None
    if any(not isinstance(value, str) for value in config.get("database_options", {}).values()):
        raise ConnectorError("Database option values must be strings.")
    mode = config.get("connection_type", "redis")
    schemes = ("redis://", "rediss://") if mode == "redis" else ("grpc://", "grpc+tls://", "grpc+tcp://")
    if not config["uri"].startswith(schemes):
        raise ConnectorError("URI scheme does not match the selected connection type.")
    forbidden = {"uri", "driver", "entrypoint", "adbc.connection.autocommit"}
    options = config.get("database_options", {})
    if forbidden.intersection(options) or any(key.startswith("adbc.redis.read_snapshot_") for key in options):
        raise ConnectorError("Database options cannot override connection, transaction or read snapshot settings.")
    if config.get("read_consistency") == "shared_snapshot" and exposes_application_owned_tables(options):
        # A shared view never reads these tables: it does not list live tables
        # and refuses to read unmanaged ones. Fail before connecting rather
        # than discover a catalog without them.
        raise ConnectorError(
            "shared_snapshot reads managed tables and views only. Live tables (adbc.redis.live_tables) and "
            "unmanaged foreign indexes (adbc.redis.foreign_indexes_mode=unmanaged) are outside shared snapshots "
            "and require best_effort."
        )
    if mode == "flight_sql" and config.get("read_consistency") == "shared_snapshot":
        if not config["uri"].startswith("grpc+tls://"):
            raise ConnectorError("Flight SQL shared snapshots require authenticated verified TLS.")
        reserved = ("adbc.flight.sql.session.", "adbc.flight.sql.rpc.call_header.")
        if (any(key.startswith(reserved) for key in options) or
                options.get("adbc.flight.sql.rpc.with_cookie_middleware", "true") != "true" or
                options.get("adbc.flight.sql.client_option.tls_skip_verify", "false") != "false"):
            raise ConnectorError("Flight SQL shared snapshot options cannot override session, header or TLS safety settings.")


def exposes_application_owned_tables(options):
    """Whether driver options enable tables whose HASHes the application owns."""
    # The driver accepts exactly these values; anything else fails at connect.
    return options.get("adbc.redis.live_tables") == "true" or (
        options.get("adbc.redis.foreign_indexes") == "true"
        and options.get("adbc.redis.foreign_indexes_mode") == "unmanaged"
    )


def connect(config):
    certificate = config.get("tls_ca_certificate")
    if not certificate:
        return _connect(config)
    options = dict(config.get("database_options", {}))
    if (config.get("connection_type", "redis") != "redis" or
            not config["uri"].startswith("rediss://") or "adbc.redis.tls_ca_file" in options):
        raise ConnectorError("Inline Redis CA certificates require rediss:// and cannot be combined with a CA file.")
    directory = tempfile.TemporaryDirectory(prefix="redis-airbyte-ca-")
    try:
        path = Path(directory.name) / "ca.pem"
        path.write_text(certificate)
        path.chmod(0o600)
        options["adbc.redis.tls_ca_file"] = str(path)
        connection = _connect({**config, "database_options": options})
    except BaseException:
        directory.cleanup()
        raise
    return _CertificateConnection(connection, directory)


class _CertificateConnection:
    """Keep the private CA file available until all native handles are closed."""

    def __init__(self, connection, directory):
        self.connection = connection
        self.directory = directory

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def close(self):
        try:
            self.connection.close()
        finally:
            self.directory.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def _connect(config):
    options = dict(config.get("database_options", {}))
    if config.get("connection_type", "redis") == "flight_sql":
        from adbc_driver_flightsql import dbapi as flight

        if config.get("read_consistency") == "shared_snapshot":
            if not config["uri"].startswith("grpc+tls://"):
                raise ConnectorError("Flight SQL shared snapshots require authenticated verified TLS.")
            options["adbc.flight.sql.rpc.with_cookie_middleware"] = "true"
        return flight.connect(config["uri"], db_kwargs=options, autocommit=True)
    # Keep the connector's public schema and opt-in live visibility independent
    # of the native driver's SQL defaults.
    options.setdefault("adbc.redis.default_schema", "public")
    options.setdefault("adbc.redis.schema_ownership", "managed")
    options.setdefault("adbc.redis.live_tables", "false")
    options.update({
        "uri": config["uri"],
        "adbc.redis.stream_results": "true",
        "adbc.redis.stream_batch_rows": str(config.get("batch_size", 1024)),
    })
    native = {"driver": driver_path(), "entrypoint": "AdbcDriverRedisInit", "autocommit": True}
    try:
        return dbapi.connect(
            **native, db_kwargs={CLIENT_INTEGRATION_OPTION: "airbyte", **options},
        )
    except NotSupportedError as error:
        # Older drivers reject the option during database initialization, before dialing Redis.
        if CLIENT_INTEGRATION_OPTION in options or not str(error).endswith(
            f"Unknown database option '{CLIENT_INTEGRATION_OPTION}'"
        ):
            raise
        return dbapi.connect(**native, db_kwargs=options)


def driver_path():
    override = os.environ.get("REDIS_ADBC_LIBRARY")
    if override:
        return override
    for name in ("libadbc_driver_redis.so", "libadbc_driver_redis.dylib", "adbc_driver_redis.dll"):
        path = Path(__file__).with_name(name)
        if path.is_file():
            return str(path)
    raise ConnectorError(
        "Redis native library is missing. Install a supported platform wheel or set "
        "REDIS_ADBC_LIBRARY to a built Redis ADBC library."
    )


class AdbcBackend:
    def __init__(self, config, connect_fn=connect):
        self.config = config
        self.connect_fn = connect_fn

    @contextmanager
    def connection(self):
        try:
            with closing(self.connect_fn(self.config)) as connection:
                with self.read_snapshot(connection):
                    yield connection
        except (ConnectorError, ConversionError):
            raise
        except Exception as error:
            # ADBC diagnostics can include credentials, option values and URIs.
            if isinstance(error, dbapi.NotSupportedError) and self.config.get("read_consistency") == "shared_snapshot":
                # Unmanaged registrations can sit beside managed tables in any schema.
                raise ConnectorError(
                    "The driver does not support this read in a shared snapshot. Live and unmanaged tables cannot "
                    "be read with shared_snapshot; use best_effort, or rediscover to omit them. Driver diagnostics "
                    "were withheld to protect credentials."
                ) from None
            raise ConnectorError("ADBC operation failed. Verify connectivity, permissions, Search support and schema; driver diagnostics were withheld to protect credentials.") from None

    @contextmanager
    def read_snapshot(self, connection):
        if self.config.get("read_consistency") != "shared_snapshot":
            yield
            return
        if self.config.get("connection_type", "redis") == "flight_sql":
            with self.flight_read_snapshot(connection):
                yield
            return
        options = connection.adbc_connection
        try:
            try:
                options.set_options(**{
                    "adbc.redis.read_snapshot_retention_ms": self.config.get("snapshot_retention_ms", 900000),
                })
                # Successful acquisition is the capability probe, including for
                # custom REDIS_ADBC_LIBRARY overrides. Never downgrade or retry.
                options.set_options(**{"adbc.redis.read_snapshot_action": "acquire"})
            except Exception:
                raise ConnectorError(
                    "Could not acquire the required shared snapshot. Use Redis ADBC v0.0.24 "
                    "or a compatible newer library, protocol-17 managed storage and sufficient "
                    "snapshot permissions/capacity. Driver diagnostics were withheld to protect credentials."
                ) from None
            yield
        except BaseException:
            # Close/failure must retain the original error, even if release also
            # fails. Connection close and server lease expiry remain fallbacks.
            with suppress(Exception):
                options.set_options(**{"adbc.redis.read_snapshot_action": "release"})
            raise
        else:
            options.set_options(**{"adbc.redis.read_snapshot_action": "release"})

    @contextmanager
    def flight_read_snapshot(self, connection):
        options = connection.adbc_connection
        session = "adbc.flight.sql.session.option."
        guard = "adbc.flight.sql.rpc.call_header.x-redis-read-snapshot"
        try:
            try:
                if options.get_option(session + "redis.read_snapshot_protocol") != "1":
                    raise ConnectorError("Unsupported Flight SQL snapshot protocol.")
                options.set_options(**{session + "redis.read_snapshot": json.dumps({
                    "action": "acquire",
                    "retention_ms": self.config.get("snapshot_retention_ms", 900000),
                })})
                status = json.loads(options.get_option(session + "redis.read_snapshot_status"))
                if status.get("state") != "active" or not status.get("handle"):
                    raise ConnectorError("Flight SQL snapshot acquisition did not succeed.")
                options.set_options(**{guard: status["handle"]})
            except Exception:
                raise ConnectorError(
                    "Could not acquire the required Flight SQL shared snapshot. Use an authenticated "
                    "TLS gateway supporting snapshot protocol 1 and sufficient snapshot permissions/capacity. "
                    "Driver diagnostics were withheld to protect credentials."
                ) from None
            yield
        except BaseException:
            with suppress(Exception):
                options.set_options(**{session + "redis.read_snapshot": '{"action":"release"}'})
            raise
        else:
            # Keep the guard until close. Release after all Arrow readers close;
            # errors fail the sync and must never downgrade to live reads.
            options.set_options(**{session + "redis.read_snapshot": '{"action":"release"}'})

    @contextmanager
    def query(self, connection, sql):
        with closing(connection.cursor()) as cursor:
            complete = False
            try:
                cursor.execute(sql)
                with closing(cursor.fetch_record_batch()) as reader:
                    yield reader
                    complete = True
            finally:
                if not complete:
                    with suppress(Exception):
                        cursor.adbc_cancel()

    def tables(self, connection):
        schemas = self.config.get("schemas", ["public"])
        wanted_catalog = self.config.get("catalog")
        result = {}
        with closing(connection.adbc_get_objects(depth="tables")) as reader:
            for batch in reader:
                for catalog in batch.to_pylist():
                    cat = catalog["catalog_name"]
                    if wanted_catalog is not None and cat != wanted_catalog:
                        continue
                    for schema in catalog["catalog_db_schemas"] or []:
                        namespace = schema["db_schema_name"]
                        if (namespace or "") not in schemas:
                            continue
                        for table in schema["db_schema_tables"] or []:
                            if table["table_type"].upper() not in ("TABLE", "BASE TABLE", "VIEW", "MATERIALIZED VIEW"):
                                continue
                            obj = Table(cat, namespace, table["table_name"])
                            key = (namespace, obj.name)
                            if key in result:
                                raise ConnectorError("Ambiguous stream names across catalogs; configure an exact catalog.")
                            result[key] = obj
        return result

    def schema(self, connection, table):
        return connection.adbc_get_table_schema(table.name, catalog_filter=table.catalog, db_schema_filter=table.namespace)

    def plans_shared_reads(self):
        """Whether to plan every SELECT in the bound view before any record.

        A native shared view can list and describe tables that it refuses to
        read, such as unmanaged registrations. ExecuteSchema plans a SELECT
        and refuses those tables in the same way, without reading any rows.
        Flight SQL keeps the gateway's own behavior: its statement schema
        request has not been validated inside a session's snapshot binding.
        """
        return (self.config.get("read_consistency") == "shared_snapshot" and
                self.config.get("connection_type", "redis") == "redis")

    def plan(self, connection, sql):
        with closing(connection.cursor()) as cursor:
            # LIMIT 0 still refuses tables the view cannot read. From v0.0.33 a row-returning
            # plan also refuses value-dependent NUMERIC columns, which only the rows can type.
            cursor.adbc_execute_schema(sql + " LIMIT 0")

    def check(self):
        with self.connection() as connection:
            with self.query(connection, "SELECT 1") as reader:
                for _ in reader:
                    pass
            # Also exercise Search-backed metadata, rather than only SELECT 1.
            self.tables(connection)

    def discover(self, logger=None):
        with self.connection() as connection:
            streams = []
            omitted = []
            for table in self.tables(connection).values():
                try:
                    schema = self.schema(connection, table)
                    if self.plans_shared_reads():
                        self.plan(connection, select(table, schema))
                except dbapi.NotSupportedError:
                    if not self.plans_shared_reads():
                        raise
                    # The bound view lists this table but cannot read it.
                    # Offer only streams that a shared read can complete.
                    omitted.append(table)
                    continue
                streams.append((table, schema_to_json(schema)))
            if omitted and logger is not None:
                logger.warning(
                    "shared_snapshot discovery omitted %d table(s) that a shared snapshot cannot read, such as "
                    "unmanaged tables: %s. Use best_effort to read them.",
                    len(omitted), ", ".join(".".join(filter(None, (t.namespace, t.name))) for t in omitted))
            return streams

    def read(self, selections):
        with self.connection() as connection:
            tables = self.tables(connection)
            # Validate all selected streams before emitting any records.
            plans = []
            seen = set()
            for namespace, name, selected in selections:
                key = (namespace, name)
                if key in seen or key not in tables:
                    raise ConnectorError("Selected stream is missing or duplicated; rediscover the catalog.")
                seen.add(key)
                table = tables[key]
                schema = self.schema(connection, table)
                properties = schema_to_json(schema)["properties"]
                if not selected or any(field not in properties for field in selected):
                    raise ConnectorError("Selected fields are empty or missing; rediscover the catalog.")
                if any(selected[field] != properties[field] for field in selected):
                    raise ConnectorError("Selected field schema changed; rediscover the catalog.")
                # Preserve source order and push down only the selected columns.
                fields = [field for field in schema if field.name in selected]
                sql = select(table, fields)
                if self.plans_shared_reads():
                    # A described table can still refuse its SELECT. Planning
                    # refuses it here, before the first record of any stream.
                    self.plan(connection, sql)
                plans.append((table, fields, sql))
            for table, fields, sql in plans:
                with self.query(connection, sql) as reader:
                    if (reader.schema.names != [f.name for f in fields] or
                            not all(compatible(f.type, column.type) for f, column in zip(fields, reader.schema))):
                        raise ConnectorError("Query schema changed; rediscover the catalog.")
                    for batch in reader:
                        for record in batch_records(batch):
                            yield table, record


def select(table, fields):
    target = ".".join(quote(part) for part in (table.catalog, table.namespace, table.name) if part)
    return f"SELECT {', '.join(quote(f.name) for f in fields)} FROM {target}"


def quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'

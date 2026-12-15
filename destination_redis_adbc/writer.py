"""Autocommit writes with bounded buffering and staged full-refresh promotion."""

import json
import logging
import tempfile
import uuid
from contextlib import closing, suppress
from dataclasses import dataclass, field

import adbc_driver_manager.dbapi as dbapi
import pyarrow as pa
from airbyte_cdk.models import DestinationSyncMode, Type

from source_redis_adbc.backend import AdbcBackend, ConnectorError, quote

from .conversion import RecordConverter
from .protocol import load_message, validate_state

logger = logging.getLogger("airbyte.destination_redis_adbc")

FLEX_OPTION = "adbc.redis.flex"
FLEX_OVERWRITE_REFUSAL = (
    "Overwrite is unsupported in Redis Flex mode ({}) because promoting staged tables requires ALTER TABLE "
    "RENAME, which Flex mode rejects. Use Append. No tables were changed."
)


def flex_mode(config):
    # An explicit "true" forces Flex mode, so refuse before connecting.
    return config.get("database_options", {}).get(FLEX_OPTION) == "true"


def detected_flex(connection):
    """Whether the connection uses Flex mode, including when the driver detected it."""
    try:
        # From v0.0.33 the default "auto" probes Search at connect; this reports the result.
        return connection.adbc_connection.get_option(FLEX_OPTION) == "true"
    except dbapi.ProgrammingError:
        # Earlier drivers do not report the option; flex_mode already checked the configured value.
        return False


@dataclass
class Plan:
    key: tuple
    namespace: str
    name: str
    converter: RecordConverter
    overwrite: bool
    work_name: str
    backup_name: str
    source: dict = field(default_factory=dict)
    existed: bool = False
    prepared: bool = False
    promoted: bool = False
    backup_exists: bool = False
    cleanup_safe: bool = True
    rows: list = field(default_factory=list)

    def target(self, name=None):
        return f"{quote(self.namespace)}.{quote(name or self.name)}"


def plans_for(config, catalog):
    plans = {}
    targets = set()
    sources = {}
    for source in config.get("table_sources", []):
        target = (source["schema"], source["table"])
        if target in sources:
            raise ConnectorError("Duplicate table_sources target.")
        sources[target] = source
    for configured in catalog.streams:
        stream = configured.stream
        key = (stream.namespace or None, stream.name)
        namespace = (
            stream.namespace
            if config.get("use_stream_namespace") and stream.namespace
            else config.get("schema", "airbyte")
        )
        if not stream.name or namespace.startswith("pg_") or namespace in ("information_schema", "redis_foreign"):
            raise ConnectorError("Destination system schemas and empty stream names are unsupported.")
        if key in plans or (namespace, stream.name) in targets:
            raise ConnectorError(
                "Duplicate destination stream or target; use separate namespaces to prevent collisions."
            )
        if configured.destination_sync_mode not in (DestinationSyncMode.append, DestinationSyncMode.overwrite):
            raise ConnectorError(
                "Only Append and Overwrite destination modes are supported; deduplication and CDC are unsupported."
            )
        overwrite = configured.destination_sync_mode == DestinationSyncMode.overwrite
        if overwrite and flex_mode(config):
            # Promotion renames tables. Flex mode rejects ALTER TABLE, and its
            # rename_rekey row copy is unvalidated here, so refuse before any
            # connection, table or record rather than after a full load.
            raise ConnectorError(FLEX_OVERWRITE_REFUSAL.format("adbc.redis.flex=true"))
        source = sources.get((namespace, stream.name), {})
        if source:
            if source.get("mode") not in ("live", "unmanaged") or not source.get("prefix"):
                raise ConnectorError("Table sources require live/unmanaged mode and a nonempty dedicated prefix.")
            if overwrite:
                raise ConnectorError("Live and unmanaged destinations support Append only.")
            if source["mode"] == "live" and namespace != "redis_live":
                raise ConnectorError("Live destinations require the redis_live schema.")
            if source["mode"] == "unmanaged" and (not source.get("index") or not source.get("key_field")):
                raise ConnectorError("Unmanaged destinations require index and key_field.")
            if source.get("key_field"):
                key_schema = stream.json_schema.get("properties", {}).get(source["key_field"], {})
                if key_schema.get("type") != "string" or key_schema.get("format") or key_schema.get("contentEncoding"):
                    raise ConnectorError("key_field must name a plain string field in the stream schema.")
        elif namespace == "redis_live":
            raise ConnectorError("redis_live destinations require an explicit table_sources entry.")
        token = uuid.uuid4().hex
        plans[key] = Plan(
            key,
            namespace,
            stream.name,
            RecordConverter(stream.json_schema),
            overwrite,
            f"airbyte_stage_{token}" if overwrite else stream.name,
            f"airbyte_backup_{token}",
            source=source,
        )
        targets.add((namespace, stream.name))
    return plans


class RedisWriter:
    def __init__(self, config, backend_factory=AdbcBackend):
        self.config = config
        self.backend_factory = backend_factory

    def write(self, catalog, messages):
        plans = plans_for(self.config, catalog)
        options = dict(self.config.get("database_options", {}))
        if any(p.source.get("mode") == "live" for p in plans.values()):
            options["adbc.redis.live_tables"] = "true"
        backend = self.backend_factory({**self.config, "database_options": options,
                                        "schemas": sorted({p.namespace for p in plans.values()})})
        deferred = any(p.overwrite for p in plans.values())
        buffered_rows = buffered_bytes = state_bytes = 0
        with (
            backend.connection() as connection,
            closing(connection.cursor()) as cursor,
            tempfile.TemporaryFile(mode="w+t") as states,
        ):
            try:
                if deferred and detected_flex(connection):
                    # Refuse before any table or input message, as for an explicit option.
                    raise ConnectorError(FLEX_OVERWRITE_REFUSAL.format("detected by the driver"))
                existing = backend.tables(connection)
                # Fail mismatched append schemas before creating any tables.
                for plan in plans.values():
                    key = (plan.namespace, plan.name)
                    plan.existed = key in existing
                    if plan.existed and not plan.overwrite:
                        actual = backend.schema(connection, existing[key])
                        expected = plan.converter.arrow_schema
                        if {f.name: f.type for f in actual} != {f.name: f.type for f in expected}:
                            raise ConnectorError(
                                "Append target schema differs from the catalog; schema evolution requires an explicit migration."
                            )
                for plan in plans.values():
                    self._source_options(cursor, plan)
                    if plan.namespace != "redis_live":
                        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {quote(plan.namespace)}")
                    # Mark before ingest so a failed create still cleans its staging table.
                    plan.prepared = True
                    cursor.adbc_ingest(
                        plan.work_name,
                        pa.RecordBatch.from_pylist([], schema=self._ingest_schema(plan)),
                        mode="create" if plan.overwrite else "create_append",
                        db_schema_name=plan.namespace,
                    )

                def flush():
                    nonlocal buffered_rows, buffered_bytes
                    for plan in plans.values():
                        if plan.rows:
                            self._source_options(cursor, plan)
                            batch = pa.RecordBatch.from_pylist(plan.rows, schema=self._ingest_schema(plan))
                            count = cursor.adbc_ingest(
                                plan.work_name, batch, mode="append", db_schema_name=plan.namespace
                            )
                            if count != batch.num_rows:
                                raise ConnectorError(
                                    "Redis bulk ingest did not confirm the complete batch; state was not acknowledged."
                                )
                            plan.rows.clear()
                    buffered_rows = buffered_bytes = 0

                for message in messages:
                    if message.type == Type.RECORD:
                        record = message.record
                        key = (record.namespace or None, record.stream)
                        if key not in plans:
                            raise ConnectorError("Received a record for an unconfigured stream.")
                        try:
                            size = len(json.dumps(record.data, ensure_ascii=False, allow_nan=False).encode("utf-8"))
                        except Exception:
                            raise ConnectorError("A destination record is not valid finite JSON.") from None
                        if size > self.config.get("max_record_bytes", 10 * 1024 * 1024):
                            raise ConnectorError("A destination record exceeds max_record_bytes.")
                        if buffered_rows and buffered_bytes + size > self.config.get("max_batch_bytes", 1024 * 1024):
                            flush()
                        plan = plans[key]
                        row = plan.converter.record(record.data)
                        if key_field := plan.source.get("key_field"):
                            value = row.get(key_field)
                            if not isinstance(value, str) or not value.startswith(plan.source["prefix"]):
                                raise ConnectorError("Destination key must be a non-null string within the configured prefix.")
                            row["__key"] = value
                        plan.rows.append(row)
                        buffered_rows += 1
                        buffered_bytes += size
                        if buffered_rows >= self.config.get("batch_size", 1024) or buffered_bytes >= self.config.get(
                            "max_batch_bytes", 1024 * 1024
                        ):
                            flush()
                    elif message.type == Type.STATE:
                        validate_state(message.state)
                        flush()
                        if deferred:
                            from .protocol import message_to_json

                            wire = message_to_json(message) + "\n"
                            state_bytes += len(wire.encode("utf-8"))
                            if state_bytes > self.config.get("max_state_bytes", 16 * 1024 * 1024):
                                raise ConnectorError(
                                    "Deferred Overwrite state exceeds max_state_bytes; no state was acknowledged."
                                )
                            states.write(wire)
                        else:
                            yield message
                    elif message.type == Type.TRACE and message.trace and message.trace.type.value == "ERROR":
                        raise ConnectorError(
                            "The source reported an error; the destination will not finalize Overwrite."
                        )
                    elif (
                        message.type == Type.TRACE and message.trace
                        and message.trace.type.value == "STREAM_STATUS"
                        and message.trace.stream_status
                        and message.trace.stream_status.status.value == "INCOMPLETE"
                    ):
                        raise ConnectorError(
                            "The source reported an incomplete stream; the destination will not finalize Overwrite."
                        )
                    elif message.type not in (Type.LOG, Type.TRACE):
                        raise ConnectorError("Unsupported input message type for the Redis destination.")
                flush()
                self._promote(cursor, list(plans.values()), lambda: backend.tables(connection))
                if deferred:
                    states.seek(0)
                    for line in states:
                        yield load_message(json.loads(line))
            finally:
                # Best effort cancellation/cleanup must not replace the primary error.
                with suppress(Exception):
                    cursor.adbc_cancel()
                for plan in plans.values():
                    if plan.overwrite and plan.prepared and not plan.promoted and plan.cleanup_safe:
                        with suppress(Exception):
                            cursor.execute(f"DROP TABLE IF EXISTS {plan.target(plan.work_name)}")

    @staticmethod
    def _ingest_schema(plan):
        schema = plan.converter.arrow_schema
        return schema.append(pa.field("__key", pa.string(), nullable=False)) if plan.source.get("key_field") else schema

    @staticmethod
    def _source_options(cursor, plan):
        if not plan.source:
            cursor.adbc_statement.set_options(**{
                "adbc.redis.ingest.live_source": "", "adbc.redis.ingest.unmanaged_source": ""})
            return
        mode = plan.source["mode"]
        settings = {key: value for key, value in plan.source.items() if key in ("prefix", "index")}
        if "encodings" in plan.source:
            encodings = plan.source["encodings"]
            if len({item["column"] for item in encodings}) != len(encodings):
                raise ConnectorError("Duplicate source encoding column.")
            settings["encodings"] = {item["column"]: item["encoding"] for item in encodings}
        cursor.adbc_statement.set_options(**{
            "adbc.redis.ingest.live_source": json.dumps(settings) if mode == "live" else "",
            "adbc.redis.ingest.unmanaged_source": json.dumps(settings) if mode == "unmanaged" else "",
        })

    @staticmethod
    def _promote(cursor, plans, tables):
        overwrites = [p for p in plans if p.overwrite]
        # Once renames begin, cleanup requires positively established recovery.
        for plan in overwrites:
            plan.cleanup_safe = False

        def layout(plan):
            present = tables()
            return frozenset(
                name for name in (plan.name, plan.work_name, plan.backup_name)
                if (plan.namespace, name) in present
            )

        def expected(plan):
            return frozenset(
                ([plan.name] if plan.promoted or (plan.existed and not plan.backup_exists) else [])
                + ([] if plan.promoted else [plan.work_name])
                + ([plan.backup_name] if plan.backup_exists else [])
            )

        def rename(plan, source, target, attribute, value, recovering=False):
            # UUID staging/backup names and an exclusive writer let the observed
            # layout identify the two tables, even when their schemas are equal.
            before = expected(plan)
            after = (before - {source}) | {target}
            if source not in before or target in before or layout(plan) != before:
                raise ConnectorError("Overwrite table layout changed unexpectedly.")
            try:
                cursor.execute(f"ALTER TABLE {plan.target(source)} RENAME TO {quote(target)}")
            except BaseException:
                observed = layout(plan)
                if observed == after:
                    setattr(plan, attribute, value)
                    if recovering:
                        return
                elif observed != before:
                    raise ConnectorError("Overwrite rename outcome could not be established.") from None
                raise
            setattr(plan, attribute, value)

        try:
            for plan in overwrites:
                if plan.existed:
                    rename(plan, plan.name, plan.backup_name, "backup_exists", True)
                rename(plan, plan.work_name, plan.name, "promoted", True)
        except BaseException:
            recovery_failed = False
            for plan in reversed(overwrites):
                try:
                    if layout(plan) != expected(plan):
                        raise ConnectorError("Overwrite recovery table layout is uncertain.")
                    if plan.promoted:
                        rename(plan, plan.name, plan.work_name, "promoted", False, recovering=True)
                    if plan.backup_exists:
                        rename(plan, plan.backup_name, plan.name, "backup_exists", False, recovering=True)
                    plan.cleanup_safe = True
                except BaseException:
                    recovery_failed = True
            if recovery_failed:
                raise ConnectorError(
                    "Overwrite recovery was incomplete or its outcome is uncertain; no pending STATE was acknowledged. "
                    "Automatic cleanup was disabled for affected tables. Stop writers and inspect the configured targets, "
                    "airbyte_backup_* and airbyte_stage_* tables in the destination schema; preserve both previous and "
                    "staged data and restore the intended target names before retrying. Driver diagnostics were withheld."
                ) from None
            raise
        for plan in overwrites:
            if plan.backup_exists:
                try:
                    cursor.execute(f"DROP TABLE {plan.target(plan.backup_name)}")
                    plan.backup_exists = False
                except Exception:
                    logger.warning(
                        "Overwrite succeeded; an airbyte_backup_* table requires cleanup in the destination schema."
                    )

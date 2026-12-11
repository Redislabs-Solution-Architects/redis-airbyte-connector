# Source consistency and shared snapshots

The source integrates the native reusable read view released by
[driver #365](https://github.com/redis/redis-adbc-driver/issues/365) in
[v0.0.24](https://github.com/redis/redis-adbc-driver/releases/tag/v0.0.24). The bundled
driver is now [v0.0.37](https://github.com/redis/redis-adbc-driver/releases/tag/v0.0.37),
pinned to `f6de22047c650e62130c70a86cb414978bb5fec6`. This supersedes the November 2
feasibility record: the driver now provides both atomic statement snapshots and
an explicit connection-scoped shared view. The original connector request was
[#12](https://github.com/Redislabs-Solution-Architects/redis-airbyte-connector/issues/12).

## Configuration and lifecycle

| Configuration | Direct Redis ADBC | Flight SQL |
| --- | --- | --- |
| Omitted or `read_consistency: best_effort` | Ordinary atomic statement snapshots; different tables may use different generations | Existing gateway behavior; no shared-view guarantee |
| `read_consistency: shared_snapshot` | One managed catalog generation for the complete attempt | One gateway-owned native generation; requires authenticated TLS and snapshot protocol 1 |

For shared mode, every check, discover or read request opens a dedicated native
connection, sets `adbc.redis.read_snapshot_retention_ms`, and successfully acquires
`adbc.redis.read_snapshot_action=acquire` before any query or metadata call.
Successful acquisition is the capability probe for custom library overrides too.
Unsupported libraries fail with a sanitized error; the connector never downgrades.

Read rediscovers metadata and validates **all** selected schemas inside its own
binding before emitting its first record. An earlier discover request has a
different view. A changed catalog can therefore require rediscovery before the
read begins. GetObjects, GetTableSchema and every subsequent SELECT use the same
connection. Queries and Arrow batches are consumed sequentially; there are no
parallel connections, exported handles or partition workers in this mode.

After readers and cursors close, the connector releases the binding in a finally
path and closes the connection. Failure and generator close/cancellation also
attempt release; cleanup failure does not replace the original read error.
Release errors on otherwise successful completion fail the attempt. Connection
close and server lease expiry provide cleanup fallbacks.

`snapshot_retention_ms` is a fixed lifetime from acquisition, including metadata
planning and streamed consumption: 120000–3600000 milliseconds, default 900000.
It cannot be extended. The driver renews its two-minute lease every 30 seconds
only within that deadline. Process death stops renewal; normal later activity
can collect abandoned pins after lease expiry. An idle server need not delete
retired storage immediately. Individual SELECT deadlines still apply.

Connection snapshot options cannot be supplied in `database_options`; use the
source settings instead. Configuration validation rejects attempts to override
the lifecycle through driver database options.

### Live and unmanaged tables

Shared mode reads managed tables and views only. The view versions managed
data, and live and unmanaged tables read application-owned HASHes outside it.
Read [live and unmanaged tables](https://github.com/Redislabs-Solution-Architects/redis-airbyte-connector#live-and-unmanaged-tables)
with `best_effort`.

Configuration validation refuses shared mode with `adbc.redis.live_tables=true`
or with `adbc.redis.foreign_indexes=true` plus
`adbc.redis.foreign_indexes_mode=unmanaged`, before connecting. Neither option
can add a readable stream. A shared view does not list live tables, and every
table that the unmanaged foreign-index mode adds is unmanaged.

An unmanaged registration in an ordinary schema cannot be detected from
configuration, and drivers differ on where they refuse it inside a shared view.
Drivers without
[driver #820](https://github.com/redis/redis-adbc-driver/pull/820) refuse its
GetTableSchema. #820, which fixed
[#813](https://github.com/redis/redis-adbc-driver/issues/813) and
[#814](https://github.com/redis/redis-adbc-driver/issues/814), lists and describes
it but still refuses SELECT and ExecuteSchema with NOT_IMPLEMENTED. #820 also
stops failing GetObjects with live tables enabled: it leaves live tables
unlisted. The direct Redis ADBC source behaves the same with either driver:

- Discover lists only tables whose full-column SELECT the bound view can plan.
  For each listed table, it reads the schema, then plans that SELECT with
  ExecuteSchema, which reads no rows. A table refused with NOT_IMPLEMENTED at
  either step is omitted, and a warning names it. Other failures still fail
  discovery.
- Read plans every selected stream's SELECT with ExecuteSchema while it
  validates the catalog, before the first query runs. A refusal fails the attempt
  before any record of any stream is emitted, so a managed stream listed first
  cannot emit records ahead of it. The connector reports it as unsupported in a
  shared snapshot, and driver text is still withheld. The plan is the SELECT
  that is later executed, with `LIMIT 0` added.

Planning adds `LIMIT 0` because the type of a value-dependent NUMERIC column,
such as a decimal division in a view, comes from the rows. Drivers with
[driver #832](https://github.com/redis/redis-adbc-driver/pull/832) refuse such a
column in ExecuteSchema when the statement can return rows, but still describe
a statement that cannot. With `LIMIT 0`, discovery still lists such a view, and
live and unmanaged tables are still refused.

The rows of such a column have the precision and scale of their values, not the
fallback `decimal256(76,16)` that GetTableSchema and a `LIMIT 0` plan report. In
any read mode, the source accepts a decimal column whose precision or scale
differs from the discovered one, since every decimal is emitted as an exact
string. Every other column must keep its discovered name, order and type.

The source does not plan reads in advance over Flight SQL. It validates each
selected schema with GetTableSchema only, so the gateway's bundled driver
decides. A gateway driver that refuses the schema fails before any record. One
that describes unmanaged registrations, as #820 does, lists them in discovery.
A read that selects one can then fail at its SELECT after earlier streams have
emitted records. Keep unmanaged registrations out of the schemas that a Flight
SQL shared source lists.

## Guarantee and limits

The boundary is one published managed catalog generation and its protocol-17
storage in one Redis hash slot. Managed values, schemas and SQL view definitions
are pinned together across supported DML/DDL, TRUNCATE/DROP and compaction.
This is not a coordinated snapshot of independently distributed shards; that
remains [driver #340](https://github.com/redis/redis-adbc-driver/issues/340).

Imported managed copies retain their captured values and provenance. Their
earlier application HASH/index capture remains weaker; later external source TTL
expiry does not expire a managed copy. Mutating/expiring/evicting driver-owned
rows, metadata or indexes outside the protocol is unsupported. Use noeviction,
Search, RESP3 and the documented command/key permissions. Read-only SQL clients
still need permission for snapshot control writes. Current SQL grants and Redis
ACLs apply; snapshots do not preserve revoked row-access rights or retract
already fetched data. Volatile expressions and live server information are not
frozen catalog data. Temporary objects are not supported by the binding.

The driver's existing limits include 128 catalog pins, 16 catalog generations
and bounded control, row and stream resources. Retaining old roots can consume
Redis capacity or backpressure writers. Expiry, lost authority, unavailable
storage and capacity refusal fail explicitly. No partial successful extraction,
replacement view, hidden fresh connection or automatic SQL/input replay is used.

Already emitted records remain provisional until the entire attempt succeeds.
After failure, discard the failed attempt and restart full refresh with a new
connection/view and fresh metadata validation. No durable source checkpoint or
cross-attempt replay is implemented. Append retries can duplicate records;
destination Overwrite does not establish exactly-once delivery.

## Driver upgrade and transport requirements

Both connector images and platform wheels bundle the pinned driver. Source
installs/overrides must supply v0.0.24 or a compatible newer library that passes
acquisition. Installing the separate `adbc-driver-redis` package does not change
the library resolved by this connector's `driver_path`.

The upgraded driver rejects legacy catalogs and has no in-place migration path.
Use a fresh isolated driver database or an explicitly supported managed import
alongside application-owned data without legacy driver metadata. Preserve a
verified backup and previous deployment before changing versions; replacing
binaries does not undo stored data/metadata changes. This applies to both source
and destination. Native macOS artifacts now require macOS 15+ on ARM64; Linux
connector builds retain their Bookworm/glibc 2.36 baseline and use Go 1.27.3.

Flight SQL shared mode uses the gateway's session-scoped protocol 1. The connector
requires `grpc+tls://`, enables cookie middleware, probes the protocol, acquires
before discovery, validates an active status, and installs the owned attempt
handle. Release occurs after all readers close, including error and generator
cleanup. Failed/expired/lost state never switches to another connection or live
reads. Session/header overrides and disabled certificate verification are refused.
No cross-replica or durable reconnect/resume is supported. A native driver upgrade
alone cannot provide this gateway contract.

Configure Flight username/password and a trusted CA through `database_options`;
`adbc.flight.sql.client_option.tls_root_certs` accepts the CA PEM. This does not
change the bundled native library. See the [gateway contract](https://github.com/redis/redis-apache-arrow-flight/blob/main/docs/shared-read-snapshots.md)
and this change's [transport qualification](flight-snapshot-validation.md).

See the pinned [upstream API and lifecycle contract](https://github.com/redis/redis-adbc-driver/blob/v0.0.37/docs/shared-read-snapshots.md)
for authority, resource, unsupported-operation and storage details.

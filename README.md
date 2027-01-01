# datafusion-postgres

[![Crates.io Version][crates-badge]][crates-url]
[![Docs.rs Version][docs-badge]][docs-url]

[crates-badge]: https://img.shields.io/crates/v/datafusion-postgres?label=datafusion-postgres
[crates-url]: https://crates.io/crates/datafusion-postgres
[docs-badge]: https://img.shields.io/docsrs/datafusion-postgres
[docs-url]: https://docs.rs/datafusion-postgres/latest/datafusion_postgres

A PostgreSQL-compatible server frontend for [Apache
DataFusion](https://datafusion.apache.org). Available as both a library and CLI
tool.

Built on [pgwire](https://github.com/sunng87/pgwire) to provide PostgreSQL wire
protocol compatibility for analytical workloads. It was originally an example of
the [pgwire](https://github.com/sunng87/pgwire) project.

## Scope of the Project

- `datafusion-postgres`: Postgres frontend for datafusion, as a library.
  - Serving Datafusion `SessionContext` with pgwire library
  - Customizible/Optional authentication and Permission control
- `datafusion-pg-catalog`: A Postgres compatible `pg_catalog` schema and
  functions for datafusion backend.
- `arrow-pg`: A data type mapping, encoding/decoding library for arrow and
  postgres(pgwire) data types.
- `datafusion-postgres-cli`: A cli tool starts a postgres compatible server for
  datafusion supported file formats, just like python's `SimpleHTTPServer`.

## Supported Database Clients

- Database Clients
  - [x] psql
  - [x] DBeaver
  - [x] pgcli
  - [x] VSCode SQLTools
  - [ ] Intellij Datagrip
- BI & Visualization
  - [x] Metabase
  - [ ] PowerBI
  - [x] Grafana

With `setup_pg_catalog`, clients can discover tables and columns through the
PostgreSQL catalogs. `SET search_path` affects `SHOW` and `current_setting()`
(for example, how Grafana qualifies table names), not DataFusion's resolution
of unqualified tables. Relation sizes are reported as zero. Three metadata
queries still return empty results for compatibility: psql's row policies and
publications, and pgcli's foreign-key column lookup.

PostgreSQL's `ARRAY(SELECT ...)` constructor is planned natively, with the
subquery's `ORDER BY`, `LIMIT` and `DISTINCT` applied to the elements, so
queries that gather a table's columns or indexes into one array run unchanged.

## Quick Start

### The Library `datafusion-postgres`

The high-level entrypoint of `datafusion-postgres` library is the `serve`
function which takes a datafusion `SessionContext` and some server configuration
options.

```rust
use std::sync::Arc;
use datafusion::prelude::SessionContext;
use datafusion_postgres::{serve, ServerOptions};
use datafusion_pg_catalog::setup_pg_catalog;

// Create datafusion SessionContext
let session_context = Arc::new(SessionContext::new());
// Configure your `session_context`
// ...

// Optional: setup pg_catalog schema
setup_pg_catalog(session_context, "datafusion")?;

// Start the Postgres compatible server with SSL/TLS
let server_options = ServerOptions::new()
    .with_host("127.0.0.1".to_string())
    .with_port(5432)
    // Optional: setup tls
    .with_tls_cert_path(Some("server.crt".to_string()))
    .with_tls_key_path(Some("server.key".to_string()));

serve(session_context, &server_options).await
```

The `SessionContext` handed to `serve` is used as a *template*: every client
connection gets its own session, derived from it when the connection runs its
first statement. Session-level state -- `SET`, prepared statements
(`PREPARE`/`EXECUTE`), functions registered at runtime -- stays private to a
connection, while catalogs are shared: tables created, inserted into or dropped
through one connection are visible to all of them, as in Postgres. (The
exception is `datafusion.runtime.*`, which DataFusion applies to the runtime
the sessions share.) Set up whatever must be visible to every connection
(tables, functions, `pg_catalog`, ...) on the `SessionContext` *before* calling
`serve`.

`RESET ALL` restores the connection's initial settings without dropping
prepared statements or changing shared runtime limits. `DEALLOCATE ALL`
clears prepared statements without resetting settings. Outside a transaction,
`DISCARD ALL` does both and closes open portals. Transaction commands,
including savepoints, track protocol state only; **rolling back does not undo
writes**.

Prepared queries and shared views use the executing connection's time zone.
If a time zone change
would change a prepared result's wire type (`timestamp` versus `timestamptz`),
the extended protocol returns `0A000`; prepare the query again to get the new
result type.

As in Postgres, a `TimeZone` startup parameter is a session setting: clients
that send one (JDBC sends their default zone) get their connections in that
zone, reported back in a `TimeZone` `ParameterStatus` before `ReadyForQuery`,
and `RESET timezone` returns to it. An unknown zone is ignored with a warning.
Other connections, and clients that send none, run in the template's
`datafusion.execution.time_zone`.

### The CLI `datafusion-postgres-cli`

Command-line tool to serve JSON/CSV/Arrow/Parquet/Avro files as
PostgreSQL-compatible tables. This is like a `SimpleHTTPServer` for hosting data
files, but with Postgres protocol and datafusion query engine.

```
datafusion-postgres-cli 0.6.1
A PostgreSQL interface for DataFusion. Serve CSV/JSON/Arrow/Parquet files as tables.

USAGE:
    datafusion-postgres-cli [OPTIONS]

FLAGS:
    -h, --help       Prints help information
    -V, --version    Prints version information

OPTIONS:
        --arrow <arrow-tables>...        Arrow files to register as table, using syntax `table_name:file_path`
        --avro <avro-tables>...          Avro files to register as table, using syntax `table_name:file_path`
        --csv <csv-tables>...            CSV files to register as table, using syntax `table_name:file_path`
    -d, --dir <directory>                Directory to serve, all supported files will be registered as tables
        --host <host>                    Host address the server listens to [default: 127.0.0.1]
        --json <json-tables>...          JSON files to register as table, using syntax `table_name:file_path`
        --parquet <parquet-tables>...    Parquet files to register as table, using syntax `table_name:file_path`
    -p <port>                            Port the server listens to [default: 5432]
        --tls-cert <tls-cert>            Path to TLS certificate file for SSL/TLS encryption
        --tls-key <tls-key>              Path to TLS private key file for SSL/TLS encryption
```

#### Security Options

```bash
# Run with SSL/TLS encryption
datafusion-postgres-cli \
  --csv data:sample.csv \
  --tls-cert server.crt \
  --tls-key server.key

# Run without encryption (development only)
datafusion-postgres-cli --csv data:sample.csv
```

## Drivers and ORMs

The [driver tests](tests-integration/README.md#real-driver-tests) run
against a live CLI with `pg_catalog` and `information_schema` enabled.

| Driver | Tested operations |
|---|---|
| pgJDBC 42.7 | Schema, table, column and type metadata; prepared queries |
| SQLAlchemy 2 + psycopg 3 | Table reflection, bound queries, recovery from a failed query in a savepoint |
| Npgsql 10 | Type loading, table and column discovery, prepared queries, connection pool reset |
| asyncpg 0.32 | Prepared queries, recursive type discovery for integer arrays, connection pool reset |
| SQLx 0.9 (Rust) | Statement metadata, prepared queries and pool reuse |
| pgx 5 (Go) | Parameter and result OIDs, prepared queries and pool reuse |

### BI tools

| Tool | Tested operations |
|---|---|
| Apache Superset 6.1 | Schema and table listing, dataset creation through SQLAlchemy reflection, chart query generation, SQL Lab, joins with date filters |
| Power BI (issue #218 trace, via Npgsql) | Type loading, navigator table/column/key discovery with `DISCARD ALL` between requests, preview and full load |

Power BI Desktop only runs on Windows, so its test replays the exact query
trace from issue #218 through Npgsql, the driver Power BI uses. See
[BI tool tests](tests-integration/README.md#bi-tool-tests).

All six tests bind and read back decimals, timestamps, UUIDs, JSON and integer
arrays. Primary key and unique constraints are reported from DataFusion's own
metadata; there are no foreign keys or user-defined indexes. `SERIAL` columns
are created as integer columns without automatic numbering.

## Example Usage

### Basic Example

Host a CSV dataset as a PostgreSQL-compatible table:

```bash
datafusion-postgres-cli --csv climate:delhiclimate.csv
```

```
Loaded delhiclimate.csv as table climate
TLS not configured. Running without encryption.
Listening on 127.0.0.1:5432 (unencrypted)
```

### Connect with psql

```bash
psql -h 127.0.0.1 -p 5432 -U postgres
```

```sql
postgres=> SELECT COUNT(*) FROM climate;
 count
-------
  1462
(1 row)

postgres=> SELECT date, meantemp FROM climate WHERE meantemp > 35 LIMIT 5;
    date    | meantemp
------------+----------
 2017-05-15 |     36.9
 2017-05-16 |     37.9
 2017-05-17 |     38.6
 2017-05-18 |     37.4
 2017-05-19 |     35.4
(5 rows)

postgres=> BEGIN;
BEGIN
postgres=> SELECT AVG(meantemp) FROM climate;
       avg
------------------
 25.4955206557617
(1 row)
postgres=> COMMIT;
COMMIT
```

### SSL/TLS

```bash
# Generate SSL certificates
openssl req -x509 -newkey rsa:4096 -keyout server.key -out server.crt \
  -days 365 -nodes -subj "/C=US/ST=CA/L=SF/O=MyOrg/CN=localhost"

# Start secure server
datafusion-postgres-cli \
  --csv climate:delhiclimate.csv \
  --tls-cert server.crt \
  --tls-key server.key
```

```
Loaded delhiclimate.csv as table climate
TLS enabled using cert: server.crt and key: server.key
Listening on 127.0.0.1:5432 with TLS encryption
```

## PostGIS/Geodatafusion

With [geodatafusion](https://github.com/datafusion-contrib/geodatafusion), we
can also simulate PostGIS interface (UDF and datatypes) with
datafusion-postgres. To enable this feature, turn on the feature flag `postgis`
for `datafusion-postgres`.

## Community

### Developer Mailing List

If you like the idea of pgwire, datafusion-postgres and want to join the
development of the library, or its ecosystem integrations, extensions, you are
welcomed to join our developer mailing list: https://groups.io/g/pgwire-dev/

## License

This library is released under Apache license.

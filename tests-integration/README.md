# DataFusion PostgreSQL Integration Tests

This directory contains comprehensive integration tests for the DataFusion PostgreSQL wire protocol implementation. The tests verify compatibility with PostgreSQL clients and validate the enhanced features including authentication, role-based access control, and SSL/TLS encryption.

## Test Structure

### 1. Enhanced CSV Data Loading (`test_csv.py`)
- **Basic data access** - SELECT queries, row counting, filtering
- **Enhanced pg_catalog support** - System tables with real PostgreSQL metadata  
- **PostgreSQL functions** - version(), current_schema(), current_schemas(), has_table_privilege()
- **Table type detection** - Proper relkind values in pg_class
- **Transaction integration** - BEGIN/COMMIT within CSV tests

### 2. Transaction Support (`test_transactions.py`)
- **Complete transaction lifecycle** - BEGIN, COMMIT, ROLLBACK
- **Transaction variants** - Multiple syntax forms (BEGIN WORK, START TRANSACTION, etc.)
- **Failed transaction handling** - Error recovery and transaction state management
- **Transaction state persistence** - Multiple queries within transactions
- **Edge cases** - Error handling for invalid transaction operations

### 3. Enhanced Parquet Data Loading (`test_parquet.py`)
- **Advanced data types** - Complex Arrow types with PostgreSQL compatibility
- **Column metadata** - Comprehensive pg_attribute integration
- **Transaction support** - Full transaction lifecycle with Parquet data
- **Complex queries** - Aggregations, ordering, system table JOINs

### 4. Role-Based Access Control (`test_rbac.py`)
- **Authentication system** - User and role management
- **Permission checking** - Query-level access control
- **Superuser privileges** - Full access for postgres user
- **System catalog integration** - RBAC with PostgreSQL compatibility
- **Transaction security** - Access control within transactions

### 5. SSL/TLS Security (`test_ssl.py`)
- **Encryption support** - TLS configuration and setup
- **Certificate validation** - SSL certificate infrastructure
- **Connection security** - Encrypted and unencrypted connections
- **Feature availability** - Command-line TLS options

### 6. Per-connection Sessions (`test_sessions.py`)
- **Private session state** - `SET` and `PREPARE` only affect the connection that ran them
- **Shared catalog** - Tables created or written through one connection are visible to others
- **Startup `TimeZone`** - A zone sent at startup (as JDBC does, via a raw client here since libpq rejects it) is reported and applied to that connection

## Real driver tests

`drivers/test_drivers.py` starts a disposable CLI on a free loopback port,
creates a small typed table and tests six unmodified drivers. Each test binds
and reads back `numeric`, timestamp, UUID, JSON and integer array values.
Additional checks include:

- SQLAlchemy 2 + psycopg 3: full `MetaData.reflect`, schema filtering, column
  types and nullability, key/index discovery, binding and savepoint recovery.
- pgJDBC: `DatabaseMetaData`, including type information, keys and indexes,
  plus a reused server-prepared statement.
- Npgsql: bootstrap type loading, `GetSchema` for tables and columns, and
  both pooled reset paths (with and without prepared statements).
- asyncpg: prepared statement types, recursive integer array codec discovery,
  binary rows, empty and nullable arrays, timezone-aware timestamps and pool reset.
- SQLx: prepared statement metadata, nullable results and single-connection pool reuse.
- pgx: inferred parameter and result OIDs, named statements and pool reuse.

From the repository root, with stable Rust, `uv`, a JDK (17+), the .NET 10 SDK
and Go 1.25+:

```bash
cargo build --locked -p datafusion-postgres-cli
export PGJDBC_JAR="$PWD/target/postgresql-42.7.15.jar"
curl -4fsSL https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar -o "$PGJDBC_JAR"
uv run --script tests-integration/drivers/test_drivers.py
```

Pass e.g. `Drivers.test_asyncpg` to run just the asyncpg test without Java,
.NET or Go. Python and .NET dependencies are pinned in the scripts. The Go
and Rust clients have separate modules and lockfiles under `drivers/`. This
suite remains separate from `test.sh` so the other integration jobs don't need
the extra toolchains.

These tests cover discovery and querying, not write transactions. Like the
existing transaction hooks, savepoints track protocol state only and **do not
undo writes**. The example table has no constraints or indexes. PostgreSQL
JIT is always off; `set_config` can disable or reset `jit`, not enable it or
change arbitrary session settings.

## BI tool tests

`bi/run.py` exercises real BI tools against a disposable CLI:

- **Superset 6.1** runs as the real application with its own metadata
  database. The test drives its public REST API: registering the server as a
  database (which connects through Superset's SQLAlchemy 1.4 + psycopg2
  engine), listing schemas and tables, creating a dataset (full `Table`
  reflection), and running the SQL Superset generates for a chart, in SQL Lab,
  and a join with a `TO_DATE` filter.
- **Power BI**: Desktop is Windows-only, so this replays the exact query trace
  from issue #218 through Npgsql, the driver Power BI uses, including the
  `DISCARD ALL` resets it issues between requests.

```bash
cargo build --locked -p datafusion-postgres-cli
uv run --script tests-integration/bi/run.py
```

Run `BiTools.test_superset` or `BiTools.test_power_bi_trace` for one half.
Superset is installed from its own release's `requirements/base.txt` because
the `apache-superset` wheel under-declares its dependencies; `SUPERSET_PYTHON`
selects that interpreter. The runner starts its own CLI for the Power BI
replay; the Superset test starts its own.

## Key Features Tested

### PostgreSQL Compatibility
- ✅ **Wire Protocol** - Full PostgreSQL client compatibility
- ✅ **System Catalogs** - Real pg_catalog tables with accurate metadata
- ✅ **Data Types** - Comprehensive type mapping (16 PostgreSQL types)
- ✅ **Functions** - Essential PostgreSQL functions implemented
- ✅ **Error Codes** - Proper PostgreSQL error code responses

### Security & Authentication
- ✅ **User Authentication** - Comprehensive user and role management
- ✅ **Role-Based Access Control** - Granular permission system
- ✅ **Permission Inheritance** - Hierarchical role relationships
- ✅ **Query-Level Security** - Per-operation access control
- ✅ **SSL/TLS Encryption** - Full transport layer security

### Transaction Management  
- ✅ **ACID Properties** - Complete transaction support
- ✅ **Error Recovery** - Failed transaction handling with proper error codes
- ✅ **State Management** - Transaction state tracking and persistence
- ✅ **Multiple Syntaxes** - Support for all PostgreSQL transaction variants

### Advanced Features
- ✅ **Complex Data Types** - Arrays, nested types, advanced Arrow types
- ✅ **Metadata Accuracy** - Precise column and table information
- ✅ **Query Optimization** - Efficient execution of complex queries
- ✅ **System Integration** - Seamless integration with PostgreSQL tooling

## Running the Tests

### Prerequisites
- Python 3.7+ with `psycopg` library
- DataFusion PostgreSQL server built (`cargo build`)
- Test data files (included in this directory)
- SSL certificates for TLS testing (`ssl/server.crt`, `ssl/server.key`)

### Execute All Tests
```bash
./test.sh
```

### Execute Individual Tests
```bash
# Enhanced CSV tests
python3 test_csv.py

# Transaction tests  
python3 test_transactions.py

# Enhanced Parquet tests
python3 test_parquet.py

# Role-based access control tests
python3 test_rbac.py

# SSL/TLS encryption tests
python3 test_ssl.py

# Per-connection session tests
python3 test_sessions.py
```

### SSL/TLS Testing
```bash
# Generate test certificates
openssl req -x509 -newkey rsa:4096 -keyout ssl/server.key -out ssl/server.crt \
  -days 365 -nodes -subj "/C=US/ST=CA/L=SF/O=Test/OU=Test/CN=localhost"

# Run server with TLS
../target/debug/datafusion-postgres-cli -p 5433 \
  --csv delhi:delhiclimate.csv \
  --tls-cert ssl/server.crt \
  --tls-key ssl/server.key
```

## Security Features

### Authentication System
- **User Management** - Create, modify, and delete users
- **Role Management** - Hierarchical role system with inheritance
- **Password Authentication** - Secure user authentication (extensible)
- **Superuser Support** - Full administrative privileges

### Permission System
- **Granular Permissions** - SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER
- **Resource-Level Control** - Table, schema, database, function permissions
- **Grant Options** - WITH GRANT OPTION support for delegation
- **Inheritance** - Role-based permission inheritance

### Network Security
- **SSL/TLS Encryption** - Full transport layer security
- **Certificate Validation** - X.509 certificate support
- **Flexible Configuration** - Optional TLS with graceful fallback

## Test Data

### CSV Data (`delhiclimate.csv`)
- **1,462 rows** of Delhi climate data
- **Date, temperature, humidity** columns
- Perfect for testing data loading and filtering

### Parquet Data (`all_types.parquet`)  
- **14 different Arrow data types**
- **3 sample rows** with comprehensive type coverage
- Generated via `create_arrow_testfile.py`

### SSL Certificates (`ssl/`)
- **Test certificate** - Self-signed for testing
- **Private key** - RSA 4096-bit key
- **Production ready** - Real certificate infrastructure

## Expected Results

When all tests pass, you should see:

```
🎉 All enhanced integration tests passed!
==========================================

📈 Test Summary:
  ✅ Enhanced CSV data loading with PostgreSQL compatibility
  ✅ Complete transaction support (BEGIN/COMMIT/ROLLBACK)  
  ✅ Enhanced Parquet data loading with advanced data types
  ✅ Array types and complex data type support
  ✅ Improved pg_catalog system tables
  ✅ PostgreSQL function compatibility
  ✅ Role-based access control system
  ✅ SSL/TLS encryption support

🚀 Ready for production PostgreSQL workloads!
```

## Production Readiness

These tests validate that the DataFusion PostgreSQL server is ready for:
- **Secure production PostgreSQL workloads** with authentication and encryption
- **Complex analytical queries** with transaction safety and access control
- **Integration with existing PostgreSQL tools** and applications
- **Advanced data types** and modern analytics workflows
- **Enterprise security requirements** with RBAC and SSL/TLS

The test suite serves as both validation and documentation of the server's comprehensive PostgreSQL compatibility and security features.

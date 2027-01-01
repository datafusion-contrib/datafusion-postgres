#:package Npgsql@10.0.4
#nullable enable
// Replays the exact Power BI Desktop query trace from issue #218 through the
// Npgsql driver Power BI itself uses. Each query runs on a pooled connection,
// and Power BI issues `DISCARD ALL` (the pool reset) between most of them.
using System.Data;
using Npgsql;

var port = args[0];
await using var ds = NpgsqlDataSource.Create(
    $"Host=127.0.0.1;Port={port};Username=postgres;Database=datafusion;Maximum Pool Size=1;SSL Mode=Disable;Pooling=true");
// Pool reset does `DISCARD ALL` then re-reads the encoding; emulate by opening/closing.
var failures = 0;
var results = new List<string>();
async Task Q(string name, string sql, Action<NpgsqlDataReader>? check = null, bool discard = true)
{
    try
    {
        await using var conn = await ds.OpenConnectionAsync();
        if (discard) await new NpgsqlCommand("DISCARD ALL", conn).ExecuteNonQueryAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var reader = await cmd.ExecuteReaderAsync();
        var rows = 0;
        while (await reader.ReadAsync())
        {
            check?.Invoke(reader);
            rows++;
        }
        // What Power BI's navigator and model need from each response.
    var expectation = name switch
    {
        "types" => rows > 250 && reader.FieldCount == 8,
        "charset" => rows == 1 && reader.GetDataTypeName(0) == "text",
        "tables" => rows == 1,                       // public.users
        "columns" => rows == 5 && reader.GetDataTypeName(3) == "text",
        "indexes" => rows == 1,                      // users_pkey
        "preview" or "load" => rows == 5 && reader.FieldCount == 5,
        "composite-fields" or "enum-fields" or "fk-exported" or "fk-imported" => rows == 0,
        _ => true,
    };
    if (!expectation) { failures++; results.Add($"FAIL {name}: unexpected shape ({rows} rows)"); }
    results.Add($"OK   {name}: {rows} rows, cols={reader.FieldCount} [" +
            string.Join(",", Enumerable.Range(0, reader.FieldCount).Select(i => $"{reader.GetName(i)}:{reader.GetDataTypeName(i)}")) + "]");
    }
    catch (Exception e)
    {
        failures++;
        results.Add($"FAIL {name}: {e.GetType().Name}: {e.Message.Split('\n')[0]}");
    }
}

const string types = """
    /*** Load all supported types ***/
    SELECT ns.nspname, a.typname, a.oid, a.typrelid, a.typbasetype,
    CASE WHEN pg_proc.proname='array_recv' THEN 'a' ELSE a.typtype END AS type,
    CASE
      WHEN pg_proc.proname='array_recv' THEN a.typelem
      WHEN a.typtype='r' THEN rngsubtype
      ELSE 0
    END AS elemoid,
    CASE
      WHEN pg_proc.proname IN ('array_recv','oidvectorrecv') THEN 3
      WHEN a.typtype='r' THEN 2
      WHEN a.typtype='d' THEN 1
      ELSE 0
    END AS ord
    FROM pg_type AS a
    JOIN pg_namespace AS ns ON (ns.oid = a.typnamespace)
    JOIN pg_proc ON pg_proc.oid = a.typreceive
    LEFT OUTER JOIN pg_class AS cls ON (cls.oid = a.typrelid)
    LEFT OUTER JOIN pg_type AS b ON (b.oid = a.typelem)
    LEFT OUTER JOIN pg_class AS elemcls ON (elemcls.oid = b.typrelid)
    LEFT OUTER JOIN pg_range ON (pg_range.rngtypid = a.oid)
    WHERE
      a.typtype IN ('b', 'r', 'e', 'd') OR
      (a.typtype = 'c' AND cls.relkind='c') OR
      (pg_proc.proname='array_recv' AND (
        b.typtype IN ('b', 'r', 'e', 'd') OR
        (b.typtype = 'p' AND b.typname IN ('record', 'void')) OR
        (b.typtype = 'c' AND elemcls.relkind='c')
      )) OR
      (a.typtype = 'p' AND a.typname IN ('record', 'void'))
    ORDER BY ord
    """;
const string compositeFields = """
    /*** Load field definitions for (free-standing) composite types ***/
    SELECT typ.oid, att.attname, att.atttypid
    FROM pg_type AS typ
    JOIN pg_namespace AS ns ON (ns.oid = typ.typnamespace)
    JOIN pg_class AS cls ON (cls.oid = typ.typrelid)
    JOIN pg_attribute AS att ON (att.attrelid = typ.typrelid)
    WHERE (typ.typtype = 'c' AND cls.relkind='c') AND attnum > 0 AND NOT attisdropped
    ORDER BY typ.oid, att.attnum
    """;
const string enumFields = """
    SELECT pg_type.oid, enumlabel FROM pg_enum JOIN pg_type ON pg_type.oid=enumtypid ORDER BY oid, enumsortorder
    """;
const string charset = "select character_set_name from INFORMATION_SCHEMA.character_sets";
const string tables = """
    select TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE
    from INFORMATION_SCHEMA.tables
    where TABLE_SCHEMA not in ('information_schema', 'pg_catalog')
    order by TABLE_SCHEMA, TABLE_NAME
    """;
const string columns = """
    select COLUMN_NAME, ORDINAL_POSITION, IS_NULLABLE,
      case when (data_type like '%unsigned%') then DATA_TYPE || ' unsigned' else DATA_TYPE end as DATA_TYPE
    from INFORMATION_SCHEMA.columns
    where TABLE_SCHEMA = 'public' and TABLE_NAME = 'users'
    order by TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION
    """;
const string fkFrom = """
    select
        pkcol.COLUMN_NAME as PK_COLUMN_NAME,
        fkcol.TABLE_SCHEMA AS FK_TABLE_SCHEMA,
        fkcol.TABLE_NAME AS FK_TABLE_NAME,
        fkcol.COLUMN_NAME as FK_COLUMN_NAME,
        fkcol.ORDINAL_POSITION as ORDINAL,
        fkcon.CONSTRAINT_SCHEMA || '_' || fkcol.TABLE_NAME || '_' || 'users' || '_' || fkcon.CONSTRAINT_NAME as FK_NAME
    from
        (select distinct constraint_catalog, constraint_schema, unique_constraint_schema, constraint_name, unique_constraint_name
            from INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS) fkcon
                inner join
            INFORMATION_SCHEMA.KEY_COLUMN_USAGE fkcol
                on fkcon.CONSTRAINT_SCHEMA = fkcol.CONSTRAINT_SCHEMA
                and fkcon.CONSTRAINT_NAME = fkcol.CONSTRAINT_NAME
                inner join
            INFORMATION_SCHEMA.KEY_COLUMN_USAGE pkcol
                on fkcon.UNIQUE_CONSTRAINT_SCHEMA = pkcol.CONSTRAINT_SCHEMA
                and fkcon.UNIQUE_CONSTRAINT_NAME = pkcol.CONSTRAINT_NAME
    where pkcol.TABLE_SCHEMA = 'public' and pkcol.TABLE_NAME = 'users'
                and pkcol.ORDINAL_POSITION = fkcol.ORDINAL_POSITION
    order by FK_NAME, fkcol.ORDINAL_POSITION
    """;
const string fkTo = """
    select
        pkcol.TABLE_SCHEMA AS PK_TABLE_SCHEMA,
        pkcol.TABLE_NAME AS PK_TABLE_NAME,
        pkcol.COLUMN_NAME as PK_COLUMN_NAME,
        fkcol.COLUMN_NAME as FK_COLUMN_NAME,
        fkcol.ORDINAL_POSITION as ORDINAL,
        fkcon.CONSTRAINT_SCHEMA || '_' || 'users' || '_' || pkcol.TABLE_NAME || '_' || fkcon.CONSTRAINT_NAME as FK_NAME
    from
        (select distinct constraint_catalog, constraint_schema, unique_constraint_schema, constraint_name, unique_constraint_name
            from INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS) fkcon
                inner join
            INFORMATION_SCHEMA.KEY_COLUMN_USAGE fkcol
                on fkcon.CONSTRAINT_SCHEMA = fkcol.CONSTRAINT_SCHEMA
                and fkcon.CONSTRAINT_NAME = fkcol.CONSTRAINT_NAME
                inner join
            INFORMATION_SCHEMA.KEY_COLUMN_USAGE pkcol
                on fkcon.UNIQUE_CONSTRAINT_SCHEMA = pkcol.CONSTRAINT_SCHEMA
                and fkcon.UNIQUE_CONSTRAINT_NAME = pkcol.CONSTRAINT_NAME
    where fkcol.TABLE_SCHEMA = 'public' and fkcol.TABLE_NAME = 'users'
                and pkcol.ORDINAL_POSITION = fkcol.ORDINAL_POSITION
    order by FK_NAME, fkcol.ORDINAL_POSITION
    """;
const string indexes = """
    select i.CONSTRAINT_SCHEMA || '_' || i.CONSTRAINT_NAME as INDEX_NAME, ii.COLUMN_NAME, ii.ORDINAL_POSITION,
      case when i.CONSTRAINT_TYPE = 'PRIMARY KEY' then 'Y' else 'N' end as PRIMARY_KEY
    from INFORMATION_SCHEMA.table_constraints i inner join INFORMATION_SCHEMA.key_column_usage ii
      on i.CONSTRAINT_SCHEMA = ii.CONSTRAINT_SCHEMA and i.CONSTRAINT_NAME = ii.CONSTRAINT_NAME
      and i.TABLE_SCHEMA = ii.TABLE_SCHEMA and i.TABLE_NAME = ii.TABLE_NAME
    where i.TABLE_SCHEMA = 'public' and i.TABLE_NAME = 'users'
      and i.CONSTRAINT_TYPE in ('PRIMARY KEY', 'UNIQUE')
    order by i.CONSTRAINT_SCHEMA || '_' || i.CONSTRAINT_NAME, ii.TABLE_SCHEMA, ii.TABLE_NAME, ii.ORDINAL_POSITION
    """;
const string preview = """
    select "$Ordered"."id", "$Ordered"."username", "$Ordered"."email", "$Ordered"."age", "$Ordered"."created_at"
    from "public"."users" "$Ordered" order by "$Ordered"."id" limit 4096
    """;
const string load = """
    select "$Ordered"."id", "$Ordered"."username", "$Ordered"."email", "$Ordered"."age", "$Ordered"."created_at"
    from "public"."users" "$Ordered" order by "$Ordered"."id"
    """;

// Issue #218's exact DDL/DML. SERIAL and DEFAULT CURRENT_TIMESTAMP are part of
// the reproduction, not something we can substitute away.
var ddl = new[]
{
    """CREATE TABLE users (id SERIAL PRIMARY KEY, username VARCHAR(50) NOT NULL, email VARCHAR(100) NOT NULL, age INTEGER, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
    "INSERT INTO users (username, email, age) VALUES ('john_doe', 'john@example.com', 28)",
    "INSERT INTO users (username, email, age) VALUES ('jane_smith', 'jane@example.com', 34)",
    "INSERT INTO users (username, email, age) VALUES ('bob_jones', 'bob@example.com', 22)",
    "INSERT INTO users (username, email, age) VALUES ('alice_williams', 'alice@example.com', 45)",
    "INSERT INTO users (username, email, age) VALUES ('charlie_brown', 'charlie@example.com', 31)",
    "SELECT * FROM USERS",
};
foreach (var sql in ddl)
{
    try
    {
        await using var conn = await ds.OpenConnectionAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var reader = await cmd.ExecuteReaderAsync();
        var rows = 0;
        while (await reader.ReadAsync()) rows++;
        // `SELECT * FROM USERS` must see the five rows inserted above.
        if (sql.StartsWith("SELECT") && rows != 5) throw new Exception($"expected 5 users, got {rows}");
        results.Add($"OK   ddl: {sql[..Math.Min(62, sql.Length)]} -> {rows} rows");
    }
    catch (Exception e)
    {
        failures++;
        results.Add($"FAIL ddl: {sql[..Math.Min(62, sql.Length)]}\n      {e.GetType().Name}: {e.Message.Split('\n')[0]}");
    }
}

// Power BI's actual sequence: connect -> navigator -> load.
await Q("types", types);
await Q("composite-fields", compositeFields);
await Q("enum-fields", enumFields);
await Q("charset", charset, discard: false);
await Q("tables", tables, discard: false);
await Q("charset", charset);
await Q("tables", tables);
await Q("columns", columns);
await Q("fk-exported", fkFrom);
await Q("fk-imported", fkTo);
await Q("indexes", indexes);
await Q("preview", preview);
await Q("columns", columns);
await Q("fk-exported", fkFrom);
await Q("fk-imported", fkTo);
await Q("indexes", indexes);
await Q("types", types);
await Q("composite-fields", compositeFields);
await Q("enum-fields", enumFields);
await Q("load", load);

foreach (var line in results) Console.WriteLine(line);
Console.WriteLine(failures == 0 ? "\nALL POWER BI QUERIES PASSED" : $"\n{failures} FAILURES");
return failures == 0 ? 0 : 1;

#:package Npgsql@10.0.4
using System.Data;
using Npgsql;

static void Check(bool condition, string message)
{
    if (!condition) throw new Exception(message);
}

// The first return uses DISCARD ALL. Once prepared statements exist,
// Npgsql sends a different reset sequence to avoid deallocating them.
await using var ds = NpgsqlDataSource.Create(
    $"Host=127.0.0.1;Port={args[0]};Username=postgres;Database=datafusion;Maximum Pool Size=1;SSL Mode=Disable");
int pid;
await using (var conn = await ds.OpenConnectionAsync())
{
    pid = conn.ProcessID;
    var tables = await conn.GetSchemaAsync("Tables");
    Check(tables.AsEnumerable().Any(r => (string)r["table_name"] == "sample"), "Missing table");
    var columns = await conn.GetSchemaAsync("Columns");
    var names = columns.AsEnumerable()
        .Where(r => (string)r["table_name"] == "sample")
        .OrderBy(r => Convert.ToInt32(r["ordinal_position"]))
        .Select(r => $"{r["ordinal_position"]}:{r["column_name"]}:{r["data_type"]}");
    Check(names.SequenceEqual(["1:id:integer", "2:name:text", "3:value:double precision"]), "Wrong columns");
    await new NpgsqlCommand("SET search_path = 'pgtest'", conn).ExecuteNonQueryAsync();
}
for (int i = 1; i <= 2; i++)
{
    await using var conn = await ds.OpenConnectionAsync();
    Check(conn.ProcessID == pid, "Connection was replaced");
    await using var show = new NpgsqlCommand("SHOW search_path", conn);
    Check((string?)await show.ExecuteScalarAsync() == "public", "Leaked search_path");
    await using var cmd = new NpgsqlCommand("SELECT name, value FROM sample WHERE id = $1", conn);
    cmd.Parameters.AddWithValue(i);
    await cmd.PrepareAsync();
    await using (var row = await cmd.ExecuteReaderAsync())
    {
        Check(await row.ReadAsync(), "Missing row");
        Check(row.GetString(0) == (i == 1 ? "one" : "two"), "Wrong parameter binding");
        Check(i == 1 ? row.GetDouble(1) == 1.25 : row.IsDBNull(1), "Wrong binary value");
    }
    await new NpgsqlCommand("SET search_path = 'pgtest'", conn).ExecuteNonQueryAsync();
}

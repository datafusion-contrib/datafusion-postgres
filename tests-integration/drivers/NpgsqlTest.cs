#:package Npgsql@10.0.4
using System.Data;
using Npgsql;
using NpgsqlTypes;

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
    if (i == 1)
    {
        var ts = new DateTime(2025, 1, 2, 3, 4, 5, 123, 456, DateTimeKind.Utc);
        var uuid = Guid.Parse("12345678-1234-5678-9012-345678901234");
        int?[] ids = [-7, null, 42];
        await using var typed = new NpgsqlCommand(
            "SELECT $1::numeric(12,3), $2::timestamptz, $3::uuid, $4::json, $5::int4[]", conn);
        typed.Parameters.AddWithValue(-123.456m);
        typed.Parameters.AddWithValue(ts);
        typed.Parameters.AddWithValue(uuid);
        typed.Parameters.AddWithValue(NpgsqlDbType.Json, "{\"ok\":true}");
        typed.Parameters.AddWithValue(ids);
        await typed.PrepareAsync();
        await using var result = await typed.ExecuteReaderAsync();
        Check(await result.ReadAsync(), "Missing typed row");
        Check(result.GetDecimal(0) == -123.456m, "Wrong numeric");
        Check(result.GetDateTime(1) == ts && result.GetDateTime(1).Kind == DateTimeKind.Utc, "Wrong timestamptz");
        Check(result.GetGuid(2) == uuid, "Wrong uuid");
        Check(result.GetString(3) == "{\"ok\":true}", "Wrong JSON");
        Check(result.GetFieldValue<int?[]>(4).SequenceEqual(ids), "Wrong int4[]");
    }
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

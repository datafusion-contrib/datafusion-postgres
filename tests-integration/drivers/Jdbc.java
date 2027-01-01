import java.math.BigDecimal;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.*;

class Jdbc {
    public static void main(String[] args) throws Exception {
        var url = "jdbc:postgresql://127.0.0.1:" + args[0] + "/datafusion?prepareThreshold=1";
        try (var conn = DriverManager.getConnection(url, "postgres", "")) {
            var db = conn.getMetaData();
            System.out.println("pgJDBC " + db.getDriverVersion());
            try (var rs = db.getSchemas(null, "public")) {
                assert rs.next() && rs.getString("TABLE_SCHEM").equals("public");
            }
            try (var rs = db.getTables(null, "public", "sample", new String[]{"TABLE"})) {
                assert rs.next() && rs.getString("TABLE_NAME").equals("sample");
            }
            try (var rs = db.getColumns(null, "public", "sample", "%")) {
                var columns = new ArrayList<String>();
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME") + ":" + rs.getString("TYPE_NAME"));
                    assert rs.getInt("ORDINAL_POSITION") == columns.size();
                }
                assert columns.equals(List.of("id:int4", "name:text", "value:float8")) : columns;
            }
            try (var rs = db.getTypeInfo()) {
                boolean found = false;
                while (rs.next()) {
                    if (rs.getString("TYPE_NAME").equals("int4")) {
                        assert rs.getInt("DATA_TYPE") == Types.INTEGER;
                        found = true;
                    }
                }
                assert found;
            }
            try (var pk = db.getPrimaryKeys(null, "public", "sample");
                 var fk = db.getImportedKeys(null, "public", "sample");
                 var indexes = db.getIndexInfo(null, "public", "sample", false, false)) {
                assert !pk.next() && !fk.next() && !indexes.next();
            }
            var amount = new BigDecimal("-123.456");
            var ts = LocalDateTime.parse("2025-01-02T03:04:05.123456");
            var uuid = UUID.fromString("12345678-1234-5678-9012-345678901234");
            var ids = new Integer[]{-7, null, 42};
            try (var stmt = conn.prepareStatement(
                    "SELECT ?::numeric(12,3), ?::timestamp, ?::uuid, ?::json, ?::int4[]")) {
                stmt.setBigDecimal(1, amount);
                stmt.setObject(2, ts);
                stmt.setObject(3, uuid);
                stmt.setString(4, "{\"ok\":true}");
                stmt.setArray(5, conn.createArrayOf("int4", ids));
                try (var rs = stmt.executeQuery()) {
                    assert rs.next();
                    assert rs.getBigDecimal(1).equals(amount);
                    assert rs.getObject(2, LocalDateTime.class).equals(ts);
                    assert rs.getObject(3, UUID.class).equals(uuid);
                    assert rs.getString(4).equals("{\"ok\":true}");
                    assert Arrays.equals((Integer[])rs.getArray(5).getArray(), ids);
                }
            }
            try (var stmt = conn.prepareStatement("SELECT name, value FROM sample WHERE id = ?")) {
                for (int i = 1; i <= 2; i++) {
                    stmt.setInt(1, i);
                    try (var rs = stmt.executeQuery()) {
                        assert rs.next();
                        assert rs.getString(1).equals(i == 1 ? "one" : "two");
                        assert i == 1 ? rs.getDouble(2) == 1.25 : rs.getObject(2) == null;
                        assert !rs.next();
                    }
                }
            }
        }
    }
}

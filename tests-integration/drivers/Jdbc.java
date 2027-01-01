import java.sql.*;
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

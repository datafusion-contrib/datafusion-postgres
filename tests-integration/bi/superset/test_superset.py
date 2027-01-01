"""Drive a real Apache Superset against one DataFusion PostgreSQL server.

Exercises Superset's own SQLAlchemy 1.4 + psycopg2 introspection, its SQL
generation and its JSON data endpoint; nothing is mocked.
"""

import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def api(method, path, token=None, body=None, csrf=None):
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if csrf:
        headers["X-CSRFToken"] = csrf
        headers["Referer"] = "http://127.0.0.1:8088/"
    # RISON query strings use `(`, `)` and `'`, which must reach the server
    # verbatim, so the path is not re-encoded here.
    req = urllib.request.Request(
        "http://127.0.0.1:8088" + path, data=data, method=method, headers=headers
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


class Superset(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import psycopg2
        import socket

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
        cls.server = subprocess.Popen(
            [target / "debug/datafusion-postgres-cli", "--host", "127.0.0.1", "-p", str(port)],
            cwd=ROOT,
        )
        cls.addClassCleanup(cls.kill, cls.server)
        for _ in range(100):
            try:
                with psycopg2.connect(host="127.0.0.1", port=port, user="postgres", dbname="datafusion"):
                    pass
                break
            except psycopg2.OperationalError:
                time.sleep(0.1)
        else:
            raise RuntimeError("CLI did not start")
        cls.url = f"postgresql+psycopg2://postgres@127.0.0.1:{port}/datafusion"
        env = {
            **os.environ,
            "SUPERSET_SECRET_KEY": secrets.token_hex(32),
            "SUPERSET_CONFIG_PATH": str(HERE / "superset_config.py"),
            "DATABASE_URI": cls.url,
            "FLASK_APP": "superset",
        }
        # Superset's metadata database lives in a per-run SQLite file so each
        # run starts from a clean install, exactly like a fresh deployment. The
        # CLI and web server are separate processes, so it cannot be :memory:.
        meta = Path(tempfile.mkdtemp(prefix="superset-meta-")) / "superset.db"
        cls.addClassCleanup(shutil.rmtree, meta.parent, ignore_errors=True)
        env["META_DB"] = f"sqlite:///{meta}"
        # Each CLI invocation writes its own log next to the metadata DB.
        # Locate the console script beside this interpreter so the test does not
        # depend on the caller having activated the Superset virtualenv.
        bin_dir = Path(sys.executable).parent
        cli = [str(bin_dir / "superset")]
        env["PATH"] = f"{bin_dir}{os.pathsep}{env.get('PATH', '')}"
        (meta.parent / "cli.log").write_text("")
        env["SUPERSET_LOG_DIR"] = str(meta.parent)
        for args in (
            ["db", "upgrade"],
            ["init"],
        ):
            subprocess.run(cli + args, env=env, check=True, timeout=300)
        cls.web = subprocess.Popen(
            [cli[0], "run", "-h", "127.0.0.1", "-p", "8088"],
            env=env,
        )
        cls.addClassCleanup(cls.kill, cls.web)
        # /health returns an empty 200; only the status code matters.
        for _ in range(300):
            try:
                with urllib.request.urlopen("http://127.0.0.1:8088/health", timeout=5) as resp:
                    if resp.status == 200:
                        break
            except (urllib.error.URLError, ConnectionError):
                pass
            time.sleep(0.5)
        else:
            raise RuntimeError("Superset did not start")
        # An admin the way a fresh install creates one.
        subprocess.run(
            cli + ["fab", "create-admin", "--username", "admin", "--firstname", "a",
                   "--lastname", "b", "--email", "a@b.c", "--password", "admin"],
            env=env, check=True, timeout=120, capture_output=True,
        )
        cls.csrf = secrets.token_hex(32)
        status, body = api("POST", "/api/v1/security/login", body={
            "username": "admin", "password": "admin", "provider": "db", "refresh": False})
        assert status == 200, body
        cls.token = body["access_token"]
        # Register the server the way an admin does, through Superset's own API.
        # Superset validates the URI by connecting, so this also proves its
        # SQLAlchemy 1.4 + psycopg2 engine reaches the server.
        status, body = api("POST", "/api/v1/database/", cls.token, {
            "database_name": "datafusion", "sqlalchemy_uri": cls.url,
            "expose_in_sqllab": True}, cls.csrf)
        assert status == 201, body
        cls.db_id = body["id"]

        # A BI tool is normally pointed at tables that already exist, and SQL
        # Lab refuses DDL/DML on a database by default. Create the tables the
        # way an operator would: directly, before Superset looks at them.
        with psycopg2.connect(cls.url.replace("postgresql+psycopg2:", "postgresql:")) as conn, conn.cursor() as cur:
            for sql in (
                "CREATE TABLE orders (id INT NOT NULL, region TEXT, amount DOUBLE PRECISION, ordered_at DATE)",
                "INSERT INTO orders VALUES (1,'west',10.5,'2025-01-01'),(2,'east',20.0,'2025-01-02'),(3,'west',7.25,'2025-01-03')",
                "CREATE TABLE customers (id INT NOT NULL, name TEXT, region TEXT)",
                "INSERT INTO customers VALUES (1,'Ann','west'),(2,'Bob','east')",
            ):
                cur.execute(sql)

    @staticmethod
    def kill(proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)

    def test_catalog_introspection(self):
        # This is the navigator's "pick a schema, then choose tables" request.
        # Flask-AppBuilder reads RISON from the `q` query parameter, as
        # Superset's front end sends it: ?q=(schema_name:'public')
        status, body = api(
            "GET",
            f"/api/v1/database/{self.db_id}/tables/?q=(schema_name:'public')",
            self.token,
        )
        self.assertEqual(status, 200, body)
        self.assertEqual(sorted((t["value"], t["type"]) for t in body["result"]),
                         [("customers", "table"), ("orders", "table")])
        self.assertEqual(body["count"], 2)
        # Schemas Superset offers in the dropdown: pg_catalog must not be offered
        # as a user schema, and information_schema is filtered by Superset itself.
        status, body = api("GET", f"/api/v1/database/{self.db_id}/schemas/", self.token)
        self.assertEqual(status, 200, body)
        self.assertIn("public", body["result"])
        self.assertNotIn("pg_catalog", [s["value"] if isinstance(s, dict) else s for s in body["result"]])

    def test_dataset_from_table_and_chart_query(self):
        # Creating a dataset by table name alone makes Superset introspect the
        # columns through SQLAlchemy, exactly as the dataset wizard does.
        status, body = api("POST", "/api/v1/dataset/", self.token, {
            "database": self.db_id, "schema": "public", "table_name": "orders"}, self.csrf)
        self.assertEqual(status, 201, body)
        dataset_id = body["id"]
        status, body = api("GET", f"/api/v1/dataset/{dataset_id}", self.token)
        self.assertEqual(status, 200, body)
        result = body["result"]
        self.assertEqual([c["column_name"] for c in result["columns"]],
                         ["id", "region", "amount", "ordered_at"])
        types = {c["column_name"]: c["type"] for c in result["columns"]}
        self.assertEqual(types["id"].upper(), "INTEGER")
        self.assertIn(types["region"].upper(), ("VARCHAR", "TEXT", "STRING"))
        self.assertIn(types["amount"].upper(), ("FLOAT", "DOUBLE", "DOUBLE PRECISION"))
        self.assertEqual(types["ordered_at"].upper(), "DATE")
        # The query Superset generates for "sum(amount) by region".
        status, body = api("POST", "/api/v1/chart/data", self.token, {
            "datasource": {"type": "table", "id": dataset_id},
            "force": True, "result_format": "json", "result_type": "full",
            "queries": [{
                "columns": ["region"],
                "metrics": [{"expressionType": "SIMPLE",
                             "column": {"column_name": "amount", "type": types["amount"]},
                             "aggregate": "SUM", "label": "amount"}],
                "row_limit": 1000, "series_limit": 0,
            }]}, self.csrf)
        self.assertEqual(status, 200, body)
        result = body["result"][0]
        self.assertEqual(result["status"], "success", result.get("error"))
        rows = sorted(result["data"], key=lambda r: r["region"])
        self.assertEqual([(r["region"], r["amount"]) for r in rows],
                         [("east", 20.0), ("west", 17.75)])
        # Superset emits the aggregate itself; verify the SQL it sent is real.
        self.assertRegex(result["query"], r"(?is)^\s*SELECT.*SUM\(.*amount.*\).*GROUP BY")

    def test_sql_lab_preview_runs_generated_sql(self):
        status, body = api("POST", "/api/v1/sqllab/execute/", self.token, {
            "database_id": self.db_id,
            "sql": "SELECT region, sum(amount) AS total FROM orders GROUP BY region ORDER BY region",
            "client_id": secrets.token_hex(8), "runAsync": False, "select_as_cta": False}, self.csrf)
        self.assertEqual(status, 200, body)
        self.assertEqual(body["status"], "success", body)
        self.assertEqual(body["data"], [{"region": "east", "total": 20.0},
                                        {"region": "west", "total": 17.75}])

    def test_join_and_temporal_filter_chart(self):
        # A BI-typical query: join two tables, filter on a date range.
        status, body = api("POST", "/api/v1/sqllab/execute/", self.token, {
            "database_id": self.db_id,
            "sql": ("SELECT c.name, sum(o.amount) AS total FROM orders o "
                    "JOIN customers c ON c.id = o.id "
                    "WHERE o.ordered_at >= TO_DATE('2025-01-02', 'YYYY-MM-DD') "
                    "GROUP BY c.name ORDER BY c.name"),
            "client_id": secrets.token_hex(8), "runAsync": False, "select_as_cta": False}, self.csrf)
        self.assertEqual(status, 200, body)
        self.assertEqual(body["status"], "success", body)
        self.assertEqual(body["data"], [{"name": "Bob", "total": 20.0}])


if __name__ == "__main__":
    unittest.main(verbosity=2)

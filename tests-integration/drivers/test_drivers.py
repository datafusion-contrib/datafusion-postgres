# /// script
# requires-python = ">=3.11"
# dependencies = ["sqlalchemy==2.0.59", "psycopg[binary]==3.3.11", "asyncpg==0.32.0"]
# ///
"""Exercise actual drivers against one disposable CLI, not captured SQL."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import unittest
from uuid import UUID

import asyncpg
import psycopg
import sqlalchemy as sa


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


class Drivers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            cls.port = str(sock.getsockname()[1])
        cls.url = f"postgresql://postgres@127.0.0.1:{cls.port}/datafusion"
        cls.target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
        server = subprocess.Popen(
            [cls.target / "debug/datafusion-postgres-cli", "--host", "127.0.0.1", "-p", cls.port]
        )
        cls.addClassCleanup(server.wait, timeout=10)
        cls.addClassCleanup(server.terminate)
        for _ in range(100):
            if server.poll() is not None:
                raise RuntimeError("CLI exited before accepting connections")
            try:
                conn = psycopg.connect(cls.url, autocommit=True)
            except psycopg.OperationalError:
                time.sleep(0.1)
            else:
                break
        else:
            raise RuntimeError("Timed out starting the CLI")
        with conn:
            version = conn.info.parameter_status("server_version")
            assert conn.execute("SHOW server_version").fetchone() == (version,)
            assert conn.execute("SELECT version()").fetchone()[0].startswith(
                f"PostgreSQL {version} "
            )
            conn.execute("CREATE SCHEMA pgtest")  # not hidden by LIKE 'pg/_%' ESCAPE '/'
            conn.execute("CREATE TABLE sample (id INT NOT NULL, name TEXT, value DOUBLE PRECISION)")
            conn.execute("INSERT INTO sample VALUES (1, 'one', 1.25), (2, 'two', NULL)")

    def test_sqlalchemy(self):
        engine = sa.create_engine(self.url.replace("postgresql:", "postgresql+psycopg:"))
        self.addCleanup(engine.dispose)
        inspect = sa.inspect(engine)
        schemas = inspect.get_schema_names()
        self.assertIn("public", schemas)
        self.assertIn("pgtest", schemas)
        self.assertNotIn("pg_catalog", schemas)
        self.assertTrue(inspect.has_table("sample"))
        self.assertFalse(inspect.has_table("missing"))
        meta = sa.MetaData()
        meta.reflect(bind=engine, schema="public")
        table = meta.tables["public.sample"]
        self.assertEqual(list(table.c.keys()), ["id", "name", "value"])
        self.assertIsInstance(table.c.id.type, sa.Integer)
        self.assertIsInstance(table.c.name.type, sa.Text)
        self.assertFalse(table.c.id.nullable)
        self.assertTrue(table.c.value.nullable)
        self.assertEqual(inspect.get_pk_constraint("sample")["constrained_columns"], [])
        self.assertEqual(inspect.get_indexes("sample"), [])
        self.assertEqual(inspect.get_foreign_keys("sample"), [])
        with engine.connect() as conn:
            self.assertEqual(conn.get_isolation_level(), "READ COMMITTED")
            stmt = sa.select(table).where(table.c.id == sa.bindparam("id"))
            self.assertEqual(conn.execute(stmt, {"id": 1}).one(), (1, "one", 1.25))
            # Recover a failed metadata query without ending the enclosing transaction.
            with self.assertRaises(sa.exc.DBAPIError):
                with conn.begin_nested():
                    conn.exec_driver_sql("SELECT * FROM missing")
            self.assertEqual(conn.execute(stmt, {"id": 2}).one(), (2, "two", None))
            typed = sa.text(
                "SELECT CAST(:amount AS numeric(12,3)), CAST(:ts AS timestamp), "
                "CAST(:id AS uuid), CAST(:doc AS json), CAST(:ids AS int4[])"
            ).bindparams(sa.bindparam("doc", type_=sa.JSON))
            values = {
                "amount": Decimal("-123.456"),
                "ts": datetime(2025, 1, 2, 3, 4, 5, 123456),
                "id": UUID("12345678-1234-5678-9012-345678901234"),
                "doc": {"ok": True, "n": [1, None]},
                "ids": [-7, None, 42],
            }
            self.assertEqual(conn.execute(typed, values).one(), tuple(values.values()))

    def test_asyncpg(self):
        async def exercise():
            async with asyncpg.create_pool(
                self.url, min_size=1, max_size=1, command_timeout=10
            ) as pool:
                async with pool.acquire() as conn:
                    pid = conn.get_server_pid()
                    stmt = await conn.prepare("SELECT name, value FROM sample WHERE id = $1")
                    self.assertEqual(stmt.get_parameters()[0].name, "int4")
                    self.assertEqual(tuple(await stmt.fetchrow(1)), ("one", 1.25))
                    self.assertEqual(tuple(await stmt.fetchrow(2)), ("two", None))
                    self.assertEqual(
                        await conn.fetchval("SELECT ARRAY['one', 'two']"), ["one", "two"]
                    )
                    self.assertIsNone(await conn.fetchval("SELECT $1::text", None))
                    # A fresh connection must load the binary array codec from the
                    # server's catalogs. Do not pre-register codecs in the test.
                    self.assertEqual(await conn.fetchval("SELECT ARRAY[1,2,3]"), [1, 2, 3])
                    stmt = await conn.prepare("SELECT $1::int4[] AS ids")
                    self.assertEqual(stmt.get_parameters()[0].oid, 1007)
                    self.assertEqual(stmt.get_attributes()[0].type.oid, 1007)
                    for ids in ([-7, None, 42], [], None):
                        self.assertEqual(await stmt.fetchval(ids), ids)
                    stmt = await conn.prepare("SELECT $1::oid[] AS ids")
                    self.assertEqual(stmt.get_parameters()[0].oid, 1028)
                    self.assertEqual(stmt.get_attributes()[0].type.oid, 1028)
                    ids = [23, 2**32 - 1, None]
                    self.assertEqual(await stmt.fetchval(ids), ids)
                    with self.assertRaisesRegex(asyncpg.PostgresError, "JIT is not available"):
                        await conn.fetchval("SELECT set_config('jit', 'on', false)")
                    self.assertEqual(await conn.fetchval("SELECT current_setting('jit')"), "off")
                    ts = datetime(2025, 1, 2, 3, 4, 5, 123456)
                    values = (
                        Decimal("-123.456"),
                        ts,
                        ts.replace(tzinfo=timezone(timedelta(hours=5, minutes=30))),
                        UUID("12345678-1234-5678-9012-345678901234"),
                        json.dumps({"ok": True, "n": [1, None]}),
                    )
                    stmt = await conn.prepare(
                        "SELECT $1::numeric(12,3), $2::timestamp, $3::timestamptz, "
                        "$4::uuid, $5::json"
                    )
                    oids = [1700, 1114, 1184, 2950, 114]
                    self.assertEqual([t.oid for t in stmt.get_parameters()], oids)
                    self.assertEqual([a.type.oid for a in stmt.get_attributes()], oids)
                    self.assertEqual(tuple(await stmt.fetchrow(*values)), values)
                    await conn.execute("SET search_path = 'pgtest'")
                    self.assertEqual(await conn.fetchval("SHOW search_path"), "pgtest")
                async with pool.acquire() as conn:
                    self.assertEqual(conn.get_server_pid(), pid)
                    self.assertEqual(await conn.fetchval("SHOW search_path"), "public")
                    self.assertEqual(await conn.fetchval("SELECT count(*) FROM sample"), 2)

        asyncio.run(exercise())

    def test_sqlx(self):
        subprocess.run(
            [
                "cargo", "run", "--locked", "--target-dir", self.target / "drivers/rust",
                "--", self.url,
            ],
            cwd=HERE / "sqlx",
            check=True,
            timeout=600,
        )

    def test_pgx(self):
        subprocess.run(
            ["go", "run", "-mod=readonly", ".", self.url],
            cwd=HERE / "pgx",
            check=True,
            timeout=180,
        )

    def test_pgjdbc(self):
        subprocess.run(
            ["java", "-ea", "-cp", os.environ["PGJDBC_JAR"], HERE / "Jdbc.java", self.port],
            check=True,
            timeout=60,
        )

    def test_npgsql(self):
        subprocess.run(
            ["dotnet", "run", "--file", HERE / "NpgsqlTest.cs", "--", self.port],
            check=True,
            timeout=180,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)

# /// script
# requires-python = ">=3.11,<3.12"
# dependencies = ["psycopg2-binary==2.9.9"]
# ///
"""Run the real Apache Superset and Power BI's Npgsql trace against one CLI.

Power BI Desktop is Windows-only, so its half replays the exact query trace
from issue #218 through Npgsql -- the driver Power BI itself uses -- including
the `DISCARD ALL` resets it issues between requests. Superset runs as the real
application: its own SQLAlchemy introspection, dataset creation, chart query
generation and SQL Lab, driven through its public REST API.
"""

import os
import socket
import subprocess
import sys
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def free_port() -> str:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


class BiTools(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
        cls.cli = cls.target / "debug/datafusion-postgres-cli"

    def test_power_bi_trace(self):
        import psycopg2

        port = free_port()
        server = subprocess.Popen([self.cli, "--host", "127.0.0.1", "-p", port], cwd=ROOT)
        self.addCleanup(self.kill, server)
        for _ in range(100):
            try:
                psycopg2.connect(host="127.0.0.1", port=port, user="postgres", dbname="datafusion").close()
                break
            except psycopg2.OperationalError:
                time.sleep(0.1)
        else:
            self.fail("CLI did not start")
        env = {**os.environ, "DOTNET_CLI_TELEMETRY_OPTOUT": "1"}
        if dotnet_root := os.environ.get("DOTNET_ROOT"):
            env["PATH"] = f"{Path(dotnet_root) / 'bin'}{os.pathsep}{env.get('PATH', '')}"
        # `--file` with the `#:package` directive makes Program.cs
        # self-contained, so no prior restore or build is needed.
        subprocess.run(
            ["dotnet", "run", "-c", "Release", "--file", "Program.cs", "--", port],
            cwd=HERE / "powerbi",
            env=env,
            check=True,
            timeout=600,
        )

    def test_superset(self):
        python = os.environ.get("SUPERSET_PYTHON") or sys.executable
        subprocess.run(
            [python, str(HERE / "superset/test_superset.py")],
            cwd=ROOT,
            check=True,
            timeout=900,
        )

    @staticmethod
    def kill(proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)


if __name__ == "__main__":
    unittest.main(verbosity=2)

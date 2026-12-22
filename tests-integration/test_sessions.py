#!/usr/bin/env python3
"""
Per-connection sessions, checked with two live connections.

Like in Postgres, session state (`SET`, prepared statements) is private to the
connection that created it, while catalog changes (`CREATE TABLE`, `INSERT`)
made through one connection are visible to the other.
"""

import socket
import struct

import psycopg

TIMESTAMPTZ_OID = 1184
TIMESTAMP_OID = 1114


def connect():
    conn = psycopg.connect("host=127.0.0.1 port=5433 user=postgres dbname=public")
    conn.autocommit = True
    return conn


def column_type(cur):
    """The type OID of the first column of the last result."""
    return cur.description[0].type_code


def scalar(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def test_session_settings_stay_with_their_connection(alice, bob):
    assert scalar(bob, "SHOW time zone") == "UTC"

    alice.execute("SET TIME ZONE 'America/New_York'")
    assert scalar(alice, "SHOW time zone") == "America/New_York"
    assert scalar(bob, "SHOW time zone") == "UTC"

    # `now()` is `timestamptz` for the connection that picked a time zone and
    # stays `timestamp` for the other one.
    alice.execute("SELECT now()")
    bob.execute("SELECT now()")
    assert column_type(alice) == TIMESTAMPTZ_OID, column_type(alice)
    assert column_type(bob) == TIMESTAMP_OID, column_type(bob)
    assert scalar(alice, "SHOW time zone") == "America/New_York"
    assert scalar(bob, "SHOW time zone") == "UTC"
    print("  ✓ SET TIME ZONE only takes effect on its own connection")

    # Like in Postgres, an unknown zone is rejected and changes nothing ...
    try:
        scalar(alice, "SET TIME ZONE 'Mars/Olympus_Mons'")
    except psycopg.Error as error:
        assert "invalid value for parameter" in str(error), error
    else:
        raise AssertionError("an unknown time zone must be rejected")
    assert scalar(alice, "SHOW time zone") == "America/New_York"

    # ... and so does a reset, only on the connection that runs it.
    alice.execute("RESET timezone")
    assert scalar(alice, "SHOW time zone") == "UTC"
    alice.execute("SELECT now()")
    assert column_type(alice) == TIMESTAMP_OID, column_type(alice)
    assert scalar(bob, "SHOW time zone") == "UTC"
    print("  ✓ an unknown zone is rejected; RESET TIME ZONE only reaches its own connection")


def test_prepared_statements_stay_with_their_connection(alice, bob):
    alice.execute("PREPARE visit AS SELECT 1")
    assert scalar(alice, "EXECUTE visit") == 1

    try:
        scalar(bob, "EXECUTE visit")
    except psycopg.Error:
        pass
    else:
        raise AssertionError(
            "EXECUTE must not see another connection's prepared statement"
        )
    print("  ✓ PREPARE on one connection is not EXECUTE-able from another")


def test_cached_plans_and_views_use_the_executing_session(alice, bob):
    def timezone(cur):
        shown = scalar(cur, "SHOW timezone")
        assert cur.connection.info.parameter_status("TimeZone") == shown
        return shown

    alice.execute("SET SESSION timezone TO 'Asia/Tokyo'")
    bob.execute("SET \"timezone\" TO 'Asia/Kolkata'")
    assert timezone(alice) == "Asia/Tokyo"
    assert timezone(bob) == "Asia/Kolkata"
    alice.execute("CREATE VIEW session_clock AS SELECT now() AS t")
    try:
        alice.execute("PREPARE clock AS SELECT now()::text, from_unixtime(0)::text")
        cached = "SELECT now()::text AS cached_clock"
        alice.execute(cached, prepare=True)
        assert alice.fetchone()[0].endswith("+09:00")
        alice.execute("SET timezone TO E'Asia/Kolkata'")
        assert timezone(alice) == "Asia/Kolkata"
        alice.execute(cached, prepare=True)
        assert alice.fetchone()[0].endswith("+05:30")
        alice.execute("EXECUTE clock", prepare=True)
        assert all(value.endswith("+05:30") for value in alice.fetchone())
        assert scalar(bob, "SELECT t::text FROM session_clock").endswith("+05:30")
        typed = "SELECT now() AS typed_clock"
        alice.execute(typed, prepare=True)
        assert column_type(alice) == TIMESTAMPTZ_OID

        alice.execute("SET statement_timeout = '1250ms'")
        alice.execute("RESET ALL", prepare=True)
        assert timezone(alice) == "UTC"
        assert scalar(alice, "SHOW statement_timeout") == "0"
        alice.execute("EXECUTE clock", prepare=True)
        assert alice.fetchone()[1] == "1970-01-01T00:00:00"
        # A cached description can't be used with a different wire type.
        try:
            alice.execute(typed, prepare=True)
        except psycopg.errors.FeatureNotSupported as error:
            assert "cached plan" in str(error), error
        else:
            raise AssertionError("expected a cached result type error")
        alice.execute(typed, prepare=False)
        assert column_type(alice) == TIMESTAMP_OID
        assert timezone(bob) == "Asia/Kolkata"
        assert scalar(bob, "SELECT t::text FROM session_clock").endswith("+05:30")
        alice.execute("SELECT t FROM session_clock", prepare=True)
        assert column_type(alice) == TIMESTAMP_OID
        bob.execute("SELECT t FROM session_clock", prepare=True)
        assert column_type(bob) == TIMESTAMPTZ_OID
    finally:
        alice.execute("DROP VIEW session_clock")
    print("  ✓ Prepared plans and shared views use the executing connection's settings")


def test_catalog_changes_are_visible_to_every_connection(alice, bob):
    alice.execute("DROP TABLE IF EXISTS session_visits")
    alice.execute("CREATE TABLE session_visits (id INT)")
    alice.execute("INSERT INTO session_visits VALUES (1), (2)")
    bob.execute("INSERT INTO session_visits VALUES (3)")
    assert scalar(bob, "SELECT count(*) FROM session_visits") == 3
    alice.execute("DROP TABLE session_visits")
    print("  ✓ CREATE TABLE / INSERT through one connection are visible to the other")


def recv_exact(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise RuntimeError("connection closed by server")
        data += chunk
    return data


def backend_messages_until_ready(sock):
    """Backend messages up to and including ReadyForQuery, as (kind, body)."""
    messages = []
    while True:
        head = recv_exact(sock, 5)
        kind, length = head[:1], struct.unpack("!i", head[1:])[0]
        messages.append((kind, recv_exact(sock, length - 4)))
        if kind == b"Z":
            return messages


def simple_query(sock, sql):
    """Run a simple-protocol query on a raw socket; its data rows as text."""
    body = sql.encode() + b"\0"
    sock.sendall(b"Q" + struct.pack("!i", len(body) + 4) + body)
    rows = []
    for kind, body in backend_messages_until_ready(sock):
        assert kind != b"E", body
        if kind == b"D":
            columns = struct.unpack("!h", body[:2])[0]
            pos, row = 2, []
            for _ in range(columns):
                (length,) = struct.unpack("!i", body[pos : pos + 4])
                pos += 4
                if length < 0:
                    row.append(None)
                else:
                    row.append(body[pos : pos + length].decode())
                    pos += length
            rows.append(row)
    return rows


def startup_with_parameters(parameters):
    """Connect with startup `parameters` beyond user and database.

    libpq rejects `TimeZone` as a connection option, so a JDBC-style startup
    message needs a raw client. Returns the socket, positioned after
    ReadyForQuery, and the parameter statuses the server reported.
    """
    payload = struct.pack("!i", 196608)
    for key, value in {"user": "postgres", "database": "public", **parameters}.items():
        payload += key.encode() + b"\0" + value.encode() + b"\0"
    payload += b"\0"
    sock = socket.create_connection(("127.0.0.1", 5433))
    sock.sendall(struct.pack("!i", len(payload) + 4) + payload)
    statuses = {}
    for kind, body in backend_messages_until_ready(sock):
        assert kind != b"E", body
        if kind == b"S":
            name, value = body.rstrip(b"\0").split(b"\0", 1)
            statuses[name.decode()] = value.decode()
    return sock, statuses


def test_startup_time_zone_parameter():
    """JDBC sends `TimeZone` in its startup message. Postgres treats startup
    parameters as session settings: the zone is reported before ReadyForQuery
    and is the connection's initial time zone."""
    sock, reported = startup_with_parameters({"TimeZone": "Asia/Shanghai"})
    try:
        assert reported.get("TimeZone") == "Asia/Shanghai", reported.get("TimeZone")
        assert simple_query(sock, "SHOW timezone") == [["Asia/Shanghai"]]
        simple_query(sock, "SET TIME ZONE 'UTC'")
        simple_query(sock, "RESET timezone")
        assert simple_query(sock, "SHOW timezone") == [["Asia/Shanghai"]]
    finally:
        sock.close()

    # Without one, the template's zone is reported (UTC here), not pgwire's
    # `Etc/UTC` placeholder. An unknown zone is skipped, and ignored by the
    # session as well.
    for parameters in ({}, {"TimeZone": "Mars/Olympus_Mons"}):
        sock, reported = startup_with_parameters(parameters)
        try:
            assert reported.get("TimeZone") == "UTC", reported.get("TimeZone")
            assert simple_query(sock, "SHOW timezone") == [["UTC"]]
        finally:
            sock.close()


def main():
    print("🔐 Testing per-connection sessions")
    print("=" * 50)

    alice, bob = connect(), connect()
    try:
        with alice.cursor() as a, bob.cursor() as b:
            print("\n📝 Test 1: session settings")
            test_session_settings_stay_with_their_connection(a, b)

            print("\n📝 Test 2: prepared statements")
            test_prepared_statements_stay_with_their_connection(a, b)

            print("\n📝 Test 3: catalog")
            test_catalog_changes_are_visible_to_every_connection(a, b)

            print("\n📝 Test 4: cached plans and shared views")
            test_cached_plans_and_views_use_the_executing_session(a, b)

            print("\n📝 Test 5: startup TimeZone parameter")
            test_startup_time_zone_parameter()
    finally:
        alice.close()
        bob.close()

    print("\n✅ All per-connection session tests passed!")


if __name__ == "__main__":
    main()

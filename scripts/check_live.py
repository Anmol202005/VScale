#!/usr/bin/env python3
import json
import math
import os
import socket
import struct
import urllib.request

HOST = os.getenv("VSCALE_HOST", "localhost")
PG_PORT = int(os.getenv("PGWIRE_PORT", "5433"))
ADMIN_PORT = int(os.getenv("ADMIN_PORT", "8080"))


def query(sql):
    request = urllib.request.Request(
        f"http://{HOST}:{ADMIN_PORT}/api/query",
        data=json.dumps({"sql": sql}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=12) as response:
        return json.load(response)


def scalar(sql):
    return query(sql)["results"][0]["rows"][0][0]


def read_exact(connection, size):
    data = b""
    while len(data) < size:
        part = connection.recv(size - len(data))
        if not part:
            raise RuntimeError("PostgreSQL connection closed unexpectedly")
        data += part
    return data


def receive(connection):
    messages = []
    while True:
        kind = read_exact(connection, 1)
        length = struct.unpack("!I", read_exact(connection, 4))[0]
        body = read_exact(connection, length - 4)
        messages.append((kind, body))
        if kind == b"Z":
            return messages


def connect():
    connection = socket.create_connection((HOST, PG_PORT), timeout=12)
    parameters = b"user\0vscaleuser\0database\0vscale\0client_encoding\0UTF8\0\0"
    body = struct.pack("!I", 196608) + parameters
    connection.sendall(struct.pack("!I", len(body) + 4) + body)
    receive(connection)
    return connection


def send(connection, sql):
    data = sql.encode() + b"\0"
    connection.sendall(b"Q" + struct.pack("!I", len(data) + 4) + data)
    return receive(connection)


def main():
    ids = [4990, 4991, 4992, 9992]
    for key in ids:
        query(f"DELETE FROM users WHERE id = {key}")
    try:
        assert scalar("SELECT COUNT(*) FROM users") == "8", "Start with a fresh demo cluster"
        query("INSERT INTO users (id, name, score) VALUES (4990, 'AverageCheck', 0)")
        result = scalar("SELECT AVG(score) FROM users")
        assert math.isclose(float(result), 700 / 9, rel_tol=1e-12), result
        query("DELETE FROM users WHERE id = 4990")
        assert scalar("SELECT id FROM users ORDER BY id OFFSET 7") == "5004"
        with connect() as connection:
            assert send(connection, "")[-1] == (b"Z", b"I")
            messages = send(connection, "BEGIN; INSERT INTO users (id, name, score) VALUES (4991, 'Aborted', 0); SELECT * FROM missing_table; COMMIT;")
            assert messages[-1] == (b"Z", b"E"), messages
            assert sum(kind == b"E" for kind, _ in messages) == 1
            assert send(connection, "SELECT * FROM users WHERE id = 1")[-1] == (b"Z", b"E")
            messages = send(connection, "COMMIT")
            assert (b"C", b"ROLLBACK\0") in messages
            assert messages[-1] == (b"Z", b"I")
            assert scalar("SELECT COUNT(*) FROM users WHERE id = 4991") == "0"
            messages = send(connection, "BEGIN; INSERT INTO users (id, name, score) VALUES (4992, 'Left', 0); INSERT INTO users (id, name, score) VALUES (9992, 'Right', 0); COMMIT;")
            assert messages[-1] == (b"Z", b"I")
            assert not any(kind == b"E" for kind, _ in messages), messages
        assert scalar("SELECT COUNT(*) FROM users WHERE id IN (4992, 9992)") == "2"
        print("PASS: unequal-shard AVG, OFFSET, empty query, failed transaction state, batch termination, rollback, and two-shard commit")
    finally:
        for key in ids:
            query(f"DELETE FROM users WHERE id = {key}")


if __name__ == "__main__":
    main()

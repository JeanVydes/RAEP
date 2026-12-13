#!/usr/bin/env python3
"""Small standard-library RAEP WebSocket peer used for cross-language tests.

This file intentionally imports no RAEP package and implements its own RFC
6455 framing, handshake, envelope handling, correlation and replay checks.
The supported interop profile is core attach, event replay, ACK and resume.
"""

import base64
import hashlib
import json
import os
import socket
import struct
import sys
import time
from urllib.parse import urlsplit

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class WebSocket:
    def __init__(self, connection, file, client_side):
        self.connection = connection
        self.file = file
        self.client_side = client_side

    def send(self, value, opcode=1):
        payload = value if isinstance(value, bytes) else value.encode("utf-8")
        first = bytes([0x80 | opcode])
        mask_flag = 0x80 if self.client_side else 0
        length = len(payload)
        if length < 126:
            header = first + bytes([mask_flag | length])
        elif length <= 0xFFFF:
            header = first + bytes([mask_flag | 126]) + struct.pack("!H", length)
        else:
            header = first + bytes([mask_flag | 127]) + struct.pack("!Q", length)
        if self.client_side:
            mask = os.urandom(4)
            payload = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
            self.connection.sendall(header + mask + payload)
        else:
            self.connection.sendall(header + payload)

    def receive(self):
        while True:
            first = self.file.read(2)
            if not first:
                return None
            if len(first) != 2:
                raise AssertionError("short WebSocket frame header")
            opcode = first[0] & 0x0F
            masked = bool(first[1] & 0x80)
            length = first[1] & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            if length > 2 * 1024 * 1024:
                raise AssertionError("peer sent an oversized frame")
            mask = self._read_exact(4) if masked else b""
            payload = self._read_exact(length)
            if masked:
                payload = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
            if opcode == 8:
                self.send(payload[:2], opcode=8)
                return None
            if opcode == 9:
                self.send(payload, opcode=10)
                continue
            if opcode == 10:
                continue
            if opcode != 1:
                raise AssertionError(f"expected a text frame, received opcode {opcode}")
            return json.loads(payload.decode("utf-8"))

    def _read_exact(self, count):
        value = self.file.read(count)
        if len(value) != count:
            raise AssertionError("truncated WebSocket frame")
        return value

    def close(self):
        try:
            self.send(struct.pack("!H", 1000), opcode=8)
        except OSError:
            pass
        try:
            self.file.close()
        finally:
            self.connection.close()


def accept_websocket(connection):
    connection.settimeout(8)
    file = connection.makefile("rwb", buffering=0)
    request = file.readline().decode("ascii").strip().split()
    assert len(request) == 3 and request[0] == "GET", "invalid WebSocket request"
    headers = {}
    while True:
        line = file.readline()
        if line in (b"\r\n", b"\n", b""):
            break
        name, value = line.decode("latin-1").split(":", 1)
        headers[name.lower()] = value.strip()
    assert headers.get("sec-websocket-protocol") == "raep.v1", "RAEP subprotocol missing"
    assert headers.get("authorization") == "Bearer alice", "authentication failed"
    key = headers.get("sec-websocket-key")
    assert key, "WebSocket key missing"
    accept = base64.b64encode(hashlib.sha1((key + GUID).encode("ascii")).digest()).decode("ascii")
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "Sec-WebSocket-Protocol: raep.v1\r\n\r\n"
    )
    connection.sendall(response.encode("ascii"))
    return WebSocket(connection, file, client_side=False)


def connect_websocket(url, token):
    parsed = urlsplit(url)
    assert parsed.scheme == "ws", "the independent fixture only supports ws://"
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    connection = socket.create_connection((host, port), timeout=8)
    connection.settimeout(8)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    request = (
        f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
        "Upgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
        "Sec-WebSocket-Protocol: raep.v1\r\n"
        f"Authorization: Bearer {token}\r\n\r\n"
    )
    connection.sendall(request.encode("ascii"))
    file = connection.makefile("rwb", buffering=0)
    status = file.readline().decode("ascii").strip()
    headers = {}
    while True:
        line = file.readline()
        if line in (b"\r\n", b"\n", b""):
            break
        name, value = line.decode("latin-1").split(":", 1)
        headers[name.lower()] = value.strip()
    assert " 101 " in status, f"upgrade failed: {status}"
    expected = base64.b64encode(hashlib.sha1((key + GUID).encode("ascii")).digest()).decode("ascii")
    assert headers.get("sec-websocket-accept") == expected, "invalid WebSocket accept key"
    assert headers.get("sec-websocket-protocol") == "raep.v1", "server did not select raep.v1"
    return WebSocket(connection, file, client_side=True)


def frame(kind, identifier, session, payload, sequence=None, reference=None):
    value = {
        "version": "1.0",
        "id": identifier,
        "session_id": session,
        "timestamp": int(time.time() * 1000),
        "type": kind,
        "payload": payload,
    }
    if sequence is not None:
        value["seq"] = sequence
    if reference is not None:
        value["ref"] = reference
    return value


def read_until(ws, predicate):
    for _ in range(32):
        value = ws.receive()
        if value is None:
            raise AssertionError("peer closed before the expected response")
        if predicate(value):
            return value
    raise AssertionError("expected response was not received")


def event(sequence):
    return frame(
        "USER_INPUT_ACCEPTED",
        f"python-event-{sequence}",
        "session-1",
        {
            "turn_id": f"turn-{sequence}",
            "execution_id": f"execution-{sequence}",
            "origin": {"kind": "user"},
            "content": [{"type": "text", "text": "independent peer event"}],
            "position": 0,
        },
        sequence=sequence,
    )


def hello():
    return frame(
        "HELLO",
        "python-hello",
        "",
        {
            "server_version": "python-independent-peer/0.1",
            "wire_versions": ["1.0"],
            "capabilities": ["execution"],
            "limits": {},
        },
    )


def python_client(url, token):
    ws = connect_websocket(url, token)
    try:
        negotiated = ws.receive()
        assert negotiated["type"] == "HELLO" and "1.0" in negotiated["payload"]["wire_versions"]
        attach_id = "python-client-attach"
        ws.send(json.dumps(frame(
            "SESSION_ATTACH", attach_id, "session-1",
            {"agent_id": "demo", "mode": "controller", "resume_from_seq": 0},
        )))
        attached = read_until(ws, lambda value: value.get("ref") == attach_id)
        assert attached["type"] == "SESSION_ATTACHED", attached
        replay = read_until(ws, lambda value: value.get("seq") is not None)
        assert replay["seq"] == 1 and replay["type"] == "USER_INPUT_ACCEPTED", replay

        unsupported_id = "python-client-unsupported"
        ws.send(json.dumps(frame(
            "SESSION_COMPACT", unsupported_id, "session-1", {"strategy": "summarize"},
        )))
        unsupported = read_until(ws, lambda value: value.get("ref") == unsupported_id)
        assert unsupported["type"] == "ERROR", unsupported
        assert unsupported["payload"]["code"] == "CAPABILITY_REQUIRED", unsupported

        ack_id = "python-client-ack"
        ws.send(json.dumps(frame(
            "ACK", ack_id, "session-1",
            {"last_seq": 1, "consumer_id": attach_id},
        )))
        acknowledged = read_until(ws, lambda value: value.get("ref") == ack_id)
        assert acknowledged["type"] == "OPERATION_RESULT", acknowledged
        assert acknowledged["payload"]["result"]["kind"] == "acknowledged", acknowledged
    finally:
        ws.close()


def python_server(port_file):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    listener.settimeout(10)
    print(f"READY {listener.getsockname()[1]}", file=port_file, flush=True)
    try:
        # The Rust client attaches, receives a replay event, ACKs, disconnects,
        # reconnects from its confirmed cursor, then receives the next event.
        for index in (1, 2):
            connection, _ = listener.accept()
            ws = accept_websocket(connection)
            try:
                ws.send(json.dumps(hello()))
                attach = ws.receive()
                assert attach["type"] == "SESSION_ATTACH" and attach["session_id"] == "session-1", attach
                resume = attach["payload"].get("resume_from_seq", 0)
                assert resume == (0 if index == 1 else 1), (index, resume)
                ws.send(json.dumps(frame(
                    "SESSION_ATTACHED", f"python-attached-{index}", "session-1",
                    {"created": False, "mode": "controller", "last_seq": resume},
                    reference=attach["id"],
                )))
                if index == 1:
                    ws.send(json.dumps(event(1)))
                    ack = ws.receive()
                    assert ack["type"] == "ACK" and ack["payload"]["last_seq"] == 1, ack
                    assert ack["payload"]["consumer_id"] == attach["id"], ack
                    ws.send(json.dumps(frame(
                        "OPERATION_RESULT", "python-ack-result", "session-1",
                        {"result": {"kind": "acknowledged", "last_seq": 1}, "replayed": False},
                        reference=ack["id"],
                    )))
                else:
                    ws.send(json.dumps(event(2)))
                # Let the client finish reading and close the connection.
                time.sleep(0.15)
            finally:
                ws.close()

        # A second independent client implementation talks to this same
        # independent server, completing the client/server cross matrix.
        connection, _ = listener.accept()
        ws = accept_websocket(connection)
        try:
            ws.send(json.dumps(hello()))
            attach = ws.receive()
            assert attach["type"] == "SESSION_ATTACH" and attach["session_id"] == "session-1", attach
            ws.send(json.dumps(frame(
                "SESSION_ATTACHED", "python-self-attached", "session-1",
                {"created": False, "mode": "controller", "last_seq": 0},
                reference=attach["id"],
            )))
            ws.send(json.dumps(event(1)))
            first = ws.receive()
            if first["type"] == "SESSION_COMPACT":
                ws.send(json.dumps(frame(
                    "ERROR", "python-unsupported-result", "session-1",
                    {"code": "CAPABILITY_REQUIRED", "message": "compaction is not installed", "retryable": False},
                    reference=first["id"],
                )))
                ack = ws.receive()
            else:
                ack = first
            assert ack["type"] == "ACK" and ack["payload"]["last_seq"] == 1, ack
            ws.send(json.dumps(frame(
                "OPERATION_RESULT", "python-self-ack-result", "session-1",
                {"result": {"kind": "acknowledged", "last_seq": 1}, "replayed": False},
                reference=ack["id"],
            )))
        finally:
            ws.close()
    finally:
        listener.close()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: independent_websocket.py client URL TOKEN | server")
    if sys.argv[1] == "client" and len(sys.argv) == 4:
        python_client(sys.argv[2], sys.argv[3])
    elif sys.argv[1] == "server" and len(sys.argv) == 2:
        python_server(sys.stdout)
    else:
        raise SystemExit("invalid independent peer arguments")

#!/usr/bin/env python3
"""Small standard-library RAEP WebSocket peer used for cross-language tests.

This file intentionally imports no RAEP package and implements its own RFC
6455 framing, handshake, envelope handling, correlation and replay checks.
The standalone server checks both Rust and Python clients; the full agent
exercise runs only against the real Rust server through its public carrier.
"""

import base64
import hashlib
import json
import os
import socket
import struct
import sys
import time
from contextlib import closing
from itertools import count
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
        for _ in range(32):
            first = self.file.read(2)
            if not first:
                return None
            if len(first) != 2:
                raise AssertionError("short WebSocket frame header")
            opcode = first[0] & 0x0F
            masked = bool(first[1] & 0x80)
            if masked == self.client_side or first[0] & 0xf0 != 0x80:
                raise AssertionError('expected an unfragmented WebSocket frame with correct masking')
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

        raise AssertionError("too many transport controls without a message")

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
    file = connection.makefile("rb")
    request = file.readline(8192).decode("ascii").strip().split()
    assert len(request) == 3 and request[0] == "GET", "invalid WebSocket request"
    headers = {}
    for _ in range(64):
        line = file.readline(8192)
        if line in (b"\r\n", b"\n", b""):
            break
        name, value = line.decode("latin-1").split(":", 1)
        headers[name.lower()] = value.strip()
    else:
        raise AssertionError("oversized upgrade headers")
    assert headers.get("sec-websocket-protocol") == "raep.v2", "RAEP subprotocol missing"
    assert headers.get("authorization") == "Bearer alice", "authentication failed"
    key = headers.get("sec-websocket-key")
    assert key, "WebSocket key missing"
    accept = base64.b64encode(hashlib.sha1((key + GUID).encode("ascii")).digest()).decode("ascii")
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "Sec-WebSocket-Protocol: raep.v2\r\n\r\n"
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
        "Sec-WebSocket-Protocol: raep.v2\r\n"
        f"Authorization: Bearer {token}\r\n\r\n"
    )
    connection.sendall(request.encode("ascii"))
    file = connection.makefile("rb")
    status = file.readline(8192).decode("ascii").strip()
    headers = {}
    for _ in range(64):
        line = file.readline(8192)
        if line in (b"\r\n", b"\n", b""):
            break
        name, value = line.decode("latin-1").split(":", 1)
        headers[name.lower()] = value.strip()
    else:
        raise AssertionError("oversized upgrade headers")
    assert " 101 " in status, f"upgrade failed: {status}"
    expected = base64.b64encode(hashlib.sha1((key + GUID).encode("ascii")).digest()).decode("ascii")
    assert headers.get("sec-websocket-accept") == expected, "invalid WebSocket accept key"
    assert headers.get("sec-websocket-protocol") == "raep.v2", "server did not select raep.v2"
    return WebSocket(connection, file, client_side=True)


IDS = count(1)
CORE = {"standard": [], "extensions": []}
DOMAIN = {"name": "raep.reference.agent", "version": "1"}


def send(ws, kind, payload, metadata=None):
    identifier = f"python-frame-{next(IDS)}"
    ws.send(json.dumps({
        "header": {"version": "2.0", "id": identifier,
                   "timestamp": time.time_ns() // 1_000_000, "metadata": metadata},
        "message": {"type": kind, "payload": payload},
    }))
    return identifier


def receive(ws, kind=None):
    frame = ws.receive()
    assert frame is not None, f"closed while awaiting {kind}"
    header, message = frame["header"], frame["message"]
    assert header["version"] == "2.0" and header["id"], header
    assert isinstance(header["timestamp"], int)
    if kind is not None:
        assert message["type"] == kind, message
    if message["type"].startswith(("request.", "control.")):
        assert header["metadata"] is None
    return header, message["type"], message["payload"]


class Peer:
    """One in-flight request. Do not silently drop intervening events."""
    def __init__(self, ws, after=None, capabilities=()):
        self.ws = ws
        self.events = []
        self.sequence = 0 if after is None else after["sequence"]
        _, _, offer = receive(ws, "control.hello")
        assert offer["limits"]["max_frame_bytes"] > 0
        send(ws, "control.negotiate", {"client": "python", "domain": DOMAIN, "capabilities": ["future_feature", *capabilities]})
        _, _, welcome = receive(ws, "control.welcome")
        assert welcome["connection"] and welcome["capabilities"] == dict(CORE, standard=list(capabilities))

    def request(self, kind, payload, expected):
        request = send(self.ws, "request." + kind, payload)
        for _ in range(64):
            header, name, value = receive(self.ws)
            if name.startswith("event."):
                assert len(self.events) < 64
                self.events.append((header, name, value))
                continue
            assert header["metadata"] == {"request": request}, header
            assert name == "response." + expected, (name, value)
            return value
        raise AssertionError(f"no correlated answer to {kind}")

    def attach(self, target, invocation, after=None):
        self.binding = self.request("attach", {
            "invocation": invocation, "target": target, "access": "acquire_controller", "after": after,
        }, "attached")
        assert self.binding["mode"] == "controller" and self.binding["attachment"]
        if "existing" in target:
            assert self.binding["session"] == target["existing"]
        if after is not None:
            assert self.binding["stream"] == after["stream"]

    def event(self, expected):
        header, name, payload = self.events.pop(0) if self.events else receive(self.ws)
        assert name == "event." + expected, (name, payload)
        self.sequence += 1
        metadata = header["metadata"]
        assert metadata["session"] == self.binding["session"]
        assert metadata["position"] == self.position(), metadata
        if expected == "withheld":
            assert payload == {} and metadata.get("request") is None
        return payload

    def position(self):
        return {"stream": self.binding["stream"], "sequence": self.sequence}

    def ack(self):
        assert self.sequence > 0
        send(self.ws, "control.ack", {
            "attachment": self.binding["attachment"], "position": self.position(),
        })


def interop_server(ws, index):
    send(ws, "control.hello", {
        "server_version": "python-peer", "domain": DOMAIN, "capabilities": ["future_feature"],
        "limits": {"max_frame_bytes": 1048576, "replay_buffer_events": 16},
    })
    _, _, offer = receive(ws, "control.negotiate")
    assert offer["client"] and offer["domain"] == DOMAIN
    send(ws, "control.welcome", {"connection": f"connection-{index}", "domain": DOMAIN, "capabilities": CORE})
    header, _, attach = receive(ws, "request.attach")
    assert attach["target"] == {"existing": "session-1"} and attach["access"] == "acquire_controller"
    after = {"stream": "stream-1", "sequence": 1} if index == 2 else None
    assert attach.get("after") == after, attach
    binding = f"attachment-{index}"
    sequence = 2 if index == 2 else 1
    send(ws, "response.attached", {
        "session": "session-1", "attachment": binding, "stream": "stream-1",
        "mode": "controller", "high_water": sequence,
    }, {"request": header["id"]})
    position = {"stream": "stream-1", "sequence": sequence}
    send(ws, "event.execution", {
        "execution_id": "execution-1",
        "observation": {"kind": "lifecycle", "value": {
            "phase": "active" if sequence == 2 else "admitted",
        }},
    }, {"session": "session-1", "position": position, "request": None})
    _, _, ack = receive(ws, "control.ack")
    assert ack == {"attachment": binding, "position": position}, ack


def python_server():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        listener.settimeout(10)
        print(f"READY {listener.getsockname()[1]}", flush=True)
        # The Rust client connects twice; Python independently checks the same peer.
        for index in (1, 2, 3):
            connection, _ = listener.accept()
            with closing(accept_websocket(connection)) as ws:
                interop_server(ws, index)


def self_check(url, token):
    with closing(connect_websocket(url, token)) as ws:
        peer = Peer(ws)
        peer.attach({"existing": "session-1"}, "python-attach")
        assert peer.event("execution") == {
            "execution_id": "execution-1",
            "observation": {"kind": "lifecycle", "value": {"phase": "admitted"}},
        }
        peer.ack()


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("peer checks require assertions")
    if sys.argv[1:] == ["server"]:
        python_server()
    elif len(sys.argv) == 4 and sys.argv[1] == "client":
        self_check(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 4 and sys.argv[1] == "exercise":
        from independent_agent import exercise
        exercise(connect_websocket, Peer, sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 4 and sys.argv[1] == "projection":
        from independent_agent import projection
        projection(connect_websocket, Peer, sys.argv[2], sys.argv[3])
    else:
        raise SystemExit("expected server | (client|exercise|projection) URL TOKEN")

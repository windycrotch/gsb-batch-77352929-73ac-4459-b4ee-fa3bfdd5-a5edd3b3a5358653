#!/usr/bin/env python3
"""
Minimal thread-safe Redis-protocol (RESP2) sample server for local
verification only.

The ForgetURL server uses Redis solely for X-Token -> uid lookup
(auth:tk:<token>) plus optional AVM codes and a rate limiter client. This
small server implements the command surface those paths exercise
(PING/HELLO/GET/SET/DEL/EXPIRE/EXISTS/TTL/... and a permissive EVAL family)
backed by an in-memory dict, so the full Go HTTP stack can be verified on a
machine without a real Redis. The production deployment still uses real
Redis; this is explicitly a local test double ("自造 Redis 样例").

Run:  python verify/fake_redis.py --host 127.0.0.1 --port 6379
"""
from __future__ import annotations

import argparse
import socketserver
import threading
import time


class Store:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.expires: dict[str, float] = {}
        self.lock = threading.Lock()

    def _purge(self, key: str) -> None:
        exp = self.expires.get(key)
        if exp is not None and exp <= time.time():
            self.data.pop(key, None)
            self.expires.pop(key, None)

    def get(self, key: str) -> bytes | None:
        with self.lock:
            self._purge(key)
            return self.data.get(key)

    def set(self, key: str, value: bytes, ttl_ms: int | None = None) -> None:
        with self.lock:
            self.data[key] = value
            if ttl_ms and ttl_ms > 0:
                self.expires[key] = time.time() + ttl_ms / 1000.0
            else:
                self.expires.pop(key, None)

    def delete(self, *keys: str) -> int:
        n = 0
        with self.lock:
            for key in keys:
                self._purge(key)
                if key in self.data:
                    del self.data[key]
                    self.expires.pop(key, None)
                    n += 1
        return n

    def exists(self, key: str) -> int:
        return 1 if self.get(key) is not None else 0

    def expire(self, key: str, seconds: int) -> int:
        with self.lock:
            self._purge(key)
            if key not in self.data:
                return 0
            self.expires[key] = time.time() + max(0, seconds)
            return 1

    def ttl(self, key: str) -> int:
        with self.lock:
            self._purge(key)
            if key not in self.data:
                return -2
            exp = self.expires.get(key)
            if exp is None:
                return -1
            return max(0, int(exp - time.time()))


STORE = Store()


def enc_simple(s: str) -> bytes:
    return b"+" + s.encode() + b"\r\n"


def enc_error(msg: str) -> bytes:
    return b"-" + msg.encode() + b"\r\n"


def enc_int(n: int) -> bytes:
    return b":" + str(n).encode() + b"\r\n"


def enc_bulk(value: bytes | None) -> bytes:
    if value is None:
        return b"$-1\r\n"
    return b"$" + str(len(value)).encode() + b"\r\n" + value + b"\r\n"


def enc_array(items: list[bytes]) -> bytes:
    out = b"*" + str(len(items)).encode() + b"\r\n"
    return out + b"".join(items)


def enc_map_resp3(pairs: list[tuple[bytes, bytes]]) -> bytes:
    # RESP3 map: %<count> CRLF followed by alternating key/value encoded values.
    out = b"%" + str(len(pairs)).encode() + b"\r\n"
    for key, value in pairs:
        out += enc_bulk(key) + value
    return out


def hello_reply(protocol_arg: str) -> bytes:
    proto = 3 if protocol_arg == "3" else 2
    pairs = [
        (b"server", enc_bulk(b"fakeredis")),
        (b"version", enc_bulk(b"7.0.0-fake")),
        (b"proto", enc_int(proto)),
        (b"id", enc_int(1)),
        (b"mode", enc_bulk(b"standalone")),
        (b"role", enc_bulk(b"master")),
    ]
    if proto == 3:
        return enc_map_resp3(pairs)
    flat: list[bytes] = []
    for key, value in pairs:
        flat.append(enc_bulk(key))
        flat.append(value)
    return enc_array(flat)


class RespHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        f = self.rfile
        w = self.wfile
        while True:
            try:
                line = f.readline()
            except OSError:
                return
            if not line:
                return
            line = line.strip()
            if not line:
                continue
            if line[0:1] != b"*":
                # Inline command (rare for clients); support simple cases.
                parts = line.split()
                if not parts:
                    continue
                args = [p for p in parts]
            else:
                try:
                    count = int(line[1:])
                except ValueError:
                    w.write(enc_error("ERR protocol error"))
                    w.flush()
                    return
                args = []
                ok = True
                for _ in range(count):
                    len_line = f.readline()
                    if not len_line or len_line[0:1] != b"$":
                        ok = False
                        break
                    try:
                        blen = int(len_line[1:])
                    except ValueError:
                        ok = False
                        break
                    if blen < 0:
                        args.append(b"")
                        continue
                    payload = f.read(blen)
                    f.read(2)  # trailing CRLF
                    args.append(payload)
                if not ok:
                    w.write(enc_error("ERR protocol error"))
                    w.flush()
                    return

            try:
                reply = self.dispatch(args)
            except Exception as exc:  # never kill the connection on a weird command
                reply = enc_error(f"ERR fake-redis: {exc}")
            try:
                w.write(reply)
                w.flush()
            except OSError:
                return

    def dispatch(self, args: list[bytes]) -> bytes:
        if not args:
            return enc_error("ERR empty command")
        cmd = args[0].decode(errors="replace").upper()
        a = [x.decode(errors="replace") for x in args[1:]]
        raw = args[1:]

        if cmd == "PING":
            return enc_simple("PONG") if not a else enc_bulk(args[1])
        if cmd == "HELLO":
            # Answer with the map shape (RESP2 array-map or RESP3 map) the
            # client negotiated, so redis-py 7 (default RESP3) and go-redis
            # (RESP2) both complete their handshake.
            return hello_reply(a[0] if a else "2")
        if cmd == "ECHO":
            return enc_bulk(raw[0] if raw else b"")
        if cmd == "GET":
            if len(a) < 1:
                return enc_error("ERR wrong number of arguments for 'get'")
            return enc_bulk(STORE.get(a[0]))
        if cmd == "SET":
            if len(a) < 2:
                return enc_error("ERR wrong number of arguments for 'set'")
            key, value = a[0], args[2]
            ttl_ms = None
            i = 2
            while i < len(a):
                opt = a[i].upper()
                if opt in ("EX",) and i + 1 < len(a):
                    ttl_ms = int(a[i + 1]) * 1000
                    i += 2
                elif opt == "PX" and i + 1 < len(a):
                    ttl_ms = int(a[i + 1])
                    i += 2
                elif opt in ("EXAT", "PXAT") and i + 1 < len(a):
                    ts = int(a[i + 1])
                    ttl_ms = max(1, int((ts - time.time()) * 1000))
                    i += 2
                elif opt == "KEEPTTL":
                    i += 1
                elif opt in ("NX", "XX"):
                    i += 1
                else:
                    i += 1
            STORE.set(key, value, ttl_ms)
            return enc_simple("OK")
        if cmd == "DEL" or cmd == "UNLINK":
            return enc_int(STORE.delete(*a))
        if cmd == "EXISTS":
            return enc_int(sum(STORE.exists(k) for k in a))
        if cmd == "EXPIRE":
            return enc_int(STORE.expire(a[0], int(a[1])))
        if cmd == "TTL":
            return enc_int(STORE.ttl(a[0]))
        if cmd == "PTTL":
            ttl = STORE.ttl(a[0])
            return enc_int(-1 if ttl == -1 else -2 if ttl == -2 else ttl * 1000)
        if cmd in ("FLUSHDB", "FLUSHALL"):
            with STORE.lock:
                STORE.data.clear()
                STORE.expires.clear()
            return enc_simple("OK")
        if cmd == "DBSIZE":
            with STORE.lock:
                return enc_int(len(STORE.data))
        if cmd == "KEYS":
            with STORE.lock:
                keys = [k.encode() for k in STORE.data if STORE.get(k) is not None]
            return enc_array([enc_bulk(k) for k in keys])
        if cmd == "CLIENT" or cmd == "CONFIG" or cmd == "SELECT":
            return enc_simple("OK")
        if cmd == "COMMAND":
            return enc_array([])
        if cmd in ("EVAL", "EVALSHA"):
            # Rate limiter / script probes: allow everything.
            return enc_int(1)
        if cmd == "SCRIPT" and len(a) >= 1 and a[0].upper() == "LOAD":
            return enc_bulk(b"0000000000000000000000000000000000000000")
        if cmd == "AUTH":
            return enc_simple("OK")
        # Unknown commands are accepted as OK so optional client features never
        # block the verification traffic.
        return enc_simple("OK")


class ThreadedServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = True


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6379)
    args = ap.parse_args()
    server = ThreadedServer((args.host, args.port), RespHandler)
    print(f"fake-redis listening on {args.host}:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

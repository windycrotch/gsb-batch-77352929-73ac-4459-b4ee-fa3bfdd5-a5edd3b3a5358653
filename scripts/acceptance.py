#!/usr/bin/env python3
"""End-to-end acceptance for the hodor gateway.

Starts the real gateway binary and a real upstream on local ports and
drives them with real HTTP clients. Covers:

  * per-client-identity rate limiting and lockout, direct and behind a
    trusted proxy, including forged X-Forwarded-For headers
  * Retry-After monotonicity, lockout escalation, success clearing
  * forwarded headers observed by the upstream
  * graceful shutdown: in-flight requests drain, new connections are
    refused, over-budget requests fail fast, exit within the 5s budget
  * load: 200 concurrent clients for 30s, P95/P99 of successful
    requests, resident memory growth

Usage: python scripts/acceptance.py [--bin target/release/hodor.exe]
                                    [--only REGEX] [--skip-load]
"""

import argparse
import ctypes
import ctypes.wintypes as wt
import http.client
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PASSWORD = "acceptance-secret"
SHUTDOWN_BUDGET = 5.0
BASE_ENV_KEYS = [
    "SystemRoot", "SYSTEMROOT", "SystemDrive", "WINDIR", "windir",
    "PATH", "TEMP", "TMP", "COMSPEC", "USERPROFILE", "APPDATA",
]

results = []


def report(name, ok, detail=""):
    results.append((name, ok, detail))
    mark = "PASS" if ok else "FAIL"
    line = f"[{mark}] {name}"
    if detail:
        line += f" -- {detail}"
    print(line, flush=True)


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class UpstreamHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, code, body, content_type="text/plain"):
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        with self.server.lock:
            self.server.hits += 1
        path, _, query = self.path.partition("?")
        if path == "/echo":
            headers = {}
            for key, value in self.headers.items():
                headers[key.lower()] = value
            self._send(200, json.dumps(headers), "application/json")
        elif path == "/slow":
            match = re.search(r"ms=(\d+)", query)
            time.sleep(int(match.group(1)) / 1000.0 if match else 1.0)
            self._send(200, "slow-done")
        elif path == "/hang":
            time.sleep(30)
            self._send(200, "hang-done")
        else:
            self._send(200, "Ok")


class UpstreamServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 256

    def handle_error(self, request, client_address):
        # Clients going away mid-request is expected in these tests.
        pass


class Upstream:
    def __init__(self):
        self.server = UpstreamServer(("127.0.0.1", 0), UpstreamHandler)
        self.server.hits = 0
        self.server.lock = threading.Lock()
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def hits(self):
        with self.server.lock:
            return self.server.hits

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


class Gateway:
    def __init__(self, binary, listen_port, upstream_port, **extra_env):
        env = {k: os.environ[k] for k in BASE_ENV_KEYS if k in os.environ}
        env.update({
            "PASSWORD": PASSWORD,
            "UPSTREAM": f"http://127.0.0.1:{upstream_port}",
            "LISTEN": f"127.0.0.1:{listen_port}",
            "SECRET": "acceptance-signing-secret",
        })
        env.update({k: str(v) for k, v in extra_env.items()})
        self.port = listen_port
        self.log_path = os.path.join(
            tempfile.gettempdir(), f"hodor-acceptance-{listen_port}.log")
        self.log = open(self.log_path, "wb")
        popen_kwargs = {}
        if os.name == "nt":
            popen_kwargs["creationflags"] = (
                subprocess.CREATE_NEW_PROCESS_GROUP
                | subprocess.CREATE_NEW_CONSOLE)
        self.proc = subprocess.Popen(
            [binary],
            env=env,
            stdout=self.log,
            stderr=subprocess.STDOUT,
            **popen_kwargs,
        )

    def wait_ready(self, timeout=15.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(
                    f"gateway exited early rc={self.proc.returncode}, "
                    f"log: {self.log_path}")
            try:
                resp = request(self.port, "GET", "/_gate/health", timeout=2)
                if resp.status == 200 and resp.body == b"ok":
                    return
            except OSError:
                pass
            time.sleep(0.1)
        raise AssertionError(f"gateway not ready, log: {self.log_path}")

    def signal_shutdown(self):
        if os.name == "nt":
            self.proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            self.proc.send_signal(signal.SIGTERM)

    def wait_exit(self, timeout):
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self.log.close()


class Response:
    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self.body = body

    def header(self, name):
        return self.headers.get(name.lower())


def request(port, method, path, body=None, headers=None, timeout=15.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        return Response(
            resp.status, {k.lower(): v for k, v in resp.getheaders()}, data)
    finally:
        conn.close()


def request_multi_header(port, method, path, header_lines, body=None,
                         timeout=15.0):
    """Send a request with repeated header lines (e.g. two X-Forwarded-For)."""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.putrequest(method, path)
        for name, value in header_lines:
            conn.putheader(name, value)
        if body is not None:
            conn.putheader("Content-Length", str(len(body)))
        conn.endheaders(body)
        resp = conn.getresponse()
        data = resp.read()
        return Response(
            resp.status, {k.lower(): v for k, v in resp.getheaders()}, data)
    finally:
        conn.close()


def login(port, password, xff=None, xff_lines=None):
    body = f"password={password}".encode()
    if xff_lines is not None:
        lines = [("Content-Type", "application/x-www-form-urlencoded")]
        lines += [("X-Forwarded-For", value) for value in xff_lines]
        return request_multi_header(
            port, "POST", "/_gate/login", lines, body=body)
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    if xff is not None:
        headers["X-Forwarded-For"] = xff
    return request(port, "POST", "/_gate/login", body=body, headers=headers)


def retry_after(resp):
    assert resp.status == 429, f"expected 429, got {resp.status}"
    value = resp.header("retry-after")
    assert value is not None, "429 without Retry-After"
    return int(value)


def cookie_from(resp):
    set_cookie = resp.header("set-cookie")
    assert set_cookie, "login did not set a cookie"
    return set_cookie.split(";")[0]


SCENARIOS = {}


def scenario(name):
    def decorator(fn):
        SCENARIOS[name] = fn
        return fn
    return decorator


@scenario("window failures, lockout escalation, monotonic Retry-After, success clears")
def scenario_limit_and_lockout(ctx):
    gw = ctx.gateway()
    try:
        # A successful login clears earlier failures.
        for _ in range(3):
            assert login(gw.port, "wrong").status == 401
        assert login(gw.port, PASSWORD).status == 303

        # Five failures inside the window are tolerated, the sixth
        # attempt is rejected.
        for _ in range(5):
            assert login(gw.port, "wrong").status == 401
        samples = [retry_after(login(gw.port, "wrong"))]
        assert 1 <= samples[0] <= 60, samples

        # Retry-After never climbs while the window is full.
        for _ in range(3):
            time.sleep(1.0)
            samples.append(retry_after(login(gw.port, "wrong")))
        assert all(b <= a for a, b in zip(samples, samples[1:])), samples

        # Let the window slide, then push to the lockout threshold. Poll
        # instead of sleeping a fixed amount: a 429 costs nothing and the
        # first 401 means the window freed up (failure #6 is recorded).
        deadline = time.monotonic() + 80
        while login(gw.port, "wrong").status != 401:
            assert time.monotonic() < deadline, "failure window never slid"
            time.sleep(2)
        for _ in range(4):
            assert login(gw.port, "wrong").status == 401
        locked = [retry_after(login(gw.port, "wrong"))]
        assert 50 <= locked[0] <= 60, locked

        # Still monotonic during the lockout.
        for _ in range(2):
            time.sleep(1.0)
            locked.append(retry_after(login(gw.port, "wrong")))
        assert all(b <= a for a, b in zip(locked, locked[1:])), locked

        # After the lockout expires, one more failure escalates it.
        deadline = time.monotonic() + 80
        while login(gw.port, "wrong").status != 401:
            assert time.monotonic() < deadline, "lockout never expired"
            time.sleep(2)
        escalated = retry_after(login(gw.port, "wrong"))
        assert 110 <= escalated <= 120, escalated
    finally:
        gw.kill()


@scenario("concurrent logins keep per-identity counts consistent")
def scenario_concurrent_logins(ctx):
    gw = ctx.gateway()
    try:
        # Successful logins are never throttled, even in a burst.
        barrier = threading.Barrier(20)
        statuses = []
        lock = threading.Lock()

        def good_login():
            barrier.wait()
            resp = login(gw.port, PASSWORD)
            with lock:
                statuses.append(resp.status)

        threads = [threading.Thread(target=good_login) for _ in range(20)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert statuses.count(303) == 20, statuses

        # A burst of failures is recorded consistently: every request is
        # answered deterministically and the identity ends up limited.
        barrier = threading.Barrier(10)
        statuses.clear()

        def wrong_login():
            barrier.wait()
            resp = login(gw.port, "wrong")
            with lock:
                statuses.append(resp.status)

        threads = [threading.Thread(target=wrong_login) for _ in range(10)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert all(status in (401, 429) for status in statuses), statuses
        assert 401 in statuses, statuses
        assert login(gw.port, "wrong").status == 429
    finally:
        gw.kill()


@scenario("trusted proxy: per-client identity, forged headers contained")
def scenario_trusted_proxy(ctx):
    gw = ctx.gateway(TRUST_PROXY="true", TRUSTED_PROXY_CIDRS="127.0.0.0/8")
    try:
        # Failures pin to the forwarded client, not the shared peer.
        for _ in range(5):
            assert login(gw.port, "wrong", xff="10.9.0.1").status == 401
        assert login(gw.port, "wrong", xff="10.9.0.1").status == 429
        # A different client behind the same peer is unaffected.
        assert login(gw.port, "wrong", xff="10.9.0.2").status == 401

        # The rightmost entry across repeated header lines wins, so a
        # client cannot smuggle a forged identity past its proxy.
        assert login(gw.port, "wrong",
                     xff_lines=["1.2.3.4", "10.9.0.1"]).status == 429
        assert login(gw.port, "wrong",
                     xff_lines=["10.9.0.1", "10.9.0.2"]).status == 401

        # Without a forwarding header the peer address is the identity.
        for _ in range(5):
            assert login(gw.port, "wrong").status == 401
        assert login(gw.port, "wrong").status == 429
        assert login(gw.port, "wrong", xff="10.9.0.3").status == 401
    finally:
        gw.kill()


@scenario("untrusted peer: forged forwarding headers change nothing")
def scenario_untrusted_peer(ctx):
    # TRUST_PROXY off entirely.
    gw = ctx.gateway()
    try:
        for _ in range(5):
            assert login(gw.port, "wrong", xff="1.2.3.4").status == 401
        assert login(gw.port, "wrong", xff="1.2.3.4").status == 429
        assert login(gw.port, "wrong", xff="9.9.9.9").status == 429
    finally:
        gw.kill()

    # TRUST_PROXY on, but the peer is outside the trusted networks.
    gw = ctx.gateway(TRUST_PROXY="true", TRUSTED_PROXY_CIDRS="10.0.0.0/8")
    try:
        for _ in range(5):
            assert login(gw.port, "wrong", xff="1.2.3.4").status == 401
        assert login(gw.port, "wrong", xff="1.2.3.4").status == 429
        assert login(gw.port, "wrong", xff="9.9.9.9").status == 429
    finally:
        gw.kill()


@scenario("upstream observes auth method and forwarding chain")
def scenario_forwarded_headers(ctx):
    upstream = ctx.upstream
    gw = ctx.gateway(TRUST_PROXY="true", TRUSTED_PROXY_CIDRS="127.0.0.0/8")
    try:
        resp = login(gw.port, PASSWORD, xff="203.0.113.9")
        assert resp.status == 303
        cookie = cookie_from(resp)

        hits_before = upstream.hits
        echo = request(gw.port, "GET", "/echo",
                       headers={"Cookie": cookie,
                                "X-Forwarded-For": "203.0.113.9"})
        assert echo.status == 200, echo.status
        seen = json.loads(echo.body)
        assert seen.get("x-hodor-auth") == "password", seen
        assert seen.get("x-forwarded-for") == "203.0.113.9, 127.0.0.1", seen
        assert seen.get("x-forwarded-proto") == "http", seen

        # Unauthenticated requests never reach the upstream.
        denied = request(gw.port, "GET", "/echo")
        assert denied.status == 401
        assert upstream.hits == hits_before + 1
    finally:
        gw.kill()


@scenario("shutdown drains in-flight requests and refuses new ones")
def scenario_shutdown_drain(ctx):
    gw = ctx.gateway()
    try:
        cookie = cookie_from(login(gw.port, PASSWORD))
        outcome = {}

        def slow_request():
            try:
                outcome["resp"] = request(
                    gw.port, "GET", "/slow?ms=2000",
                    headers={"Cookie": cookie}, timeout=15)
            except Exception as error:
                outcome["error"] = error

        thread = threading.Thread(target=slow_request)
        thread.start()
        time.sleep(0.5)
        started = time.monotonic()
        gw.signal_shutdown()

        # New connections are refused while the old one drains.
        time.sleep(0.3)
        try:
            request(gw.port, "GET", "/_gate/health", timeout=2)
            raise AssertionError("new request served during shutdown")
        except (ConnectionError, http.client.HTTPException, OSError):
            pass

        thread.join(timeout=10)
        assert "resp" in outcome, f"in-flight request lost: {outcome}"
        resp = outcome["resp"]
        assert resp.status == 200 and resp.body == b"slow-done", resp.status

        rc = gw.wait_exit(timeout=SHUTDOWN_BUDGET + 3)
        elapsed = time.monotonic() - started
        assert rc is not None, "process did not exit after drain"
        assert elapsed <= SHUTDOWN_BUDGET + 1.5, elapsed
        assert rc == 0, f"exit code {rc}"
    finally:
        gw.kill()


@scenario("shutdown budget: over-budget requests fail, process exits")
def scenario_shutdown_budget(ctx):
    gw = ctx.gateway(UPSTREAM_HEADER_TIMEOUT=60)
    try:
        cookie = cookie_from(login(gw.port, PASSWORD))
        outcome = {}

        def hanging_request():
            try:
                outcome["resp"] = request(
                    gw.port, "GET", "/hang",
                    headers={"Cookie": cookie}, timeout=30)
            except Exception as error:
                outcome["error"] = (time.monotonic(), error)

        thread = threading.Thread(target=hanging_request)
        thread.start()
        time.sleep(0.5)
        started = time.monotonic()
        gw.signal_shutdown()

        rc = gw.wait_exit(timeout=SHUTDOWN_BUDGET + 3)
        elapsed = time.monotonic() - started
        assert rc is not None, "process still running past the budget"
        assert elapsed <= SHUTDOWN_BUDGET + 1.5, f"exit took {elapsed:.1f}s"

        thread.join(timeout=5)
        assert "resp" not in outcome or outcome["resp"].status != 200, \
            "over-budget request completed"
        assert "error" in outcome, "over-budget request is still hanging"
        failed_at, _ = outcome["error"]
        assert failed_at - started <= SHUTDOWN_BUDGET + 1.5, \
            "client was not released when the process exited"
    finally:
        gw.kill()


@scenario("idle shutdown exits promptly and cleanly")
def scenario_shutdown_idle(ctx):
    gw = ctx.gateway()
    try:
        started = time.monotonic()
        gw.signal_shutdown()
        rc = gw.wait_exit(timeout=SHUTDOWN_BUDGET)
        elapsed = time.monotonic() - started
        assert rc is not None, "process did not exit"
        assert elapsed <= SHUTDOWN_BUDGET, f"exit took {elapsed:.1f}s"
        assert rc == 0, f"exit code {rc}"
    finally:
        gw.kill()


class ProcessMemory:
    def __init__(self, pid):
        self.pid = pid
        if os.name == "nt":
            self.handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
            assert self.handle, "OpenProcess failed"

    def working_set(self):
        if os.name != "nt":
            with open(f"/proc/{self.pid}/status") as status:
                for line in status:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1]) * 1024
            raise AssertionError("VmRSS not found")

        class Counters(ctypes.Structure):
            _fields_ = [
                ("cb", wt.DWORD),
                ("PageFaultCount", wt.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = Counters()
        counters.cb = ctypes.sizeof(Counters)
        ok = ctypes.windll.psapi.GetProcessMemoryInfo(
            self.handle, ctypes.byref(counters), counters.cb)
        assert ok, "GetProcessMemoryInfo failed"
        return counters.WorkingSetSize


def percentile(sorted_values, pct):
    if not sorted_values:
        return 0.0
    rank = (len(sorted_values) - 1) * pct / 100.0
    low = int(rank)
    high = min(low + 1, len(sorted_values) - 1)
    frac = rank - low
    return sorted_values[low] * (1 - frac) + sorted_values[high] * frac


@scenario("load: 200 clients x 30s, P95<=250ms P99<=600ms, RSS delta<=64MiB")
def scenario_load(ctx):
    gw = ctx.gateway()
    try:
        duration = 30.0
        workers = 200
        stop_at = time.monotonic() + duration
        latencies = []
        errors = []
        lock = threading.Lock()
        memory = ProcessMemory(gw.proc.pid)
        baseline = memory.working_set()
        peak = [baseline]
        sampling = threading.Event()

        def sampler():
            while not sampling.is_set():
                peak[0] = max(peak[0], memory.working_set())
                time.sleep(0.25)

        sampler_thread = threading.Thread(target=sampler, daemon=True)
        sampler_thread.start()

        def worker():
            conn = None
            while time.monotonic() < stop_at:
                try:
                    if conn is None:
                        conn = http.client.HTTPConnection(
                            "127.0.0.1", gw.port, timeout=10)
                    t0 = time.perf_counter()
                    conn.request(
                        "POST", "/_gate/login",
                        body=f"password={PASSWORD}",
                        headers={"Content-Type":
                                 "application/x-www-form-urlencoded"})
                    resp = conn.getresponse()
                    resp.read()
                    dt = time.perf_counter() - t0
                    cookie = resp.getheader("Set-Cookie") or ""
                    ok = resp.status == 303
                    with lock:
                        (latencies if ok else errors).append(dt if ok else resp.status)
                    if not ok:
                        continue

                    t0 = time.perf_counter()
                    conn.request("GET", "/echo",
                                 headers={"Cookie": cookie.split(";")[0]})
                    resp = conn.getresponse()
                    resp.read()
                    dt = time.perf_counter() - t0
                    with lock:
                        (latencies if resp.status == 200 else errors).append(
                            dt if resp.status == 200 else resp.status)
                except Exception:
                    with lock:
                        errors.append(-1)
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = None
                    time.sleep(0.05)

        threads = [threading.Thread(target=worker) for _ in range(workers)]
        started = time.monotonic()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        sampling.set()
        sampler_thread.join(timeout=5)

        assert time.monotonic() - started >= duration - 1
        latencies.sort()
        p95 = percentile(latencies, 95) * 1000
        p99 = percentile(latencies, 99) * 1000
        delta_mib = (peak[0] - baseline) / (1024 * 1024)
        detail = (f"requests={len(latencies)} errors={len(errors)} "
                  f"p95={p95:.0f}ms p99={p99:.0f}ms "
                  f"rss_delta={delta_mib:.1f}MiB")
        assert len(latencies) > 1000, detail
        assert len(errors) <= max(10, len(latencies) // 100), detail
        assert p95 <= 250, detail
        assert p99 <= 600, detail
        assert delta_mib <= 64, detail
        return detail
    finally:
        gw.kill()


class Context:
    def __init__(self, binary, upstream):
        self.binary = binary
        self.upstream = upstream

    def gateway(self, **extra_env):
        gw = Gateway(self.binary, free_port(), self.upstream.port, **extra_env)
        gw.wait_ready()
        return gw


def main():
    parser = argparse.ArgumentParser()
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    binary_name = "hodor.exe" if os.name == "nt" else "hodor"
    parser.add_argument("--bin", default=os.path.join(
        repo, "target", "release", binary_name))
    parser.add_argument("--only", default="")
    parser.add_argument("--skip-load", action="store_true")
    args = parser.parse_args()

    if not os.path.exists(args.bin):
        print(f"gateway binary not found: {args.bin}", file=sys.stderr)
        return 2

    upstream = Upstream()
    ctx = Context(args.bin, upstream)
    try:
        for name, fn in SCENARIOS.items():
            if args.only and not re.search(args.only, name):
                continue
            if args.skip_load and name.startswith("load:"):
                continue
            try:
                detail = fn(ctx) or ""
                report(name, True, detail)
            except Exception as error:
                report(name, False, str(error))
    finally:
        upstream.stop()

    failed = [name for name, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} scenarios passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

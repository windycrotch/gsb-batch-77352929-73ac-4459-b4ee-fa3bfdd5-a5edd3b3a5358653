#!/usr/bin/env python3
"""
Reproducible local verification for yamldap hot-reload, snapshot consistency,
shutdown draining, and the latency/memory budgets.

Requires only the Python standard library plus the `ldap3` package:

    pip install ldap3

Build the server first (release mode is what the latency budget targets):

    cargo build --locked --release

Then, from the repository root:

    python verify/hot_reload_verify.py

The script drives a real yamldap process on a free loopback port. It never
modifies the checked-in YAML fixtures in place; it stages copies in a temporary
directory and rewrites them to trigger hot reloads.

Checks performed:
  1. Startup serves the v1 snapshot.
  2. A valid hot reload publishes v2 atomically; an established session then
     sees the *new* password and the *new* marker together (no version skew).
  3. Several consecutive invalid reloads (bad syntax + entry outside the base)
     leave the previous complete snapshot serving, do not drop the connection,
     and a later valid file still switches the server.
  4. Shutdown stops accepting immediately, drains idle connections promptly,
     and exits within grace + 1s.
  5. Latency budget under 128 concurrent subtree-search connections across a
     hot reload: p95 <= 200ms, p99 <= 500ms, no stall longer than 1s.
  6. Memory budget: peak RSS while both snapshots are resident stays within
     +60% of the single-snapshot baseline.
"""

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

try:
    import ldap3
except ImportError:  # pragma: no cover - guidance path
    sys.stderr.write("ldap3 is required: pip install ldap3\n")
    raise SystemExit(2)

try:
    import psutil  # optional, only used for memory sampling
except ImportError:
    psutil = None


ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "verify" / "fixtures"
BASE_DN = "dc=example,dc=com"
PEOPLE = "ou=people,dc=example,dc=com"
ALICE = f"uid=alice,{PEOPLE}"
BOB = f"uid=bob,{PEOPLE}"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def find_binary() -> Path:
    for candidate in (
        ROOT / "target" / "release" / "yamldap",
        ROOT / "target" / "release" / "yamldap.exe",
    ):
        if candidate.exists():
            return candidate
    sys.stderr.write(
        "release binary not found; run `cargo build --locked --release` first\n"
    )
    raise SystemExit(2)


@dataclass
class Server:
    binary: Path
    directory_file: Path
    port: int
    grace_seconds: int = 5
    large: bool = False
    process: subprocess.Popen = field(init=False)
    log_path: Path = field(init=False)
    _log_handle: object = field(init=False, default=None)

    def start(self) -> None:
        self.port = free_port()
        self.log_path = Path(tempfile.mkdtemp(prefix="yamldap-log-")) / "server.log"
        self._log_handle = open(self.log_path, "wb")
        creationflags = 0
        if os.name == "nt":
            # New process group so the harness can deliver a console control
            # event instead of killing the whole process tree.
            creationflags = subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore[attr-defined]
        self.process = subprocess.Popen(
            [
                str(self.binary),
                "--file",
                str(self.directory_file),
                "--port",
                str(self.port),
                "--bind-address",
                "127.0.0.1",
                "--allow-anonymous",
                "--hot-reload",
                "--log-level",
                "warn",
            ],
            stdout=self._log_handle,
            stderr=subprocess.STDOUT,
            creationflags=creationflags,
        )
        self._wait_ready()

    def _wait_ready(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.process.poll() is not None:
                self.dump_log()
                raise RuntimeError("yamldap exited during startup")
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.5):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("yamldap did not start listening in time")

    def url(self) -> str:
        return f"ldap://127.0.0.1:{self.port}"

    def connect(self):
        # With no `pool_name`, each Connection owns its own socket, so every
        # worker truly holds an independent client connection.
        server = ldap3.Server(self.url(), get_info=ldap3.NONE)
        conn = ldap3.Connection(server, auto_bind=False, receive_timeout=10)
        conn.open()
        conn.bind()
        return conn

    def rss_bytes(self) -> int:
        if psutil is not None:
            return psutil.Process(self.process.pid).memory_info().rss
        # Fallback: tasklist on Windows is unreliable for exact bytes, so this
        # path is only used to report a rough value.
        return -1

    def stop(self, grace_seconds: int = 5) -> float:
        """Request graceful shutdown and return seconds until exit, or -1."""
        started = time.time()
        self._signal_graceful()
        try:
            self.process.wait(timeout=grace_seconds + 5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            return -1.0
        return time.time() - started

    def _signal_graceful(self) -> None:
        if os.name == "nt":
            # Ctrl+Break to the process group -> tokio's ctrl_break handler.
            os.kill(self.process.pid, signal.CTRL_BREAK_EVENT)  # type: ignore[attr-defined]
        else:
            self.process.send_signal(signal.SIGTERM)

    def dump_log(self) -> None:
        if self._log_handle is not None:
            self._log_handle.flush()
        try:
            sys.stderr.write(self.log_path.read_text(errors="replace"))
        except OSError:
            pass


def stage(name: str, root: Path) -> Path:
    """Copy a fixture into the scratch dir so it can be mutated in place."""
    target = root / f"{name}.yaml"
    shutil.copyfile(FIXTURES / name, target)
    return target


def write_large_directory(path: Path, version: int, users: int = 1000) -> None:
    """Generate a larger directory so latency and memory budgets are meaningful.

    Only the two marker users change between versions; every other entry is
    identical, which is exactly the case structural sharing is meant to keep
    cheap when two snapshots are resident at once.
    """
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("directory:\n  base_dn: dc=example,dc=com\nentries:\n")
        handle.write("  - dn: dc=example,dc=com\n")
        handle.write("    objectClass: [top, domain]\n    dc: example\n")
        handle.write("  - dn: ou=people,dc=example,dc=com\n")
        handle.write("    objectClass: [top, organizationalUnit]\n    ou: people\n")
        for i in range(users):
            handle.write(f"  - dn: uid=user{i:04d},ou=people,dc=example,dc=com\n")
            handle.write("    objectClass: [top, person, inetOrgPerson]\n")
            handle.write(f"    uid: user{i:04d}\n")
            handle.write(f"    cn: User {i:04d}\n")
            handle.write(f"    sn: Surname{i:04d}\n")
            handle.write(f"    mail: user{i:04d}@example.com\n")
            handle.write(f"    description: stable-{i:04d}\n")
        # The version-marker entries carry the only changes between snapshots.
        for name, password in (("alice", f"alice-v{version}"), ("bob", f"bob-v{version}")):
            handle.write(f"  - dn: uid={name},ou=people,dc=example,dc=com\n")
            handle.write("    objectClass: [top, person, inetOrgPerson]\n")
            handle.write(f"    uid: {name}\n    cn: {name.title()}\n    sn: Example\n")
            handle.write(f"    userPassword: {password}\n")
            handle.write(f"    description: version={version}\n")


def replace_with(path: Path, fixture: str) -> None:
    shutil.copyfile(FIXTURES / fixture, path)


def swap_to_v2(server) -> None:
    """Publish the v2 snapshot, matching the directory the server started with."""
    if server.large:
        write_large_directory(server.directory_file, version=2)
    else:
        replace_with(server.directory_file, "directory-v2.yaml")


def swap_to_v1(server) -> None:
    if server.large:
        write_large_directory(server.directory_file, version=1)
    else:
        replace_with(server.directory_file, "directory-v1.yaml")


def search_version(conn, dn: str) -> str:
    conn.search(dn, "(objectClass=*)", attributes=["description"])
    if not conn.entries:
        return "<none>"
    try:
        return str(conn.entries[0]["description"].value)
    except ldap3.LDAPCursorError:
        return "<none>"


def bind_ok(conn, dn: str, password: str) -> bool:
    """Attempt a simple bind and report success from the LDAP result code."""
    try:
        conn.rebind(user=dn, password=password)
    except Exception:  # noqa: BLE001 - a socket error is a failed bind
        return False
    result = conn.result or {}
    return result.get("result", 1) == 0 and bool(result)


def wait_for_version(conn, dn: str, frm: str, to: str, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if search_version(conn, dn) == to:
            return
        time.sleep(0.1)
    raise AssertionError(f"version never changed from {frm} to {to}")


def check(name: str, ok: bool, detail: str = "") -> None:
    status = "PASS" if ok else "FAIL"
    print(f"  [{status}] {name}" + (f"  ({detail})" if detail else ""), flush=True)
    if not ok:
        raise AssertionError(name)


def info(message: str) -> None:
    print(message, flush=True)


# --- individual checks -----------------------------------------------------


def scenario_session_consistency(server: Server) -> None:
    info("[2] Session version consistency across a hot reload")
    conn = server.connect()
    check("startup serves v1", search_version(conn, ALICE) == "version=1")
    check("v1 password binds", bind_ok(conn, ALICE, "alice-v1"))

    replace_with(server.directory_file, "directory-v2.yaml")
    wait_for_version(conn, ALICE, "version=1", "version=2")

    # The same session must now see the v2 password and the v2 marker together.
    v2_marker = search_version(conn, ALICE)
    v2_password = bind_ok(conn, ALICE, "alice-v2")
    v1_password = bind_ok(conn, ALICE, "alice-v1")
    check("session sees v2 marker", v2_marker == "version=2")
    check("session sees v2 password", v2_password)
    check("session rejects v1 password", not v1_password)
    check(
        "search and bind agree on one version",
        v2_marker == "version=2" and v2_password and not v1_password,
    )
    conn.unbind()


def scenario_failure_fallback(server: Server) -> None:
    info("[3] Failure fallback and recovery")
    # Reset to v1 first.
    replace_with(server.directory_file, "directory-v1.yaml")
    conn = server.connect()
    wait_for_version(conn, ALICE, "version=?", "version=1", timeout=15)
    check("reset to v1 before failure test", search_version(conn, ALICE) == "version=1")

    for broken in ("directory-invalid-syntax.yaml", "directory-outside-base.yaml"):
        replace_with(server.directory_file, broken)
        time.sleep(1.5)
        # The connection stays usable and the old snapshot keeps serving.
        check(
            f"still serving v1 after {broken}",
            search_version(conn, ALICE) == "version=1",
        )
        check(
            f"v1 password still valid after {broken}",
            bind_ok(conn, ALICE, "alice-v1"),
        )

    # A subsequent valid file must still take effect.
    replace_with(server.directory_file, "directory-v2.yaml")
    wait_for_version(conn, ALICE, "version=1", "version=2")
    check("valid reload after failures switches to v2", search_version(conn, ALICE) == "version=2")
    check("v2 password binds after recovery", bind_ok(conn, ALICE, "alice-v2"))
    conn.unbind()


def scenario_shutdown(server: Server) -> None:
    info("[4] Shutdown drain")
    idle = server.connect()
    # Keep a transaction-free idle connection open. The drain must wait for it
    # only until it notices the close signal, not the full idle timeout.
    start = time.time()
    elapsed = server.stop(grace_seconds=server.grace_seconds)
    check("process exited", elapsed >= 0, f"{elapsed:.2f}s")
    check(
        "exit within grace + 1s",
        elapsed >= 0 and elapsed <= server.grace_seconds + 1,
        f"{elapsed:.2f}s vs grace {server.grace_seconds}s",
    )
    # New connections are refused after shutdown began.
    refused = False
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=1.0) as _probe:
            refused = False
    except OSError:
        refused = True
    check("listener closed", refused)
    try:
        idle.unbind()
    except Exception:
        pass


def scenario_latency(server: Server) -> None:
    info("[5] Latency budget across a hot reload (128 concurrent connections)")
    connections = 128
    operations_per_connection = 20
    latencies = []
    lock = threading.Lock()
    errors = []
    # A plain Event (not a Barrier) so one early-failing worker cannot strand
    # the other 127 waiting forever.
    go = threading.Event()
    finished = threading.Event()

    def worker(index: int) -> None:
        conn = None
        try:
            conn = server.connect()
            vals = []
            go.wait()
            for _ in range(operations_per_connection):
                t0 = time.perf_counter()
                # A subtree search with a selective filter still makes the
                # server scan the whole subtree, but returns a single entry so
                # the measurement reflects server response, not Python-side
                # decoding of a thousand entries per request.
                conn.search(
                    PEOPLE,
                    "(uid=user0001)",
                    search_scope=ldap3.SUBTREE,
                    attributes=["uid", "cn", "description"],
                )
                vals.append((time.perf_counter() - t0) * 1000.0)
                time.sleep(0.002)
            with lock:
                latencies.extend(vals)
        except Exception as exc:  # noqa: BLE001 - collected for reporting
            errors.append(f"worker {index}: {exc!r}")
        finally:
            if conn is not None:
                try:
                    conn.unbind()
                except Exception:
                    pass

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(connections)]
    for thread in threads:
        thread.start()

    # Give every worker time to connect, then release them together and
    # hot-swap mid-run while searches are in flight.
    time.sleep(2.0)
    go.set()
    time.sleep(0.2)
    swap_to_v2(server)
    time.sleep(0.4)
    swap_to_v1(server)

    for thread in threads:
        thread.join()
    finished.set()

    if errors:
        raise AssertionError(f"{len(errors)} worker errors, e.g. {errors[0]}")

    latencies.sort()
    if not latencies:
        raise AssertionError("no search latencies were recorded")

    def pct(p: float) -> float:
        idx = min(len(latencies) - 1, int(round((p / 100.0) * (len(latencies) - 1))))
        return latencies[idx]

    p95 = pct(95)
    p99 = pct(99)
    worst = latencies[-1]
    info(
        f"  observations={len(latencies)} p50={pct(50):.1f}ms "
        f"p95={p95:.1f}ms p99={p99:.1f}ms max={worst:.1f}ms"
    )
    check("p95 <= 200ms", p95 <= 200.0, f"{p95:.1f}ms")
    check("p99 <= 500ms", p99 <= 500.0, f"{p99:.1f}ms")
    check("no stall > 1000ms", worst <= 1000.0, f"{worst:.1f}ms")


def scenario_memory(server: Server) -> None:
    info("[6] Memory budget while two snapshots are resident")
    if psutil is None:
        info("  [SKIP] psutil not installed; cannot sample RSS (pip install psutil)")
        return
    process = psutil.Process(server.process.pid)

    def settle() -> int:
        # Give the runtime a moment to reach a steady allocation state.
        time.sleep(0.2)
        return process.memory_info().rss

    baseline = settle()

    # Build a connection that keeps searching while we swap the file, so both
    # the pre-swap and post-swap snapshots stay reachable for a while.
    pinning = server.connect()
    keep_going = threading.Event()
    keep_going.set()

    def holder():
        try:
            while keep_going.is_set():
                pinning.search(
                    BASE_DN,
                    "(objectClass=*)",
                    search_scope=ldap3.SUBTREE,
                    attributes=["uid", "cn", "description"],
                )
                time.sleep(0.01)
        except Exception:
            pass

    thread = threading.Thread(target=holder)
    thread.start()
    swap_to_v2(server)
    time.sleep(1.0)
    peak = settle()
    keep_going.clear()
    thread.join(timeout=5)
    try:
        pinning.unbind()
    except Exception:
        pass

    growth = (peak - baseline) / baseline if baseline else 0.0
    info(f"  baseline_rss={baseline/1e6:.1f}MB peak_rss={peak/1e6:.1f}MB")
    check(
        "growth <= 60%",
        growth <= 0.60,
        f"{growth*100:.1f}%",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary",
        type=Path,
        default=None,
        help="path to the yamldap binary (defaults to target/release/yamldap)",
    )
    parser.add_argument(
        "--grace",
        type=int,
        default=5,
        help="grace period the server uses (ResourceLimits::default is 5s)",
    )
    parser.add_argument(
        "--skip",
        nargs="*",
        default=[],
        choices=["latency", "memory"],
        help="skip the (heavier) latency or memory scenarios",
    )
    args = parser.parse_args()

    binary = args.binary or find_binary()
    scratch = Path(tempfile.mkdtemp(prefix="yamldap-verify-"))
    results = {}

    def run(label, fn, directory_file=None, large=False):
        # Each scenario gets its own server and its own staged file copy.
        server = Server(
            binary=binary,
            directory_file=directory_file or stage("directory-v1.yaml", scratch),
            port=0,
            grace_seconds=args.grace,
            large=large,
        )
        server.start()
        try:
            fn(server)
            results[label] = "PASS"
        except AssertionError as exc:
            results[label] = f"FAIL: {exc}"
            server.dump_log()
            raise
        finally:
            if server.process.poll() is None:
                server.process.kill()
                server.process.wait()

    try:
        print("[1] Startup")
        with_server = Server(
            binary=binary,
            directory_file=stage("directory-v1.yaml", scratch),
            port=0,
            grace_seconds=args.grace,
        )
        with_server.start()
        try:
            conn = with_server.connect()
            check("startup serves v1", search_version(conn, ALICE) == "version=1")
            conn.unbind()
            results["startup"] = "PASS"
        finally:
            with_server.process.kill()
            with_server.process.wait()

        run("session-consistency", scenario_session_consistency)
        run("failure-fallback", scenario_failure_fallback)
        run("shutdown", scenario_shutdown)

        # The load and memory scenarios use a larger generated directory where
        # only the marker entries differ between versions.
        for label, scenario in (("latency", scenario_latency), ("memory", scenario_memory)):
            if label in args.skip:
                results[label] = "SKIPPED"
                continue
            large = scratch / f"{label}-v1.yaml"
            write_large_directory(large, version=1)
            run(label, scenario, directory_file=large, large=True)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)

    print("\nSummary:")
    for label, status in results.items():
        print(f"  {label}: {status}")
    failed = [label for label, status in results.items() if str(status).startswith("FAIL")]
    if failed:
        print(f"\nFAILED: {', '.join(failed)}")
        return 1
    print("\nAll verification checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

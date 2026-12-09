#!/usr/bin/env python3
"""
End-to-end acceptance, concurrency and performance checker for the
shared-page space consistency work.

It drives a REAL running ForgetURL server over HTTP against the local
MySQL + Redis provisioned by local_env_setup.py. No third-party service or
credential is used.

Phases:
  acceptance  Deterministic A1-A8 scenarios over HTTP (order/permissions,
              revocation read/write rejection + placeholder, stale sort 409,
              concurrent join+sort no-loss, idempotent duplicate join,
              remove-placeholder-then-rejoin recovery).
  stress      Sustained mixed join/sort/revoke load with 20 writer workers and
              concurrent getMySpace readers; measures read P95/P99 and the
              server process RSS growth (default 300s = the 5-minute budget).

Examples:
  python verify/space_consistency_check.py --phase acceptance
  python verify/space_consistency_check.py --phase stress --duration 300 \
      --base-url http://127.0.0.1:18080 --server-port 18080
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import requests

try:
    import psutil
except ImportError:  # pragma: no cover
    psutil = None

try:
    import pymysql
except ImportError:  # pragma: no cover
    pymysql = None


# Base58-safe ids accepted by app/conf.ValidPageID. Digits + uppercase only
# so the case-insensitive utf8mb4_general_ci unique index cannot collapse
# sequential tokens that differ only by case.
B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZ"


def b58(num: int) -> str:
    alphabet = B58_ALPHABET
    if num == 0:
        return alphabet[0]
    out = []
    while num > 0:
        num, rem = divmod(num, len(alphabet))
        out.append(alphabet[rem])
    return "".join(reversed(out))


def churn_owner(i: int) -> str:
    return "O" + b58(1000 + i)


def churn_edit(i: int) -> str:
    return "E" + b58(1000 + i)


def join_owner(i: int) -> str:
    return "O" + b58(2000 + i)


def join_edit(i: int) -> str:
    return "E" + b58(2000 + i)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, base_url: str, timeout: float = 15.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()

    def post(self, path: str, payload: dict, token: str | None = None):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["X-Token"] = token
        resp = self.session.post(f"{self.base}{path}", json=payload, headers=headers,
                                 timeout=self.timeout)
        try:
            body = resp.json()
        except Exception:
            body = {"_raw": resp.text[:500]}
        return resp.status_code, body

    def ok(self, status: int, body: dict) -> bool:
        return status == 200 and body.get("code") == 1


class CheckReport:
    def __init__(self):
        self.results: list[tuple[str, bool, str]] = []

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        self.results.append((name, bool(condition), detail))
        flag = "PASS" if condition else "FAIL"
        print(f"[{flag}] {name}" + (f" -- {detail}" if detail and not condition else ""))

    def summary(self) -> int:
        failed = [r for r in self.results if not r[1]]
        print(f"\n{len(self.results) - len(failed)}/{len(self.results)} checks passed")
        return 1 if failed else 0


def data_of(body: dict) -> dict:
    d = body.get("data")
    return d if isinstance(d, dict) else {}


def briefs_by_id(body: dict) -> dict[str, dict]:
    return {b["page_id"]: b for b in data_of(body).get("page_briefs", []) if "page_id" in b}


def brief_ids(body: dict) -> list[str]:
    return [b["page_id"] for b in data_of(body).get("page_briefs", [])]


# ---------------------------------------------------------------------------
# Acceptance phase (A1-A8)
# ---------------------------------------------------------------------------

def run_acceptance(args) -> int:
    c = Client(args.base_url)
    owner = args.owner_token
    member = args.member_token
    rep = CheckReport()
    tag = str(int(time.time()))[-6:]

    # --- Owner creates a page and issues R/E links -----------------------
    st, body = c.post("/space/createPage", {
        "title": f"Acceptance Owner Page {tag}", "brief": "e2e",
        "collections": [{"title": "F", "links": [{"title": "L", "url": "https://example.com"}]}],
    }, owner)
    rep.check("A1-setup owner createPage", c.ok(st, body), f"status={st} body={body}")
    owner_pid = data_of(body).get("page_id")
    rep.check("A1-setup owner page_id returned", bool(owner_pid), str(body)[:300])

    st, body = c.post("/space/addPageLink", {"page_id": owner_pid, "page_type": "readonly"}, owner)
    rid = data_of(body).get("new_page_id")
    rep.check("A1-setup readonly link", c.ok(st, body) and bool(rid), f"{st} {body}")

    st, body = c.post("/space/addPageLink", {"page_id": owner_pid, "page_type": "edit"}, owner)
    eid = data_of(body).get("new_page_id")
    rep.check("A1-setup edit link", c.ok(st, body) and bool(eid), f"{st} {body}")

    # --- Member has their own page (known first entry) --------------------
    st, body = c.post("/space/createPage", {
        "title": f"Member Own {tag}", "brief": "", "collections": [],
    }, member)
    my_own = data_of(body).get("page_id")
    rep.check("A1-setup member own page", c.ok(st, body) and bool(my_own), f"{st} {body}")

    # --- A1: normal join appends with correct permissions -----------------
    st, body = c.post("/space/addSharedPage", {"page_id": rid}, member)
    d = data_of(body)
    pb = d.get("page_brief") or {}
    conf = pb.get("page_conf") or {}
    rep.check("A1 join readonly success", c.ok(st, body), f"{st} {body}")
    rep.check("A1 join not already_added", d.get("already_added") is False, str(d)[:300])
    rep.check("A1 joined brief keeps R token", pb.get("page_id") == rid, str(pb)[:200])
    rep.check("A1 readonly permission", conf.get("read_only") is True and conf.get("can_edit") is False,
              str(conf))
    ids_after_join = d.get("page_ids") or []
    rep.check("A1 new entry appended at end", bool(ids_after_join) and ids_after_join[-1] == rid,
              str(ids_after_join[-5:]))

    st, body = c.post("/space/getMySpace", {}, member)
    space = data_of(body)
    ids = brief_ids(body)
    bmap = briefs_by_id(body)
    rep.check("A1 getMySpace contains R entry", rid in bmap, f"ids tail={ids[-5:]}")
    if rid in bmap:
        cb = bmap[rid].get("page_conf") or {}
        rep.check("A1 list permission readonly", cb.get("read_only") is True and cb.get("can_edit") is False,
                  str(cb))
    rep.check("A1 order: own page before joined R", my_own in ids and rid in ids and ids.index(my_own) < ids.index(rid),
              f"own={my_own} rid={rid}")

    # Join the edit link too.
    st, body = c.post("/space/addSharedPage", {"page_id": eid}, member)
    rep.check("A1 join edit success", c.ok(st, body), f"{st} {body}")
    cb = ((data_of(body).get("page_brief") or {}).get("page_conf") or {})
    rep.check("A1 edit permission can_edit=true can_delete=false",
              cb.get("can_edit") is True and cb.get("can_delete") is False and cb.get("read_only") is False,
              str(cb))

    # --- A6: duplicate join is idempotent and keeps order -----------------
    order_before = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    st, body = c.post("/space/addSharedPage", {"page_id": rid}, member)
    d = data_of(body)
    order_after_resp = d.get("page_ids") or []
    rep.check("A6 duplicate join already_added", c.ok(st, body) and d.get("already_added") is True, f"{st} {body}")
    rep.check("A6 duplicate join does not change order", order_after_resp == order_before,
              f"before tail={order_before[-4:]} after={order_after_resp[-4:]}")
    st, body = c.post("/space/getMySpace", {}, member)
    rep.check("A6 no duplicate R entry in space", brief_ids(body).count(rid) == 1,
              f"count={brief_ids(body).count(rid)}")

    # --- A3: stale-base sort conflicts; fresh sort succeeds ---------------
    current = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    stale_base = [x for x in current if x != eid]  # simulate a list missing the E join
    stale_payload = {"page_ids": list(reversed(stale_base)), "base_page_ids": stale_base, "check_base": True}
    st, body = c.post("/space/savePageIds", stale_payload, member)
    code = body.get("code")
    rep.check("A3 stale sort returns conflict code 409", code == 409,
              f"http={st} code={code} msg={body.get('msg')}")
    after_stale = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    rep.check("A3 conflicted sort changed nothing", after_stale == current,
              f"before len={len(current)} after len={len(after_stale)}")

    fresh_order = list(reversed(current))
    st, body = c.post("/space/savePageIds",
                      {"page_ids": fresh_order, "base_page_ids": current, "check_base": True}, member)
    rep.check("A3 fresh sort succeeds", c.ok(st, body), f"http={st} body={str(body)[:300]}")
    persisted = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    rep.check("A3 fresh order persisted", persisted == fresh_order,
              f"want tail={fresh_order[-5:]} got tail={persisted[-5:]}")
    # Restore a natural order for later phases.
    c.post("/space/savePageIds", {"page_ids": current, "base_page_ids": fresh_order, "check_base": True}, member)

    # --- A4: 20 concurrent joins + 20 stale sorts lose no entry ----------
    n = 20
    link_ids = []
    for i in range(n):
        st, body = c.post("/space/createPage", {"title": f"Race Owner {tag}-{i}", "collections": []}, owner)
        op = data_of(body).get("page_id")
        st, body = c.post("/space/addPageLink", {"page_id": op, "page_type": "edit"}, owner)
        epid = data_of(body).get("new_page_id")
        if epid:
            link_ids.append(epid)
    rep.check("A4 setup 20 race links", len(link_ids) == n, f"created={len(link_ids)}")

    join_results: list[tuple[str, int, dict]] = []
    sort_conflicts = {"n": 0}
    sort_ok = {"n": 0}
    lock = threading.Lock()

    def join_worker(pid: str):
        st, body = c.post("/space/addSharedPage", {"page_id": pid}, member)
        with lock:
            join_results.append((pid, st, body))

    def sort_worker():
        _, sb = c.post("/space/getMySpace", {}, member)
        cur = brief_ids(sb)
        if not cur:
            return
        st, body = c.post("/space/savePageIds", {
            "page_ids": list(reversed(cur)), "base_page_ids": cur, "check_base": True,
        }, member)
        with lock:
            if body.get("code") == 409:
                sort_conflicts["n"] += 1
            elif c.ok(st, body):
                sort_ok["n"] += 1
            else:
                rep.check("A4 sort unexpected error", False, f"{st} {str(body)[:200]}")

    with ThreadPoolExecutor(max_workers=40) as ex:
        for pid in link_ids:
            ex.submit(join_worker, pid)
        for _ in range(n):
            ex.submit(sort_worker)

    failed_joins = [(p, s, b) for p, s, b in join_results if not c.ok(s, b)]
    rep.check("A4 all 20 concurrent joins succeed", len(failed_joins) == 0,
              f"failures={[(p, s, b.get('code')) for p, s, b in failed_joins][:5]}")
    final_ids = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    dupes = {x for x in final_ids if final_ids.count(x) > 1}
    rep.check("A4 no duplicate entries after race", not dupes, f"dupes={dupes}")
    missing = [p for p in link_ids if p not in final_ids]
    rep.check("A4 every concurrent join preserved", not missing, f"missing={missing[:5]}")
    rep.check("A4 stale sorts produced conflicts or successes",
              sort_conflicts["n"] + sort_ok["n"] == n,
              f"conflicts={sort_conflicts['n']} ok={sort_ok['n']}")
    print(f"    A4 race summary: entries={len(final_ids)} sorts ok={sort_ok['n']} "
          f"conflicts={sort_conflicts['n']}")

    # --- A2/A8: owner revokes the E link; read 404, write rejected,
    #     member entry becomes inert placeholder ---------------------------
    st, body = c.post("/space/removePageLink", {"page_id": owner_pid, "page_type": "edit"}, owner)
    rep.check("A2 owner revoke edit link", c.ok(st, body), f"{st} {body}")

    # Anonymous read through the revoked token -> not found.
    st, body = c.post("/space/getPage", {"page_id": eid})
    rep.check("A2 revoked link anonymous read -> not found", body.get("code") == 404,
              f"http={st} code={body.get('code')} msg={body.get('msg')}")

    # Authenticated write through the revoked token -> rejected.
    st, body = c.post("/space/updatePage", {
        "page_id": eid, "title": "hijack", "brief": "", "collections": [],
        "version": 0, "mask": 7,
    }, member)
    rep.check("A2 revoked link write rejected", body.get("code") in (404, 40004, 40001) and body.get("code") != 1,
              f"http={st} code={body.get('code')} msg={body.get('msg')}")

    # The untouched R category still reads.
    st, body = c.post("/space/getPage", {"page_id": rid})
    rep.check("A2 other share category still readable", c.ok(st, body), f"http={st} code={body.get('code')}")

    st, body = c.post("/space/getMySpace", {}, member)
    bmap = briefs_by_id(body)
    ph = bmap.get(eid)
    rep.check("A8 revoked entry retained as placeholder", ph is not None, f"eid={eid} present={eid in bmap}")
    if ph is not None:
        conf = ph.get("page_conf") or {}
        rep.check("A8 placeholder is_not_found and non-editable",
                  ph.get("is_not_found") is True and not conf.get("can_edit") and not conf.get("can_delete"),
                  f"brief={ph}")

    # --- A7: remove placeholder, then rejoin a fresh edit link ------------
    st, body = c.post("/space/removeSharedPage", {"page_id": eid}, member)
    rep.check("A7 remove placeholder success", c.ok(st, body), f"{st} {body}")
    ids_after_remove = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    rep.check("A7 placeholder removed from list", eid not in ids_after_remove, f"len={len(ids_after_remove)}")

    st, body = c.post("/space/addPageLink", {"page_id": owner_pid, "page_type": "edit"}, owner)
    eid2 = data_of(body).get("new_page_id")
    rep.check("A7 owner issues fresh edit link", c.ok(st, body) and bool(eid2), f"{st} {body}")

    st, body = c.post("/space/addSharedPage", {"page_id": eid2}, member)
    d = data_of(body)
    conf = ((d.get("page_brief") or {}).get("page_conf") or {})
    rep.check("A7 rejoin fresh link recovers editable entry",
              c.ok(st, body) and d.get("already_added") is False and conf.get("can_edit") is True,
              f"{st} {str(body)[:300]}")
    ids_final = brief_ids(c.post("/space/getMySpace", {}, member)[1])
    rep.check("A7 recovered entry present once", ids_final.count(eid2) == 1 and eid not in ids_final,
              f"eid2 count={ids_final.count(eid2)} old eid present={eid in ids_final}")

    return rep.summary()


# ---------------------------------------------------------------------------
# Stress / performance phase
# ---------------------------------------------------------------------------

def find_server_pid(port: int) -> int | None:
    if psutil is None:
        return None
    for conn in psutil.net_connections(kind="tcp"):
        if conn.laddr and conn.laddr.port == port and conn.status == psutil.CONN_LISTEN and conn.pid:
            return conn.pid
    return None


def goroutine_count(base_url: str) -> int | None:
    try:
        r = requests.get(f"{base_url}/debug/pprof/goroutine?debug=1", timeout=5)
        if r.status_code != 200:
            return None
        head = r.text.splitlines()[0] if r.text else ""
        # Modern net/http/pprof header: "goroutine profile: total 26".
        m = re.search(r"total\s+(\d+)", head)
        if m:
            return int(m.group(1))
        # Older format: "goroutine 123 [running]:".
        parts = head.split()
        return int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None
    except Exception:
        return None


def pct(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round(q * len(sorted_vals))) - 1))
    return sorted_vals[idx]


def run_stress(args) -> int:
    c = Client(args.base_url, timeout=30)
    member = args.member_token
    owner = args.owner_token
    duration = args.duration
    stop = threading.Event()
    latencies: list[float] = []
    lat_lock = threading.Lock()
    errors = {"5xx": 0, "unexpected": 0, "conflict": 0, "ok": 0}
    err_lock = threading.Lock()

    def make_db():
        # pymysql connections are not thread-safe; each worker that needs the
        # harness-side restore gets its own connection.
        if pymysql is None:
            return None
        try:
            return pymysql.connect(host=args.mysql_host, port=args.mysql_port, user=args.mysql_user,
                                   password=args.mysql_pass, database=args.mysql_db, autocommit=True)
        except Exception as e:
            print(f"[WARN] MySQL restore handle unavailable: {e}")
            return None

    server_pid = args.server_pid or find_server_pid(args.server_port)
    proc = psutil.Process(server_pid) if (psutil and server_pid) else None
    rss_samples: list[tuple[float, int]] = []
    if proc:
        print(f"Server PID {proc.pid} RSS baseline={proc.memory_info().rss / 1024 / 1024:.1f} MiB")
    g0 = goroutine_count(args.base_url)
    print(f"goroutines at start: {g0}")

    def record_error(kind: str):
        with err_lock:
            errors[kind] = errors.get(kind, 0) + 1

    def reader_worker():
        while not stop.is_set():
            t0 = time.perf_counter()
            st, body = c.post("/space/getMySpace", {}, member)
            dt = (time.perf_counter() - t0) * 1000.0
            with lat_lock:
                latencies.append(dt)
            if not c.ok(st, body):
                record_error("unexpected")
                print(f"[reader error] http={st} body={str(body)[:200]}")

    def join_cycle_worker(wid: int):
        # Bounded remove+rejoin cycle over a dedicated pool of 6 valid links
        # (never revoked by the revoke workers) -> exercises join insert /
        # upsert-revive while keeping the member list size stable.
        pid = join_edit(wid % 6)
        while not stop.is_set():
            st, body = c.post("/space/removeSharedPage", {"page_id": pid}, member)
            if not c.ok(st, body):
                record_error("unexpected")
            st, body = c.post("/space/addSharedPage", {"page_id": pid}, member)
            if c.ok(st, body):
                with err_lock:
                    errors["ok"] += 1
            else:
                record_error("unexpected")
                print(f"[join error] {pid} http={st} {str(body)[:200]}")
            time.sleep(0.002)

    def sort_worker():
        while not stop.is_set():
            _, sb = c.post("/space/getMySpace", {}, member)
            cur = brief_ids(sb)
            if len(cur) < 2:
                continue
            rotated = cur[1:] + cur[:1]
            st, body = c.post("/space/savePageIds", {
                "page_ids": rotated, "base_page_ids": cur, "check_base": True,
            }, member)
            code = body.get("code")
            if code == 409:
                with err_lock:
                    errors["conflict"] += 1
            elif c.ok(st, body):
                with err_lock:
                    errors["ok"] += 1
            else:
                record_error("unexpected")
                print(f"[sort error] http={st} code={code} {str(body)[:200]}")

    def revoke_worker(wid: int):
        i = wid % 6
        opid = churn_owner(i)
        epid = churn_edit(i)
        db = make_db()  # thread-private connection
        try:
            while not stop.is_set():
                st, body = c.post("/space/removePageLink", {"page_id": opid, "page_type": "edit"}, owner)
                if not c.ok(st, body):
                    record_error("unexpected")
                    print(f"[revoke error] {opid} http={st} {str(body)[:200]}")
                # Simulate the owner re-publishing the same link category so the
                # bounded revoke pool stays usable; the real revoke semantics
                # (read 404 / write rejected / placeholder) are asserted
                # deterministically in the acceptance phase.
                if db is not None:
                    try:
                        with db.cursor() as cur:
                            cur.execute("UPDATE page SET edit_pid=%s WHERE pid=%s", (epid, opid))
                    except Exception as e:
                        print(f"[WARN] restore churn link: {e}")
                time.sleep(0.01)
        finally:
            if db is not None:
                try:
                    db.close()
                except Exception:
                    pass

    def rss_sampler():
        t0 = time.time()
        while not stop.is_set():
            if proc is not None:
                try:
                    rss_samples.append((time.time() - t0, proc.memory_info().rss))
                except Exception:
                    pass
            time.sleep(5)

    threads: list[threading.Thread] = []
    # 8 readers + 6 join + 8 sort + 6 revoke = 28 threads; the 20 "mixed
    # write" workers are join/sort/revoke (6+8+6=20) exactly as budgeted.
    for _ in range(8):
        threads.append(threading.Thread(target=reader_worker, daemon=True))
    for w in range(6):
        threads.append(threading.Thread(target=join_cycle_worker, args=(w,), daemon=True))
    for _ in range(8):
        threads.append(threading.Thread(target=sort_worker, daemon=True))
    for w in range(6):
        threads.append(threading.Thread(target=revoke_worker, args=(w,), daemon=True))
    sampler = threading.Thread(target=rss_sampler, daemon=True)

    print(f"Starting {duration}s mixed stress: 20 writers (6 join/8 sort/6 revoke) + 8 readers")
    start = time.time()
    for t in threads:
        t.start()
    sampler.start()
    time.sleep(duration)
    stop.set()
    for t in threads:
        t.join(timeout=30)
    sampler.join(timeout=5)
    elapsed = time.time() - start

    # Final restore of all revoke-pool tokens (each worker also restores after
    # every cycle; this guarantees a clean state for the final assertions).
    final_db = make_db()
    if final_db is not None:
        try:
            with final_db.cursor() as cur:
                for i in range(6):
                    cur.execute("UPDATE page SET edit_pid=%s WHERE pid=%s",
                                (churn_edit(i), churn_owner(i)))
        except Exception:
            pass
        finally:
            try:
                final_db.close()
            except Exception:
                pass

    g1 = goroutine_count(args.base_url)

    # ---- metrics ----------------------------------------------------------
    sorted_lat = sorted(latencies)
    p50 = pct(sorted_lat, 0.50)
    p95 = pct(sorted_lat, 0.95)
    p99 = pct(sorted_lat, 0.99)
    avg = statistics.fmean(latencies) if latencies else 0.0
    print("\n================ STRESS RESULT ================")
    print(f"duration={elapsed:.0f}s reader_samples={len(latencies)}")
    print(f"getMySpace latency ms: avg={avg:.2f} p50={p50:.2f} p95={p95:.2f} p99={p99:.2f} max={sorted_lat[-1]:.2f}")
    print(f"writer outcomes: {errors}")
    print(f"goroutines: start={g0} end={g1} delta={None if g0 is None or g1 is None else g1 - g0}")

    mem_growth = None
    mem_max_growth = None
    if rss_samples:
        # Baseline = median of first two samples (warmup already done by setup
        # calls); end = last sample.
        base = statistics.median([r for _, r in rss_samples[:2]]) if len(rss_samples) >= 2 else rss_samples[0][1]
        end = rss_samples[-1][1]
        peak = max(r for _, r in rss_samples)
        mem_growth = (end - base) / 1024 / 1024
        mem_max_growth = (peak - base) / 1024 / 1024
        print(f"server RSS MiB: baseline={base/1024/1024:.1f} end={end/1024/1024:.1f} "
              f"peak={peak/1024/1024:.1f} growth_end={mem_growth:+.1f} growth_peak={mem_max_growth:+.1f}")
        for ts, rss in rss_samples:
            print(f"  t={ts:5.0f}s rss={rss/1024/1024:.1f}MiB")

    # ---- final invariants -------------------------------------------------
    rep = CheckReport()
    st, body = c.post("/space/getMySpace", {}, member)
    ids = brief_ids(body)
    rep.check("stress final getMySpace ok", c.ok(st, body), f"{st} {str(body)[:200]}")
    rep.check("stress space has >=200 entries", len(ids) >= 200, f"len={len(ids)}")
    dupes = {x for x in ids if ids.count(x) > 1}
    rep.check("stress no duplicate entries", not dupes, f"dupes={list(dupes)[:5]}")
    missing_big = ["E" + b58(i) for i in range(200) if "E" + b58(i) not in ids]
    rep.check("stress all 200 fixture entries preserved", not missing_big, f"missing={missing_big[:5]}")
    # Revoke-pool tokens restored and readable again.
    for i in range(6):
        st, body = c.post("/space/getPage", {"page_id": churn_edit(i)})
        rep.check(f"stress revoke-pool {churn_edit(i)} readable after restore", c.ok(st, body),
                  f"http={st} code={body.get('code')}")
    # Join-pool links were never revoked and must stay readable.
    for i in range(6):
        st, body = c.post("/space/getPage", {"page_id": join_edit(i)})
        rep.check(f"stress join-pool {join_edit(i)} readable", c.ok(st, body),
                  f"http={st} code={body.get('code')}")

    rep.check("perf P95 <= 200ms", p95 <= 200.0, f"p95={p95:.2f}ms")
    rep.check("perf P99 <= 500ms", p99 <= 500.0, f"p99={p99:.2f}ms")
    if mem_growth is not None:
        rep.check("memory RSS growth <= 64MiB", mem_growth <= 64.0, f"growth_end={mem_growth:.1f}MiB")
    else:
        print("[WARN] no RSS samples; memory budget not measured")
    rep.check("no HTTP 5xx / unexpected errors", errors["unexpected"] == 0 and errors["5xx"] == 0,
              f"errors={errors}")
    if g0 is not None and g1 is not None:
        rep.check("goroutine count stable (no leak)", g1 - g0 <= 50, f"delta={g1 - g0}")

    result = {
        "duration_s": round(elapsed, 1), "reader_samples": len(latencies),
        "latency_ms": {"avg": round(avg, 3), "p50": round(p50, 3), "p95": round(p95, 3),
                       "p99": round(p99, 3), "max": round(sorted_lat[-1], 3) if sorted_lat else None},
        "outcomes": errors, "goroutines": {"start": g0, "end": g1},
        "rss_growth_mib": None if mem_growth is None else round(mem_growth, 2),
        "rss_peak_growth_mib": None if mem_max_growth is None else round(mem_max_growth, 2),
        "checks_failed": [n for n, ok, _ in rep.results if not ok],
    }
    with open(args.result_file, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(f"\nresult written to {args.result_file}")
    return rep.summary()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", choices=["acceptance", "stress"], required=True)
    ap.add_argument("--base-url", default="http://127.0.0.1:18080")
    ap.add_argument("--owner-token", default="owner-token")
    ap.add_argument("--member-token", default="member-token")
    ap.add_argument("--duration", type=int, default=300, help="stress duration seconds")
    ap.add_argument("--server-port", type=int, default=18080)
    ap.add_argument("--server-pid", type=int, default=None)
    ap.add_argument("--mysql-host", default="127.0.0.1")
    ap.add_argument("--mysql-port", type=int, default=3307)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-pass", default="")
    ap.add_argument("--mysql-db", default="forget_url")
    ap.add_argument("--result-file", default="verify/stress-result.json")
    args = ap.parse_args()
    if args.phase == "acceptance":
        return run_acceptance(args)
    return run_stress(args)


if __name__ == "__main__":
    raise SystemExit(main())

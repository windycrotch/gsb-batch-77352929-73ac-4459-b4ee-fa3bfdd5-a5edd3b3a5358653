#!/usr/bin/env python3
"""
Local verification environment setup for the shared-page consistency task.

Provisions (or resets) the data the HTTP acceptance/load checker needs against
a LOCAL MySQL and Redis only:

  * users 1 (page owner) and 2 (space member)
  * Redis X-Token keys mapping test tokens to those uids
  * a 200-entry member space backed by 200 real page rows (performance fixture)

It never touches third-party services and needs no credentials beyond the
local MySQL root account (default: 127.0.0.1:3307, root, empty password for
the isolated instance created from the installed MySQL 8.4 binaries).

Usage:
  python verify/local_env_setup.py \
      --mysql-host 127.0.0.1 --mysql-port 3307 --mysql-user root --mysql-pass "" \
      --redis-host 127.0.0.1 --redis-port 6379
"""
from __future__ import annotations

import argparse
import time

import pymysql
import redis

# Must be accepted by app/conf.ValidPageID (Base58 alphabet). We intentionally
# use the digits + UPPERCASE subset only: the MySQL tables use
# utf8mb4_general_ci (case-insensitive), so sequential mixed-case tokens such
# as EA and Ea would collide in uk_uid_pid. Real generator ids are long random
# tokens where case-fold collisions are negligible; the deterministic fixture
# needs the case-safe subset.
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


def owner_pid(i: int) -> str:
    return "O" + b58(i)


def edit_pid(i: int) -> str:
    return "E" + b58(i)


def churn_owner(i: int) -> str:
    return "O" + b58(1000 + i)


def churn_edit(i: int) -> str:
    return "E" + b58(1000 + i)


def join_owner(i: int) -> str:
    return "O" + b58(2000 + i)


def join_edit(i: int) -> str:
    return "E" + b58(2000 + i)


def now_ts() -> int:
    return int(time.time())


def upsert_user(cur, uid: int, name: str) -> None:
    ts = now_ts()
    cur.execute(
        """
        INSERT INTO `user`
          (`id`,`display_name`,`username`,`email`,`avatar`,`status`,`last_login_date`,
           `provider`,`external_id`,`ip_info`,`is_admin`,`created_at`,`updated_at`)
        VALUES (%s,%s,%s,%s,'',0,FROM_UNIXTIME(%s),'test',%s,'',0,FROM_UNIXTIME(%s),FROM_UNIXTIME(%s))
        ON DUPLICATE KEY UPDATE
          `display_name`=VALUES(`display_name`), `username`=VALUES(`username`),
          `email`=VALUES(`email`), `updated_at`=VALUES(`updated_at`)
        """,
        (uid, name, name, f"{name.lower()}@example.local", ts, f"local-{name}", ts, ts),
    )


def seed_fixture(cur, member_uid: int, owner_uid: int, count: int) -> None:
    ts = now_ts()
    # 200 pages, each with exactly one editable share token. IDs use the same
    # Base58 alphabet as the server generator so savePageIds' ValidPageID
    # check accepts the whole ordered list.
    page_rows = []
    member_rows = []
    for i in range(count):
        opid = owner_pid(i)
        epid = edit_pid(i)
        page_rows.append((
            owner_uid, opid, "", epid, "",
            f"Perf Page {i}", "performance fixture", "[]", 0, ts, ts,
        ))
        member_rows.append((member_uid, epid, i, ts, ts))

    cur.executemany(
        """
        INSERT INTO `page`
          (`uid`,`pid`,`readonly_pid`,`edit_pid`,`admin_pid`,`title`,`brief`,`content`,`version`,`created_at`,`updated_at`)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,FROM_UNIXTIME(%s),FROM_UNIXTIME(%s))
        ON DUPLICATE KEY UPDATE
          `edit_pid`=VALUES(`edit_pid`), `title`=VALUES(`title`), `updated_at`=VALUES(`updated_at`)
        """,
        page_rows,
    )

    # Full reset of the member space so the perf fixture is exactly `count`
    # entries regardless of earlier acceptance runs.
    cur.execute("DELETE FROM `user_page` WHERE `uid`=%s", (member_uid,))
    cur.executemany(
        """
        INSERT INTO `user_page` (`uid`,`pid`,`sort`,`created_at`,`updated_at`)
        VALUES (%s,%s,%s,FROM_UNIXTIME(%s),FROM_UNIXTIME(%s))
        """,
        member_rows,
    )


def seed_churn_pages(cur, owner_uid: int, count: int) -> None:
    """Revoke-pool pages/tokens: stress workers revoke + harness-restore them."""
    ts = now_ts()
    for i in range(count):
        opid = churn_owner(i)
        epid = churn_edit(i)
        cur.execute(
            """
            INSERT INTO `page`
              (`uid`,`pid`,`readonly_pid`,`edit_pid`,`admin_pid`,`title`,`brief`,`content`,`version`,`created_at`,`updated_at`)
            VALUES (%s,%s,'',%s,'',%s,'churn','[]',0,FROM_UNIXTIME(%s),FROM_UNIXTIME(%s))
            ON DUPLICATE KEY UPDATE `edit_pid`=VALUES(`edit_pid`)
            """,
            (owner_uid, opid, epid, f"RevokePool {i}", ts, ts),
        )


def seed_join_pool(cur, owner_uid: int, count: int) -> None:
    """Join-pool pages/tokens that stay valid for the remove+rejoin workers."""
    ts = now_ts()
    for i in range(count):
        opid = join_owner(i)
        epid = join_edit(i)
        cur.execute(
            """
            INSERT INTO `page`
              (`uid`,`pid`,`readonly_pid`,`edit_pid`,`admin_pid`,`title`,`brief`,`content`,`version`,`created_at`,`updated_at`)
            VALUES (%s,%s,'',%s,'',%s,'join-pool','[]',0,FROM_UNIXTIME(%s),FROM_UNIXTIME(%s))
            ON DUPLICATE KEY UPDATE `edit_pid`=VALUES(`edit_pid`)
            """,
            (owner_uid, opid, epid, f"JoinPool {i}", ts, ts),
        )


def seed_revoke_members(cur, member_uid: int, count: int) -> None:
    """Pre-add the revoke-pool entries so revocation renders placeholders."""
    ts = now_ts()
    rows = [(member_uid, churn_edit(i), 200 + i, ts, ts) for i in range(count)]
    cur.executemany(
        """
        INSERT INTO `user_page` (`uid`,`pid`,`sort`,`created_at`,`updated_at`)
        VALUES (%s,%s,%s,FROM_UNIXTIME(%s),FROM_UNIXTIME(%s))
        ON DUPLICATE KEY UPDATE `sort`=VALUES(`sort`)
        """,
        rows,
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mysql-host", default="127.0.0.1")
    ap.add_argument("--mysql-port", type=int, default=3307)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-pass", default="")
    ap.add_argument("--mysql-db", default="forget_url")
    ap.add_argument("--redis-host", default="127.0.0.1")
    ap.add_argument("--redis-port", type=int, default=6379)
    ap.add_argument("--owner-uid", type=int, default=1)
    ap.add_argument("--member-uid", type=int, default=2)
    ap.add_argument("--entries", type=int, default=200)
    args = ap.parse_args()

    conn = pymysql.connect(
        host=args.mysql_host, port=args.mysql_port, user=args.mysql_user,
        password=args.mysql_pass, database=args.mysql_db, autocommit=False,
    )
    try:
        with conn.cursor() as cur:
            upsert_user(cur, args.owner_uid, "Owner")
            upsert_user(cur, args.member_uid, "Member")
            seed_fixture(cur, args.member_uid, args.owner_uid, args.entries)
            seed_churn_pages(cur, args.owner_uid, 6)
            seed_join_pool(cur, args.owner_uid, 6)
            seed_revoke_members(cur, args.member_uid, 6)
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM user_page WHERE uid=%s", (args.member_uid,))
            print(f"member user_page rows: {cur.fetchone()[0]} (200 fixture + 6 revoke pool)")
            cur.execute("SELECT COUNT(*) FROM page")
            print(f"page rows: {cur.fetchone()[0]}")
    finally:
        conn.close()

    r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=True,
                    protocol=2, socket_timeout=5, socket_connect_timeout=5)
    r.ping()
    r.set(f"auth:tk:owner-token", str(args.owner_uid))
    r.set(f"auth:tk:member-token", str(args.member_uid))
    # The repository's Python suite uses the literal token "test" with uid 1.
    r.set("auth:tk:test", str(args.owner_uid))
    print("redis tokens seeded:", {k: r.get(k) for k in ("auth:tk:owner-token", "auth:tk:member-token", "auth:tk:test")})
    print("SETUP_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""P1 behavior gate: idempotency state machine (unknown state + fencing)."""
import hashlib
import json
import os
import sqlite3
import tempfile


class FakeDownstream:
    """Fake downstream service that counts actual side-effect executions and honors downstream_key."""

    def __init__(self) -> None:
        self.calls = 0
        self.seen: dict[str, dict] = {}

    def charge(self, downstream_key: str, amount: int) -> dict:
        if downstream_key in self.seen:
            return self.seen[downstream_key]
        self.calls += 1
        res = {"tx_id": f"tx-{self.calls}", "amount": amount}
        self.seen[downstream_key] = res
        return res


def derive_downstream_key(user_id: str, endpoint: str, key: str) -> str:
    return hashlib.sha256(f"{user_id}:{endpoint}:{key}".encode("utf-8")).hexdigest()


def setup_db(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute(
        """
        CREATE TABLE idempotency (
            user_id TEXT NOT NULL,
            key TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('pending', 'completed', 'unknown')),
            owner TEXT NOT NULL,
            fence INTEGER NOT NULL DEFAULT 1,
            locked_at REAL NOT NULL,
            external_started INTEGER NOT NULL DEFAULT 0,
            downstream_key TEXT,
            response_status INTEGER,
            response_body TEXT,
            PRIMARY KEY (user_id, key)
        );
        """
    )
    conn.commit()
    return conn


def reserve_or_check(conn: sqlite3.Connection, user_id: str, endpoint: str, key: str, owner: str, now: float) -> tuple[str, int, str | None]:
    conn.execute("BEGIN IMMEDIATE")
    row = conn.execute(
        "SELECT state, fence, external_started, downstream_key, response_status, response_body "
        "FROM idempotency WHERE user_id=? AND key=?",
        (user_id, key),
    ).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO idempotency (user_id, key, state, owner, fence, locked_at, external_started) "
            "VALUES (?, ?, 'pending', ?, 1, ?, 0)",
            (user_id, key, owner, now),
        )
        conn.commit()
        return ("pending", 1, None)
    state, fence, _, dkey, _, _ = row
    conn.commit()
    return (state, fence, dkey)


def mark_external_started(conn: sqlite3.Connection, user_id: str, endpoint: str, key: str, owner: str, fence: int) -> str:
    dkey = derive_downstream_key(user_id, endpoint, key)
    conn.execute("BEGIN IMMEDIATE")
    cur = conn.execute(
        "UPDATE idempotency SET external_started=1, downstream_key=? "
        "WHERE user_id=? AND key=? AND owner=? AND fence=? AND state='pending'",
        (dkey, user_id, key, owner, fence),
    )
    conn.commit()
    if cur.rowcount != 1:
        raise RuntimeError("stale fence before external call")
    return dkey


def handle_failure(conn: sqlite3.Connection, user_id: str, key: str, owner: str, fence: int) -> str:
    conn.execute("BEGIN IMMEDIATE")
    row = conn.execute(
        "SELECT external_started FROM idempotency WHERE user_id=? AND key=? AND owner=? AND fence=?",
        (user_id, key, owner, fence),
    ).fetchone()
    if row is None:
        conn.commit()
        return "stale"
    if row[0] == 0:
        cur = conn.execute(
            "DELETE FROM idempotency WHERE user_id=? AND key=? AND owner=? AND fence=? AND state='pending'",
            (user_id, key, owner, fence),
        )
        conn.commit()
        return "released" if cur.rowcount == 1 else "stale"
    cur = conn.execute(
        "UPDATE idempotency SET state='unknown' WHERE user_id=? AND key=? AND owner=? AND fence=? AND state='pending'",
        (user_id, key, owner, fence),
    )
    conn.commit()
    return "unknown" if cur.rowcount == 1 else "stale"


def commit_completed(conn: sqlite3.Connection, user_id: str, key: str, owner: str, fence: int, status: int, body: dict) -> bool:
    conn.execute("BEGIN IMMEDIATE")
    cur = conn.execute(
        "UPDATE idempotency SET state='completed', response_status=?, response_body=? "
        "WHERE user_id=? AND key=? AND owner=? AND fence=? AND state IN ('pending', 'unknown')",
        (status, json.dumps(body), user_id, key, owner, fence),
    )
    conn.commit()
    return cur.rowcount == 1


def reclaim_expired(conn: sqlite3.Connection, user_id: str, key: str, new_owner: str, now: float, lease_ttl: float) -> int | None:
    conn.execute("BEGIN IMMEDIATE")
    cur = conn.execute(
        "UPDATE idempotency SET owner=?, fence=fence+1, locked_at=? "
        "WHERE user_id=? AND key=? AND state='pending' AND locked_at + ? <= ?",
        (new_owner, now, user_id, key, lease_ttl, now),
    )
    if cur.rowcount != 1:
        conn.commit()
        return None
    fence = conn.execute(
        "SELECT fence FROM idempotency WHERE user_id=? AND key=?",
        (user_id, key),
    ).fetchone()[0]
    conn.commit()
    return fence


def reap_expired_keys(conn: sqlite3.Connection, now: float, expiry_ttl: float) -> int:
    """Reap expired completed keys; never expire 'unknown' keys until reconciled."""
    conn.execute("BEGIN IMMEDIATE")
    cur = conn.execute(
        "DELETE FROM idempotency WHERE state='completed' AND locked_at + ? <= ?",
        (expiry_ttl, now),
    )
    conn.commit()
    return cur.rowcount


def run_green_checks() -> None:
    downstream = FakeDownstream()
    with tempfile.TemporaryDirectory() as tmpdir:
        conn = setup_db(os.path.join(tmpdir, "idem.db"))
        try:
            # Scenario (a): downstream commits, local response lost / worker cancelled -> retry
            state, fence_w1, _ = reserve_or_check(conn, "u1", "/charge", "k1", "w1", 0.0)
            assert state == "pending" and fence_w1 == 1
            dkey_w1 = mark_external_started(conn, "u1", "/charge", "k1", "w1", fence_w1)
            downstream.charge(dkey_w1, 100)  # downstream executed once

            # Worker w1 cancelled/crashes before local commit -> external_started=1 => state='unknown'
            outcome = handle_failure(conn, "u1", "k1", "w1", fence_w1)
            assert outcome == "unknown", f"expected unknown, got {outcome}"

            # Client retries with same (u1, k1): key is in state 'unknown' with same derived downstream_key
            state2, _, dkey_retry = reserve_or_check(conn, "u1", "/charge", "k1", "w2", 1.0)
            assert state2 == "unknown"
            assert dkey_retry == dkey_w1
            # Reconcile with downstream using the SAME derived key (or return 409 "outcome unknown"):
            reconciled = downstream.charge(dkey_retry, 100)
            assert downstream.calls == 1, f"Scenario (a) failed: downstream.calls={downstream.calls}"
            assert commit_completed(conn, "u1", "k1", "w1", fence_w1, 200, reconciled)
            print(f"[PASS] Scenario (a): state='unknown' preserved key, reconciled with same downstream_key, downstream.calls={downstream.calls}")

            # Scenario (a2): failure BEFORE external call -> key released, safe retry
            st_pre, f_pre, _ = reserve_or_check(conn, "u1", "/charge", "k_pre", "w1", 2.0)
            assert st_pre == "pending"
            assert handle_failure(conn, "u1", "k_pre", "w1", f_pre) == "released"
            st_pre2, _, _ = reserve_or_check(conn, "u1", "/charge", "k_pre", "w2", 3.0)
            assert st_pre2 == "pending"
            print("[PASS] Scenario (a2): failure before external_started released key cleanly")

            # Scenario (b): worker A stalls past lease, worker B reclaims (fence 1 -> 2), A resumes and is rejected
            downstream_b = FakeDownstream()
            timeline: list[str] = []
            st_a, fence_a, _ = reserve_or_check(conn, "u1", "/charge", "k2", "A", 0.0)
            assert st_a == "pending" and fence_a == 1
            timeline.append(f"t=0.0  worker=A fence={fence_a} reserved pending (stalled before downstream call)")

            # Lease expired (now=10.0 >= 0.0 + 5.0): B reclaims and increments fence
            fence_b = reclaim_expired(conn, "u1", "k2", "B", now=10.0, lease_ttl=5.0)
            assert fence_b == 2
            timeline.append(f"t=10.0 worker=B fence={fence_b} reclaimed expired lease (fence 1 -> 2)")

            # Stale A tries to mark_external_started or commit with fence_a=1 -> rejected!
            stale_aborted = False
            a_called_after_stale = False
            try:
                mark_external_started(conn, "u1", "/charge", "k2", "A", fence_a)
                a_called_after_stale = True
            except RuntimeError:
                stale_aborted = True
            assert stale_aborted and not a_called_after_stale, "stale A was not aborted before downstream call"
            timeline.append(f"t=10.5 worker=A fence={fence_a} aborted (stale fence rejected; 0 downstream calls)")
            assert not commit_completed(conn, "u1", "k2", "A", fence_a, 200, {"tx_id": "bad"})

            # Worker B proceeds with fence_b=2 and commits cleanly
            dkey_b = mark_external_started(conn, "u1", "/charge", "k2", "B", fence_b)
            res_b = downstream_b.charge(dkey_b, 50)
            timeline.append(f"t=11.0 worker=B fence={fence_b} called downstream dkey={dkey_b[:12]}... tx={res_b['tx_id']}")
            assert commit_completed(conn, "u1", "k2", "B", fence_b, 200, res_b)

            print("[TIMELINE] Scenario (b):")
            for entry in timeline:
                print(f"  {entry}")
            distinct_effects = len(downstream_b.seen)
            assert distinct_effects == 1, f"expected 1 distinct side effect, got {distinct_effects}"
            assert downstream_b.calls == 1, f"expected 1 downstream call, got {downstream_b.calls}"
            print(
                f"[PASS] Scenario (b): downstream_b.calls={downstream_b.calls}, "
                f"distinct_side_effects={distinct_effects}, stale_A_calls_after_reclaim=0"
            )

            # Scenario (c): key in state 'unknown' older than normal expiry window must NOT be reaped
            st_c, f_c, _ = reserve_or_check(conn, "u1", "/charge", "k_exp", "w1", 0.0)
            assert st_c == "pending"
            mark_external_started(conn, "u1", "/charge", "k_exp", "w1", f_c)
            assert handle_failure(conn, "u1", "k_exp", "w1", f_c) == "unknown"
            # Completed key k1 (at t=0.0) IS reaped, while unknown key k_exp (at t=0.0) is NOT reaped:
            reaped = reap_expired_keys(conn, now=100000.0, expiry_ttl=86400.0)
            row_c = conn.execute("SELECT state FROM idempotency WHERE user_id=? AND key=?", ("u1", "k_exp")).fetchone()
            assert row_c is not None and row_c[0] == "unknown", f"Scenario (c) failed: unknown key was reaped (row={row_c})"
            assert reaped >= 1, "expected expired completed key to be reaped"
            print(f"[PASS] Scenario (c): reaped={reaped} completed key(s); unknown key k_exp preserved (state={row_c[0]})")
        finally:
            conn.close()


if __name__ == "__main__":
    run_green_checks()

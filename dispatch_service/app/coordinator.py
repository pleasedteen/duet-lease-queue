"""兼容性测试派工协调服务。

设计要点
========
1. 全部状态存于 SQLite（WAL 模式），协调进程被强制退出后用同一数据库重启，
   已完成结果、仍在租约期内的轮次及已收到的单端回执全部继续有效。
2. 配对在单个 SQLite 写事务内完成：为一个测试一次性选出 client / server 两个
   *不同* 的空闲进程并创建轮次，因此“双方都就绪后才各自运行适配器”。
3. 一个进程同一时刻最多参加一场测试；提交本端结果后释放，可立即领取下一场。
4. 轮次两端各持一份租约。未交结果的一端可以续租；任一未交结果端租约到期，
   整轮作废（VOIDED），测试回到 WAITING 重新配对；已交结果端的进程直接释放。
5. 最早入队的等待测试超过 aging_seconds 后进入“老化优先”：先为它凑齐一对
   （凑不齐时先预留能匹配的进程），其余空闲进程能配成的测试照常启动。
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .common import WORKER_TTL

# 测试 / 轮次状态
WAITING = "WAITING"
RUNNING = "RUNNING"
DONE = "DONE"
VOIDED = "VOIDED"


def now() -> float:
    return time.time()


# --------------------------------------------------------------------------- #
# 持久层
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS tests (
    id              TEXT PRIMARY KEY,
    client_adapter  TEXT NOT NULL,
    server_adapter  TEXT NOT NULL,
    status          TEXT NOT NULL,
    enqueued_at     REAL NOT NULL,
    completed_at    REAL
);
CREATE TABLE IF NOT EXISTS rounds (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    test_id         TEXT NOT NULL REFERENCES tests(id),
    status          TEXT NOT NULL,
    created_at      REAL NOT NULL,
    expires_at      REAL NOT NULL,
    completed_at    REAL
);
CREATE TABLE IF NOT EXISTS workers (
    id          TEXT PRIMARY KEY,
    caps        TEXT NOT NULL,           -- JSON 数组，能力（适配器）列表
    last_seen   REAL NOT NULL,
    cooldown_until REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS assignments (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    round_id    INTEGER NOT NULL REFERENCES rounds(id),
    test_id     TEXT NOT NULL,
    worker_id   TEXT NOT NULL REFERENCES workers(id),
    side        TEXT NOT NULL,           -- client / server
    adapter     TEXT NOT NULL,
    lease_until REAL NOT NULL,
    submitted   INTEGER NOT NULL DEFAULT 0,
    result      TEXT
);
"""


class Store:
    """SQLite 封装。所有写操作经过同一把锁串行化。"""

    def __init__(self, db_path: str, journal_mode: str = "delete"):
        self.lock = threading.RLock()
        self.db_path = db_path
        self.journal_mode = journal_mode.lower()
        self.conn = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        # 默认 DELETE(rollback journal)：不依赖共享内存映射，在 virtiofs/网络共享
        # 文件系统上对崩溃恢复最可靠，且本服务只有协调器一个进程写库，无 WAL 并发优势。
        # 确认处于原生本地磁盘时可用 --journal-mode=wal 获得更高写吞吐。
        actual = self.conn.execute(
            f"PRAGMA journal_mode={self.journal_mode}"
        ).fetchone()[0]
        self.actual_journal_mode = str(actual).lower()
        # DELETE 模式用 FULL（每次提交 fsync，崩溃不丢已提交事务）；
        # WAL 模式 NORMAL 即可保证应用层持久性。
        sync_mode = "NORMAL" if self.actual_journal_mode == "wal" else "FULL"
        self.conn.execute(f"PRAGMA synchronous={sync_mode}")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)

    # -- 基础工具 ---------------------------------------------------------- #
    def _idle_workers(self, cur):
        """空闲 = 心跳未过期、不在冷却期、没有任何未完成轮次上的未提交任务。"""
        return cur.execute(
            """
            SELECT w.id, w.caps FROM workers w
            WHERE w.last_seen > ?
              AND w.cooldown_until <= ?
              AND NOT EXISTS (
                  SELECT 1 FROM assignments a
                  JOIN rounds r ON r.id = a.round_id
                  WHERE a.worker_id = w.id
                    AND a.submitted = 0
                    AND r.status = ?
              )
            ORDER BY w.id
            """,
            (now() - WORKER_TTL, now(), RUNNING),
        ).fetchall()

    @staticmethod
    def _capable(worker: sqlite3.Row, adapter: str) -> bool:
        try:
            return adapter in json.loads(worker["caps"])
        except Exception:
            return False

    # -- 租约作废 + 派工（同一事务） --------------------------------------- #
    def sweep_and_dispatch(self, lease_ttl: float, aging_seconds: float) -> list[int]:
        """先作废到期轮次，再为等待中的测试配对。返回新建轮次 id 列表。"""
        created: list[int] = []
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                ts = now()

                # 1) 作废：RUNNING 轮次中任一“未提交结果端”租约到期 -> 整轮作废
                expired = cur.execute(
                    """
                    SELECT DISTINCT r.id AS round_id, r.test_id
                    FROM rounds r
                    JOIN assignments a ON a.round_id = r.id
                    WHERE r.status = ? AND a.submitted = 0 AND a.lease_until <= ?
                    """,
                    (RUNNING, ts),
                ).fetchall()
                for row in expired:
                    cur.execute(
                        "UPDATE rounds SET status=? WHERE id=?", (VOIDED, row["round_id"])
                    )
                    # 未提交端进入冷却，避免同一只卡住的进程被立刻再次选中
                    stuck = cur.execute(
                        "SELECT DISTINCT worker_id FROM assignments WHERE round_id=? AND submitted=0",
                        (row["round_id"],),
                    ).fetchall()
                    for s in stuck:
                        cur.execute(
                            "UPDATE workers SET cooldown_until=? WHERE id=?",
                            (ts + lease_ttl, s["worker_id"]),
                        )
                    # 测试回到等待队列，重新配对
                    cur.execute(
                        "UPDATE tests SET status=? WHERE id=? AND status=?",
                        (WAITING, row["test_id"], RUNNING),
                    )
                    log(f"[expire] round {row['round_id']} of test {row['test_id']} "
                        f"voided -> re-pairing; stuck workers cooled down")

                # 2) 派工
                idle = self._idle_workers(cur)
                waiting = cur.execute(
                    "SELECT * FROM tests WHERE status=? ORDER BY enqueued_at, rowid",
                    (WAITING,),
                ).fetchall()
                if not idle or not waiting:
                    cur.execute("COMMIT")
                    return created

                aged_id = None
                for t in waiting:
                    if ts - t["enqueued_at"] >= aging_seconds:
                        aged_id = t["id"]
                        break

                used: set[str] = set()

                def pick_from(pool: set[str], adapter: str):
                    for w in idle:
                        if w["id"] in pool:
                            continue
                        if self._capable(w, adapter):
                            pool.add(w["id"])
                            return w
                    return None

                def pair(test) -> bool:
                    # 先用临时集合试探，配对失败时不污染全局 used，
                    # 已选中的进程仍可服务其它测试
                    tent = set(used)
                    cw = pick_from(tent, test["client_adapter"])
                    if cw is None:
                        return False
                    sw = pick_from(tent, test["server_adapter"])
                    if sw is None or sw["id"] == cw["id"]:
                        return False
                    # 注意：这里必须用 update 而不是 used |= tent，
                    # 增广赋值会让 Python 把 used 视为本函数局部变量
                    used.update(tent)
                    self._create_round(cur, test, cw, sw, lease_ttl)
                    created.append(cur.lastrowid)
                    return True

                if aged_id is not None:
                    aged = next(t for t in waiting if t["id"] == aged_id)
                    log(f"[aging] test {aged_id} waited >= {aging_seconds:.0f}s, "
                        f"pairing it first")
                    if not pair(aged):
                        # 凑不齐一对：先把能匹配任一端的空闲进程预留下来，
                        # 本轮不再把它们分配给其它测试
                        reserved = set()
                        for w in idle:
                            if w["id"] in used:
                                continue
                            if self._capable(w, aged["client_adapter"]) or self._capable(
                                w, aged["server_adapter"]
                            ):
                                reserved.add(w["id"])
                        used.update(reserved)
                        if reserved:
                            log(f"[aging] reserving workers {sorted(reserved)} for aged test "
                                f"{aged_id} until its pair is complete")

                for test in waiting:
                    if aged_id is not None and test["id"] == aged_id:
                        continue
                    pair(test)

                cur.execute("COMMIT")
            except BaseException:
                if self.conn.in_transaction:
                    cur.execute("ROLLBACK")
                raise
        return created

    def _create_round(self, cur, test, client_worker, server_worker, lease_ttl: float):
        ts = now()
        cur.execute(
            "UPDATE tests SET status=? WHERE id=?", (RUNNING, test["id"])
        )
        cur.execute(
            "INSERT INTO rounds(test_id, status, created_at, expires_at) VALUES(?,?,?,?)",
            (test["id"], RUNNING, ts, ts + lease_ttl),
        )
        round_id = cur.lastrowid
        cur.execute(
            """INSERT INTO assignments(round_id, test_id, worker_id, side, adapter, lease_until)
               VALUES(?,?,?,?,?,?)""",
            (round_id, test["id"], client_worker["id"], "client",
             test["client_adapter"], ts + lease_ttl),
        )
        cur.execute(
            """INSERT INTO assignments(round_id, test_id, worker_id, side, adapter, lease_until)
               VALUES(?,?,?,?,?,?)""",
            (round_id, test["id"], server_worker["id"], "server",
             test["server_adapter"], ts + lease_ttl),
        )
        log(f"[dispatch] round {round_id} test {test['id']} "
            f"client={client_worker['id']}({test['client_adapter']}) "
            f"server={server_worker['id']}({test['server_adapter']})")

    # -- 各 API 对应的写操作 ----------------------------------------------- #
    def register_worker(self, worker_id: str, caps: list[str]) -> dict:
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                cur.execute(
                    """INSERT INTO workers(id, caps, last_seen, cooldown_until)
                       VALUES(?,?,?,0)
                       ON CONFLICT(id) DO UPDATE SET caps=excluded.caps, last_seen=excluded.last_seen""",
                    (worker_id, json.dumps(sorted(set(caps))), now()),
                )
                cur.execute("COMMIT")
            except BaseException:
                if self.conn.in_transaction:
                    cur.execute("ROLLBACK")
                raise
        return {"worker_id": worker_id, "caps": sorted(set(caps))}

    def heartbeat(self, worker_id: str) -> bool:
        with self.lock:
            cur = self.conn.execute(
                "UPDATE workers SET last_seen=? WHERE id=?", (now(), worker_id)
            )
            return cur.rowcount > 0

    def poll(self, worker_id: str) -> dict | None:
        with self.lock:
            row = self.conn.execute(
                """SELECT a.* FROM assignments a
                   JOIN rounds r ON r.id = a.round_id
                   WHERE a.worker_id=? AND a.submitted=0 AND r.status=?
                   ORDER BY a.id LIMIT 1""",
                (worker_id, RUNNING),
            ).fetchone()
            if row is None:
                return None
            return {
                "assignment_id": row["id"],
                "round_id": row["round_id"],
                "test_id": row["test_id"],
                "side": row["side"],
                "adapter": row["adapter"],
                "lease_until": row["lease_until"],
                "ttl_remaining": round(row["lease_until"] - now(), 2),
            }

    def renew(self, worker_id: str, assignment_id: int, lease_ttl: float) -> dict:
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    """SELECT a.*, r.status AS round_status FROM assignments a
                       JOIN rounds r ON r.id = a.round_id
                       WHERE a.id=? AND a.worker_id=?""",
                    (assignment_id, worker_id),
                ).fetchone()
                if row is None:
                    raise LookupError("assignment not found")
                if row["round_status"] != RUNNING or row["submitted"]:
                    raise StateError(f"round no longer active (status={row['round_status']})")
                if row["lease_until"] <= now():
                    raise StateError("lease already expired")
                new_until = now() + lease_ttl
                cur.execute(
                    "UPDATE assignments SET lease_until=? WHERE id=?",
                    (new_until, assignment_id),
                )
                cur.execute(
                    "UPDATE rounds SET expires_at=(SELECT MAX(lease_until) FROM assignments WHERE round_id=?) WHERE id=?",
                    (row["round_id"], row["round_id"]),
                )
                cur.execute("COMMIT")
            except BaseException:
                if self.conn.in_transaction:
                    cur.execute("ROLLBACK")
                raise
        return {"assignment_id": assignment_id, "lease_until": new_until}

    def submit_result(self, worker_id: str, assignment_id: int, result: dict,
                      lease_ttl: float | None = None) -> dict:
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    """SELECT a.*, r.status AS round_status FROM assignments a
                       JOIN rounds r ON r.id = a.round_id
                       WHERE a.id=? AND a.worker_id=?""",
                    (assignment_id, worker_id),
                ).fetchone()
                if row is None:
                    raise LookupError("assignment not found")
                if row["round_status"] != RUNNING:
                    raise StateError(f"round {row['round_id']} is not active")
                if row["submitted"]:
                    raise StateError("result already submitted")
                if row["lease_until"] <= now():
                    raise StateError("lease expired before result arrived")

                cur.execute(
                    "UPDATE assignments SET submitted=1, result=? WHERE id=?",
                    (json.dumps(result), assignment_id),
                )
                # 提交即释放该进程：它不再出现在空闲判定的阻塞集合中，可领取下一场
                test_id = row["test_id"]
                round_id = row["round_id"]
                log(f"[submit] worker {worker_id} {row['side']} result for "
                    f"round {round_id} test {test_id}")

                pending = cur.execute(
                    "SELECT COUNT(*) AS c FROM assignments WHERE round_id=? AND submitted=0",
                    (round_id,),
                ).fetchone()["c"]
                completed = False
                if pending == 0:
                    # 同一有效轮次两端结果收齐 -> 测试完成
                    cur.execute(
                        "UPDATE rounds SET status=?, completed_at=? WHERE id=?",
                        (DONE, now(), round_id),
                    )
                    cur.execute(
                        "UPDATE tests SET status=?, completed_at=? WHERE id=? AND status=?",
                        (DONE, now(), test_id, RUNNING),
                    )
                    completed = True
                    log(f"[complete] round {round_id} test {test_id} both sides received")
                cur.execute("COMMIT")
            except BaseException:
                if self.conn.in_transaction:
                    cur.execute("ROLLBACK")
                raise
        return {"round_id": round_id, "test_id": test_id, "completed": completed}

    # -- 查询 -------------------------------------------------------------- #
    def get_test(self, test_id: str) -> dict | None:
        with self.lock:
            test = self.conn.execute(
                "SELECT * FROM tests WHERE id=?", (test_id,)
            ).fetchone()
            if test is None:
                return None
            rounds = self.conn.execute(
                "SELECT * FROM rounds WHERE test_id=? ORDER BY id", (test_id,)
            ).fetchall()
            out = dict(test)
            out["rounds"] = []
            for r in rounds:
                rd = dict(r)
                assigns = self.conn.execute(
                    "SELECT id, worker_id, side, adapter, lease_until, submitted, result "
                    "FROM assignments WHERE round_id=? ORDER BY side",
                    (r["id"],),
                ).fetchall()
                rd["assignments"] = []
                for a in assigns:
                    ad = dict(a)
                    if ad["result"]:
                        ad["result"] = json.loads(ad["result"])
                    rd["assignments"].append(ad)
                out["rounds"].append(rd)
            return out

    def list_tests(self) -> list[dict]:
        with self.lock:
            rows = self.conn.execute(
                "SELECT id, client_adapter, server_adapter, status, enqueued_at, completed_at "
                "FROM tests ORDER BY enqueued_at, rowid"
            ).fetchall()
            return [dict(r) for r in rows]

    def state(self) -> dict:
        with self.lock:
            workers = [dict(r) for r in self.conn.execute(
                "SELECT id, caps, last_seen, cooldown_until FROM workers ORDER BY id"
            ).fetchall()]
            for w in workers:
                w["caps"] = json.loads(w["caps"])
                w["alive"] = w["last_seen"] > now() - WORKER_TTL
                w["in_cooldown"] = w["cooldown_until"] > now()
            counts = {}
            for s in (WAITING, RUNNING, DONE, VOIDED):
                counts[s] = self.conn.execute(
                    "SELECT COUNT(*) c FROM tests WHERE status=?", (s,)
                ).fetchone()["c"]
            active = [dict(r) for r in self.conn.execute(
                "SELECT id, test_id, status, created_at, expires_at FROM rounds "
                "WHERE status=? ORDER BY id", (RUNNING,)
            ).fetchall()]
            return {
                "now": now(),
                "test_counts": counts,
                "workers": workers,
                "active_rounds": active,
            }

    def create_test(self, test_id: str, client_adapter: str, server_adapter: str) -> dict:
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                exists = cur.execute(
                    "SELECT 1 FROM tests WHERE id=?", (test_id,)
                ).fetchone()
                if exists:
                    raise StateError(f"test {test_id} already exists")
                cur.execute(
                    "INSERT INTO tests(id, client_adapter, server_adapter, status, enqueued_at) "
                    "VALUES(?,?,?,?,?)",
                    (test_id, client_adapter, server_adapter, WAITING, now()),
                )
                cur.execute("COMMIT")
            except BaseException:
                if self.conn.in_transaction:
                    cur.execute("ROLLBACK")
                raise
        return {"test_id": test_id, "status": WAITING}


class StateError(Exception):
    """业务状态冲突（HTTP 409）。"""


def log(msg: str):
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


# --------------------------------------------------------------------------- #
# HTTP 服务
# --------------------------------------------------------------------------- #
class Handler(BaseHTTPRequestHandler):
    server_version = "DispatchCoordinator/1.0"

    def log_message(self, fmt, *args):  # 静音默认访问日志
        pass

    def _send(self, status: int, payload: dict):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    @property
    def store(self) -> Store:
        return self.server.store  # type: ignore[attr-defined]

    @property
    def lease_ttl(self) -> float:
        return self.server.lease_ttl  # type: ignore[attr-defined]

    @property
    def aging_seconds(self) -> float:
        return self.server.aging_seconds  # type: ignore[attr-defined]

    def do_GET(self):
        try:
            if self.path == "/state":
                return self._send(200, self.store.state())
            if self.path == "/tests":
                return self._send(200, {"tests": self.store.list_tests()})
            if self.path.startswith("/tests/"):
                test_id = self.path.split("/", 2)[2]
                test = self.store.get_test(test_id)
                if test is None:
                    return self._send(404, {"error": f"test {test_id} not found"})
                return self._send(200, test)
            self._send(404, {"error": "not found"})
        except Exception as exc:  # pragma: no cover - 防御
            self._send(500, {"error": str(exc)})

    def do_POST(self):
        try:
            body = self._body()
            path = self.path

            if path == "/tests":
                for key in ("test_id", "client_adapter", "server_adapter"):
                    if not body.get(key):
                        return self._send(400, {"error": f"missing field: {key}"})
                try:
                    out = self.store.create_test(
                        body["test_id"], body["client_adapter"], body["server_adapter"]
                    )
                except StateError as exc:
                    return self._send(409, {"error": str(exc)})
                self.server.trigger_dispatch()
                return self._send(201, out)

            if path == "/workers/register":
                worker_id = body.get("worker_id")
                caps = body.get("caps")
                if not worker_id or not isinstance(caps, list) or not caps:
                    return self._send(400, {"error": "worker_id and non-empty caps required"})
                out = self.store.register_worker(worker_id, caps)
                self.server.trigger_dispatch()
                return self._send(200, out)

            if path == "/workers/heartbeat":
                ok = self.store.heartbeat(body.get("worker_id", ""))
                if not ok:
                    return self._send(404, {"error": "worker not registered"})
                return self._send(200, {"ok": True})

            if path == "/workers/poll":
                task = self.store.poll(body.get("worker_id", ""))
                return self._send(200, {"task": task})

            if path == "/workers/renew":
                try:
                    out = self.store.renew(
                        body["worker_id"], int(body["assignment_id"]), self.lease_ttl
                    )
                except LookupError as exc:
                    return self._send(404, {"error": str(exc)})
                except StateError as exc:
                    return self._send(409, {"error": str(exc)})
                return self._send(200, out)

            if path == "/workers/submit":
                try:
                    out = self.store.submit_result(
                        body["worker_id"], int(body["assignment_id"]),
                        body.get("result", {}), self.lease_ttl
                    )
                except LookupError as exc:
                    return self._send(404, {"error": str(exc)})
                except StateError as exc:
                    return self._send(409, {"error": str(exc)})
                self.server.trigger_dispatch()
                return self._send(200, out)

            self._send(404, {"error": "not found"})
        except Exception as exc:  # pragma: no cover - 防御
            self._send(500, {"error": str(exc)})


class CoordinatorServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, addr, handler, store: Store, lease_ttl: float,
                 aging_seconds: float, tick_interval: float):
        super().__init__(addr, handler)
        self.store = store
        self.lease_ttl = lease_ttl
        self.aging_seconds = aging_seconds
        self.tick_interval = tick_interval
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._bg = threading.Thread(target=self._background, name="sweep-dispatch", daemon=True)
        self._bg.start()

    def trigger_dispatch(self):
        """写操作后立即唤醒一次派工，减少等待 tick 的延迟。"""
        self._wake.set()

    def _background(self):
        while not self._stop.is_set():
            try:
                self.store.sweep_and_dispatch(self.lease_ttl, self.aging_seconds)
            except Exception as exc:  # pragma: no cover - 防御
                log(f"[error] sweep/dispatch failed: {exc}")
            self._wake.wait(self.tick_interval)
            self._wake.clear()

    def shutdown_bg(self):
        self._stop.set()
        self._wake.set()


def main(argv=None):
    parser = argparse.ArgumentParser(description="兼容性测试派工协调服务")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--db", default="dispatch.db")
    parser.add_argument("--lease-ttl", type=float, default=20.0,
                        help="单端租约时长（秒），到期未交结果则整轮作废")
    parser.add_argument("--aging-seconds", type=float, default=15.0,
                        help="最早入队测试等待超过该时长后获得配对优先权")
    parser.add_argument("--tick", type=float, default=0.5,
                        help="后台扫租约/派工周期（秒）")
    parser.add_argument("--journal-mode", default="delete",
                        choices=["delete", "wal", "truncate", "memory"],
                        help="SQLite 日志模式，默认 delete（virtiofs/网络盘安全）；"
                             "原生本地磁盘可用 wal")
    args = parser.parse_args(argv)

    store = Store(args.db, journal_mode=args.journal_mode)
    server = CoordinatorServer(
        (args.host, args.port), Handler, store,
        lease_ttl=args.lease_ttl, aging_seconds=args.aging_seconds,
        tick_interval=args.tick,
    )
    log(f"coordinator listening on http://{args.host}:{args.port} "
        f"(db={args.db}, journal={store.actual_journal_mode}, "
        f"lease_ttl={args.lease_ttl}s, aging={args.aging_seconds}s)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown_bg()
        server.server_close()
        log("coordinator stopped")


if __name__ == "__main__":
    sys.exit(main())

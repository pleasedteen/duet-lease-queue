"""工作进程：声明能力 -> 心跳 -> 领取任务 -> 续租 -> 运行适配器 -> 提交结果。

一个进程同一时刻只处理一场测试；提交本端结果后立刻回到轮询循环领取下一场。

取消语义
========
适配器运行期间另有一个“取消观察”线程以固定短周期（CANCEL_WATCH_INTERVAL，
与 --renew-interval 无关，因此即使续租间隔超过两秒）轮询 /workers/poll 的
cancelled 列表：一旦发现本任务被取消，立即置位停止事件，适配器在 0.1s 粒度的
分段等待内退出（取消生效后 2 秒内退出适配器）。随后必须调用 /workers/ack-cleanup
确认收尾，确认前主循环不会领取新任务。失联（未确认）的执行端由协调器按原租约
到期回收，旧续租对已取消轮次会被服务端拒绝，不能延后回收。
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import time

from . import common
from .adapters import ADAPTERS, run_adapter

# 取消观察轮询周期：与续租间隔解耦，保证取消生效后两秒内退出适配器
CANCEL_WATCH_INTERVAL = 0.4


class Worker:
    def __init__(self, base_url: str, worker_id: str, caps: list[str],
                 adapter_runtime: float, stall: bool, renew_interval: float,
                 stall_hold: float = 15.0):
        self.base = base_url.rstrip("/")
        self.worker_id = worker_id
        self.caps = caps
        self.adapter_runtime = adapter_runtime
        self.stall = stall
        self.renew_interval = renew_interval
        self.stall_hold = stall_hold
        self.stop = threading.Event()

    def log(self, msg: str):
        print(f"{time.strftime('%H:%M:%S')} [worker {self.worker_id}] {msg}", flush=True)

    # -- 注册与心跳 -------------------------------------------------------- #
    def register(self):
        while not self.stop.is_set():
            try:
                common.post(self.base, "/workers/register",
                            {"worker_id": self.worker_id, "caps": self.caps})
                self.log(f"registered with caps={self.caps}"
                         + (" [STALL MODE: never submits results]" if self.stall else ""))
                return
            except Exception as exc:
                self.log(f"register failed ({exc}); retry in 1s")
                time.sleep(1.0)

    def heartbeat_loop(self):
        while not self.stop.is_set():
            try:
                common.post(self.base, "/workers/heartbeat",
                            {"worker_id": self.worker_id}, timeout=5)
            except Exception as exc:
                self.log(f"heartbeat failed: {exc}")
            self.stop.wait(common.HEARTBEAT_INTERVAL)

    # -- 续租 -------------------------------------------------------------- #
    def _renew_loop(self, assignment_id: int, lease_dead: threading.Event):
        """适配器运行期间持续续租；轮次失效（作废/取消）时安静退出。"""
        while not self.stop.is_set() and not lease_dead.is_set():
            # 同时响应取消/作废事件，避免取消后仍睡满整个续租间隔再发迟到请求
            if lease_dead.wait(self.renew_interval):
                return
            if self.stop.is_set() or lease_dead.is_set():
                return
            try:
                common.post(self.base, "/workers/renew",
                            {"worker_id": self.worker_id, "assignment_id": assignment_id},
                            timeout=5)
            except common.ApiError as exc:
                # 取消观察线程可能已经发现取消并在收尾：此处不再重复打日志
                if lease_dead.is_set():
                    return
                self.log(f"renew rejected: {exc.message} -> round lost, aborting adapter")
                lease_dead.set()
                return
            except Exception as exc:
                self.log(f"renew failed (will retry): {exc}")

    # -- 取消观察 ---------------------------------------------------------- #
    def _cancel_watch_loop(self, assignment_id: int, lease_dead: threading.Event):
        """独立短周期轮询取消状态，不依赖续租间隔。

        续租间隔可能大于两秒，但本循环固定每 CANCEL_WATCH_INTERVAL 秒查询一次，
        因此取消生效后最坏一个轮询周期内即可通知适配器退出。
        """
        while not self.stop.is_set() and not lease_dead.is_set():
            if self.stop.wait(CANCEL_WATCH_INTERVAL):
                return
            try:
                resp = common.post(self.base, "/workers/poll",
                                   {"worker_id": self.worker_id}, timeout=5)
            except Exception as exc:
                self.log(f"cancel watch poll failed (will retry): {exc}")
                continue
            cancelled = resp.get("cancelled") or []
            if any(item.get("assignment_id") == assignment_id for item in cancelled):
                self.log(f"cancellation observed for assignment {assignment_id}; "
                         f"aborting adapter now (t={time.time():.3f})")
                lease_dead.set()
                return

    def _ack_cleanup(self, assignment_id: int):
        """确认取消收尾。必须确认成功后主循环才会接新任务（含重启后重放）。"""
        while not self.stop.is_set():
            try:
                common.post(self.base, "/workers/ack-cleanup",
                            {"worker_id": self.worker_id,
                             "assignment_id": assignment_id}, timeout=5)
                self.log(f"cleanup confirmed for assignment {assignment_id} "
                         f"(t={time.time():.3f}) -> free for next task")
                return
            except common.ApiError as exc:
                # 404：协调器已按租约回收该分派，无需再确认；409：非取消轮次，
                # 说明轮次另有终态，同样视为收尾已闭环
                self.log(f"cleanup ack closed by coordinator: {exc.message}")
                return
            except Exception as exc:
                self.log(f"cleanup ack failed (will retry): {exc}")
                self.stop.wait(1.0)

    # -- 单任务执行 -------------------------------------------------------- #
    def handle_task(self, task: dict):
        assignment_id = task["assignment_id"]
        self.log(f"picked round {task['round_id']} test {task['test_id']} "
                 f"side={task['side']} adapter={task['adapter']} "
                 f"ttl={task['ttl_remaining']}s")

        lease_dead = threading.Event()
        renewer = None
        watcher = None
        if not self.stall:
            # 正常任务：适配器运行期间持续续租，防止长任务租约误过期
            renewer = threading.Thread(
                target=self._renew_loop, args=(assignment_id, lease_dead),
                name=f"renew-{self.worker_id}", daemon=True,
            )
            renewer.start()
        # 取消观察对所有任务（含 stall 演练）生效：周期与续租间隔解耦
        watcher = threading.Thread(
            target=self._cancel_watch_loop, args=(assignment_id, lease_dead),
            name=f"cancel-watch-{self.worker_id}", daemon=True,
        )
        watcher.start()
        try:
            result = run_adapter(
                adapter=task["adapter"], side=task["side"], test_id=task["test_id"],
                round_id=task["round_id"], worker_id=self.worker_id,
                runtime=self.adapter_runtime, stop_event=lease_dead,
            )
        except RuntimeError as exc:
            # 适配器被取消（或租约失效）中止：停止后台线程，按取消流程收尾
            lease_dead.set()
            if renewer is not None:
                renewer.join(timeout=2)
            watcher.join(timeout=2)
            self.log(f"adapter aborted: {exc}")
            # 轮次已取消则确认收尾；VOIDED（租约作废）由协调器冷却流程处理
            self._settle_if_cancelled(assignment_id)
            return

        if self.stall:
            # 模拟卡死：适配器“跑完”但迟迟不提交观测结果，且不续租；
            # 租约到期后协调端将作废整轮并把本进程置入冷却（默认最多等
            # --stall-hold 秒的演练窗口）。若期间测试被取消，取消观察线程
            # 置位 lease_dead，立即转入取消收尾而不再干等。
            self.log("STALL: withholding result and not renewing; lease will expire "
                     "unless the test is cancelled")
            stall_deadline = time.time() + self.stall_hold
            while not self.stop.is_set() and not lease_dead.is_set():
                if time.time() >= stall_deadline:
                    break
                lease_dead.wait(0.5)
            cancelled_early = lease_dead.is_set() and not self.stop.is_set()
            lease_dead.set()
            watcher.join(timeout=2)
            if cancelled_early:
                self._settle_if_cancelled(assignment_id)
            return

        # 提交后结束本任务的续租/观察线程，避免线程泄漏与对已结束轮次的无效调用
        lease_dead.set()
        if renewer is not None:
            renewer.join(timeout=2)
        watcher.join(timeout=2)
        try:
            out = common.post(self.base, "/workers/submit", {
                "worker_id": self.worker_id,
                "assignment_id": assignment_id,
                "result": result,
            })
            self.log(f"submitted {task['side']} observation for test {task['test_id']} "
                     f"(completed={out['completed']}) -> free for next task")
        except common.ApiError as exc:
            # 与取消竞争落败：轮次已 CANCELLED，本端回执被拒，仍须确认收尾
            self.log(f"submit rejected: {exc.message}")
            self._settle_if_cancelled(assignment_id)

    def _settle_if_cancelled(self, assignment_id: int):
        """轮次已终止时查询是否为取消；是则确认收尾，确认前不接新任务。"""
        try:
            resp = common.post(self.base, "/workers/poll",
                               {"worker_id": self.worker_id}, timeout=5)
        except Exception as exc:
            # 查询失败也要保证收尾闭环：直接尝试 ack，由服务端幂等裁决
            self.log(f"post-abort poll failed ({exc}); attempting cleanup ack anyway")
            self._ack_cleanup(assignment_id)
            return
        cancelled = resp.get("cancelled") or []
        if any(item.get("assignment_id") == assignment_id for item in cancelled):
            self._ack_cleanup(assignment_id)
        else:
            self.log(f"assignment {assignment_id} ended without cancellation "
                     f"(e.g. lease voided); coordinator reaps it by lease rules")

    # -- 主循环 ------------------------------------------------------------ #
    def run(self):
        self.register()
        hb = threading.Thread(target=self.heartbeat_loop, name="heartbeat", daemon=True)
        hb.start()
        while not self.stop.is_set():
            try:
                resp = common.post(self.base, "/workers/poll",
                                   {"worker_id": self.worker_id}, timeout=5)
                # 先处理待收尾的取消分派，确认前不接新任务。
                # 分派在本进程两次轮询之间就被取消（从未观察到 RUNNING）、或协调器
                # 重启后由新进程接手时，都走这里：本机没有适配器在跑，直接 ack。
                cancelled = resp.get("cancelled") or []
                if cancelled:
                    for item in cancelled:
                        self.log(f"assignment {item['assignment_id']} test "
                                 f"{item['test_id']} already cancelled before it ran "
                                 f"here; confirming cleanup without starting adapter")
                        self._ack_cleanup(item["assignment_id"])
                    continue
                task = resp.get("task")
                if task:
                    self.handle_task(task)
                else:
                    self.stop.wait(common.POLL_INTERVAL)
            except Exception as exc:
                self.log(f"poll failed: {exc}; retry in 1s")
                self.stop.wait(1.0)


def main(argv=None):
    parser = argparse.ArgumentParser(description="兼容性测试工作进程")
    parser.add_argument("--coordinator", default="http://127.0.0.1:8080")
    parser.add_argument("--id", dest="worker_id", required=True, help="工作进程标识")
    parser.add_argument("--caps", default=",".join(ADAPTERS),
                        help="能力（适配器）列表，逗号分隔，如 http1,http2")
    parser.add_argument("--adapter-runtime", type=float, default=1.0,
                        help="模拟适配器执行耗时（秒）")
    parser.add_argument("--renew-interval", type=float, default=2.0,
                        help="租约续租间隔（秒）")
    parser.add_argument("--stall", action="store_true",
                        help="演练模式：领取后不提交结果且不续租，等待租约到期")
    parser.add_argument("--stall-hold", type=float, default=15.0,
                        help="演练模式：卡住后停留观察取消/作废的窗口（秒），默认 15")
    args = parser.parse_args(argv)

    caps = [c.strip() for c in args.caps.split(",") if c.strip()]
    worker = Worker(args.coordinator, args.worker_id, caps,
                    args.adapter_runtime, args.stall, args.renew_interval,
                    args.stall_hold)

    def _shutdown(signum, frame):
        worker.stop.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    worker.run()


if __name__ == "__main__":
    sys.exit(main())

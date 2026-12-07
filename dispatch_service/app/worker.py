"""工作进程：声明能力 -> 心跳 -> 领取任务 -> 续租 -> 运行适配器 -> 提交结果。

一个进程同一时刻只处理一场测试；提交本端结果后立刻回到轮询循环领取下一场。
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


class Worker:
    def __init__(self, base_url: str, worker_id: str, caps: list[str],
                 adapter_runtime: float, stall: bool, renew_interval: float):
        self.base = base_url.rstrip("/")
        self.worker_id = worker_id
        self.caps = caps
        self.adapter_runtime = adapter_runtime
        self.stall = stall
        self.renew_interval = renew_interval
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
        """适配器运行期间持续续租；一旦服务端告知轮次失效则置位 lease_dead。"""
        while not self.stop.is_set() and not lease_dead.is_set():
            if self.stop.wait(self.renew_interval):
                return
            try:
                common.post(self.base, "/workers/renew",
                            {"worker_id": self.worker_id, "assignment_id": assignment_id},
                            timeout=5)
            except common.ApiError as exc:
                self.log(f"renew rejected: {exc.message} -> round lost, aborting adapter")
                lease_dead.set()
                return
            except Exception as exc:
                self.log(f"renew failed (will retry): {exc}")

    # -- 单任务执行 -------------------------------------------------------- #
    def handle_task(self, task: dict):
        assignment_id = task["assignment_id"]
        self.log(f"picked round {task['round_id']} test {task['test_id']} "
                 f"side={task['side']} adapter={task['adapter']} "
                 f"ttl={task['ttl_remaining']}s")

        lease_dead = threading.Event()
        renewer = None
        if not self.stall:
            # 正常任务：适配器运行期间持续续租，防止长任务租约误过期
            renewer = threading.Thread(
                target=self._renew_loop, args=(assignment_id, lease_dead),
                name=f"renew-{self.worker_id}", daemon=True,
            )
            renewer.start()
        try:
            result = run_adapter(
                adapter=task["adapter"], side=task["side"], test_id=task["test_id"],
                round_id=task["round_id"], worker_id=self.worker_id,
                runtime=self.adapter_runtime, stop_event=lease_dead,
            )
        except RuntimeError as exc:
            self.log(f"adapter aborted: {exc}")
            return

        if self.stall:
            # 模拟卡死：适配器“跑完”但迟迟不提交观测结果，且不续租；
            # 租约到期后协调端将作废整轮并把本进程置入冷却
            self.log("STALL: withholding result and not renewing; lease will expire")
            self.stop.wait(15)
            return

        # 提交后结束本任务的续租线程，避免线程泄漏与对已结束轮次的无效续租
        lease_dead.set()
        if renewer is not None:
            renewer.join(timeout=2)
        try:
            out = common.post(self.base, "/workers/submit", {
                "worker_id": self.worker_id,
                "assignment_id": assignment_id,
                "result": result,
            })
            self.log(f"submitted {task['side']} observation for test {task['test_id']} "
                     f"(completed={out['completed']}) -> free for next task")
        except common.ApiError as exc:
            self.log(f"submit rejected: {exc.message}")

    # -- 主循环 ------------------------------------------------------------ #
    def run(self):
        self.register()
        hb = threading.Thread(target=self.heartbeat_loop, name="heartbeat", daemon=True)
        hb.start()
        while not self.stop.is_set():
            try:
                resp = common.post(self.base, "/workers/poll",
                                   {"worker_id": self.worker_id}, timeout=5)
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
    args = parser.parse_args(argv)

    caps = [c.strip() for c in args.caps.split(",") if c.strip()]
    worker = Worker(args.coordinator, args.worker_id, caps,
                    args.adapter_runtime, args.stall, args.renew_interval)

    def _shutdown(signum, frame):
        worker.stop.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    worker.run()


if __name__ == "__main__":
    sys.exit(main())

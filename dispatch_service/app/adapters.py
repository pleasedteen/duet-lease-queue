"""本地模拟协议适配器。

每个适配器代表一种协议栈（如 http1 / http2 / quic）。工作进程按自身能力
声明可运行的适配器；被领取后由适配器产生该端的“观测结果”。
"""
from __future__ import annotations

import hashlib
import platform
import time

# 全部可用的模拟协议适配器
ADAPTERS = ("http1", "http2", "quic")


def run_adapter(adapter: str, side: str, test_id: str, round_id: int,
                worker_id: str, runtime: float = 1.0,
                stop_event=None) -> dict:
    """运行指定端的模拟适配器，返回该端的观测结果。

    - runtime 模拟适配器执行耗时（秒），期间分段 sleep 以便轮次被作废时快速退出。
    - stop_event 被置位表示租约已失效（轮次作废），抛出 RuntimeError 终止本端。
    """
    if adapter not in ADAPTERS:
        raise ValueError(f"unknown adapter: {adapter}")

    deadline = time.time() + max(runtime, 0.05)
    while True:
        if stop_event is not None and stop_event.is_set():
            raise RuntimeError(f"round {round_id} voided, abort adapter {adapter}/{side}")
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        time.sleep(min(0.1, remaining))

    fingerprint = hashlib.sha256(
        f"{adapter}|{side}|{test_id}|{round_id}|{worker_id}".encode("utf-8")
    ).hexdigest()[:16]

    return {
        "adapter": adapter,
        "side": side,
        "test_id": test_id,
        "round_id": round_id,
        "worker_id": worker_id,
        "observed_at": round(time.time(), 3),
        "ok": True,
        "digest": f"{platform.python_implementation()}-{fingerprint}",
        "detail": f"mock {adapter} adapter observed on {side} side",
    }

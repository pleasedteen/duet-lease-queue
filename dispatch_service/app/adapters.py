"""本地模拟协议适配器。

每个适配器代表一种协议栈（如 http1 / http2 / quic）。工作进程按自身能力
声明可运行的适配器；被领取后由适配器产生该端的“观测结果”。
"""
from __future__ import annotations

import hashlib
import platform
import time

# 全部内置的模拟协议适配器
ADAPTERS = ("http1", "http2", "quic")


def run_adapter(adapter: str, side: str, test_id: str, round_id: int,
                worker_id: str, runtime: float = 1.0,
                stop_event=None) -> dict:
    """运行指定端的模拟适配器，返回该端的观测结果。

    - runtime 模拟适配器执行耗时（秒），期间分段 sleep 以便轮次被作废或取消时
      快速退出。
    - stop_event 被置位表示轮次已终止（租约作废 VOIDED 或测试取消 CANCELLED），
      抛出 RuntimeError 终止本端，具体终态由工作进程向协调器确认。
    - 内置适配器为 ADAPTERS 中的 http1/http2/quic；其它非空名称按通用模拟
      适配器执行（提交侧 CLI 仍有白名单校验，需 --allow-any-adapter 显式旁路，
      供本地演练构造独占能力池），行为与内置适配器一致。
    """
    if not isinstance(adapter, str) or not adapter:
        raise ValueError(f"unknown adapter: {adapter!r}")

    deadline = time.time() + max(runtime, 0.05)
    while True:
        if stop_event is not None and stop_event.is_set():
            raise RuntimeError(
                f"round {round_id} terminated (voided or cancelled), "
                f"abort adapter {adapter}/{side}"
            )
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

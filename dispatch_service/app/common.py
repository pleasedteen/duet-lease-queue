"""共享工具：HTTP JSON 调用与配置常量。仅使用标准库。"""
from __future__ import annotations

import json
import urllib.error
import urllib.request


# 工作进程心跳 / 离线判定
WORKER_TTL = 30.0
HEARTBEAT_INTERVAL = 3.0
# 领取任务后轮询间隔
POLL_INTERVAL = 0.3


class ApiError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


def http_json(method: str, url: str, payload: dict | None = None, timeout: float = 10.0):
    """发起 JSON HTTP 请求，返回解析后的 JSON 对象。非 2xx 抛 ApiError。"""
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
            message = body.get("error", str(exc))
        except Exception:
            message = str(exc)
        raise ApiError(exc.code, message) from None


def post(base: str, path: str, payload: dict, timeout: float = 10.0):
    return http_json("POST", base.rstrip("/") + path, payload, timeout)


def get(base: str, path: str, timeout: float = 10.0):
    return http_json("GET", base.rstrip("/") + path, None, timeout)

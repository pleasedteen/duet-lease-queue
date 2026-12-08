"""提交 / 查询入口（命令行）。

示例：
  python -m app.cli submit --id T1 --client http1 --server http2
  python -m app.cli cancel T1
  python -m app.cli status T1
  python -m app.cli list
  python -m app.cli state
  python -m app.cli wait T1 --timeout 60
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from . import common
from .adapters import ADAPTERS


def _print(obj):
    print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=False))


def main(argv=None):
    parser = argparse.ArgumentParser(description="兼容性测试提交 / 查询入口")
    parser.add_argument("--coordinator", default="http://127.0.0.1:8080")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_submit = sub.add_parser("submit", help="提交一场兼容性测试")
    p_submit.add_argument("--id", dest="test_id", required=True)
    p_submit.add_argument("--client", required=True)
    p_submit.add_argument("--server", required=True)
    p_submit.add_argument("--allow-any-adapter", action="store_true",
                          help="演练用：跳过内置适配器白名单校验（如取消独占能力池）")

    p_cancel = sub.add_parser("cancel", help="取消一场测试（排队中 / 运行中均可）")
    p_cancel.add_argument("test_id")

    p_status = sub.add_parser("status", help="查询单场测试进度与最终结果")
    p_status.add_argument("test_id")

    sub.add_parser("list", help="列出全部测试及状态")
    sub.add_parser("state", help="查看协调器整体状态（进程、轮次、计数）")

    p_wait = sub.add_parser("wait", help="等待测试完成并打印最终结果")
    p_wait.add_argument("test_id")
    p_wait.add_argument("--timeout", type=float, default=60.0)
    p_wait.add_argument("--interval", type=float, default=0.5)

    args = parser.parse_args(argv)

    if args.cmd == "submit":
        if not args.allow_any_adapter:
            for name, val in (("client", args.client), ("server", args.server)):
                if val not in ADAPTERS:
                    print(f"unknown {name} adapter: {val} "
                          f"(known: {', '.join(ADAPTERS)}; "
                          f"演练可用 --allow-any-adapter 跳过白名单)", file=sys.stderr)
                    return 2
        out = common.post(args.coordinator, "/tests", {
            "test_id": args.test_id,
            "client_adapter": args.client,
            "server_adapter": args.server,
        })
        print(f"submitted test {out['test_id']} (status={out['status']})")
        return 0

    if args.cmd == "cancel":
        try:
            out = common.post(args.coordinator, f"/tests/{args.test_id}/cancel", {})
        except common.ApiError as exc:
            print(f"cancel rejected: {exc.message}", file=sys.stderr)
            return 1
        if out.get("idempotent"):
            print(f"test {out['test_id']} was already CANCELLED (idempotent)")
        elif out.get("round_id") is None:
            print(f"cancelled test {out['test_id']} while WAITING (status=CANCELLED)")
        else:
            print(f"cancelled test {out['test_id']} round {out['round_id']} "
                  f"(pending_cleanup={out['pending_cleanup']})")
        return 0

    if args.cmd == "status":
        out = common.get(args.coordinator, f"/tests/{args.test_id}")
        _print(out)
        return 0

    if args.cmd == "list":
        _print(common.get(args.coordinator, "/tests"))
        return 0

    if args.cmd == "state":
        _print(common.get(args.coordinator, "/state"))
        return 0

    if args.cmd == "wait":
        deadline = time.time() + args.timeout
        while time.time() < deadline:
            test = common.get(args.coordinator, f"/tests/{args.test_id}")
            if test["status"] in ("DONE", "CANCELLED"):
                _print(test)
                if test["status"] == "CANCELLED":
                    print(f"test {args.test_id} reached terminal state CANCELLED",
                          file=sys.stderr)
                    return 3
                return 0
            time.sleep(args.interval)
        print(f"timeout waiting for {args.test_id}", file=sys.stderr)
        return 1

    return 2


if __name__ == "__main__":
    sys.exit(main())

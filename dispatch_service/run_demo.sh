#!/usr/bin/env bash
# 一条命令启动全部组件并验证：
#   1) 正常派工 + 老化优先（最早等待超时的测试优先凑对）
#   2) 超时换手（卡住的进程租约到期 -> 整轮作废 -> 重新配对完成）
#   3) 强制退出后重启（已完成结果可查、有效租约轮次与单端回执继续有效）
# 目标：80 秒内输出可读结论。
set -u

BASE="http://127.0.0.1:18080"
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
RUN="$ROOT/runtime"
LOG="$RUN/logs"
PID="$RUN/pids"
LEASE_TTL=8          # 短租约，便于演示超时
AGING=8              # 等待 8 秒即进入老化优先
# 本脚本运行的是项目自有代码（无第三方依赖、不读取不可信下载文件），
# 使用普通模式以便 -m 能从当前目录解析 app 包（-I 会把 cwd 移出 sys.path）。
PY="python3"
FAIL=0
PORT=18080

mkdir -p "$LOG" "$PID"
rm -f "$PID"/* "$LOG"/* "$RUN"/dispatch.db "$RUN"/dispatch.db-wal "$RUN"/dispatch.db-shm "$RUN"/dispatch.db-journal 2>/dev/null || true

# 预清场：杀掉可能残留的同应用进程，杜绝“影子”协调器
stale=$(pgrep -f "app\.(coordinator|worker)" || true)
if [[ -n "$stale" ]]; then
  echo "检测到残留进程，预清理: $stale"
  # shellcheck disable=SC2086
  kill -9 $stale 2>/dev/null || true
  sleep 0.5
fi

banner() { printf '\n================ %s ================\n' "$1"; }
info()   { printf '%s %s\n' "$(date +%H:%M:%S)" "$1"; }
pass()   { printf 'PASS: %s\n' "$1"; }
fail()   { printf 'FAIL: %s\n' "$1"; FAIL=1; }

# 端口是否空闲：尝试实际 bind，避免残留“影子”协调进程静默接管请求
port_free() {
  $PY - "$PORT" <<'PY'
import socket, sys
s = socket.socket()
try:
    s.bind(("127.0.0.1", int(sys.argv[1])))
except OSError:
    sys.exit(1)
else:
    sys.exit(0)
finally:
    s.close()
PY
}

# 本进程 PID 是否实际持有监听 socket（Linux /proc 可解析时使用）
pid_owns_port() {
  local pid="$1"
  $PY - "$pid" "$PORT" <<'PY'
import os, sys, glob, socket, struct
pid, port = int(sys.argv[1]), int(sys.argv[2])
inodes = set()
for path in (f"/proc/net/tcp", f"/proc/net/tcp6"):
    try:
        with open(path) as fh:
            next(fh)
            for line in fh:
                f = line.split()
                local = f[1]
                state = f[3]
                inode = f[9]
                p = int(local.rsplit(":", 1)[1], 16)
                if p == port and state == "0A":   # 0A = LISTEN
                    inodes.add(inode)
    except (FileNotFoundError, PermissionError):
        pass
if not inodes:
    sys.exit(2)  # 无法解析，交由调用方按“端口可连 + PID 存活”兜底
for fd in glob.glob(f"/proc/{pid}/fd/*"):
    try:
        tgt = os.readlink(fd)
    except OSError:
        continue
    if tgt.startswith("socket:[") and tgt[8:-1] in inodes:
        sys.exit(0)
sys.exit(1)
PY
}

# wait_for <描述> <超时秒> <cli 参数...> ::grep:: <正则>
wait_for() {
  local desc="$1" timeout="$2"; shift 2
  local args=() pat
  while [[ "$1" != "::grep::" ]]; do args+=("$1"); shift; done
  pat="$2"
  local deadline=$(( SECONDS + timeout ))
  while (( SECONDS < deadline )); do
    if $PY -m app.cli --coordinator "$BASE" "${args[@]}" 2>/dev/null | grep -qE "$pat"; then
      pass "$desc"
      return 0
    fi
    sleep 0.5
  done
  fail "$desc (超时未等到: $pat)"
  $PY -m app.cli --coordinator "$BASE" "${args[@]}" 2>/dev/null || true
  return 1
}

start_coordinator() {
  # 端口若被存活的残留进程占用，新实例会绑定失败；PID 退出后的短暂 socket
  # 残留可由 SO_REUSEADDR 正常复用。这里只做提示，硬校验在下方 PID 归属检查。
  if ! port_free; then
    info "端口 $PORT 暂不可 bind（可能是上个进程的 socket 回收中）"
  fi
  # 追加写日志：强制退出重启后，上一进程的派工/作废日志仍保留在同一文件
  $PY -m app.coordinator --port "$PORT" --db "$RUN/dispatch.db" \
      --lease-ttl "$LEASE_TTL" --aging-seconds "$AGING" --tick 0.3 \
      >>"$LOG/coordinator.log" 2>&1 &
  local newpid=$!
  echo "$newpid" > "$PID/coordinator.pid"
  local deadline=$(( SECONDS + 10 ))
  until (( SECONDS > deadline )); do
    if ! kill -0 "$newpid" 2>/dev/null; then
      fail "新协调进程 $newpid 已退出（可能端口冲突）"
      tail -5 "$LOG/coordinator.log"
      exit 1
    fi
    if $PY -m app.cli --coordinator "$BASE" state >/dev/null 2>&1; then
      # 进一步确认是新 PID 自己在监听，而不是残留进程应答
      if pid_owns_port "$newpid"; then
        info "coordinator up (pid $newpid, 确认持有端口 $PORT)"
        return 0
      else
        rc=$?
        if [[ "$rc" == "1" ]]; then
          fail "端口由其它残留进程持有，新协调进程 $newpid 未真正接管"
          exit 1
        fi
        info "coordinator up (pid $newpid; 无法解析 socket 归属，按 PID 存活+端口可连兜底)"
        return 0
      fi
    fi
    sleep 0.3
  done
  fail "coordinator 启动失败"; tail -5 "$LOG/coordinator.log"; exit 1
}

wait_port_released() { # <超时秒>
  local deadline=$(( SECONDS + $1 ))
  until (( SECONDS > deadline )); do
    port_free && return 0
    sleep 0.3
  done
  fail "端口 $PORT 在强杀后仍未释放"
  return 1
}

start_worker() { # <id> <caps> [额外参数...]
  local wid="$1" caps="$2"; shift 2
  $PY -m app.worker --coordinator "$BASE" --id "$wid" --caps "$caps" "$@" \
      >"$LOG/worker-$wid.log" 2>&1 &
  echo $! > "$PID/worker-$wid.pid"
}

cleanup() {
  for f in "$PID"/*.pid; do
    [[ -e "$f" ]] && kill -9 "$(cat "$f")" 2>/dev/null || true
  done
}
trap cleanup EXIT

CLI="$PY -m app.cli --coordinator $BASE"

# --------------------------------------------------------------------------- #
banner "启动协调服务与初始工作进程（仅 http1 能力，http2 进程稍后上线）"
# --------------------------------------------------------------------------- #
start_coordinator
start_worker w1 http1
start_worker w2 http1,http2
sleep 1.5
info "工作进程: w1[http1] w2[http1,http2]"

# --------------------------------------------------------------------------- #
banner "场景 1：正常派工 + 老化优先"
# --------------------------------------------------------------------------- #
# T-aged 需要 http2 两端，当前没有足够的 http2 进程，只能排队
$CLI submit --id T-aged --client http2 --server http2
$CLI submit --id t-a    --client http1 --server http1
$CLI submit --id t-b    --client http1 --server http2

# t-a 的两端都能立即配齐，应马上完成
wait_for "t-a(http1/http1) 两端配齐并完成" 12 status t-a ::grep:: '"status": "DONE"'
# T-aged 此时仍在等待（缺 http2 进程）
if $CLI status T-aged 2>/dev/null | grep -q '"status": "WAITING"'; then
  pass "T-aged 因缺少 http2 进程保持等待"
else
  fail "T-aged 不应在缺进程时启动"
fi

info "等待越过老化阈值 ${AGING}s ..."
sleep $(( AGING + 1 ))
start_worker w3 http2
sleep 0.5
# 老化生效后 T-aged 优先凑齐（w2+w3）；t-b 还缺一个 http2 端
wait_for "老化测试 T-aged 获得优先配对并完成" 12 status T-aged ::grep:: '"status": "DONE"'
if grep -q '\[aging\] test T-aged' "$LOG/coordinator.log"; then
  pass "协调器日志记录老化优先决策"
else
  fail "未观察到老化优先日志"
fi
start_worker w4 http2,quic
wait_for "其余测试 t-b 由空闲进程照常配对完成" 12 status t-b ::grep:: '"status": "DONE"'

# --------------------------------------------------------------------------- #
banner "场景 2：超时换手（租约到期作废整轮并重新配对）"
# --------------------------------------------------------------------------- #
# stall 进程 id 排序最靠前，会被优先选中；它领取后不提交、不续租
start_worker a-stall http1 --stall --adapter-runtime 0.2
sleep 1
$CLI submit --id t-stall --client http1 --server http1
sleep 1
if grep -q 'worker a-stall.*picked' "$LOG/worker-a-stall.log"; then
  pass "stall 进程已领取 t-stall 并卡住（不提交结果）"
else
  fail "stall 进程未领取任务"
fi

# 租约 LEASE_TTL 秒后整轮作废，测试重新排队；stall 进程进入冷却，由 w1/w2 接手
wait_for "t-stall 出现作废轮次 VOIDED" $(( LEASE_TTL + 8 )) status t-stall ::grep:: '"status": "VOIDED"'
if grep -q '\[expire\].*t-stall' "$LOG/coordinator.log"; then
  pass "协调器因租约到期作废整轮并释放双方"
else
  fail "未观察到租约作废日志"
fi
wait_for "t-stall 重新配对后完成" 12 status t-stall ::grep:: '"status": "DONE"'
voided_n=$(python3 - "$RUN/dispatch.db" <<'PY'
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
print(con.execute("SELECT COUNT(*) FROM rounds WHERE test_id='t-stall' AND status='VOIDED'").fetchone()[0])
PY
)
done_round_n=$(python3 - "$RUN/dispatch.db" <<'PY'
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
print(con.execute("SELECT COUNT(*) FROM rounds WHERE test_id='t-stall' AND status='DONE'").fetchone()[0])
PY
)
info "t-stall 轮次统计: VOIDED=${voided_n} 个, DONE=${done_round_n} 个（作废后重新配对，共两轮）"
[[ "$voided_n" == "1" && "$done_round_n" == "1" ]] \
  && pass "t-stall 恰好经历 1 个作废轮次 + 1 个完成轮次" \
  || fail "t-stall 轮次数量不符合预期"

# --------------------------------------------------------------------------- #
banner "场景 3：强制退出后用原数据重启"
# --------------------------------------------------------------------------- #
# quic 只有 w4 一个，先排队；w5 上线后配对，在只收到一端回执时强杀协调器
$CLI submit --id t-restart --client quic --server quic
# w4 适配器很快、w5 刻意较慢（4s），拉开两端提交间隔，
# 稳定捕捉“仅收到单端回执、另一端租约仍有效”的窗口
start_worker w5 quic --adapter-runtime 4

# 记录重启前的轮次 id 与租约时间，用于验证重启后是“同一轮次”延续而非新建
pre_round=""
pre_lease=""
deadline=$(( SECONDS + 15 ))
one_receipt=0
while (( SECONDS < deadline )); do
  out=$($CLI status t-restart 2>/dev/null || true)
  done_n=$(printf '%s' "$out" | grep -c '"submitted": 1' || true)
  zero_n=$(printf '%s' "$out" | grep -c '"submitted": 0' || true)
  if [[ "$done_n" == "1" && "$zero_n" == "1" ]]; then
    one_receipt=1
    pre_round=$(printf '%s' "$out" | grep -m1 -oE '"id": [0-9]+' | grep -oE '[0-9]+')
    pre_lease=$(printf '%s' "$out" | grep -m1 -oE '"lease_until": [0-9.]+' | grep -oE '[0-9.]+$')
    break
  fi
  sleep 0.2
done
if [[ "$one_receipt" == "1" ]]; then
  pass "重启前 t-restart 处于 RUNNING 且仅收到单端回执（round=$pre_round, lease_until=$pre_lease）"
else
  fail "未捕捉到单端回执窗口"
fi

# 取证 A：强杀前直接读磁盘文件
forensic() {
  $PY - "$RUN/dispatch.db" <<'PY'
import os, sqlite3, sys, glob
p = sys.argv[1]
print("    db files:", [(os.path.basename(x), os.path.getsize(x)) for x in sorted(glob.glob(p + "*"))])
con = sqlite3.connect(p)
print("    t-restart test:", con.execute("SELECT id,status FROM tests WHERE id='t-restart'").fetchall())
print("    round rows:", con.execute("SELECT id,status FROM rounds WHERE test_id='t-restart'").fetchall())
PY
}
info "取证 A（强杀前，直读磁盘）:"; forensic

coord_pid=$(cat "$PID/coordinator.pid")
kill -9 "$coord_pid"
info "coordinator (pid $coord_pid) 已被 SIGKILL 强制退出"
# 等待进程真正消失（监听 socket 可能短暂残留，但 SO_REUSEADDR 允许新实例绑定；
# 是否由新进程接管由 start_coordinator 内的 PID 端口归属校验把关）
deadline=$(( SECONDS + 10 ))
until (( SECONDS > deadline )); do
  kill -0 "$coord_pid" 2>/dev/null || break
  sleep 0.3
done
if ! kill -0 "$coord_pid" 2>/dev/null; then pass "协调器进程确认死亡"; else fail "进程仍存活"; fi
info "取证 B（强杀后、重启前，直读磁盘）:"; forensic

start_coordinator  # 同一 db 文件重启
info "取证 C（新协调器启动后，直读磁盘）:"; forensic

# 历史已完成结果仍可查询
for tid in T-aged t-a t-b t-stall; do
  wait_for "重启后 $tid 的已完成结果仍可查询" 8 status "$tid" ::grep:: '"status": "DONE"'
done
# 租约仍有效的轮次与单端回执继续有效：必须是同一个 round id、同样 RUNNING、
# 同样只有 1 端已提交，且租约截止时间沿用重启前的值（未被重置）
out=$($CLI status t-restart 2>/dev/null || true)
post_round=$(printf '%s' "$out" | grep -m1 -oE '"id": [0-9]+' | grep -oE '[0-9]+')
post_lease=$(printf '%s' "$out" | grep -m1 -oE '"lease_until": [0-9.]+' | grep -oE '[0-9.]+$')
submitted_n=$(printf '%s' "$out" | grep -c '"submitted": 1' || true)
if printf '%s' "$out" | grep -q '"status": "RUNNING"' \
   && [[ "$post_round" == "$pre_round" ]] \
   && [[ "$submitted_n" == "1" ]] \
   && [[ -n "$pre_lease" && "$post_lease" == "$pre_lease" ]]; then
  pass "重启后同一轮次 $post_round 仍 RUNNING：单端回执保留、租约截止时间 $post_lease 延续"
else
  fail "重启后轮次/回执/租约状态不符合预期 (round $pre_round->$post_round, submitted=$submitted_n)"
  printf '%s\n' "$out"
fi
wait_for "t-restart 另一端在重启后继续完成测试" 15 status t-restart ::grep:: '"status": "DONE"'

# --------------------------------------------------------------------------- #
banner "汇总"
# --------------------------------------------------------------------------- #
$CLI list
echo
info "协调器关键日志："
grep -E '\[dispatch\]|\[aging\]|\[expire\]|\[complete\]' "$LOG/coordinator.log" | sed 's/^/    /'
echo
if [[ "$FAIL" == "0" ]]; then
  echo "================ 全部验证通过（耗时约 ${SECONDS}s，上限 80s）================"
  exit 0
else
  echo "================ 存在失败项，请查看 $LOG 下日志 ================"
  exit 1
fi

#!/usr/bin/env bash
# 一条命令启动全部组件并验证：
#   1) 正常派工 + 老化优先（最早等待超时的测试优先凑对）
#   2) 超时换手（卡住的进程租约到期 -> 整轮作废 -> 重新配对完成）
#   3) 强制退出后重启（已完成结果可查、有效租约轮次与单端回执继续有效）
#   4) 取消测试（排队/运行中均可取消；回执竞争以先持久化终态为准；
#      执行端 2 秒内退出并确认收尾；取消途中协调器重启后终态与待收尾分派恢复；
#      失联未确认端按原租约到期回收，旧续租不能延后回收）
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
banner "场景 4：取消测试（终态竞争 / 2 秒退出 / 途中重启 / 失联回收）"
# --------------------------------------------------------------------------- #
# 直读数据库的小工具：db_q <SQL>；wait_db <描述> <超时秒> <SQL> <期望输出>
db_q() {
  $PY - "$RUN/dispatch.db" "$1" <<'PY'
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
for r in con.execute(sys.argv[2]).fetchall():
    print("|".join("" if x is None else str(x) for x in r))
PY
}
wait_db() {
  local desc="$1" timeout="$2" sql="$3" expect="$4"
  local d=$(( SECONDS + timeout ))
  while (( SECONDS < d )); do
    if [[ "$(db_q "$sql")" == "$expect" ]]; then pass "$desc"; return 0; fi
    sleep 0.25
  done
  fail "$desc (期望 [$expect]，实际 [$(db_q "$sql")])"
  return 1
}
# 等待某测试出现一轮 RUNNING（返回后可从 DB 读取该轮两端分派）
wait_running() {
  local tid="$1" timeout="${2:-12}"
  local d=$(( SECONDS + timeout ))
  while (( SECONDS < d )); do
    [[ "$(db_q "SELECT COUNT(*) FROM rounds WHERE test_id='$tid' AND status='RUNNING'")" == "1" ]] \
      && return 0
    sleep 0.25
  done
  fail "$tid 未在 ${timeout}s 内进入 RUNNING"
  return 1
}
# 等待指定两个 worker 都已从日志确认领取某测试（确保适配器已在两端实际运行，
# 避免“轮次已建、worker 尚未 poll 到”的窗口里取消，测不到运行中取消路径）
wait_picked() { # <测试id> <worker1> <worker2> [超时秒]
  local tid="$1" w1="$2" w2="$3" timeout="${4:-12}"
  local d=$(( SECONDS + timeout ))
  while (( SECONDS < d )); do
    if grep -q "picked .*test $tid " "$LOG/worker-$w1.log" 2>/dev/null \
       && grep -q "picked .*test $tid " "$LOG/worker-$w2.log" 2>/dev/null; then
      return 0
    fi
    sleep 0.2
  done
  fail "$tid 的两端 ($w1/$w2) 未在 ${timeout}s 内全部领取任务"
  return 1
}
# 直接以服务端 API 提交某分派的回执（绕过 worker 节奏，精确控制竞争顺序）
api_submit() { # <assignment_id> <worker_id> <json-result>
  curl -s -o /dev/null -X POST "$BASE/workers/submit" -H 'Content-Type: application/json' \
       -d '{"worker_id":"'"$2"'","assignment_id":'"$1"',"result":'"$3"'}'
}

# 4.1 排队中的测试可取消：取消后停止派工，status/wait 均见终态 ------------------
# 此刻只有 w1..w5/a-stall 等旧进程，没有任何进程声明 cq 能力 -> 必然留在队列
$CLI submit --id c-wait1 --client cq --server cq --allow-any-adapter
$CLI submit --id c-wait2 --client cq --server cq --allow-any-adapter
sleep 1
[[ "$(db_q "SELECT status FROM tests WHERE id='c-wait1'")" == "WAITING" ]] \
  && pass "无适配进程时 c-wait1 稳定排队" || fail "c-wait1 排队假设不成立"
$CLI cancel c-wait1
wait_for "排队测试 c-wait1 取消后 status 可见 CANCELLED 终态" 8 status c-wait1 ::grep:: '"status": "CANCELLED"'
if $CLI wait c-wait2 --timeout 0.6 >/dev/null 2>&1; then
  fail "wait 不应在测试未终态时返回成功"
else
  [[ $? -eq 1 ]] && pass "wait 对未终态的排队测试继续阻塞（超时返回 1）" \
                 || fail "wait 行为异常"
fi
if $CLI wait c-wait1 --timeout 3 >/dev/null 2>&1; then
  fail "wait 遇到 CANCELLED 应返回非零"
else
  [[ $? -eq 3 ]] && pass "wait 识别 CANCELLED 终态（退出码 3）并打印最终状态" \
                 || fail "wait 未正确返回取消终态码"
fi
$CLI cancel c-wait1 >/dev/null && pass "重复取消同一测试幂等成功" || fail "重复取消报错"
sleep 1
[[ -z "$(db_q "SELECT id FROM rounds WHERE test_id='c-wait1'")" ]] \
  && pass "排队取消的测试从未产生轮次，确认停止派工" \
  || fail "排队取消后仍出现轮次"
# c-wait2 保留在队列，留待 4.2 验证“取消后不再派工 + 队列其余测试不受影响”

# 4.2 运行中取消：续租间隔 >2s 也要在取消生效后 2 秒内退出适配器 ----------------
# 独占 worker 对：只有它们声明 cx2 能力，旧进程无法插手；适配器 5s 不会自行结束
start_worker c1 cx2 --adapter-runtime 5 --renew-interval 5
start_worker c2 cx2 --adapter-runtime 5 --renew-interval 5
sleep 1
$CLI submit --id c-run --client cx2 --server cx2 --allow-any-adapter
wait_running c-run
wait_picked c-run c1 c2
sleep 0.3
assigns=$(db_q "SELECT a.worker_id FROM assignments a JOIN rounds r ON r.id=a.round_id
                WHERE r.test_id='c-run' ORDER BY a.id")
pair_count=$(printf '%s\n' "$assigns" | grep -c .)
pair_set=$(printf '%s\n' "$assigns" | sort -u | tr '\n' ',')
[[ "$pair_count" == "2" && "$pair_set" == "c1,c2," ]] \
  && pass "c-run 由独占进程对 c1/c2 配对运行（续租间隔 5s），两端均已进入适配器" \
  || fail "c-run 配对异常: $assigns"
cancel_ts=$(python3 -c 'import time;print(time.time())')
$CLI cancel c-run
for wid in c1 c2; do
  d=$(( SECONDS + 6 )); observed=""
  while (( SECONDS < d )); do
    observed=$(grep -m1 -oE 'cancellation observed.*\(t=[0-9.]+\)' "$LOG/worker-$wid.log" || true)
    [[ -n "$observed" ]] && break
    sleep 0.1
  done
  if [[ -n "$observed" ]]; then
    delay=$(python3 -c "t=float('$observed'.split('t=')[1].rstrip(')'));print(round(t-float('$cancel_ts'),3))")
    awk "BEGIN{exit !($delay <= 2.0)}" \
      && pass "worker $wid 在取消后 ${delay}s（<=2s）观察到取消并退出适配器" \
      || fail "worker $wid 观察取消耗时 ${delay}s 超过 2 秒"
  else
    fail "worker $wid 始终未观察到取消"
  fi
done
# 适配器中止后两端各自 ack；确认前空闲判定一直阻塞，确认后才允许接新任务
wait_db "两端均确认收尾（ack），确认前不接新任务" 8 \
  "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
   WHERE r.test_id='c-run' AND a.submitted=0 AND a.cleanup_confirmed=0" "0"
if grep -qE 'renew rejected.*CANCELLED' "$LOG/worker-c1.log" "$LOG/worker-c2.log"; then
  fail "取消后不应出现迟到的续租拒绝日志（续租线程应随取消安静退出）"
else
  pass "取消后续租线程随停止事件安静退出，无迟到续租"
fi
wait_for "c-run status 稳定在 CANCELLED 终态" 6 status c-run ::grep:: '"status": "CANCELLED"'
# c1/c2 确认收尾后立刻空闲：再给一场 cx 测试，应能正常配对完成
$CLI submit --id c-next --client cx2 --server cx2 --allow-any-adapter
wait_for "c1/c2 确认收尾后接手新测试并完成（确认后才接新任务）" 10 status c-next ::grep:: '"status": "DONE"'
# 排队中的 c-wait2 仍未被派工（无人具备 cq 能力），随后取消之
[[ "$(db_q "SELECT COUNT(*) FROM rounds WHERE test_id='c-wait2'")" == "0" ]] \
  && pass "取消场景期间排队测试 c-wait2 未被误派工" || fail "c-wait2 被意外派工"
$CLI cancel c-wait2
wait_db "c-wait2 取消后进入终态" 6 "SELECT status FROM tests WHERE id='c-wait2'" "CANCELLED"

# 4.3 回执竞争：以先持久化的终态为准（双向各验一次） ---------------------------
# 每个竞争场景使用独立的 stall 进程对：领取后只运行适配器、绝不自行提交回执，
# 且 stall-hold 远长于本场景耗时，保证回执节奏完全由本脚本经 API 确定性编排。
race_test() { # <测试id> <winner: receipt|cancel> <worker1> <worker2> <能力名>
  local tid="$1" winner="$2" wa="$3" wb="$4" cap="$5"
  start_worker "$wa" "$cap" --stall --adapter-runtime 0.5 --renew-interval 5 --stall-hold 60
  start_worker "$wb" "$cap" --stall --adapter-runtime 0.5 --renew-interval 5 --stall-hold 60
  sleep 1
  $CLI submit --id "$tid" --client "$cap" --server "$cap" --allow-any-adapter
  wait_running "$tid"
  wait_picked "$tid" "$wa" "$wb"
  local aid other wid1 wid2 code
  aid=$(db_q "SELECT MIN(id) FROM assignments WHERE test_id='$tid'")
  other=$(db_q "SELECT id FROM assignments WHERE test_id='$tid' AND id!=$aid")
  wid1=$(db_q "SELECT worker_id FROM assignments WHERE id=$aid")
  wid2=$(db_q "SELECT worker_id FROM assignments WHERE id=$other")
  # 等 stall 进程的适配器跑完进入“持有但不提交”状态
  sleep 1
  # 先持久化第一份回执，制造“最后一份回执 vs 取消”的临界局面
  api_submit "$aid" "$wid1" '{"side":"first"}'
  wait_db "$tid 第一份回执已持久化" 6 \
    "SELECT COUNT(*) FROM assignments WHERE test_id='$tid' AND submitted=1" "1"
  if [[ "$winner" == "receipt" ]]; then
    # 回执先到：最后一份回执完成 DONE，随后取消必须被 409 拒绝
    api_submit "$other" "$wid2" '{"side":"last"}'
    wait_db "$tid 两份回执收齐进入 DONE" 6 "SELECT status FROM tests WHERE id='$tid'" "DONE"
    if $CLI cancel "$tid" 2>/tmp/race_err_$$; then
      fail "$tid: 回执先到终态后，取消不应成功"
    else
      grep -qi 'terminal state' /tmp/race_err_$$ \
        && pass "$tid: 回执先持久化 -> DONE 终态，取消被 409 拒绝（先持久化者胜）" \
        || fail "$tid: 取消失败原因异常: $(cat /tmp/race_err_$$)"
    fi
    rm -f /tmp/race_err_$$
    # 已提交端即释放；无待收尾分派
    wait_db "$tid 无待收尾分派残留" 6 \
      "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
       WHERE r.test_id='$tid' AND a.submitted=0 AND a.cleanup_confirmed=0" "0"
  else
    # 取消先到：终态 CANCELLED，迟到的最后一份回执必须被 409 拒绝
    $CLI cancel "$tid" >/dev/null
    wait_db "$tid 取消终态已持久化" 6 "SELECT status FROM tests WHERE id='$tid'" "CANCELLED"
    code=$(curl -s -o /tmp/race_body_$$ -w '%{http_code}' -X POST "$BASE/workers/submit" \
           -H 'Content-Type: application/json' \
           -d '{"worker_id":"'"$wid2"'","assignment_id":'"$other"',"result":{"side":"late"}}')
    [[ "$code" == "409" ]] \
      && pass "$tid: 取消先持久化 -> 迟到回执被 409 拒绝（先持久化者胜）" \
      || fail "$tid: 迟到回执应被 409，实际 HTTP $code $(cat /tmp/race_body_$$)"
    rm -f /tmp/race_body_$$
    wait_db "$tid 终态保持 CANCELLED 未被回执覆盖" 6 \
      "SELECT status FROM tests WHERE id='$tid'" "CANCELLED"
    [[ "$(db_q "SELECT COUNT(*) FROM assignments WHERE test_id='$tid' AND submitted=1 AND result IS NOT NULL")" == "1" ]] \
      && pass "$tid: 竞争前已持久化的观测仍可查询" \
      || fail "$tid: 已有观测丢失"
    # 仅未提交端需要收尾确认（已提交端提交即释放），stall 进程经取消观察自行 ack
    wait_db "$tid 待收尾分派全部确认" 8 \
      "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
       WHERE r.test_id='$tid' AND a.submitted=0 AND a.cleanup_confirmed=0" "0"
  fi
}
race_test c-race-r receipt c3 c4 xr
race_test c-race-c cancel  c5 c6 xc

# 4.4 取消途中协调器重启：终态与待收尾分派恢复，按原规则释放 --------------------
# 独占 worker 对 cr：c-gone 领取后 SIGKILL（永不 ack 的失联端）；
# c-alive 领取后先 SIGSTOP 冻结，确保它在协调器被强杀前无法完成 ack，
# 重启后再 SIGCONT 恢复，由新协调器接管其待收尾分派。
start_worker c-gone  cr2 --adapter-runtime 5 --renew-interval 5
start_worker c-alive cr2 --adapter-runtime 5 --renew-interval 5
sleep 1
$CLI submit --id c-restart --client cr2 --server cr2 --allow-any-adapter
wait_running c-restart
wait_picked c-restart c-gone c-alive
alive_pid=$(cat "$PID/worker-c-alive.pid")
kill -STOP "$alive_pid"
info "在线端 c-alive (pid $alive_pid) 已 SIGSTOP 冻结（重启前无法确认收尾）"
pre_lease=$(db_q "SELECT MIN(lease_until) FROM assignments WHERE test_id='c-restart'")
kill -9 "$(cat "$PID/worker-c-gone.pid")" 2>/dev/null || true
info "失联演练进程 c-gone 已 SIGKILL（不会确认收尾）"
$CLI cancel c-restart
wait_for "c-restart 取消终态已持久化（重启前）" 6 status c-restart ::grep:: '"status": "CANCELLED"'
wait_db "重启前两条待收尾分派均在（c-alive 被冻结未能 ack）" 6 \
  "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
   WHERE r.test_id='c-restart' AND a.submitted=0 AND a.cleanup_confirmed=0" "2"
coord_pid=$(cat "$PID/coordinator.pid")
kill -9 "$coord_pid"
info "协调器 (pid $coord_pid) 在取消收尾期间被 SIGKILL"
d=$(( SECONDS + 10 ))
until (( SECONDS > d )); do kill -0 "$coord_pid" 2>/dev/null || break; sleep 0.3; done
start_coordinator
# 新协调器就绪后恢复 c-alive：它凭持久化的待收尾分派重新观察到取消
kill -CONT "$alive_pid"
info "c-alive 已 SIGCONT 恢复，向新协调器重新观察取消状态"
# 重启后：测试/轮次取消终态、原租约截止时间、两条待收尾分派全部原样恢复
post_lease=$(db_q "SELECT MIN(lease_until) FROM assignments WHERE test_id='c-restart'")
post_status=$(db_q "SELECT status FROM tests WHERE id='c-restart'")
post_round=$(db_q "SELECT status FROM rounds WHERE test_id='c-restart'")
pending_n=$(db_q "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
                  WHERE r.test_id='c-restart' AND a.submitted=0 AND a.cleanup_confirmed=0")
if [[ "$post_status" == "CANCELLED" && "$post_round" == "CANCELLED" \
      && "$pending_n" == "2" && "$pre_lease" == "$post_lease" ]]; then
  pass "重启后取消终态与 2 条待收尾分派恢复，原租约截止时间 $post_lease 延续"
else
  fail "重启后取消状态异常 (status=$post_status round=$post_round pending=$pending_n lease $pre_lease->$post_lease)"
fi
# 在线端 c-alive 重启后经 poll 重新观察到取消，自行确认收尾
wait_db "在线端 c-alive 重启后重新观察到取消并确认收尾" 10 \
  "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
   WHERE r.test_id='c-restart' AND a.worker_id='c-alive'
     AND a.submitted=0 AND a.cleanup_confirmed=0" "0"
# 失联端 c-gone 无法 ack：旧续租随进程死亡不存在，按原租约到期由扫查回收并冷却
wait_db "失联端 c-gone 未确认收尾，按原租约到期被回收" $(( LEASE_TTL + 8 )) \
  "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
   WHERE r.test_id='c-restart' AND a.worker_id='c-gone'
     AND a.submitted=0 AND a.cleanup_confirmed=0" "0"
grep -q '\[cancel-reap\].*c-gone' "$LOG/coordinator.log" \
  && pass "协调器日志记录失联端取消回收" || fail "未观察到 cancel-reap 日志"
[[ "$(db_q "SELECT COUNT(*) FROM workers WHERE id='c-gone' AND cooldown_until > $(python3 -c 'import time;print(time.time())')")" == "1" ]] \
  && pass "失联端按作废规则进入冷却（一个租约周期），旧续租无法延后回收" \
  || fail "失联端未被冷却"
# 全部取消分派闭环，state 无待收尾残留
wait_db "所有取消分派均已闭环（在线确认或租约回收）" 6 \
  "SELECT COUNT(*) FROM assignments a JOIN rounds r ON r.id=a.round_id
   WHERE r.status='CANCELLED' AND a.submitted=0 AND a.cleanup_confirmed=0" "0"
# c-alive 收尾确认后可正常接新任务：再起一场 cr 测试由它与新进程完成
start_worker c-extra cr2 --adapter-runtime 1
$CLI submit --id c-final --client cr2 --server cr2 --allow-any-adapter
wait_for "c-alive 收尾确认后接新任务并完成" 10 status c-final ::grep:: '"status": "DONE"'

# --------------------------------------------------------------------------- #
banner "汇总"
# --------------------------------------------------------------------------- #
$CLI list
echo
info "协调器关键日志："
grep -E '\[dispatch\]|\[aging\]|\[expire\]|\[complete\]|\[cancel' "$LOG/coordinator.log" | sed 's/^/    /'
echo
if [[ "$FAIL" == "0" ]]; then
  echo "================ 全部验证通过（耗时约 ${SECONDS}s，上限 80s）================"
  exit 0
else
  echo "================ 存在失败项，请查看 $LOG 下日志 ================"
  exit 1
fi

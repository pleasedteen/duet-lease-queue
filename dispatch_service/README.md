# 本地兼容性测试派工服务

纯 Python 标准库 + SQLite 实现的本地兼容性测试派工系统。提交方指定客户端 / 服务端
所需的协议适配器并查询进度；工作进程声明能力后领取测试；协调服务负责配对、租约、
作废重配与持久化，**无任何第三方依赖**。

## 组件

| 组件 | 模块 | 职责 |
| --- | --- | --- |
| 协调服务 | `app/coordinator.py` | HTTP API + SQLite 持久化、配对、租约扫查、老化优先、取消与收尾回收 |
| 工作进程 | `app/worker.py` | 注册能力、心跳、领取任务、续租、取消观察、运行适配器、提交观测结果 |
| 提交/查询入口 | `app/cli.py` | 提交测试、取消测试、查询进度/结果、查看整体状态、等待终态 |
| 模拟适配器 | `app/adapters.py` | 内置 `http1` / `http2` / `quic` 三种模拟协议适配器 |

## 一条命令验证（80 秒内）

```bash
cd dispatch_service
./run_demo.sh
```

脚本自动启动协调服务与多个工作进程，依次验证并打印 PASS/FAIL：

1. **正常派工 + 老化优先**：能立即配齐的测试先完成；最早入队且等待超过
   `--aging-seconds` 的测试在所需进程上线后优先凑对，其余空闲进程配对的测试照常启动。
2. **超时换手**：卡死（不提交、不续租）的进程租约到期后，整轮作废、双方释放，
   卡住的进程进入冷却，测试重新配对并完成（可在结果中看到 1 个 `VOIDED` 轮 + 1 个 `DONE` 轮）。
3. **强制退出后重启**：在某轮只收到单端回执时 `kill -9` 协调器，用同一数据库重启；
   已完成结果仍可查询，同一轮次保持 `RUNNING`、单端回执与租约截止时间原样延续，
   另一端继续完成测试。
4. **取消测试**：排队中与运行中的测试都可取消；取消与最后一份回执竞争时以先
   持久化的终态为准（双向各验一次）；续租间隔 5s（>2s）的执行端仍在取消生效后
   2 秒内退出适配器，确认收尾（ack）后才接新任务；取消途中 `kill -9` 协调器，
   重启后取消终态与待收尾分派原样恢复，在线端补确认、失联端按原租约到期回收冷却。

实测全程约 65 秒（上限 80 秒）。日志在 `runtime/logs/`，数据库在 `runtime/dispatch.db`。

## 手动启动

需要三个终端（或后台运行），全部从本目录执行：

```bash
# 1) 协调服务（参数均可配置）
python3 -m app.coordinator --port 8080 --db runtime/dispatch.db \
        --lease-ttl 20 --aging-seconds 15 --tick 0.5
# 原生本地磁盘若追求更高写吞吐，可加：--journal-mode wal

# 2) 工作进程（可启动多个；--caps 声明能力，--stall 可模拟卡死）
python3 -m app.worker --id w1 --caps http1,http2
python3 -m app.worker --id w2 --caps http2,quic
python3 -m app.worker --id w3 --caps http1 --stall      # 演练用：领取后不交结果

# 3) 提交 / 查询 / 取消
python3 -m app.cli submit --id T1 --client http1 --server http2
python3 -m app.cli cancel T1          # 排队中 / 运行中均可取消（重复取消幂等）
python3 -m app.cli status T1          # 进度 + 每轮两端明细与观测结果
python3 -m app.cli wait T1            # 阻塞等待终态（DONE 退出 0；CANCELLED 退出 3）
python3 -m app.cli list               # 全部测试
python3 -m app.cli state              # 进程存活/冷却、活动轮次、待收尾分派、状态计数
```

## HTTP API 摘要

| 方法 路径 | 说明 |
| --- | --- |
| `POST /tests` | 提交测试 `{test_id, client_adapter, server_adapter}` |
| `POST /tests/{id}/cancel` | 取消测试（WAITING 直接终态；RUNNING 轮次取消并生成待收尾分派），重复取消幂等 |
| `GET  /tests` / `GET /tests/{id}` | 列表 / 单场测试含全部轮次、两端结果与收尾确认标记 |
| `POST /workers/register` | 注册能力 `{worker_id, caps:[...]}` |
| `POST /workers/heartbeat` | 心跳（TTL 30s） |
| `POST /workers/poll` | 领取任务；响应另含 `cancelled`：本进程未确认收尾的取消分派 |
| `POST /workers/renew` | 未提交端续租 `{worker_id, assignment_id}`（对已取消轮次返回 409） |
| `POST /workers/submit` | 提交本端观测结果 `{worker_id, assignment_id, result}`（取消后提交返回 409） |
| `POST /workers/ack-cleanup` | 确认取消收尾 `{worker_id, assignment_id}`（幂等） |
| `GET  /state` | 协调器整体状态（含 `cleanup_pending` 待收尾分派列表） |

## 关键语义与实现

- **两个不同的空闲进程**：配对在单个 `BEGIN IMMEDIATE` 写事务内一次选出 client /
  server 两端，临时集合试探、成功后才占用，保证两端必为不同进程；配对失败不会
  浪费已选进程。测试进入 `RUNNING` 后两端工作进程才各自轮询到任务并运行适配器。
- **一进程一场测试**：空闲判定要求不存在任何 `RUNNING` 轮次上的未提交任务；
  提交本端结果即释放，可立刻领取下一场（无需等对端）。
- **完成条件**：只有同一有效轮次（`RUNNING`）两端都 `submitted=1` 才置 `DONE`。
- **续租与作废**：每端各持租约，未提交端可调 `/workers/renew` 延长；后台扫查发现
  任一未提交端 `lease_until` 到期，即把整轮标记 `VOIDED`、测试退回 `WAITING`
  重新配对，未交结果的进程进入冷却（时长为一个租约周期），已交结果端不受惩罚。
- **老化优先**：最早入队的等待测试等待时长达到 `--aging-seconds` 后，每轮派工先
  处理它；凑不齐一对时先预留能匹配其任一端的空闲进程，其余空闲进程能配成的测试
  仍照常启动。
- **取消（提交方入口 `cancel`）**：
  - `WAITING` 测试取消后直接进入 `CANCELLED` 终态，从不产生轮次、停止派工；
    `RUNNING` 测试取消时测试与当前轮次在**同一写事务**内置 `CANCELLED`，
    未提交端成为“待收尾分派”（`assignments.cleanup_confirmed=0`），已提交的
    观测结果随 assignment 行原样保留，`status` 随时可查。
  - **终态竞争**：取消与最后一份回执都经同一把写锁 + `BEGIN IMMEDIATE`
    串行化，先持久化的终态为准——回执先收齐则 `DONE`、取消返回 409；取消先落盘
    则 `CANCELLED`、迟到回执返回 409。终态一经确定不再被覆盖。
  - **执行端两秒内退出 + 确认后才接新任务**：worker 除续租线程外另有独立的
    取消观察线程，固定每 0.4s 轮询一次（与 `--renew-interval` 无关，因此续租
    间隔超过两秒也不受影响），观察到取消即置位停止事件，适配器以 0.1s 粒度
    分段等待、在取消生效后 2 秒内退出；随后调用 `ack-cleanup` 确认收尾。
    空闲判定把“未确认收尾的取消分派”视为占用，确认前不会派新任务给该进程。
  - **失联端按原租约回收**：对已取消轮次的续租一律 409，旧续租不能延后
    `lease_until`；未确认收尾的失联端由后台扫查在原租约到期时回收，并按与
    作废相同的规则进入一个租约周期的冷却。
  - **重启恢复**：取消终态、待收尾标记与原租约截止时间全部在 SQLite 事务内，
    协调器重启后原样恢复；在线 worker 重新 poll 到 `cancelled` 后补 ack，
    失联端继续按原租约规则到期释放。
- **崩溃恢复**：全部状态落在 SQLite 事务里。默认 `DELETE`（rollback journal）模式 +
  `synchronous=FULL`，每次提交都 `fsync`，不依赖共享内存映射，因此在 virtiofs /
  网络共享文件系统上被 `SIGKILL` 后已提交事务也不丢失；重启后凭 `lease_until`
  时间戳自然延续有效租约，已收到的单端回执随 assignment 行保留，已完成结果随时可查。
  若数据库位于原生本地磁盘，可改用 `--journal-mode wal` 获得更高写吞吐（本架构只有
  协调器一个进程访问数据库，DELETE 模式没有多进程写竞争代价）。

## 目录

```
dispatch_service/
├── app/
│   ├── common.py        # HTTP JSON 工具与常量
│   ├── adapters.py      # 本地模拟协议适配器
│   ├── coordinator.py   # 协调服务（SQLite + HTTP）
│   ├── worker.py        # 工作进程
│   └── cli.py           # 提交 / 查询入口
├── run_demo.sh          # 一条命令端到端验证
├── runtime/             # 运行时生成：dispatch.db、logs/、pids/
└── README.md
```

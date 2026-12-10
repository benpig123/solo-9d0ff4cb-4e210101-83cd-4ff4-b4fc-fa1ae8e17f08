# 录波台在线诊断 API：帧簿快照死锁诊断 + 主线程换核诊断

本仓库交付一个**纯 Python 标准库**的诊断服务，并用随仓交付的**两个自有 Linux
ELF 样例**（C 源码在 `sample/`，`scripts/build_sample.sh` 可重新编译为静态链接
x86-64）真实跑通两类录波台故障诊断：

- **Part I（本次新增，题目主场景）帧簿在线快照诊断**
  `sample/frame_book` 真实复现：采样线程在第 4 帧改写中途持帧簿锁挂起时，主进程
  `fork` 出的“按原样”快照子进程因继承到被占用的互斥锁而在 `futex` 上永久卡死、
  不出文件；API 限时判超时并实测父子 PID、子进程存活线程数、采样 TID 在父子进程
  中的存在性，清理后核验无存活/僵尸；同一挂起点改用 **escort 护航模式**（无锁
  seqlock 已发布前缀读）后新子进程按时退出，有效快照更新为前 3 帧；放行后采样
  线程写完 8 帧、父进程退出 0。
- **Part II（仓库原有能力，保留并持续验证）主线程换核诊断**
  `sample/recorder` 真实调用 `sched_setaffinity(2)`，复现“主线程 + 采样线程
  起初只在旧核 → 第 4 帧窗口请求迁移 → 外部闸门确认 → 创建复核线程”的全过程。

服务可通过 **Docker Compose** 一键启动（端口 8080），也可本机直接运行。

---

# Part I · 帧簿在线快照诊断（新增）

## 1. 故障机理（为什么子进程会卡死）

`sample/frame_book` 内的帧簿由一把 `pthread_mutex_t g_book_lock` 保护，8 个帧槽
带 seqlock 序号（奇数=改写中，偶数=稳定）。唯一的采样线程按序写第 1～8 帧：

- 写完第 2 帧后在**帧边界**挂起（锁已释放）；
- 写第 4 帧时先取 `g_book_lock`、把槽位置奇数序号并写入新值，然后在**改写中途**
  挂起 —— 挂起等待用的是另一把闸门条件变量，**`g_book_lock` 始终由采样线程持有**。

此时主控制线程执行 `fork()` 派生快照子进程：

1. `fork(2)` 只复制调用线程（主控制线程），子进程里**只有 1 条线程**；持有
   `g_book_lock` 的采样线程在子进程中不存在，但子进程地址空间里那把互斥锁的内存
   状态仍是“已锁定、owner=采样 TID”。
2. “按原样(raw)”快照路径第一步就是 `pthread_mutex_lock(&g_book_lock)`，于是子
   进程在内核 `futex_wait_queue` 上永久阻塞（实测 `/proc/<child>/wchan =
   futex_wait_queue`、状态 `S`、`/proc/<child>/task` 仅 1 个 TID），**永远不会
   打开/写出快照文件**。
3. 父进程与原采样线程不受影响：放行后照常写完 8 帧，`shutdown` 后退出码 0。

**护航模式(escort)** 在同一挂起点改走无锁 seqlock 读：逐槽读偶数稳定序号且
序号前后一致、`committed=1` 的已发布帧；第 4 帧序号为奇数（改写中）被跳过，
因此快照恰好是已稳定提交的**前 3 帧**，子进程完全不碰 `g_book_lock`，几十毫秒
内写文件并 `_exit(0)`。第 2 帧挂起点同理得到前 2 帧。

> 这正是生产中“多线程进程里 `fork` 后子进程争用继承来的锁”这一类死锁的最小
> 真实复现；所有现象都由 API 经 `/proc` 与进程事件独立实测，不是模拟文案。

## 2. 需求逐条对应（与题目叙事一致）

| 题目要求 | 实现与实测落点 |
|---|---|
| 每轮传入 8 个帧值 | `POST /api/runs` 与 `POST /api/diagnose` 的 `frames`（恰好 8 个 JSON 值：数字/字符串/布尔/null 均可）；API 写入轮次目录 `values.txt`（每行一个 JSON 标记）传给 ELF |
| 同一采样线程按序写第 1～8 帧 | ELF 仅创建**一个** sampler 线程循环 1..8；事件 `frame_start/frame_done/frames_complete` 带每帧 `value`；报告断言 `completed=[1..8]` 且帧值与输入逐帧相等 |
| 可在指定帧写完或改写中途挂起 | 启动参数/建轮参数 `suspend_after_frame`（默认 2，帧写完、锁已释放）与 `suspend_mid_frame`（默认 4，改写中途、持锁）；ELF 发 `suspended{point,frame,book_lock_held}` |
| 挂起时 `/api/diagnose` 仍可立即执行 | HTTP 为 `ThreadingHTTPServer`，轮次挂在 ELF 的停车闸门上不占服务线程；`POST /api/diagnose` 带 `round_id` 可立即执行快照动作；一键剧本端点也可与交互轮次并发 |
| `/api/runs/<round_id>` 查进度与有效快照 | `GET /api/runs/<id>` 返回 `state/progress/suspended_at/parent_pid/sampler_tid/valid_snapshot/snapshot_attempts`（每次快照完整记录） |
| 第 2 帧写完按原样拍快照，子进程正常退出，有效快照为前 2 帧 | 阶段 1 `mode=raw`：attempt `result=completed, exit_code=0`，快照文件 `frames=[{1,v1},{2,v2}]`；`valid_snapshot.values = frames[:2]` |
| 第 4 帧改写中途按原样限时拍快照，到期报超时 | 阶段 2 `mode=raw, timeout_ms`（默认 800，验证用 300～600）：到点仍存活即判 `result=timeout`，记录 `timeout.limit_ms/elapsed_ms` 与逐 15ms 线程采样 |
| 返回父子 PID | attempt 顶层 `parent_pid`（=录波台 ELF PID）、`child_pid`（=`snapshot_spawned` 事件中 fork 结果，并与快照文件内自报交叉核对） |
| 超时前子进程实测存活线程数 | `child_live_threads_before_timeout = len(/proc/<child>/task)`，稳定为 **1**；附 `child_thread_tids_at_timeout=[child_pid]`、`state=S`、`wchan=futex_wait_queue` 与采样序列 |
| 采样线程号在父子进程中是否存在 | `sampler_tid_in_parent=true`（`/proc/<parent>/task/<sampler_tid>`）、`sampler_tid_in_child=false`（fork 只复制调用线程，子进程 task 目录只有子 PID）；同时给别名键 |
| 该子进程仅 1 条存活线程 | 断言 `child_live_threads_before_timeout == 1` 且 `child_thread_tids_at_timeout == [child_pid]` |
| 清理后不留存活或僵尸进程 | API 发 `SIGKILL`，等 ELF 主循环 `waitpid(WNOHANG)` 回收事件 `snapshot_exited(signaled=9)`，再轮询 `/proc/<child>` 消失、终态非 `Z`、`/proc/<parent>/stat` 枚举直接子进程不含该 PID；`cleanup.no_live_or_zombie_left=true` |
| 有效快照仍为前 2 帧 | 超时尝试不更新 `valid_snapshot`；阶段 2 后 `valid_snapshot.attempt_id` 仍是阶段 1 的 snap1，`values=frames[:2]`；超时子进程不产出文件 |
| 同处改用护航模式，不等第 4 帧恢复，新子进程按时退出 | 阶段 3 同一 `mid_rewrite/frame=4` 挂点发 `mode=escort`；新子进程 `exit_code=0`、`elapsed_ms` 约 60ms（远小于限时），快照含前 3 帧 |
| 有效快照更新为前 3 帧 | `valid_snapshot.values = frames[:3]`、`attempt_id=snap3`、`mode=escort` |
| 放行后原采样线程写完 8 帧，父进程正常退出 | `POST .../control {action:release}` 后等 `frames_complete`（8 帧值一致）；`shutdown` 后 ELF `bye`、`parent_exit_code=0`；全部快照子进程 PID 均已消失 |
| 诊断服务可通过 Docker Compose 启动 | 根目录 `Dockerfile` 多阶段（gcc 编译两个静态 ELF → python:3.12-slim 跑纯标准库 API），`docker-compose.yml` 暴露 8080 并带 healthcheck |

### 单轮时序（交互 API）

```
客户端/核验脚本                 service(ThreadingHTTP)        sample/frame_book ELF
   │ POST /api/runs {frames:8} ─▶ manager.create()
   │                              spawn ELF + 写 values.txt ─▶ started / sampler_ready
   │                              等待 suspended(after_write,2)
   │ ◀─ 201 run view(rid, 挂第2帧后, 锁空闲)
   │ GET /api/runs/<rid> ─────▶ 读事件派生 progress/valid_snapshot
   │ POST /api/runs/<rid>/snapshot {mode:raw}
   │                              send snapshot ─────────────▶ main: fork()
   │                                                            ├─ child: lock(book)✓ → 写 snap-01 → exit 0
   │                              ◀─ snapshot_spawned(child=…) / snapshot_exited(0)
   │                              读快照文件校验前2帧 → valid_snapshot
   │ ◀─ attempt(completed, exit0, frames=[v1,v2])
   │ POST .../control {action:release}
   │                              send release ───────────────▶ 闸门开；sampler 写帧3
   │                                                            帧4: lock(book)→seq奇→
   │                                                            suspended(mid_rewrite,4) 持锁停车
   │ ◀─ transition(next=suspended, gate=mid_rewrite/4, held=true)
   │ POST .../snapshot {mode:raw, timeout_ms:600}
   │                              send snapshot ─────────────▶ fork 第二个子进程
   │                              ◀─ spawned(child=C2)
   │                              15ms 轮询 /proc/C2/task … 始终 1 线程 S/futex
   │                              到点：记录线程数=1、TID 父子存在性
   │                              kill -9 C2 ─────────────────▶ child 死亡
   │                              ◀─ snapshot_exited(signaled=9)；/proc/C2 消失、无 Z
   │ ◀─ attempt(timeout, parent/child PID, threads=1, TID 父有子无, cleanup ok)
   │ GET /api/runs/<rid> ─────▶ valid_snapshot 仍为前2帧(snap1)
   │ POST .../snapshot {mode:escort}
   │                              send snapshot ─────────────▶ fork 第三个子进程
   │                                                            child: seqlock 无锁读
   │                                                            → 稳定槽 1..3，帧4奇数跳过
   │                                                            → 写 snap-03 → exit 0
   │ ◀─ attempt(completed, frames=[v1,v2,v3], ~60ms)；valid 更新为前3帧
   │ POST .../release ──────────────────────────────────────▶ 放行 mid 闸门
   │                                                            帧4发布 → 帧5..8 →
   │                                                            frames_complete(8 值)
   │ ◀─ transition(next=frames_complete)
   │ POST .../shutdown ─────────▶ send shutdown ────────────▶ join sampler → bye → exit 0
   │ ◀─ parent_exit_code=0；终态 state=closed
```

也可以一次 `POST /api/diagnose {"frames":[...]}` 由服务端把上述四阶段自动跑完，
直接返回含全部 attempt、断言与结论的完整报告（见 2.3）。

## 2. API 参考（帧簿快照部分）

基础地址 `http://<host>:8080`，请求/响应均为 JSON。所有时间戳为
`CLOCK_MONOTONIC`/`time.monotonic_ns()`，线程与进程数据一律来自 API 对
`/proc/<pid>/task`、`/proc/<pid>/stat`、`/proc/<pid>/wchan` 的独立实测。

### 2.1 `POST /api/runs` — 创建可交互快照轮次

请求体（全部可选，`frames` 默认 `[11..88]`）：

```json
{
  "frames": [11, 22, 33, 44, 55, 66, 77, 88],
  "suspend_after_frame": 2,
  "suspend_mid_frame": 4,
  "frame_ms": 10,
  "raw_timeout_ms": 800,
  "label": "题目规定剧本"
}
```

返回 `201` 轮次视图：`round_id`（`s-xxxxxxxxxxxx`）、`state`
（`suspended/running/completed/closed`）、`suspended_at`、`progress`、
`parent_pid`、`sampler_tid`、`frames`、`valid_snapshot`、`snapshot_attempts`。
创建调用会等待首个挂起点（默认第 2 帧写完），因此返回时轮次已可拍快照。
帧值数量不是 8 / 无法序列化返回 `400`。

### 2.2 `GET /api/runs/<round_id>` — 进度与有效快照

返回实时轮次视图；对一键剧本产生的轮次还附带 `script_report`（完整报告）。
未知 id 返回 `404`。`GET /api/snapshot/runs` 列出所有快照轮次；
`GET /api/snapshot` 返回快照 API 目录。

### 2.3 `POST /api/diagnose`（带 `frames`）或 `POST /api/snapshot/diagnose` — 一键剧本

```bash
curl -s -X POST http://localhost:8080/api/diagnose \
  -H 'Content-Type: application/json' \
  -d '{"frames":[11,22,33,44,55,66,77,88],"raw_timeout_ms":600}' \
  | python3 -m json.tool
```

也支持 GET query：`GET /api/diagnose?scenario=snapshot&frames=11,22,...,88&raw_timeout_ms=300`。

> 路由兼容：`POST /api/diagnose` 同时是 Part II 换核诊断入口（body 带
> `mode=main_only|group|both` 且无 `frames/round_id` 时走旧契约，15 个旧测试
> 仍全部通过）。带 `round_id` 时它就是快照动作端点（见 2.4）；带
> `"async": true`（或 `action:"start"`）且带 `frames` 时只创建并挂起轮次，
> 返回 `202` 与 `round_id`，便于外部逐步驱动。

一键报告顶层关键字段：

```jsonc
{
  "scenario": "frame_book_snapshot_deadlock",
  "round_id": "s-97821ce73921",
  "passed": true, "status": "passed",
  "frames_input": [11,22,33,44,55,66,77,88],
  "sample": { "path": ".../sample/frame_book", "sha256": "e032e8b9…",
              "elf_class": "ELF64", "elf_machine": "x86-64",
              "statically_linked": true, "pid": 258 },
  "processes": { "parent_pid": 258, "main_tid": 258,
                  "sampler_tid": 260, "parent_exit_code": 0 },
  "stages": {
    "after_frame_raw":            { "passed": true, "actual_frames": [{"frame":1,"value":11},{"frame":2,"value":22}], "attempt": {…} },
    "mid_frame_raw_timeout":      { "passed": true, "timed_out": true, "parent_pid": 258, "child_pid": 263,
                                    "child_live_threads_before_timeout": 1,
                                    "sampler_tid_in_parent": true, "sampler_tid_in_child": false,
                                    "cleanup_no_live_or_zombie": true,
                                    "valid_snapshot_after": { "values": [11,22] }, "attempt": {…} },
    "mid_frame_escort":           { "passed": true, "child_pid": 285, "child_exit_elapsed_ms": 63.2,
                                    "valid_snapshot_after": { "values": [11,22,33] }, "attempt": {…} },
    "release_finish":             { "passed": true, "frames_completed": [1..8],
                                    "frames_values": [11..88], "parent_exit_code": 0 }
  },
  "attempts": [ /* 三次完整 attempt，结构同 2.4 */ ],
  "valid_snapshot": { "mode": "escort", "frame_count": 3, "values": [11,22,33],
                      "path": "/tmp/recorder-framebook/s-…/snap-03-escort.json", "sha256": "…" },
  "assertions": [ {"name": "stage2_child_has_exactly_one_live_thread", "passed": true, "detail": {…}}, … ],
  "cleanup_summary": { "all_snapshot_children_gone": true, "no_live_or_zombie_process": true,
                       "leftover_child_pids": [], "zombie_observed_attempts": [] },
  "conclusion_zh": "……"
}
```

`passed=false` 时 HTTP 仍为 200（诊断本身成功，是场景断言未过），CLI/校验器退出
码为 1；基础设施/协议错误返回 500。

### 2.4 对挂起轮次拍快照

`POST /api/runs/<round_id>/snapshot`（别名 `/snapshots`；也可经
`POST /api/diagnose` 或 `POST /api/snapshot` 带 `round_id` 调用）：

```json
{ "mode": "raw", "timeout_ms": 600, "label": "第4帧中途原样限时快照" }
```

- `mode`：`raw`（别名 `asis/as_is/original/原样/按原样`，默认）或
  `escort`（别名 `guard/convoy/safe/护航/护航模式`）。
- 响应**直接是 attempt 对象**（题目要求的字段都在顶层）：

```jsonc
{
  "round_id": "s-…", "attempt_id": "…-snap2", "seq": 2, "mode": "raw",
  "result": "timeout", "status": "timeout",
  "elapsed_ms": 612.4,
  "suspension": { "point": "mid_rewrite", "frame": 4, "book_lock_held": true },
  "parent_pid": 810, "child_pid": 815, "sampler_tid": 812,
  "child_live_threads_before_timeout": 1,
  "child_thread_tids_at_timeout": [815],
  "child_state_at_timeout": "S",
  "child_wchan_at_timeout": "futex_wait_queue",
  "child_thread_samples": [ {"at_ms":15.2,"thread_count":1,"tids":[815],"state":"S","wchan":"futex_wait_queue"}, … ],
  "sampler_tid_in_parent": true, "sampler_tid_in_child": false,
  "timeout": { "timed_out": true, "limit_ms": 600, "threads_before_timeout": 1,
               "state_at_timeout": "S", "wchan_at_timeout": "futex_wait_queue" },
  "exit_code": -1, "signaled": 9,
  "snapshot_file": { "path": "…/snap-02-raw.json", "exists": false, "bytes": 0, "frames": [] },
  "cleanup": { "kill_sent": true, "kill_signal": 9, "snapshot_exited_event": true,
               "exit_code": -1, "signaled": 9, "proc_removed": true,
               "zombie_observed": false, "zombie_transient_observed": false,
               "final_state": null, "remaining_child_pids_of_parent": [],
               "no_live_or_zombie_left": true },
  "valid_snapshot_updated": false,
  "valid_snapshot_after": { "attempt_id": "…-snap1", "frame_count": 2, "values": [11,22] },
  "message_zh": "……"
}
```

成功 attempt 另含 `snapshot_file.frames`（`[{"frame":1,"value":…}, …]`）与
`sha256`；只有 `result=completed` 且文件可解析时才更新轮次的 `valid_snapshot`。

### 2.5 控制轮次

- `POST /api/runs/<id>/control`：`{"action":"release"}` 放行当前闸门，并等待
  到达下一挂起点（after-2 放行后等到 mid-4）或 `frames_complete`（mid-4 放行后）；
  响应含 `transition` 与最新 `run` 视图。`{"action":"shutdown"}` 优雅关闭 ELF。
- 快捷别名：`POST /api/runs/<id>/release|resume`、
  `POST /api/runs/<id>/shutdown|close`；`DELETE /api/runs/<id>` 关闭并清理。
- 同样的动作也可通过 `POST /api/diagnose`（body 带 `round_id`）或
  `POST /api/snapshot` 触发。

### 2.6 命令行与校验脚本（不启动 HTTP 也可实跑）

```bash
# 一键剧本，输出 JSON；退出码 0=全部断言+契约通过
python3 -m service.snapshot_cli --frames 11,22,33,44,55,66,77,88 \
    --raw-timeout-ms 500 --out /tmp/snapshot.json
python3 scripts/check_snapshot_report.py /tmp/snapshot.json
cat /tmp/snapshot.json | python3 scripts/check_snapshot_report.py -

# 对已运行的服务（本机或 docker compose）做 29 项 HTTP 叙事核验
python3 scripts/verify_snapshot_http.py http://127.0.0.1:8080 500
make snapshot-cli        # 等价 CLI + checker
make test-snapshot       # 仅 14 个帧簿快照 unittest
make verify              # 编译两个 ELF + 全部 29 个测试 + 两套 CLI + HTTP + 单核实例
```

`tests/test_snapshot.py`（14 例）真实编译/运行 `sample/frame_book`，覆盖 ELF
产物身份、完整剧本契约、中文/布尔/null 帧值、非法帧数量、交互生命周期、
HTTP 全路由、`/api/diagnose` 的 round-id 驱动与 async 建轮、以及同服务上旧
换核路由回归。

## 3. 本次环境的实跑结果（非模拟）

交付环境：Linux 6.8（x86-64）、gcc 12.2.0（Debian 12.2）、Python 3.11.2、
服务亲和性 16 逻辑核；本沙箱**无 docker/podman 运行时**，故 Compose 未在沙箱内
实际执行（Dockerfile 的两条编译命令与 `scripts/build_sample.sh` 中已验证命令
完全一致，API 为纯标准库）。已真实运行并稳定复现：

- `scripts/build_sample.sh` 同时产出：
  - `sample/recorder`：ELF64 x86-64 **静态链接**，870,880 B，
    sha256 `6e3e502e9b47afe1831cda73f8b4380b2447c649a3d4825f4dcfa0ae9900ae27`
    （与仓库随附产物一致）；
  - `sample/frame_book`：ELF64 x86-64 **静态链接**，889,232 B，
    sha256 `e032e8b995185290135e5b7a457dec8ab135cb66484388b84b35673a2cd8e3fe`，
    零编译警告。
- `python3 -m unittest discover -s tests`：**29/29 通过**（换核 15 + 快照 14）。
- `bash scripts/verify.sh`：**ALL VERIFICATION CHECKS PASSED**
  （编译、29 测试、换核 CLI both、快照 CLI、18080 HTTP 换核 curl、
  `verify_snapshot_http.py` 29 项、`taskset -c 0` 的 18081 单核换核
  `not_runnable` 用例）。
- 快照剧本典型实测（`raw_timeout_ms=500/600`）：
  - 阶段 1：snap1 子进程 `exit_code=0`，文件帧值 `[11,22]`，父/子 PID 不同；
  - 推进：`suspended mid_rewrite frame=4 book_lock_held=true`，
    父进程 `/proc/<pid>/task = [main_tid, sampler_tid]`；
  - 阶段 2：snap2 子进程在 600ms 观测窗内始终 `thread_count=1`、状态 `S`、
    `wchan=futex_wait_queue`；超时瞬间 `child_thread_tids_at_timeout=[child_pid]`；
    采样 TID 在父进程 `True`、在子进程 `False`；快照文件不存在；
    `SIGKILL` 后 ELF 回收事件 `signaled=9`，`/proc/<child>` 消失、终态非 Z、
    父进程直接子进程列表为空，`no_live_or_zombie_left=true`；有效快照保持 `[11,22]`；
  - 阶段 3：snap3 escort 子进程 `exit_code=0`、实测耗时约 **63 ms**，
    快照帧值 `[11,22,33]`，有效快照更新；
  - 阶段 4：`frames_complete=[1..8]` 且回传值与输入完全一致；
    `shutdown` 后父进程 `exit_code=0`；全部 3 个快照子进程 PID 均不存在，
    系统无本样例残留进程/僵尸。
  - 一键剧本总耗时约 **0.78～0.89 s**（主要是 raw 超时等待）。

## 4. Docker Compose 启动（题目指定方式）

```bash
docker compose up --build        # 构建并前台启动；或 docker compose up -d
# 控制台: http://localhost:8080/   （含“帧簿在线快照诊断”页签，可逐步点按或一键剧本）
# 健康检查: curl -s http://localhost:8080/api/health | python3 -m json.tool
# 一键剧本:
curl -s -X POST http://localhost:8080/api/snapshot/diagnose \
  -H 'Content-Type: application/json' \
  -d '{"frames":[11,22,33,44,55,66,77,88],"raw_timeout_ms":600}' \
  | python3 scripts/check_snapshot_report.py -
# 交互式核验: python3 scripts/verify_snapshot_http.py http://localhost:8080 600
docker compose logs -f            # 含 ELF stderr 与请求行
docker compose down
```

镜像为多阶段构建：`gcc:12-bookworm` 从两个 C 源以
`-std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static` 编译出
`recorder` 与 `frame_book`；运行阶段 `python:3.12-slim-bookworm` 仅拷贝
`service/`、`web/`、`scripts/` 与两个 ELF，环境变量
`RECORDER_ELF=/app/sample/recorder`、`FRAMEBOOK_ELF=/app/sample/frame_book`，
内置 healthcheck 同时校验两个 ELF 存在。Compose 启用 `init: true`（tini 回收
孤儿）。快照诊断不依赖多核；但同服务的换核诊断需要至少 2 个可用逻辑核，
**不要**给容器加 `--cpuset-cpus` 单核限制，否则换核 API 会如实返回
`runnable=false/status=not_runnable`。

本机直接运行：

```bash
bash scripts/build_sample.sh gcc
python3 -m service.server --host 127.0.0.1 --port 8080     # 或 make run
```

---

# Part II · 主线程换核诊断（仓库原有能力）

给录波台主线程换核后，技师需要查清**旧核能否腾给别的工位**。服务启动随仓交付的
另一个自有静态 ELF `sample/recorder`（源码 `sample/recorder_sample.c`），每轮从
服务实测可用逻辑核中选两个不同核作为旧核/新核，完整复现“主线程 + 采样线程起初
只在旧核 → 第 4 帧约 200 ms 期间请求迁移 → 满足确认条件才确认 → 采样线程创建
复核线程”，并用 `os.sched_getaffinity(TID)` 独立实测每条线程的允许核与 ELF
自报交叉核对。支持 `mode=main_only`（只迁主线程，旧核仍被采样+复核占用）与
`mode=group`（整组迁移，旧核可腾）。

```bash
python3 -m service.cli --mode both            # CLI 两轮 + 内置不变量校验
python3 scripts/check_report.py /tmp/report.json
curl -s -X POST http://localhost:8080/api/diagnose \
  -H 'Content-Type: application/json' -d '{"mode":"group"}'
curl -s http://localhost:8080/api/cores
curl -s http://localhost:8080/api/preflight
```

`POST /api/diagnose` 的换核参数：`mode=main_only|group|both`（默认 both）、
`old_cpu/new_cpu`（可选指定）、`frame4_ms=200`、`frame_ms=20`、
`migrate_offset_ms=25`。可用核 < 2 时 HTTP 200 返回
`runnable=false/status=not_runnable` 与中文说明，CLI 退出码 2。
完整字段与时序见 git 历史中的初版 README 与 `service/orchestrator.py`、
`service/cli.py::check_report`；`tests/test_diagnose.py` 的 15 个用例持续覆盖
ELF 产物、选核、两轮契约、HTTP 全路由与单核收缩。

---

## 目录结构

```
/workspace
├── Dockerfile                 # 多阶段：gcc 编译两个静态 ELF → python:3.12-slim
├── docker-compose.yml         # docker compose up --build，端口 8080 + healthcheck
├── Makefile                   # build-elf / test / test-snapshot / verify / snapshot-cli …
├── README.md
├── sample/
│   ├── recorder_sample.c      # 换核诊断 ELF 源码（三线程 + 亲和性协议）
│   ├── recorder               # 已编译静态 x86-64 ELF（随仓交付）
│   ├── frame_book_sample.c    # 帧簿快照诊断 ELF 源码（帧簿锁/seqlock/fork/护航）
│   └── frame_book             # 已编译静态 x86-64 ELF（随仓交付）
├── service/
│   ├── __init__.py
│   ├── sample_proc.py         # 换核 ELF 会话、JSON Lines、affinity 实测、ELF 头解析
│   ├── orchestrator.py        # 换核选核/闸门/时序/报告
│   ├── snapshot_diag.py       # 【新】帧簿快照：/proc 实测、SnapshotRun/Manager、
│   │                          #      raw 超时清理、escort、一键剧本、契约校验
│   ├── snapshot_cli.py        # 【新】python3 -m service.snapshot_cli
│   ├── server.py              # stdlib HTTP API（两套路由 + 中文控制台 + 信号处理）
│   └── cli.py                 # 换核 CLI 与 check_report
├── web/
│   └── index.html             # 离线中文控制台（双页签：帧簿快照 / 换核诊断，无 CDN）
├── scripts/
│   ├── build_sample.sh        # 编译两个 ELF（默认 /usr/bin/gcc，避开沙箱 cc 包装器）
│   ├── check_report.py        # 换核报告契约校验（文件/stdin）
│   ├── check_snapshot_report.py  # 【新】快照剧本报告契约校验
│   ├── verify_snapshot_http.py   # 【新】对运行中服务的 29 项 HTTP 叙事核验
│   └── verify.sh              # 一键全量验证（编译+29 测试+双 CLI+HTTP+单核）
└── tests/
    ├── test_diagnose.py       # 换核诊断 15 个 unittest
    └── test_snapshot.py       # 【新】帧簿快照 14 个 unittest
```

## 设计说明与边界

1. **“实测”的权威性**：快照子进程的卡死、线程数、TID 存在性、僵尸/回收状态
   全部由 API 读取内核 `/proc` 得到；ELF 事件（`snapshot_spawned/exited`）只用于
   关联 attempt 与退出信号，并与快照文件内自报 PID 交叉核对。
2. **死锁是真实的锁语义，不是 sleep 模拟**：raw 子进程在 fork 后对继承到的
   已锁定 `g_book_lock` 加锁，内核 futex 阻塞；超时清理使用 `SIGKILL` 并由 ELF
   父进程 `waitpid` 回收，API 以回收事件 + `/proc` 消失作为清理完成判据，
   不把回收前必然出现的短暂 `Z` 态误判为残留。
3. **护航不是“等第 4 帧写完”**：escort 子进程走无锁 seqlock 读已发布前缀，
   采样线程始终停在第 4 帧改写中途持有锁；因此护航快照只含前 3 帧，符合题目
   “不等第 4 帧恢复”。
4. **轮次与快照文件**：每个轮次有独立工作目录
   `/tmp/recorder-framebook/<round_id>/`（可用 `FRAMEBOOK_WORKDIR` 改），
   内含 `values.txt` 与 `snap-NN-{mode}.json`；服务重启后内存注册表清空，
   但文件仍在磁盘。HTTP 服务为多线程，轮次动作按轮次加锁，不同轮次可并发。
5. **串行/并发取舍**：换核轮次沿用全局锁串行（避免 CPU 配额干扰 200ms 时序）；
   快照轮次之间无 CPU 时序依赖，按轮次锁并发，挂起期间服务始终可响应。
6. **架构边界**：两个交付 ELF 均为 x86-64 Linux 静态链接；其他架构需用对应
   工具链运行 `scripts/build_sample.sh`（Python API 与协议与架构无关）。
   快照诊断结论针对本样例进程的帧簿锁/fork 行为；真实录波台还需评估其
   锁类型（是否 robust mutex）、多线程 fork 策略、malloc/stdio 内部锁与
   快照架构（如独立单线程快照进程/`pthread_atfork`/共享内存 seqlock）。

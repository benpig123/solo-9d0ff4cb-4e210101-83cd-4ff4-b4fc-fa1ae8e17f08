"""帧簿在线快照诊断（fork 快照子进程卡死复现 + 护航模式）。

本模块驱动随仓交付的自有 Linux ELF 样例 ``sample/frame_book``
（C 源码 ``sample/frame_book_sample.c``，静态链接 x86-64），完整复现题目
规定的剧本，并对每一项“实测数据”由 API 直接读取内核 ``/proc`` 获得：

  1. 每轮传入 8 个帧值；同一采样线程按序写第 1~8 帧；可在“指定帧写完后”
     （默认第 2 帧）或“指定帧改写中途”（默认第 4 帧，且采样线程持有帧簿
     互斥锁）挂起。
  2. 第 2 帧写完后按原样(raw)拍快照：快照子进程正常退出，文件含前 2 帧，
     成为本轮“有效快照”。
  3. 推进到第 4 帧改写中途，按原样限时拍快照：子进程在帧簿锁上 futex 卡死、
     不出文件；到期报超时，返回父子 PID、超时前子进程实测存活线程数、
     采样线程号在父子进程中是否存在；随后 SIGKILL 并等待父进程回收，
     验证不留存活/僵尸进程；有效快照仍为前 2 帧。
  4. 同一挂起点改用护航(escort)模式：新子进程走无锁 seqlock 已发布前缀读，
     不等待第 4 帧恢复，按时退出，快照更新为前 3 帧。
  5. 放行后原采样线程写完 8 帧，诊断 API 发 shutdown，父进程正常退出(0)。

HTTP 层见 ``service/server.py``；命令行见 ``service/snapshot_cli.py``；
报告契约校验见 :func:`check_snapshot_report`。
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from .sample_proc import inspect_elf

REPO_ROOT = Path(__file__).resolve().parent.parent
SNAPSHOT_ELF = Path(
    os.environ.get("FRAMEBOOK_ELF", str(REPO_ROOT / "sample" / "frame_book"))
)
WORK_ROOT = Path(
    os.environ.get("FRAMEBOOK_WORKDIR", "/tmp/recorder-framebook")
)

FRAME_COUNT = 8
DEFAULT_FRAME_VALUES = [11, 22, 33, 44, 55, 66, 77, 88]

#: 原样超时快照的默认限时（毫秒）。卡死是立即发生的，800ms 足够稳定采样。
RAW_TIMEOUT_DEFAULT_MS = 800
#: 正常/护航快照等待子进程退出的默认限时（毫秒）
SNAP_NORMAL_TIMEOUT_MS = 3000
EVENT_TIMEOUT_S = 10.0
FRAMES_TIMEOUT_S = 20.0
SHUTDOWN_TIMEOUT_S = 8.0
PROC_CLEANUP_WAIT_S = 3.0

RAW_MODES = {"raw", "asis", "as_is", "original", "原样", "按原样"}
ESCORT_MODES = {"escort", "guard", "convoy", "safe", "护航", "护航模式"}


class SnapshotError(RuntimeError):
    """快照诊断通用错误（ELF/协议/文件异常）。"""


class SnapshotStateError(SnapshotError):
    """轮次当前状态不允许该操作（例如没有活动挂起点却拍快照）。"""


# ================================================================ /proc 实测

def proc_tasks(pid: int) -> Optional[list[int]]:
    """返回某进程当前存活的任务（线程）TID 列表；进程不存在返回 None。"""
    task_dir = Path(f"/proc/{int(pid)}/task")
    try:
        return sorted(int(p.name) for p in task_dir.iterdir() if p.name.isdigit())
    except FileNotFoundError:
        return None
    except ProcessLookupError:
        return None


def proc_state(pid: int) -> Optional[str]:
    """读取 /proc/<pid>/stat 的进程状态字符（R/S/D/Z/...）。"""
    try:
        text = Path(f"/proc/{int(pid)}/stat").read_text(errors="replace")
        return text[text.rfind(")") + 2:].split()[0]
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return None


def proc_wchan(pid: int) -> Optional[str]:
    """读取内核等待通道（卡死时通常为 futex_wait_queue_me）。"""
    try:
        return Path(f"/proc/{int(pid)}/wchan").read_text(errors="replace").strip()
    except (FileNotFoundError, ProcessLookupError):
        return None


def proc_exists(pid: int) -> bool:
    return Path(f"/proc/{int(pid)}").exists()


def proc_is_zombie(pid: int) -> bool:
    return proc_state(pid) == "Z"


def tid_in_process(pid: int, tid: int) -> bool:
    """某 TID 是否属于某进程的任务目录（fork 后子进程不会包含父进程的采样 TID）。"""
    return Path(f"/proc/{int(pid)}/task/{int(tid)}").exists()


def proc_children(ppid: int) -> list[int]:
    """枚举父进程 ppid 的所有直接子进程 PID（依据 /proc/<pid>/stat 第 4 字段）。"""
    result: list[int] = []
    proc_root = Path("/proc")
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return result
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            text = (entry / "stat").read_text(errors="replace")
            rest = text[text.rfind(")") + 2:].split()
            # rest[0]=state(字段3) rest[1]=ppid(字段4)
            if len(rest) > 1 and int(rest[1]) == int(ppid):
                result.append(int(entry.name))
        except (FileNotFoundError, ProcessLookupError, ValueError, IndexError):
            continue
    return sorted(result)


# ================================================================ 帧值校验

def normalize_frames(frames: Any) -> list[Any]:
    """校验并归一化一轮的 8 个帧值（JSON 可序列化；每值序列化后 ≤ 480 字节）。"""
    if frames is None:
        return list(DEFAULT_FRAME_VALUES)
    if isinstance(frames, str):
        # 允许 query 风格 "1,2,3,..." 或 JSON 数组字符串
        stripped = frames.strip()
        if stripped.startswith("["):
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"frames 不是合法 JSON 数组: {exc}") from exc
            frames = parsed
        else:
            parts = [p.strip() for p in stripped.split(",") if p.strip() != ""]
            frames = []
            for p in parts:
                try:
                    frames.append(int(p))
                except ValueError:
                    try:
                        frames.append(float(p))
                    except ValueError:
                        frames.append(p.strip('"'))
    if not isinstance(frames, (list, tuple)):
        raise ValueError("frames 必须是包含 8 个帧值的数组")
    if len(frames) != FRAME_COUNT:
        raise ValueError(f"每轮必须传入恰好 {FRAME_COUNT} 个帧值，收到 {len(frames)} 个")
    normalized: list[Any] = []
    for i, v in enumerate(frames, start=1):
        try:
            token = json.dumps(v, ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"第 {i} 个帧值无法 JSON 序列化: {v!r}") from exc
        if len(token.encode("utf-8")) > 480:
            raise ValueError(f"第 {i} 个帧值过长（序列化后超过 480 字节）")
        normalized.append(v)
    return normalized


def normalize_mode(mode: Optional[str]) -> str:
    m = (mode or "raw").strip().lower()
    if m in RAW_MODES:
        return "raw"
    if m in ESCORT_MODES:
        return "escort"
    raise ValueError(f"快照模式必须是 raw(按原样) 或 escort(护航)，收到 {mode!r}")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ================================================================ ELF 会话

class FrameBookSession:
    """一个 sample/frame_book ELF 进程的 JSON Lines 会话。"""

    def __init__(
        self,
        elf_path: str | os.PathLike[str],
        workdir: Path,
        frames: list[Any],
        *,
        suspend_after: int = 2,
        suspend_mid: int = 4,
        frame_ms: int = 10,
        stderr_sink: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.elf_path = Path(elf_path)
        self.workdir = Path(workdir)
        self.frames = frames
        self.suspend_after = int(suspend_after)
        self.suspend_mid = int(suspend_mid)
        self.frame_ms = int(frame_ms)
        self._stderr_sink = stderr_sink

        self.proc: Optional[subprocess.Popen[bytes]] = None
        self.pid: Optional[int] = None
        self.returncode: Optional[int] = None
        self.launch_args: list[str] = []
        self.values_file: Optional[Path] = None

        self.events: list[tuple[int, dict[str, Any]]] = []
        self._cond = threading.Condition(threading.Lock())
        self._reader: Optional[threading.Thread] = None
        self._stderr_reader: Optional[threading.Thread] = None
        self.stderr_lines: list[str] = []
        self._write_lock = threading.Lock()

    # ---------- 生命周期 ----------

    def start(self, timeout: float = EVENT_TIMEOUT_S) -> None:
        if not self.elf_path.exists():
            raise SnapshotError(f"帧簿 ELF 样例不存在: {self.elf_path}")
        if not os.access(self.elf_path, os.X_OK):
            raise SnapshotError(f"帧簿 ELF 样例不可执行: {self.elf_path}")
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.values_file = self.workdir / "values.txt"
        # 每行一个帧值的 JSON 标记（与 C 端 8 行协议对应）
        self.values_file.write_text(
            "\n".join(json.dumps(v, ensure_ascii=False) for v in self.frames)
            + "\n",
            encoding="utf-8",
        )

        self.launch_args = [
            str(self.elf_path),
            "--values-file", str(self.values_file),
            "--suspend-after", str(self.suspend_after),
            "--suspend-mid", str(self.suspend_mid),
            "--frame-ms", str(self.frame_ms),
        ]
        # start_new_session：独立进程组，收尾可整组终止
        self.proc = subprocess.Popen(
            self.launch_args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            start_new_session=True,
        )
        self.pid = self.proc.pid
        self._reader = threading.Thread(
            target=self._read_stdout, name="framebook-stdout", daemon=True
        )
        self._stderr_reader = threading.Thread(
            target=self._read_stderr, name="framebook-stderr", daemon=True
        )
        self._reader.start()
        self._stderr_reader.start()

        _recv, started = self.wait_event("started", timeout=timeout)
        if started.get("program") != "frame_book_sample":
            raise SnapshotError(f"ELF 启动事件身份不符: {started!r}")
        if int(started.get("pid", -1)) != self.pid:
            raise SnapshotError(
                f"ELF 自报 pid={started.get('pid')} 与子进程 pid={self.pid} 不一致"
            )

    def close(self, wait_timeout: float = SHUTDOWN_TIMEOUT_S) -> int:
        """优雅关闭：shutdown → 等待退出；超时 TERM/KILL 整个进程组。返回退出码。"""
        if self.proc is None:
            return -1
        if self.proc.poll() is None:
            try:
                self.send({"cmd": "shutdown"})
            except (BrokenPipeError, OSError, SnapshotError):
                pass
            try:
                self.proc.wait(timeout=wait_timeout)
            except subprocess.TimeoutExpired:
                self._kill_group(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    self._kill_group(signal.SIGKILL)
                    self.proc.wait(timeout=3.0)
        self.returncode = self.proc.returncode
        if self._reader is not None:
            self._reader.join(timeout=2.0)
        if self._stderr_reader is not None:
            self._stderr_reader.join(timeout=2.0)
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass
        return int(self.returncode if self.returncode is not None else -1)

    def _kill_group(self, sig: int) -> None:
        if self.proc is None or self.pid is None:
            return
        try:
            os.killpg(self.pid, sig)
        except ProcessLookupError:
            try:
                self.proc.kill()
            except OSError:
                pass

    # ---------- 读取线程 ----------

    def _read_stdout(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        for raw in iter(self.proc.stdout.readline, b""):
            line = raw.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if not isinstance(obj, dict):
                    obj = {"event": "_unparsed", "raw": line}
            except json.JSONDecodeError:
                obj = {"event": "_unparsed", "raw": line}
            with self._cond:
                self.events.append((time.monotonic_ns(), obj))
                self._cond.notify_all()
        with self._cond:
            self._cond.notify_all()

    def _read_stderr(self) -> None:
        assert self.proc is not None and self.proc.stderr is not None
        for raw in iter(self.proc.stderr.readline, b""):
            text = raw.decode("utf-8", errors="replace").rstrip()
            if text:
                self.stderr_lines.append(text)
                if self._stderr_sink is not None:
                    try:
                        self._stderr_sink(text)
                    except Exception:  # noqa: BLE001
                        pass

    # ---------- 事件 ----------

    def wait_event(
        self,
        event_name: str,
        timeout: float = EVENT_TIMEOUT_S,
        predicate: Optional[Callable[[dict[str, Any]], bool]] = None,
    ) -> tuple[int, dict[str, Any]]:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for recv_ns, obj in self.events:
                    if obj.get("event") == event_name and (
                        predicate is None or predicate(obj)
                    ):
                        return recv_ns, obj
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    names = [o.get("event") for _, o in self.events]
                    raise SnapshotError(
                        f"等待 ELF 事件 {event_name} 超时({timeout}s)；已收到: {names}"
                    )
                self._cond.wait(remaining)

    def find_event(
        self,
        event_name: str,
        predicate: Optional[Callable[[dict[str, Any]], bool]] = None,
    ) -> Optional[tuple[int, dict[str, Any]]]:
        with self._cond:
            for recv_ns, obj in self.events:
                if obj.get("event") == event_name and (
                    predicate is None or predicate(obj)
                ):
                    return recv_ns, obj
        return None

    @property
    def started(self) -> dict[str, Any]:
        hit = self.find_event("started")
        return hit[1] if hit else {}

    def all_events(self) -> list[tuple[int, dict[str, Any]]]:
        with self._cond:
            return list(self.events)

    # ---------- 命令 ----------

    def send(self, command: dict[str, Any]) -> int:
        if self.proc is None or self.proc.stdin is None:
            raise SnapshotError("ELF 进程未启动")
        payload = (json.dumps(command, separators=(",", ":"), ensure_ascii=False)
                   + "\n").encode("utf-8")
        stamped = time.monotonic_ns()
        with self._write_lock:
            try:
                self.proc.stdin.write(payload)
                self.proc.stdin.flush()
            except (BrokenPipeError, OSError) as exc:
                raise SnapshotError(f"向帧簿 ELF 发送命令失败: {exc}") from exc
        return stamped


# ================================================================ 快照轮次

class SnapshotRun:
    """一次 8 帧轮次的服务端状态（进程、事件、快照尝试、有效快照）。"""

    def __init__(
        self,
        run_id: str,
        frames: list[Any],
        session: FrameBookSession,
        *,
        raw_timeout_ms: int = RAW_TIMEOUT_DEFAULT_MS,
        label: Optional[str] = None,
    ) -> None:
        self.run_id = run_id
        self.frames = frames
        self.session = session
        self.raw_timeout_ms = int(raw_timeout_ms)
        self.label = label
        self.created_at = _now_iso()
        self.action_lock = threading.RLock()
        self.attempts: list[dict[str, Any]] = []
        self.valid_snapshot: Optional[dict[str, Any]] = None
        self.script_report: Optional[dict[str, Any]] = None
        self.closed = False
        self.parent_exit_code: Optional[int] = None

    # ---------- 事件派生状态 ----------

    def _events(self) -> list[dict[str, Any]]:
        return [o for _n, o in self.session.all_events()]

    def sampler_tid(self) -> Optional[int]:
        hit = self.session.find_event("sampler_ready")
        return int(hit[1]["tid"]) if hit else None

    def active_gate(self) -> Optional[dict[str, Any]]:
        """当前仍处于活动状态的挂起闸门（最后一个闸门事件是 suspended）。"""
        active: Optional[dict[str, Any]] = None
        for o in self._events():
            name = o.get("event")
            if name == "suspended":
                active = {
                    "point": o.get("point"),
                    "frame": int(o.get("frame", 0)),
                    "book_lock_held": bool(o.get("book_lock_held")),
                    "t_ns": o.get("t_ns"),
                }
            elif name == "gate_released":
                active = None
        return active

    def frames_completed_event(self) -> Optional[dict[str, Any]]:
        hit = self.session.find_event("frames_complete")
        return hit[1] if hit else None

    def view(self, *, include_events: bool = False) -> dict[str, Any]:
        events = self._events()
        done_frames = sorted(
            {int(o["frame"]) for o in events if o.get("event") == "frame_done"}
        )
        started_frames = sorted(
            {int(o["frame"]) for o in events if o.get("event") == "frame_start"}
        )
        fc = self.frames_completed_event()
        gate = self.active_gate()
        proc_alive = self.session.proc is not None and self.session.proc.poll() is None

        if self.closed or not proc_alive:
            state = "closed"
        elif fc is not None:
            state = "completed"
        elif gate is not None:
            state = "suspended"
        else:
            state = "running"

        progress = {
            "total": FRAME_COUNT,
            "started_frames": started_frames,
            "written_frames": done_frames,
            "completed_count": len(done_frames),
            "current_frame": (max(done_frames) if done_frames else
                              (max(started_frames) if started_frames else 0)),
            "percent": round(100.0 * len(done_frames) / FRAME_COUNT, 1),
        }
        view: dict[str, Any] = {
            "api": "frame-book-snapshot-diagnosis",
            "report_version": "2.0",
            "round_id": self.run_id,
            "created_at": self.created_at,
            "label": self.label,
            "state": state,
            "runnable": True,
            "frames_input": self.frames,
            "frames": {
                "expected": list(range(1, FRAME_COUNT + 1)),
                "values": self.frames,
                "started": started_frames,
                "written": done_frames,
                "completed": [int(x) for x in fc.get("completed", [])] if fc else [],
                "completed_values": fc.get("values") if fc else None,
            },
            "progress": progress,
            "suspended_at": gate,
            "parent_pid": self.session.pid,
            "main_tid": int(self.session.started.get("main_tid", self.session.pid)),
            "sampler_tid": self.sampler_tid(),
            "process_alive": proc_alive,
            "parent_exit_code": self.parent_exit_code,
            "valid_snapshot": self.valid_snapshot,
            "snapshot_attempts": list(self.attempts),
            "attempt_count": len(self.attempts),
            "workdir": str(self.session.workdir),
            "message_zh": self._state_message(state, gate),
        }
        if include_events:
            view["events"] = events
        if self.script_report is not None:
            view["script_report"] = self.script_report
        return view

    @staticmethod
    def _state_message(state: str, gate: Optional[dict[str, Any]]) -> str:
        if state == "suspended" and gate:
            if gate["point"] == "mid_rewrite":
                return (
                    f"轮次已挂起在第 {gate['frame']} 帧改写中途，采样线程仍持有帧簿锁；"
                    "可立即调用快照诊断（raw 会超时卡死，escort 可成功取前 "
                    f"{gate['frame'] - 1} 帧已发布前缀）。"
                )
            return (
                f"轮次已挂起在第 {gate['frame']} 帧写完之后（帧簿锁已释放）；"
                "按原样 raw 快照可正常取得前 "
                f"{gate['frame']} 帧。"
            )
        if state == "completed":
            return "8 帧已全部按序写完，采样线程结束；可关闭轮次让父进程正常退出。"
        if state == "closed":
            return "录波台父进程已退出，本轮诊断结束。"
        return "轮次正在推进帧写入。"

    # ---------- 快照尝试（核心实测） ----------

    def take_snapshot(
        self,
        mode: Optional[str] = None,
        timeout_ms: Optional[int] = None,
        *,
        label: Optional[str] = None,
    ) -> dict[str, Any]:
        mode = normalize_mode(mode)
        with self.action_lock:
            if self.session.proc is None or self.session.proc.poll() is not None:
                raise SnapshotStateError("录波台父进程已退出，无法再派生快照子进程")
            gate = self.active_gate()
            seq = len(self.attempts) + 1
            attempt_id = f"{self.run_id[-10:]}-snap{seq}"
            out_path = self.session.workdir / f"snap-{seq:02d}-{mode}.json"
            if timeout_ms is None:
                timeout_ms = (
                    self.raw_timeout_ms if mode == "raw"
                    else SNAP_NORMAL_TIMEOUT_MS
                )
            timeout_ms = int(timeout_ms)
            if timeout_ms < 50 or timeout_ms > 60000:
                raise ValueError("timeout_ms 必须在 50~60000 毫秒之间")

            parent_pid = int(self.session.pid)  # type: ignore[arg-type]
            sampler_tid = self.sampler_tid()
            t0 = time.monotonic()
            t_send_ns = self.session.send(
                {
                    "cmd": "snapshot",
                    "attempt_id": attempt_id,
                    "mode": mode,
                    "out": str(out_path),
                }
            )

            try:
                _recv, spawn = self.session.wait_event(
                    "snapshot_spawned",
                    timeout=EVENT_TIMEOUT_S,
                    predicate=lambda e: e.get("attempt_id") == attempt_id,
                )
            except SnapshotError:
                # 可能收到 snapshot_failed
                fail = self.session.find_event(
                    "snapshot_failed",
                    predicate=lambda e: e.get("attempt_id") == attempt_id,
                )
                if fail:
                    raise SnapshotError(f"ELF 拒绝快照: {fail[1]}") from None
                raise

            child_pid = int(spawn["child_pid"])
            spawn_parent = int(spawn.get("parent_pid", parent_pid))

            # ---- /proc 观测循环：直到子进程消失或到达限时 ----
            samples: list[dict[str, Any]] = []
            timed_out = False
            deadline = t0 + timeout_ms / 1000.0
            while True:
                tids = proc_tasks(child_pid)
                now_ms = round((time.monotonic() - t0) * 1000.0, 1)
                if tids is None:
                    samples.append(
                        {"at_ms": now_ms, "thread_count": 0, "tids": [],
                         "state": "gone", "wchan": None}
                    )
                    break
                samples.append(
                    {
                        "at_ms": now_ms,
                        "thread_count": len(tids),
                        "tids": tids,
                        "state": proc_state(child_pid),
                        "wchan": proc_wchan(child_pid),
                    }
                )
                if time.monotonic() >= deadline:
                    timed_out = True
                    break
                time.sleep(0.015)

            threads_at_deadline = proc_tasks(child_pid)
            child_state_at_deadline = proc_state(child_pid)
            child_wchan_at_deadline = proc_wchan(child_pid)

            # ---- 采样线程号在父子进程中的存在性（fork 语义的直接证据）----
            sampler_in_parent = (
                tid_in_process(parent_pid, sampler_tid)
                if sampler_tid else None
            )
            sampler_in_child = (
                tid_in_process(child_pid, sampler_tid)
                if sampler_tid else None
            )
            child_tids_final = proc_tasks(child_pid) or []

            # ---- 超时清理：SIGKILL + 等待 ELF 回收 + 僵尸/残留核验 ----
            cleanup = {
                "child_pid": child_pid,
                "timeout_ms": timeout_ms,
                "timed_out": timed_out,
                "kill_sent": False,
                "kill_signal": None,
                "kill_error": None,
                "snapshot_exited_event": False,
                "exit_code": None,
                "signaled": None,
                # zombie_observed 表示“清理完成后仍残留僵尸”（应为 false）；
                # zombie_transient_observed 仅记录 SIGKILL 后、父进程回收前
                # 必然出现的短暂 Z 态（通常 < 一个 50ms 回收轮询周期）。
                "zombie_observed": False,
                "zombie_transient_observed": False,
                "proc_removed": False,
                "final_state": None,
                "remaining_child_pids_of_parent": [],
                "no_live_or_zombie_left": False,
            }
            exit_event: Optional[dict[str, Any]] = None
            if timed_out:
                cleanup["kill_sent"] = True
                cleanup["kill_signal"] = signal.SIGKILL
                try:
                    os.kill(child_pid, signal.SIGKILL)
                except ProcessLookupError:
                    cleanup["kill_error"] = "child already exited before SIGKILL"
                except OSError as exc:  # pragma: no cover - 权限等
                    cleanup["kill_error"] = str(exc)

                # 先等录波台父进程的 WNOHANG 回收事件（snapshot_exited），
                # 这是“僵尸已被回收”的权威信号。
                hit = self.session.find_event(
                    "snapshot_exited",
                    predicate=lambda e: e.get("attempt_id") == attempt_id,
                )
                if hit is None:
                    try:
                        _r, exit_obj = self.session.wait_event(
                            "snapshot_exited",
                            timeout=PROC_CLEANUP_WAIT_S,
                            predicate=lambda e: e.get("attempt_id") == attempt_id,
                        )
                        hit = (_r, exit_obj)
                    except SnapshotError:
                        hit = None
                if hit is not None:
                    exit_event = hit[1]
                    cleanup["snapshot_exited_event"] = True
                    cleanup["exit_code"] = exit_event.get("exit_code")
                    cleanup["signaled"] = exit_event.get("signaled")

                # 再轮询 /proc 确认目录消失；期间如实记录是否瞥见瞬态 Z。
                zombie_transient = False
                removed = False
                poll_deadline = time.monotonic() + PROC_CLEANUP_WAIT_S
                while time.monotonic() < poll_deadline:
                    st = proc_state(child_pid)
                    if st is None:
                        removed = True
                        break
                    if st == "Z":
                        zombie_transient = True
                    time.sleep(0.01)
                if not removed:
                    removed = not proc_exists(child_pid)
                cleanup["zombie_transient_observed"] = zombie_transient
                cleanup["proc_removed"] = removed
                cleanup["final_state"] = proc_state(child_pid)
                cleanup["remaining_child_pids_of_parent"] = proc_children(parent_pid)
                # 清理完成的判定：回收事件已到 + /proc 消失 + 最终状态非 Z +
                # 父进程的直接子进程列表里没有该 PID。
                cleanup["zombie_observed"] = cleanup["final_state"] == "Z"
                cleanup["no_live_or_zombie_left"] = (
                    cleanup["snapshot_exited_event"]
                    and removed
                    and cleanup["final_state"] is None
                    and child_pid not in cleanup["remaining_child_pids_of_parent"]
                )
            else:
                hit = self.session.find_event(
                    "snapshot_exited",
                    predicate=lambda e: e.get("attempt_id") == attempt_id,
                )
                if hit is None:
                    try:
                        _r, exit_obj = self.session.wait_event(
                            "snapshot_exited",
                            timeout=EVENT_TIMEOUT_S,
                            predicate=lambda e: e.get("attempt_id") == attempt_id,
                        )
                        hit = (_r, exit_obj)
                    except SnapshotError:
                        hit = None
                if hit is not None:
                    exit_event = hit[1]
                    cleanup["snapshot_exited_event"] = True
                    cleanup["exit_code"] = exit_event.get("exit_code")
                    cleanup["signaled"] = exit_event.get("signaled")
                # 成功路径也确认 /proc 已消失（父进程已回收）
                poll_deadline = time.monotonic() + 2.0
                zombie_final = False
                while time.monotonic() < poll_deadline and proc_exists(child_pid):
                    if proc_is_zombie(child_pid):
                        zombie_final = True
                    time.sleep(0.01)
                cleanup["zombie_observed"] = zombie_final
                cleanup["proc_removed"] = not proc_exists(child_pid)
                cleanup["final_state"] = proc_state(child_pid)
                cleanup["remaining_child_pids_of_parent"] = proc_children(parent_pid)
                cleanup["no_live_or_zombie_left"] = (
                    cleanup["proc_removed"]
                    and not zombie_final
                    and child_pid not in cleanup["remaining_child_pids_of_parent"]
                )

            elapsed_ms = round((time.monotonic() - t0) * 1000.0, 2)

            # ---- 快照文件实测 ----
            file_info: dict[str, Any] = {
                "path": str(out_path),
                "exists": out_path.exists(),
                "bytes": out_path.stat().st_size if out_path.exists() else 0,
                "sha256": None,
                "document": None,
                "frames": [],
            }
            parsed_frames: list[dict[str, Any]] = []
            if out_path.exists():
                raw_bytes = out_path.read_bytes()
                import hashlib

                file_info["sha256"] = hashlib.sha256(raw_bytes).hexdigest()
                try:
                    doc = json.loads(raw_bytes.decode("utf-8"))
                    file_info["document"] = doc
                    parsed_frames = [
                        {"frame": int(f["frame"]), "value": f["value"]}
                        for f in doc.get("frames", [])
                    ]
                    file_info["frames"] = parsed_frames
                except (json.JSONDecodeError, UnicodeDecodeError, KeyError,
                        TypeError) as exc:
                    file_info["parse_error"] = str(exc)

            # ---- 结果判定 ----
            if timed_out:
                result = "timeout"
            elif (
                exit_event is not None
                and cleanup["exit_code"] == 0
                and not cleanup["signaled"]
                and file_info["exists"]
                and not file_info.get("parse_error")
                and parsed_frames
            ):
                result = "completed"
            else:
                result = "failed"

            threads_before_timeout = (
                len(threads_at_deadline) if timed_out and threads_at_deadline
                else (len(child_tids_final) if child_tids_final else None)
            )

            attempt: dict[str, Any] = {
                "attempt_id": attempt_id,
                "seq": seq,
                "label": label,
                "mode": mode,
                "mode_zh": "按原样(raw)" if mode == "raw" else "护航(escort)",
                "requested_at_monotonic_ns": t_send_ns,
                "started_at_monotonic_ns": time.monotonic_ns(),
                "elapsed_ms": elapsed_ms,
                "result": result,
                "status": result,  # 别名，便于不同调用方读取
                "suspension": gate,
                "parent_pid": parent_pid,
                "spawn_reported_parent_pid": spawn_parent,
                "child_pid": child_pid,
                "sampler_tid": sampler_tid,
                # 题目要求的核心实测字段（同时给出别名键）
                "child_live_threads_before_timeout": (
                    len(threads_at_deadline) if timed_out
                    else (len(child_tids_final) if child_tids_final else None)
                ),
                "child_thread_count_at_timeout": (
                    len(threads_at_deadline) if timed_out else None
                ),
                "child_thread_tids_at_timeout": threads_at_deadline,
                "child_thread_tids_final": child_tids_final,
                "child_state_at_timeout": child_state_at_deadline,
                "child_wchan_at_timeout": child_wchan_at_deadline,
                "child_thread_samples": samples,
                "sampler_tid_in_parent": sampler_in_parent,
                "sampler_tid_in_child": sampler_in_child,
                "sampler_thread_exists_in_parent": sampler_in_parent,
                "sampler_thread_exists_in_child": sampler_in_child,
                "timeout": {
                    "timed_out": timed_out,
                    "limit_ms": timeout_ms,
                    "elapsed_ms": elapsed_ms,
                    "threads_before_timeout": (
                        len(threads_at_deadline) if timed_out else None
                    ),
                    "state_at_timeout": child_state_at_deadline,
                    "wchan_at_timeout": child_wchan_at_deadline,
                },
                "exit_code": cleanup["exit_code"],
                "signaled": cleanup["signaled"],
                "snapshot_file": file_info,
                "cleanup": cleanup,
                "valid_snapshot_updated": False,
                "message_zh": self._attempt_message(
                    mode, result, timed_out, timeout_ms,
                    len(threads_at_deadline) if timed_out else None,
                    sampler_tid, sampler_in_parent, sampler_in_child,
                    parsed_frames, cleanup,
                ),
            }

            # 只有完整可读的成功快照才更新“有效快照”
            if result == "completed" and parsed_frames:
                self.valid_snapshot = {
                    "attempt_id": attempt_id,
                    "seq": seq,
                    "mode": mode,
                    "updated_at": _now_iso(),
                    "frame_count": len(parsed_frames),
                    "frames": parsed_frames,
                    "values": [f["value"] for f in parsed_frames],
                    "path": str(out_path),
                    "sha256": file_info["sha256"],
                    "source_suspension": gate,
                }
                attempt["valid_snapshot_updated"] = True
            attempt["valid_snapshot_after"] = (
                {
                    "attempt_id": self.valid_snapshot["attempt_id"],
                    "frame_count": self.valid_snapshot["frame_count"],
                    "values": self.valid_snapshot["values"],
                }
                if self.valid_snapshot else None
            )

            self.attempts.append(attempt)
            return attempt

    @staticmethod
    def _attempt_message(
        mode: str, result: str, timed_out: bool, timeout_ms: int,
        threads_at_timeout: Optional[int], sampler_tid: Optional[int],
        in_parent: Optional[bool], in_child: Optional[bool],
        frames: list[dict[str, Any]], cleanup: dict[str, Any],
    ) -> str:
        if result == "timeout":
            return (
                f"按原样快照在 {timeout_ms}ms 限时内未完成：快照子进程 PID "
                f"{cleanup['child_pid']} 阻塞在帧簿锁/futex 上（超时前实测存活 "
                f"{threads_at_timeout} 条线程，即 fork 后仅存的调用线程），"
                f"未产出快照文件；采样线程 TID {sampler_tid} 在父进程中存在="
                f"{in_parent}、在快照子进程中存在={in_child}。已 SIGKILL 清理并由"
                f"父进程回收，回收事件={cleanup['snapshot_exited_event']}，"
                f"proc_removed={cleanup['proc_removed']}，清理后残留僵尸="
                f"{cleanup['zombie_observed']}"
                f"（回收前瞬态 Z={cleanup.get('zombie_transient_observed')}），"
                f"无残留子进程={cleanup['no_live_or_zombie_left']}。"
            )
        if result == "completed":
            prefix = "、".join(f"第{f['frame']}帧={json.dumps(f['value'], ensure_ascii=False)}"
                              for f in frames)
            if mode == "escort":
                return (
                    f"护航模式快照子进程 {cleanup.get('child_pid') or ''} 按时退出"
                    f"（exit={cleanup['exit_code']}），经无锁 seqlock 读取已发布前缀，"
                    f"有效快照更新为 {len(frames)} 帧（{prefix}）；"
                    "未等待第 4 帧改写恢复。"
                )
            return (
                f"按原样快照子进程正常退出（exit={cleanup['exit_code']}），"
                f"快照含 {len(frames)} 帧（{prefix}），已更新为有效快照。"
            )
        return f"快照尝试失败（result={result}），详见 attempt 记录与 ELF stderr。"

    # ---------- 放行 / 关闭 ----------

    def release_gate(self, *, wait_next: bool = True,
                     timeout: float = FRAMES_TIMEOUT_S) -> dict[str, Any]:
        """放行当前挂起闸门；若可能，等待到达下一挂起点或 8 帧完成。"""
        with self.action_lock:
            gate_before = self.active_gate()
            self.session.send({"cmd": "release"})
            transition: dict[str, Any] = {"released_gate": gate_before}
            if not wait_next:
                return transition

            # 等待“新的 suspended”或 frames_complete
            deadline = time.monotonic() + timeout
            seen_release_ns = time.monotonic_ns()
            while time.monotonic() < deadline:
                fc = self.frames_completed_event()
                if fc is not None:
                    transition["next"] = "frames_complete"
                    transition["frames_completed"] = [
                        int(x) for x in fc.get("completed", [])
                    ]
                    transition["values"] = fc.get("values")
                    return transition
                gate = self.active_gate()
                if gate is not None and (
                    gate_before is None
                    or gate != gate_before
                    or gate["frame"] != gate_before.get("frame")
                    or gate["point"] != gate_before.get("point")
                ):
                    # 确认这个 suspended 事件晚于本次 release（事件时间戳）
                    latest_susp = None
                    for _n, o in self.session.all_events():
                        if o.get("event") == "suspended":
                            latest_susp = o
                    if latest_susp and int(latest_susp.get("t_ns", 0)) > 0:
                        transition["next"] = "suspended"
                        transition["gate"] = gate
                        return transition
                time.sleep(0.02)
            raise SnapshotError("放行后等待下一挂起点/帧完成超时")

    def wait_frames_complete(self, timeout: float = FRAMES_TIMEOUT_S) -> dict[str, Any]:
        _recv, fc = self.session.wait_event("frames_complete", timeout=timeout)
        return fc

    def shutdown(self) -> int:
        with self.action_lock:
            rc = self.session.close()
            self.closed = True
            self.parent_exit_code = rc
            return rc


# ================================================================ 轮次管理器

class SnapshotRunManager:
    """进程内的快照轮次注册表（HTTP 服务与 CLI/测试共用）。"""

    def __init__(self, elf_path: str | os.PathLike[str] = SNAPSHOT_ELF,
                 work_root: Path = WORK_ROOT) -> None:
        self.elf_path = Path(elf_path)
        self.work_root = Path(work_root)
        self._runs: dict[str, SnapshotRun] = {}
        self._lock = threading.Lock()

    def create(
        self,
        frames: Any = None,
        *,
        suspend_after_frame: int = 2,
        suspend_mid_frame: int = 4,
        frame_ms: int = 10,
        raw_timeout_ms: int = RAW_TIMEOUT_DEFAULT_MS,
        label: Optional[str] = None,
        wait_initial_gate: bool = True,
        stderr_sink: Optional[Callable[[str], None]] = None,
    ) -> SnapshotRun:
        frames = normalize_frames(frames)
        run_id = "s-" + uuid.uuid4().hex[:12]
        workdir = self.work_root / run_id
        session = FrameBookSession(
            elf_path=self.elf_path,
            workdir=workdir,
            frames=frames,
            suspend_after=int(suspend_after_frame),
            suspend_mid=int(suspend_mid_frame),
            frame_ms=int(frame_ms),
            stderr_sink=stderr_sink,
        )
        session.start()
        run = SnapshotRun(
            run_id, frames, session,
            raw_timeout_ms=raw_timeout_ms, label=label,
        )
        with self._lock:
            self._runs[run_id] = run

        if wait_initial_gate and int(suspend_after_frame) > 0:
            # 等待第一个挂起点（默认第 2 帧写完后）
            session.wait_event(
                "suspended",
                timeout=EVENT_TIMEOUT_S,
                predicate=lambda e: (
                    e.get("point") == "after_write"
                    and int(e.get("frame", -1)) == int(suspend_after_frame)
                ),
            )
        return run

    def get(self, run_id: str) -> Optional[SnapshotRun]:
        with self._lock:
            return self._runs.get(run_id)

    def list_views(self) -> list[dict[str, Any]]:
        with self._lock:
            runs = list(self._runs.values())
        return [r.view() for r in reversed(runs)]

    def close_all(self) -> None:
        with self._lock:
            runs = list(self._runs.values())
        for r in runs:
            try:
                if not r.closed:
                    r.shutdown()
            except Exception:  # noqa: BLE001
                pass


_DEFAULT_MANAGER: Optional[SnapshotRunManager] = None
_MANAGER_LOCK = threading.Lock()


def get_manager(elf_path: str | os.PathLike[str] = SNAPSHOT_ELF) -> SnapshotRunManager:
    global _DEFAULT_MANAGER
    with _MANAGER_LOCK:
        if _DEFAULT_MANAGER is None:
            _DEFAULT_MANAGER = SnapshotRunManager(elf_path=elf_path)
        return _DEFAULT_MANAGER


# ================================================================ 一键剧本

def _expected_frames(frames: list[Any], count: int) -> list[dict[str, Any]]:
    return [{"frame": i + 1, "value": frames[i]} for i in range(count)]


def run_snapshot_scenario(
    frames: Any = None,
    *,
    raw_timeout_ms: int = RAW_TIMEOUT_DEFAULT_MS,
    frame_ms: int = 10,
    suspend_after_frame: int = 2,
    suspend_mid_frame: int = 4,
    elf_path: str | os.PathLike[str] = SNAPSHOT_ELF,
    manager: Optional[SnapshotRunManager] = None,
    label: str = "题目规定的在线快照诊断剧本",
    stderr_sink: Optional[Callable[[str], None]] = None,
) -> dict[str, Any]:
    """按题目叙事完整跑一轮并返回契约报告（真实 ELF、真实 fork/超时/清理）。"""
    frames = normalize_frames(frames)
    raw_timeout_ms = int(raw_timeout_ms)
    if not (50 <= raw_timeout_ms <= 10000):
        raise ValueError("raw_timeout_ms 必须在 50~10000 之间")

    manager = manager or SnapshotRunManager(elf_path=elf_path)
    elf_info = inspect_elf(elf_path)
    t_start = time.monotonic_ns()
    assertions: list[dict[str, Any]] = []
    warnings: list[str] = []

    def check(name: str, passed: bool, detail: Any = None) -> bool:
        assertions.append(
            {"name": name, "passed": bool(passed),
             "detail": detail if detail is not None else {}}
        )
        return bool(passed)

    run = manager.create(
        frames,
        suspend_after_frame=suspend_after_frame,
        suspend_mid_frame=suspend_mid_frame,
        frame_ms=frame_ms,
        raw_timeout_ms=raw_timeout_ms,
        label=label,
        stderr_sink=stderr_sink,
    )
    rid = run.run_id
    parent_pid = run.session.pid
    sampler_tid = run.sampler_tid()
    stages: dict[str, Any] = {}
    narrative: list[dict[str, Any]] = []

    try:
        # ---------- 阶段 1：第 2 帧写完，按原样快照 → 前 2 帧 ----------
        a1 = run.take_snapshot("raw", timeout_ms=SNAP_NORMAL_TIMEOUT_MS,
                              label="第2帧写完·按原样快照")
        exp1_count = int(suspend_after_frame)
        exp1_frames = _expected_frames(frames, exp1_count)
        s1_ok = (
            a1["result"] == "completed"
            and a1["exit_code"] == 0
            and a1["snapshot_file"]["frames"] == exp1_frames
            and run.valid_snapshot is not None
            and run.valid_snapshot["values"] == frames[:exp1_count]
        )
        check("stage1_after_frame_raw_child_exits_0",
              a1["result"] == "completed" and a1["exit_code"] == 0,
              {"result": a1["result"], "exit_code": a1["exit_code"]})
        check("stage1_valid_snapshot_is_first_n_frames", s1_ok,
              {"expected": exp1_frames,
               "actual": a1["snapshot_file"]["frames"]})
        stages["after_frame_raw"] = {
            "title_zh": f"第 {suspend_after_frame} 帧写完后按原样拍快照",
            "expectation_zh": f"快照子进程正常退出，有效快照为前 {exp1_count} 帧",
            "passed": s1_ok, "expected_frames": exp1_frames,
            "actual_frames": a1["snapshot_file"]["frames"], "attempt": a1,
        }
        narrative.append({"stage": 1, "key": "after_frame_raw",
                          "passed": s1_ok, "round_id": rid})

        # ---------- 推进：放行 after 闸门 → 到达 mid 挂起点 ----------
        tr1 = run.release_gate()
        gate_mid = run.active_gate()
        reached_mid = bool(
            gate_mid
            and gate_mid["point"] == "mid_rewrite"
            and gate_mid["frame"] == int(suspend_mid_frame)
            and gate_mid["book_lock_held"]
        )
        check("reach_mid_rewrite_suspension_with_lock_held", reached_mid,
              {"transition": tr1, "active_gate": gate_mid})
        parent_tasks_at_mid = proc_tasks(parent_pid)  # 父进程此刻应有 main+sampler 两条
        narrative.append({"stage": 2, "key": "advance_to_mid_rewrite",
                          "passed": reached_mid, "gate": gate_mid})

        # ---------- 阶段 2：第 4 帧改写中途，原样限时快照 → 超时诊断 ----------
        a2 = run.take_snapshot("raw", timeout_ms=raw_timeout_ms,
                               label="第4帧改写中途·按原样限时快照")
        timeout_ok = a2["result"] == "timeout" and a2["timeout"]["timed_out"]
        threads_ok = a2["child_live_threads_before_timeout"] == 1
        tid_ok = (
            a2["sampler_tid_in_parent"] is True
            and a2["sampler_tid_in_child"] is False
        )
        cleanup_ok = a2["cleanup"]["no_live_or_zombie_left"]
        no_file = not a2["snapshot_file"]["exists"]
        valid_unchanged = (
            run.valid_snapshot is not None
            and run.valid_snapshot["values"] == frames[:exp1_count]
            and run.valid_snapshot["attempt_id"] == a1["attempt_id"]
        )
        check("stage2_raw_snapshot_times_out", timeout_ok,
              {"result": a2["result"], "timeout": a2["timeout"]})
        check("stage2_child_has_exactly_one_live_thread", threads_ok,
              {"child_live_threads_before_timeout":
               a2["child_live_threads_before_timeout"],
               "samples_tail": a2["child_thread_samples"][-3:]})
        check("stage2_sampler_tid_presence_parent_true_child_false", tid_ok,
              {"sampler_tid": sampler_tid,
               "sampler_tid_in_parent": a2["sampler_tid_in_parent"],
               "sampler_tid_in_child": a2["sampler_tid_in_child"]})
        check("stage2_cleanup_leaves_no_live_or_zombie", cleanup_ok,
              a2["cleanup"])
        check("stage2_no_snapshot_file_produced", no_file,
              {"path": a2["snapshot_file"]["path"]})
        check("stage2_valid_snapshot_remains_first_n", valid_unchanged,
              {"valid_snapshot": run.valid_snapshot})
        stages["mid_frame_raw_timeout"] = {
            "title_zh": f"第 {suspend_mid_frame} 帧改写中途按原样限时拍快照",
            "expectation_zh": (
                "到期报超时；返回父子 PID、超时前子进程实测存活线程数(=1)、"
                "采样线程号在父子进程中是否存在(父有子无)；清理后无存活/僵尸；"
                f"有效快照仍为前 {exp1_count} 帧"
            ),
            "passed": all([timeout_ok, threads_ok, tid_ok, cleanup_ok,
                           no_file, valid_unchanged]),
            "timed_out": timeout_ok,
            "parent_pid": parent_pid,
            "child_pid": a2["child_pid"],
            "sampler_tid": sampler_tid,
            "child_live_threads_before_timeout":
                a2["child_live_threads_before_timeout"],
            "sampler_tid_in_parent": a2["sampler_tid_in_parent"],
            "sampler_tid_in_child": a2["sampler_tid_in_child"],
            "cleanup_no_live_or_zombie": cleanup_ok,
            "valid_snapshot_after": run.valid_snapshot,
            "attempt": a2,
        }
        narrative.append({"stage": 3, "key": "mid_frame_raw_timeout",
                          "passed": stages["mid_frame_raw_timeout"]["passed"]})

        # ---------- 阶段 3：同一挂起点护航模式 → 前 M-1 帧 ----------
        a3 = run.take_snapshot("escort", timeout_ms=SNAP_NORMAL_TIMEOUT_MS,
                              label="第4帧改写中途·护航模式快照")
        exp3_count = int(suspend_mid_frame) - 1
        exp3_frames = _expected_frames(frames, exp3_count)
        escort_ok = (
            a3["result"] == "completed"
            and a3["exit_code"] == 0
            and not a3["signaled"]
            and a3["snapshot_file"]["frames"] == exp3_frames
            and a3["elapsed_ms"] < SNAP_NORMAL_TIMEOUT_MS
            and run.valid_snapshot is not None
            and run.valid_snapshot["values"] == frames[:exp3_count]
            and run.valid_snapshot["attempt_id"] == a3["attempt_id"]
        )
        check("stage3_escort_child_exits_on_time_with_prefix", escort_ok,
              {"result": a3["result"], "exit_code": a3["exit_code"],
               "elapsed_ms": a3["elapsed_ms"],
               "actual_frames": a3["snapshot_file"]["frames"],
               "expected": exp3_frames})
        check("stage3_valid_snapshot_updated_to_first_m_minus_1",
              run.valid_snapshot is not None
              and run.valid_snapshot["frame_count"] == exp3_count,
              {"valid_snapshot": run.valid_snapshot})
        stages["mid_frame_escort"] = {
            "title_zh": "同一改写中途挂起点改用护航模式",
            "expectation_zh": (
                f"不等第 {suspend_mid_frame} 帧恢复，新子进程按时退出，"
                f"有效快照更新为前 {exp3_count} 帧"
            ),
            "passed": escort_ok,
            "expected_frames": exp3_frames,
            "actual_frames": a3["snapshot_file"]["frames"],
            "child_exit_elapsed_ms": a3["elapsed_ms"],
            "parent_pid": parent_pid,
            "child_pid": a3["child_pid"],
            "valid_snapshot_after": run.valid_snapshot,
            "attempt": a3,
        }
        narrative.append({"stage": 4, "key": "mid_frame_escort",
                          "passed": escort_ok})

        # ---------- 阶段 4：放行 → 写完 8 帧 → 父进程正常退出 ----------
        tr2 = run.release_gate()
        fc = run.wait_frames_complete(timeout=FRAMES_TIMEOUT_S)
        completed = [int(x) for x in fc.get("completed", [])]
        values_seen = fc.get("values")
        frames_ok = (
            completed == list(range(1, FRAME_COUNT + 1))
            and values_seen == frames
        )
        check("stage4_sampler_writes_all_8_frames_in_order", frames_ok,
              {"completed": completed, "values_seen": values_seen})

        exit_code = run.shutdown()
        parent_exit_ok = exit_code == 0
        check("stage4_parent_process_exits_0", parent_exit_ok,
              {"parent_pid": parent_pid, "exit_code": exit_code})
        stages["release_finish"] = {
            "title_zh": "放行后原采样线程写完 8 帧，父进程正常退出",
            "expectation_zh": "同一采样线程按序写完第 1~8 帧且帧值一致；"
                              "诊断服务优雅 shutdown 后录波台父进程退出码 0",
            "passed": frames_ok and parent_exit_ok,
            "frames_completed": completed,
            "frames_values": values_seen,
            "in_order": completed == list(range(1, FRAME_COUNT + 1)),
            "each_once": sorted(completed) == list(range(1, FRAME_COUNT + 1))
            and len(completed) == FRAME_COUNT,
            "parent_pid": parent_pid,
            "parent_exit_code": exit_code,
            "release_transition": tr2,
        }
        narrative.append({"stage": 5, "key": "release_finish",
                          "passed": stages["release_finish"]["passed"]})

        # ---------- 全局清理核验：所有快照子进程均已消失 ----------
        leftover_children: list[int] = []
        zombie_attempts: list[str] = []
        for a in run.attempts:
            cp = a["child_pid"]
            if proc_exists(cp):
                leftover_children.append(cp)
            if a["cleanup"].get("zombie_observed"):
                zombie_attempts.append(a["attempt_id"])
        # 父进程已退出，再扫一次它的残留直接子进程（理论上应为空）
        leftover_of_parent = proc_children(parent_pid) if proc_exists(parent_pid) else []
        hygiene_ok = not leftover_children and not leftover_of_parent
        check("global_no_snapshot_child_left", hygiene_ok,
              {"leftover_child_pids": leftover_children,
               "children_of_exited_parent": leftover_of_parent,
               "zombie_observed_attempts": zombie_attempts})

        if run.session.stderr_lines:
            warnings.append(
                "ELF stderr 有输出: " + " | ".join(run.session.stderr_lines[-5:])
            )

        passed = all(a["passed"] for a in assertions)
        t_end = time.monotonic_ns()

        # 扁平的“题目原始观测项”摘要：方便核验脚本按题目措辞直接取字段，
        # 与 stages/attempts 中的详细记录同源。
        diagnosis = {
            "round_id": rid,
            "frames_input": frames,
            "stage_2_after_frame_raw_snapshot": {
                "stage": "第2帧写完按原样拍快照",
                "outcome": a1["result"],
                "child_exit_code": a1["exit_code"],
                "child_pid": a1["child_pid"],
                "parent_pid": parent_pid,
                "snapshot_frames": a1["snapshot_file"]["frames"],
                "valid_snapshot_frames": frames[:int(suspend_after_frame)],
                "passed": stages["after_frame_raw"]["passed"],
            },
            "stage_3_frame4_mid_raw_timeout": {
                "stage": "第4帧改写中途按原样限时拍快照",
                "outcome": a2["result"],
                "timed_out": a2["timeout"]["timed_out"],
                "timeout_limit_ms": raw_timeout_ms,
                "timeout_elapsed_ms": a2["timeout"]["elapsed_ms"],
                "parent_pid": parent_pid,
                "child_pid": a2["child_pid"],
                "sampler_tid": sampler_tid,
                "child_live_threads_before_timeout":
                    a2["child_live_threads_before_timeout"],
                "child_thread_tids_at_timeout": a2["child_thread_tids_at_timeout"],
                "child_state_at_timeout": a2["child_state_at_timeout"],
                "child_wchan_at_timeout": a2["child_wchan_at_timeout"],
                "sampler_tid_in_parent": a2["sampler_tid_in_parent"],
                "sampler_tid_in_child": a2["sampler_tid_in_child"],
                "snapshot_file_produced": a2["snapshot_file"]["exists"],
                "cleanup": a2["cleanup"],
                "cleanup_no_live_or_zombie":
                    a2["cleanup"]["no_live_or_zombie_left"],
                "valid_snapshot_frames_after":
                    stages["mid_frame_raw_timeout"]["valid_snapshot_after"]
                    ["values"],
                "passed": stages["mid_frame_raw_timeout"]["passed"],
            },
            "stage_4_frame4_mid_escort": {
                "stage": "同一挂起点改用护航模式",
                "outcome": a3["result"],
                "child_exit_code": a3["exit_code"],
                "child_pid": a3["child_pid"],
                "child_elapsed_ms": a3["elapsed_ms"],
                "snapshot_frames": a3["snapshot_file"]["frames"],
                "valid_snapshot_frames": frames[:int(suspend_mid_frame) - 1],
                "passed": stages["mid_frame_escort"]["passed"],
            },
            "stage_5_release_and_finish": {
                "stage": "放行后原采样线程写完8帧、父进程正常退出",
                "frames_completed": stages["release_finish"]["frames_completed"],
                "frames_values": stages["release_finish"]["frames_values"],
                "parent_exit_code": exit_code,
                "passed": stages["release_finish"]["passed"],
            },
            "final_valid_snapshot": run.valid_snapshot,
            "final_valid_snapshot_frames":
                run.valid_snapshot["values"] if run.valid_snapshot else None,
            "global_cleanup": {
                "all_snapshot_children_gone": not leftover_children,
                "no_live_or_zombie_process": hygiene_ok and not zombie_attempts,
                "leftover_child_pids": leftover_children,
                "zombie_observed_attempts": zombie_attempts,
            },
            "all_assertions_passed": passed,
        }

        report = {
            "report_version": "2.0",
            "scenario": "frame_book_snapshot_deadlock",
            "api": "online-frame-snapshot-diagnosis",
            "round_id": rid,
            "created_at": _now_iso(),
            "runnable": True,
            "status": "passed" if passed else "failed",
            "passed": passed,
            "frames_input": frames,
            "frame_count": FRAME_COUNT,
            "diagnosis": diagnosis,
            "sample": {
                **elf_info.to_dict(),
                "program": "frame_book_sample",
                "pid": parent_pid,
                "main_tid": run.session.started.get("main_tid"),
                "launch_args": run.session.launch_args,
                "values_file": str(run.session.values_file),
                "build": "statically linked Linux ELF built from "
                         "sample/frame_book_sample.c",
            },
            "processes": {
                "parent_pid": parent_pid,
                "main_tid": run.session.started.get("main_tid", parent_pid),
                "sampler_tid": sampler_tid,
                "parent_threads_at_mid_rewrite": parent_tasks_at_mid,
                "parent_exit_code": exit_code,
            },
            "narrative": narrative,
            "stages": stages,
            "attempts": run.attempts,
            "valid_snapshot": run.valid_snapshot,
            "assertions": assertions,
            "cleanup_summary": {
                "all_snapshot_children_gone": not leftover_children,
                "leftover_child_pids": leftover_children,
                "children_of_parent": leftover_of_parent,
                "zombie_observed_attempts": zombie_attempts,
                "no_live_or_zombie_process": hygiene_ok and not zombie_attempts,
            },
            "duration_total_ms": round((t_end - t_start) / 1.0e6, 3),
            "warnings": warnings,
            "conclusion_zh": _conclusion_zh(passed, rid, frames, a2, a3, exit_code),
        }
        run.script_report = report
        return report
    except Exception:
        # 异常路径也要保证 ELF 进程被清理
        try:
            if not run.closed:
                run.shutdown()
        except Exception:  # noqa: BLE001
            pass
        raise


def _conclusion_zh(passed: bool, rid: str, frames: list[Any],
                   a2: dict[str, Any], a3: dict[str, Any],
                   exit_code: int) -> str:
    if not passed:
        return (
            f"轮次 {rid} 的快照诊断剧本存在未通过断言，详见 assertions；"
            "故障复现数据已如实记录。"
        )
    return (
        f"轮次 {rid} 用随仓 ELF 样例真实复现了帧簿快照 fork 死锁并验证了护航修复："
        f"第 2 帧写完后 raw 快照子进程正常退出，有效快照为前 2 帧"
        f"（{json.dumps(frames[:2], ensure_ascii=False)}）；第 4 帧改写中途持锁挂起时，"
        f"raw 限时快照在 {a2['timeout']['limit_ms']}ms 后超时，子进程 PID "
        f"{a2['child_pid']} 超时前仅 {a2['child_live_threads_before_timeout']} "
        f"条存活线程，采样 TID {a2['sampler_tid']} 在父进程存在、在子进程不存在，"
        "SIGKILL 清理后无存活/僵尸进程，有效快照保持前 2 帧；同一挂起点 escort "
        f"子进程 PID {a3['child_pid']} 按时退出，有效快照更新为前 3 帧"
        f"（{json.dumps(frames[:3], ensure_ascii=False)}）；放行后采样线程写完 8 帧，"
        f"父进程退出码 {exit_code}。"
    )


# ================================================================ 报告契约校验

def check_snapshot_report(report: dict[str, Any]) -> list[str]:
    """校验一键快照剧本报告的关键契约，返回错误列表（空=通过）。"""
    errors: list[str] = []
    if not isinstance(report, dict):
        return ["报告不是 JSON 对象"]
    if report.get("scenario") != "frame_book_snapshot_deadlock":
        errors.append("scenario 应为 frame_book_snapshot_deadlock")
    if not report.get("runnable"):
        errors.append("runnable 应为 true")
    frames = report.get("frames_input")
    if not isinstance(frames, list) or len(frames) != FRAME_COUNT:
        errors.append(f"frames_input 必须是 8 个值，实际 {frames!r}")
    if report.get("passed") is not True:
        failed = [a for a in report.get("assertions", []) if not a.get("passed")]
        errors.append(f"报告 passed != true，失败断言: {[a.get('name') for a in failed]}")

    stages = report.get("stages", {})
    s1 = stages.get("after_frame_raw", {})
    a1 = s1.get("attempt", {})
    if s1.get("passed") is not True:
        errors.append("阶段1（第2帧后 raw 成功/前2帧）未通过")
    if a1.get("result") != "completed" or a1.get("exit_code") != 0:
        errors.append(f"阶段1 快照子进程应 completed/exit0，实际 {a1.get('result')}/{a1.get('exit_code')}")
    if [f.get("value") for f in a1.get("snapshot_file", {}).get("frames", [])] != (frames or [])[:2]:
        errors.append("阶段1 快照内容应为前 2 帧")

    s2 = stages.get("mid_frame_raw_timeout", {})
    a2 = s2.get("attempt", {})
    if s2.get("passed") is not True:
        errors.append("阶段2（第4帧中途 raw 超时诊断）未通过")
    if a2.get("result") != "timeout":
        errors.append(f"阶段2 应报 timeout，实际 {a2.get('result')}")
    if a2.get("child_live_threads_before_timeout") != 1:
        errors.append("阶段2 超时前子进程存活线程数必须为 1")
    if a2.get("sampler_tid_in_parent") is not True:
        errors.append("阶段2 采样线程号应在父进程中存在")
    if a2.get("sampler_tid_in_child") is not False:
        errors.append("阶段2 采样线程号不应在快照子进程中存在")
    if not a2.get("cleanup", {}).get("no_live_or_zombie_left"):
        errors.append("阶段2 清理后必须无存活/僵尸进程")
    if a2.get("snapshot_file", {}).get("exists"):
        errors.append("阶段2 超时子进程不应产出快照文件")
    vs = report.get("valid_snapshot", {}) or {}
    # 注意：最终有效快照是阶段3的前3帧；阶段2之后仍为前2帧由 stage 内字段校验
    if s2.get("valid_snapshot_after", {}).get("values") != (frames or [])[:2]:
        errors.append("阶段2 后有效快照应仍为前 2 帧")

    s3 = stages.get("mid_frame_escort", {})
    a3 = s3.get("attempt", {})
    if s3.get("passed") is not True:
        errors.append("阶段3（护航模式前3帧）未通过")
    if a3.get("result") != "completed" or a3.get("exit_code") != 0:
        errors.append("阶段3 护航子进程应 completed/exit0")
    if [f.get("value") for f in a3.get("snapshot_file", {}).get("frames", [])] != (frames or [])[:3]:
        errors.append("阶段3 护航快照应含前 3 帧")
    if vs.get("values") != (frames or [])[:3]:
        errors.append("最终有效快照应更新为前 3 帧")

    s4 = stages.get("release_finish", {})
    if s4.get("passed") is not True:
        errors.append("阶段4（放行后写完 8 帧且父进程退出 0）未通过")
    if s4.get("frames_completed") != list(range(1, FRAME_COUNT + 1)):
        errors.append(f"阶段4 完成帧序列应为 1..8，实际 {s4.get('frames_completed')}")
    if s4.get("frames_values") != frames:
        errors.append("阶段4 采样线程写完的帧值与传入 8 个帧值不一致")
    procs = report.get("processes", {})
    if procs.get("parent_exit_code") != 0:
        errors.append(f"父进程应正常退出(0)，实际 {procs.get('parent_exit_code')}")
    if report.get("cleanup_summary", {}).get("no_live_or_zombie_process") is not True:
        errors.append("全局清理核验失败：存在残留或僵尸进程")
    return errors

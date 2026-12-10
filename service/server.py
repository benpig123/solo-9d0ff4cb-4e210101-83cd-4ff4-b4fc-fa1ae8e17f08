"""诊断 API（Python 标准库实现，无第三方依赖）。

同时交付两套“随仓 Linux ELF 样例实跑”的在线诊断：

A. 录波台换核诊断（``sample/recorder``，JSON Lines + sched_setaffinity）：
  GET  /                       中文诊断控制台（单文件页面）
  GET  /api                    API 目录
  GET  /api/health             健康检查 + 两个 ELF 交付物信息
  GET  /api/cores              服务实测可用逻辑核
  GET  /api/preflight          启动试跑前检查（核数 + ELF）
  POST /api/diagnose           换核诊断；body/query: mode=main_only|group|both
  POST /api/diagnose/run       同上（语义别名，mode 默认 both）
  GET  /api/runs               最近换核诊断记录摘要
  GET  /api/runs/<round_id>    某次换核单轮完整报告

B. 帧簿在线快照诊断（``sample/frame_book``，fork 快照子进程死锁复现 + 护航）：
  POST /api/diagnose           body 带 "frames":[8 个帧值]（或
                               scenario=snapshot）时，一键跑题目规定的完整剧本
  POST /api/snapshot/diagnose  同上（显式别名）
  POST /api/runs               创建可交互的快照轮次（默认挂在第2帧写完后）
  GET  /api/runs/<round_id>    查进度、挂起点、有效快照与历次尝试
  POST /api/runs/<round_id>/snapshot   对当前挂起点拍快照
                               body: {"mode":"raw|escort","timeout_ms":N}
  POST /api/runs/<round_id>/control   {"action":"release|shutdown"}
  POST /api/runs/<round_id>/release|/resume|/shutdown|/close  控制别名
  DELETE /api/runs/<round_id>  关闭轮次（优雅终止 ELF）
  GET  /api/snapshot           快照 API 目录；GET /api/snapshot/runs 列表

仅使用标准库，便于在 python:3.12-slim 中直接运行，也便于 Docker Compose 交付。
"""

from __future__ import annotations

import json
import os
import threading
import time
import traceback
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from . import __version__
from .orchestrator import (
    DEFAULT_ELF,
    MODES,
    available_cpus,
    inspect_elf,
    run_diagnosis,
)
from .snapshot_diag import (
    RAW_TIMEOUT_DEFAULT_MS,
    SNAPSHOT_ELF,
    SnapshotError,
    SnapshotRunManager,
    SnapshotStateError,
    run_snapshot_scenario,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
WEB_INDEX = REPO_ROOT / "web" / "index.html"

RUN_LOCK = threading.Lock()          # 诊断轮次串行执行
HIST_LOCK = threading.Lock()
HISTORY: deque[dict[str, Any]] = deque(maxlen=32)

MAX_BODY_BYTES = 64 * 1024


def _history_summary(report: dict[str, Any]) -> dict[str, Any]:
    if report.get("mode") == "both":
        return {
            "kind": "aggregate",
            "created_at": report.get("created_at"),
            "mode": "both",
            "runnable": report.get("runnable"),
            "status": report.get("status"),
            "round_ids": [r.get("round_id") for r in report.get("rounds", [])],
            "summary": report.get("summary"),
        }
    return {
        "kind": "round",
        "round_id": report.get("round_id"),
        "created_at": report.get("created_at"),
        "mode": report.get("mode"),
        "runnable": report.get("runnable"),
        "status": report.get("status"),
        "old_cpu": report.get("cores", {}).get("old_cpu"),
        "new_cpu": report.get("cores", {}).get("new_cpu"),
        "elapsed_init_to_confirm_ms": report.get("migration", {}).get(
            "elapsed_init_to_confirm_ms"
        ),
        "frame4_completed_at_confirmation": report.get("frames", {})
        .get("frame4", {})
        .get("completed_at_confirmation"),
        "old_core_can_be_freed": report.get("verdict", {}).get(
            "old_core_can_be_freed"
        ),
    }


class DiagnosticHandler(BaseHTTPRequestHandler):
    server_version = f"RecorderDiagnostic/{__version__}"
    elf_path: Path = DEFAULT_ELF
    snapshot_elf_path: Path = SNAPSHOT_ELF
    snapshot_manager: Optional[SnapshotRunManager] = None

    # 静默默认访问日志，改用带时间戳的一行日志（docker logs 可见）
    def log_message(self, fmt: str, *args: Any) -> None:
        print(
            f"[{time.strftime('%Y-%m-%dT%H:%M:%S')}] {self.address_string()} "
            f"{fmt % args}",
            flush=True,
        )

    # ---------------- 响应工具 ----------------

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(
            obj, ensure_ascii=False, indent=2, allow_nan=False
        ).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: bytes, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(html)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(html)

    def _send_text(self, text: str, status: int = 404) -> None:
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---------------- 参数解析 ----------------

    def _read_params(self) -> dict[str, str]:
        parsed = urlparse(self.path)
        params: dict[str, str] = {}
        for k, v in parse_qs(parsed.query, keep_blank_values=True).items():
            params[k] = v[0]

        length = int(self.headers.get("Content-Length") or 0)
        if length > 0:
            if length > MAX_BODY_BYTES:
                raise ValueError("请求体过大")
            raw = self.rfile.read(length)
            ctype = (self.headers.get("Content-Type") or "").lower()
            if "application/json" in ctype:
                try:
                    data = json.loads(raw.decode("utf-8") or "{}")
                except json.JSONDecodeError as exc:
                    raise ValueError(f"JSON 请求体解析失败: {exc}") from exc
                if not isinstance(data, dict):
                    raise ValueError("JSON 请求体必须是对象")
                for k, v in data.items():
                    if v is None:
                        continue
                    if isinstance(v, bool):
                        params[str(k)] = "true" if v else "false"
                    else:
                        params[str(k)] = str(v)
            elif "application/x-www-form-urlencoded" in ctype or raw:
                form = parse_qs(raw.decode("utf-8", errors="replace"),
                                keep_blank_values=True)
                for k, v in form.items():
                    params[k] = v[0]
        return params

    @staticmethod
    def _as_int(params: dict[str, str], key: str) -> Optional[int]:
        if key not in params or params[key].strip() == "":
            return None
        try:
            return int(params[key])
        except ValueError as exc:
            raise ValueError(f"参数 {key} 必须是整数，收到 {params[key]!r}") from exc

    @staticmethod
    def _as_float(params: dict[str, str], key: str) -> Optional[float]:
        if key not in params or params[key].strip() == "":
            return None
        try:
            return float(params[key])
        except ValueError as exc:
            raise ValueError(f"参数 {key} 必须是数字，收到 {params[key]!r}") from exc

    def _parse_request(self) -> tuple[dict[str, str], dict[str, Any]]:
        """同时解析 query 与 JSON/form 请求体。

        返回 (query 字符串字典, JSON 对象字典)；JSON 体保留列表/数字等原生类型
        （8 个帧值需要数组）。form 编码时把标量放进 body 字典。
        """
        parsed = urlparse(self.path)
        query: dict[str, str] = {}
        for k, v in parse_qs(parsed.query, keep_blank_values=True).items():
            query[k] = v[0]

        body: dict[str, Any] = {}
        length = int(self.headers.get("Content-Length") or 0)
        if length > 0:
            if length > MAX_BODY_BYTES:
                raise ValueError("请求体过大")
            raw = self.rfile.read(length)
            ctype = (self.headers.get("Content-Type") or "").lower()
            if "application/json" in ctype or raw.lstrip().startswith(b"{"):
                try:
                    data = json.loads(raw.decode("utf-8") or "{}")
                except json.JSONDecodeError as exc:
                    raise ValueError(f"JSON 请求体解析失败: {exc}") from exc
                if not isinstance(data, dict):
                    raise ValueError("JSON 请求体必须是对象")
                body = data
            elif "application/x-www-form-urlencoded" in ctype or raw:
                form = parse_qs(raw.decode("utf-8", errors="replace"),
                                keep_blank_values=True)
                body = {k: v[0] for k, v in form.items()}
        return query, body

    @staticmethod
    def _merged_params(query: dict[str, str], body: dict[str, Any]) -> dict[str, str]:
        """把 query 与标量 JSON 体合并成旧诊断路径使用的字符串参数表。"""
        params = dict(query)
        for k, v in body.items():
            if v is None:
                continue
            if isinstance(v, bool):
                params[k] = "true" if v else "false"
            elif isinstance(v, (dict, list)):
                params[k] = json.dumps(v, ensure_ascii=False)
            else:
                params[k] = str(v)
        return params

    @staticmethod
    def _pick(body: dict[str, Any], query: dict[str, str], key: str,
              default: Any = None) -> Any:
        if key in body and body[key] is not None:
            return body[key]
        if key in query and query[key] != "":
            return query[key]
        return default

    # ---------------- 路由 ----------------

    def do_GET(self) -> None:  # noqa: N802
        try:
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                if WEB_INDEX.exists():
                    self._send_html(WEB_INDEX.read_bytes())
                else:
                    self._send_text("web/index.html 缺失", 500)
                return
            if path == "/favicon.ico":
                self.send_response(204)
                self.end_headers()
                return
            if path == "/api":
                self._send_json(self._catalog())
                return
            if path == "/api/health":
                self._handle_health()
                return
            if path == "/api/cores":
                self._handle_cores()
                return
            if path == "/api/preflight":
                self._handle_preflight()
                return
            if path == "/api/snapshot":
                self._send_json(self._snapshot_catalog())
                return
            if path in ("/api/snapshot/runs",):
                self._handle_list_snapshot_runs()
                return
            if path.startswith("/api/snapshot/runs/"):
                rid = path.rsplit("/", 1)[-1]
                self._handle_get_snapshot_run(rid)
                return
            if path == "/api/runs":
                with HIST_LOCK:
                    self._send_json(
                        {"runs": list(HISTORY), "count": len(HISTORY),
                         "snapshot_runs": (
                             self.snapshot_manager.list_views()
                             if self.snapshot_manager else []
                         )}
                    )
                return
            if path.startswith("/api/runs/"):
                rid = path.rsplit("/", 1)[-1]
                # 快照轮次（s-xxxx）优先：返回实时进度/有效快照/尝试记录
                if self.snapshot_manager is not None:
                    snap_run = self.snapshot_manager.get(rid)
                    if snap_run is not None:
                        self._send_json(snap_run.view())
                        return
                # 优先返回完整换核报告缓存（含 both 聚合中的子轮次）
                full = _FULL_REPORTS.get(rid)
                if full is not None:
                    self._send_json(full)
                    return
                with HIST_LOCK:
                    for item in HISTORY:
                        if item.get("round_id") == rid:
                            self._send_json(item)
                            return
                self._send_json({"error": f"未找到诊断记录 {rid}"}, 404)
                return
            if path == "/api/diagnose":
                # 允许浏览器/curl 直接用 GET 触发（参数走 query）；
                # scenario=snapshot 或 frames=... 时走帧簿快照剧本
                self._handle_diagnose()
                return
            self._send_json({"error": "not found", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json(
                {"error": "internal_error", "message": str(exc)}, 500
            )

    def do_POST(self) -> None:  # noqa: N802
        try:
            path = urlparse(self.path).path.rstrip("/") or "/"
            if path in ("/api/diagnose", "/api/diagnose/run"):
                self._handle_diagnose()
                return
            if path in ("/api/snapshot/diagnose", "/api/snapshot/run",
                       "/api/diagnose/snapshot"):
                self._handle_snapshot_diagnose()
                return
            if path == "/api/runs":
                self._handle_create_snapshot_run()
                return
            if path == "/api/snapshot":
                self._handle_snapshot_dispatch()
                return
            if path == "/api/snapshot/runs":
                self._handle_create_snapshot_run()
                return
            if path.startswith("/api/runs/") or path.startswith("/api/snapshot/runs/"):
                self._route_run_action(path)
                return
            self._send_json({"error": "not found", "path": path}, 404)
        except ValueError as exc:
            self._send_json({"error": "bad_request", "message": str(exc)}, 400)
        except SnapshotStateError as exc:
            self._send_json({"error": "snapshot_state_conflict",
                             "message": str(exc)}, 409)
        except SnapshotError as exc:
            traceback.print_exc()
            self._send_json({"error": "snapshot_failed", "message": str(exc)}, 500)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json(
                {"error": "diagnosis_failed", "message": str(exc),
                 "trace": traceback.format_exc(limit=6)},
                500,
            )

    def do_DELETE(self) -> None:  # noqa: N802
        try:
            path = urlparse(self.path).path.rstrip("/")
            if path.startswith("/api/runs/") or path.startswith("/api/snapshot/runs/"):
                rid = path.rsplit("/", 1)[-1]
                self._handle_close_run(rid)
                return
            self._send_json({"error": "not found", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json({"error": "internal_error", "message": str(exc)}, 500)

    # ---------------- 快照 API 处理 ----------------

    def _snapshot_catalog(self) -> dict[str, Any]:
        return {
            "service": "recorder-framebook-snapshot-diagnostic",
            "version": __version__,
            "scenario": "frame_book_snapshot_deadlock",
            "elf_sample": {
                "path": str(self.snapshot_elf_path),
                "program": "frame_book_sample",
                "protocol": "JSON Lines over stdin/stdout",
            },
            "flow_zh": (
                "每轮传入 8 个帧值，同一采样线程按序写 1~8 帧，默认在第 2 帧写完后、"
                "第 4 帧改写中途两处挂起。可交互驱动，也可直接 POST /api/diagnose "
                '带 {"frames":[...8...]} 一键跑完整个剧本。'
            ),
            "endpoints": [
                {"method": "POST", "path": "/api/diagnose",
                 "desc": "body 带 frames(8 值) 或 scenario=snapshot：一键完整剧本"},
                {"method": "POST", "path": "/api/snapshot/diagnose",
                 "desc": "同上，快照剧本专用入口"},
                {"method": "POST", "path": "/api/runs",
                 "desc": "创建可交互快照轮次",
                 "params": {"frames": "8 个帧值（可选，默认演示值）",
                            "suspend_after_frame": "默认 2",
                            "suspend_mid_frame": "默认 4",
                            "raw_timeout_ms": "原样超时限时，默认 800",
                            "frame_ms": "普通帧时长，默认 10"}},
                {"method": "GET", "path": "/api/runs/<round_id>",
                 "desc": "进度/挂起点/有效快照/全部尝试记录"},
                {"method": "POST", "path": "/api/runs/<round_id>/snapshot",
                 "desc": "对当前挂起点拍快照",
                 "params": {"mode": "raw(按原样,默认)|escort(护航)",
                            "timeout_ms": "限时毫秒（raw 默认 800）"}},
                {"method": "POST", "path": "/api/runs/<round_id>/control",
                 "desc": "控制轮次",
                 "params": {"action": "release(放行当前闸门并等待下一挂点/完成)"
                                      "|shutdown(父进程退出)"}},
                {"method": "POST", "path": "/api/runs/<round_id>/release",
                 "desc": "放行当前挂起闸门（control 的别名）"},
                {"method": "POST", "path": "/api/runs/<round_id>/shutdown",
                 "desc": "优雅关闭录波台父进程"},
                {"method": "DELETE", "path": "/api/runs/<round_id>",
                 "desc": "关闭并清理轮次"},
                {"method": "GET", "path": "/api/snapshot/runs",
                 "desc": "快照轮次列表"},
            ],
        }

    def _handle_list_snapshot_runs(self) -> None:
        if self.snapshot_manager is None:
            self._send_json({"error": "snapshot manager unavailable"}, 500)
            return
        views = self.snapshot_manager.list_views()
        self._send_json({"runs": views, "count": len(views)})

    def _handle_get_snapshot_run(self, rid: str) -> None:
        if self.snapshot_manager is None:
            self._send_json({"error": "snapshot manager unavailable"}, 500)
            return
        run = self.snapshot_manager.get(rid)
        if run is None:
            self._send_json({"error": f"未找到快照轮次 {rid}"}, 404)
            return
        self._send_json(run.view())

    def _handle_create_snapshot_run(self) -> None:
        query, body = self._parse_request()
        self._handle_create_snapshot_run_with(query, body, status=201)

    def _route_run_action(self, path: str) -> None:
        # /api/runs/<rid>[/<action>] 或 /api/snapshot/runs/<rid>[/<action>]
        parts = [p for p in path.split("/") if p]
        # ['api','runs'|'snapshot','runs'(snapshot 前缀时), rid, action?]
        if parts[0] != "api":
            self._send_json({"error": "not found", "path": path}, 404)
            return
        if parts[1] == "runs":
            rid = parts[2]
            action = parts[3] if len(parts) > 3 else None
        elif parts[1] == "snapshot" and len(parts) >= 3 and parts[2] == "runs":
            rid = parts[3]
            action = parts[4] if len(parts) > 4 else None
        else:
            self._send_json({"error": "not found", "path": path}, 404)
            return

        if action in ("snapshot", "snapshots"):
            self._handle_snapshot_action(rid)
        elif action in ("control",):
            self._handle_control(rid, preset=None)
        elif action in ("release", "resume", "advance", "continue"):
            self._handle_control(rid, preset="release")
        elif action in ("shutdown", "close", "stop", "exit"):
            self._handle_control(rid, preset="shutdown")
        elif action is None:
            # POST 到轮次根：按 body.action 分发
            self._handle_control(rid, preset=None)
        else:
            self._send_json({"error": "unknown action", "action": action}, 404)

    def _get_snapshot_run(self, rid: str):
        if self.snapshot_manager is None:
            raise SnapshotError("快照管理器不可用")
        run = self.snapshot_manager.get(rid)
        if run is None:
            self._send_json({"error": f"未找到快照轮次 {rid}"}, 404)
            return None
        return run

    def _handle_snapshot_action(
        self, rid: str,
        query: Optional[dict[str, str]] = None,
        body: Optional[dict[str, Any]] = None,
    ) -> None:
        run = self._get_snapshot_run(rid)
        if run is None:
            return
        if query is None or body is None:
            query, body = self._parse_request()
        mode = self._pick(body, query, "mode") or self._pick(
            body, query, "snapshot_mode", "raw")
        # 注意：快照端点的 mode 只接受 raw/escort；若调用方误传换核 mode，
        # normalize_mode 会给出清晰 400。
        timeout_raw = self._pick(body, query, "timeout_ms",
                                 self._pick(body, query, "timeout"))
        timeout_ms = int(timeout_raw) if timeout_raw is not None and timeout_raw != "" else None
        label = self._pick(body, query, "label")
        attempt = run.take_snapshot(mode, timeout_ms, label=label)
        attempt["round_id"] = rid
        # 直接返回 attempt：题目要求的父子 PID/线程数/TID 存在性均在顶层
        self._send_json(attempt, status=200)

    def _handle_control(
        self, rid: str, preset: Optional[str],
        query: Optional[dict[str, str]] = None,
        body: Optional[dict[str, Any]] = None,
    ) -> None:
        run = self._get_snapshot_run(rid)
        if run is None:
            return
        if query is None or body is None:
            query, body = self._parse_request()
        action = (
            preset
            or self._pick(body, query, "action")
            or self._pick(body, query, "cmd")
            or "release"
        )
        action = str(action).strip().lower()
        if action in ("release", "resume", "advance", "continue"):
            wn = self._pick(body, query, "wait_next", True)
            if isinstance(wn, str):
                wait_next = wn.strip().lower() not in ("0", "false", "no", "off")
            else:
                wait_next = bool(wn)
            transition = run.release_gate(wait_next=wait_next)
            self._send_json(
                {"round_id": rid, "action": "release",
                 "transition": transition, "run": run.view()},
                status=200,
            )
        elif action in ("shutdown", "close", "stop", "exit"):
            rc = run.shutdown()
            self._send_json(
                {"round_id": rid, "action": "shutdown",
                 "parent_pid": run.session.pid, "parent_exit_code": rc,
                 "run": run.view()},
                status=200,
            )
        else:
            raise ValueError(
                f"未知控制动作 {action!r}；支持 release/shutdown"
            )

    def _handle_close_run(self, rid: str) -> None:
        run = self._get_snapshot_run(rid)
        if run is None:
            return
        rc = run.shutdown()
        self._send_json({"round_id": rid, "parent_exit_code": rc}, status=200)

    def _dispatch_snapshot_round(
        self, rid: str, query: dict[str, str], body: dict[str, Any]
    ) -> None:
        """按 action 把已解析的请求分发到快照动作/控制。"""
        action = str(body.get("action") or query.get("action")
                      or body.get("cmd") or query.get("cmd")
                      or "snapshot").lower()
        if action in ("snapshot", "snap", "diagnose"):
            self._handle_snapshot_action(str(rid), query, body)
        elif action in ("release", "resume", "advance", "continue"):
            self._handle_control(str(rid), preset="release",
                                 query=query, body=body)
        elif action in ("shutdown", "close", "stop", "exit"):
            self._handle_control(str(rid), preset="shutdown",
                                 query=query, body=body)
        elif action in ("status", "get"):
            self._handle_get_snapshot_run(str(rid))
        else:
            raise ValueError(f"未知快照动作 action={action!r}")

    def _handle_snapshot_dispatch(
        self, query: Optional[dict[str, str]] = None,
        body: Optional[dict[str, Any]] = None,
    ) -> None:
        """POST /api/snapshot：带 round_id 时执行动作，否则跑一键剧本。"""
        if query is None or body is None:
            query, body = self._parse_request()
        rid = body.get("round_id") or query.get("round_id")
        if rid:
            self._dispatch_snapshot_round(str(rid), query, body)
            return
        self._handle_snapshot_diagnose(query, body)

    def _handle_snapshot_diagnose(
        self, query: Optional[dict[str, str]] = None,
        body: Optional[dict[str, Any]] = None,
    ) -> None:
        if query is None or body is None:
            query, body = self._parse_request()
        frames = self._pick(body, query, "frames")
        report = run_snapshot_scenario(
            frames,
            raw_timeout_ms=int(self._pick(
                body, query, "raw_timeout_ms", RAW_TIMEOUT_DEFAULT_MS)),
            frame_ms=int(self._pick(body, query, "frame_ms", 10)),
            suspend_after_frame=int(self._pick(
                body, query, "suspend_after_frame", 2)),
            suspend_mid_frame=int(self._pick(
                body, query, "suspend_mid_frame", 4)),
            elf_path=self.snapshot_elf_path,
            manager=self.snapshot_manager,
            stderr_sink=lambda line: print(f"[frame-book-elf] {line}", flush=True),
        )
        self._send_json(report, status=200)

    def _handle_create_snapshot_run_with(
        self, query: dict[str, str], body: dict[str, Any], status: int = 201
    ) -> None:
        if self.snapshot_manager is None:
            self._send_json({"error": "snapshot manager unavailable"}, 500)
            return
        frames = self._pick(body, query, "frames")
        run = self.snapshot_manager.create(
            frames,
            suspend_after_frame=int(self._pick(
                body, query, "suspend_after_frame",
                self._pick(body, query, "suspend_after", 2))),
            suspend_mid_frame=int(self._pick(
                body, query, "suspend_mid_frame",
                self._pick(body, query, "suspend_mid", 4))),
            frame_ms=int(self._pick(body, query, "frame_ms", 10)),
            raw_timeout_ms=int(self._pick(
                body, query, "raw_timeout_ms", RAW_TIMEOUT_DEFAULT_MS)),
            label=self._pick(body, query, "label"),
            stderr_sink=lambda line: print(f"[frame-book-elf] {line}", flush=True),
        )
        self._send_json(run.view(), status=status)

    # ---------------- 业务处理 ----------------

    def _catalog(self) -> dict[str, Any]:
        return {
            "service": "recorder-diagnostic",
            "version": __version__,
            "endpoints": [
                {"method": "GET", "path": "/", "desc": "中文诊断控制台页面"},
                {"method": "GET", "path": "/api/health", "desc": "健康检查与两个 ELF 信息"},
                {"method": "GET", "path": "/api/cores", "desc": "实测可用逻辑核（换核诊断用）"},
                {"method": "GET", "path": "/api/preflight", "desc": "换核试跑前检查"},
                {
                    "method": "POST",
                    "path": "/api/diagnose",
                    "desc": "换核诊断：mode=main_only|group|both（默认 both）；"
                             "或帧簿快照剧本：body 带 frames=[8 值] / scenario=snapshot",
                    "params": {
                        "mode": "main_only|group|both，默认 both（换核）",
                        "frames": "帧簿快照：8 个帧值数组",
                        "scenario": "snapshot 时强制走帧簿快照剧本",
                        "raw_timeout_ms": "快照超时毫秒，默认 800",
                        "old_cpu": "可选，指定旧核（换核）",
                        "new_cpu": "可选，指定新核（换核）",
                        "frame4_ms": "第4帧时长，默认 200（换核）",
                        "frame_ms": "其余帧时长，默认 20（换核）/10（快照）",
                        "migrate_offset_ms": "进入第4帧后多久发起迁移，默认 25",
                    },
                },
                {"method": "POST", "path": "/api/snapshot/diagnose",
                 "desc": "帧簿在线快照诊断一键剧本（raw 超时 + escort 护航）"},
                {"method": "GET", "path": "/api/snapshot",
                 "desc": "帧簿快照 API 目录与叙事说明"},
                {"method": "POST", "path": "/api/runs",
                 "desc": "创建可交互帧簿快照轮次"},
                {"method": "GET", "path": "/api/runs",
                 "desc": "最近换核诊断记录 + 快照轮次列表"},
                {"method": "GET", "path": "/api/runs/<round_id>",
                 "desc": "换核完整报告 或 快照轮次进度/有效快照/尝试"},
                {"method": "POST", "path": "/api/runs/<round_id>/snapshot",
                 "desc": "对当前挂起点拍快照：mode=raw|escort"},
                {"method": "POST", "path": "/api/runs/<round_id>/control",
                 "desc": "release 放行闸门 / shutdown 关闭父进程"},
            ],
            "migration_modes": list(MODES),
            "snapshot_modes": ["raw", "escort"],
        }

    def _handle_health(self) -> None:
        info = inspect_elf(self.elf_path).to_dict()
        snap_info = inspect_elf(self.snapshot_elf_path).to_dict()
        self._send_json(
            {
                "status": "ok",
                "service": "recorder-diagnostic",
                "version": __version__,
                "time_unix_ns": time.time_ns(),
                "elf_sample": info,
                "frame_book_sample": {
                    **snap_info,
                    "program": "frame_book_sample",
                    "use": "帧簿在线快照诊断（fork 死锁复现 + escort 护航）",
                },
                "snapshot_api": "/api/snapshot",
            }
        )

    def _handle_cores(self) -> None:
        avail = available_cpus()
        self._send_json(
            {
                "available_cpus": avail,
                "available_count": len(avail),
                "host_logical_cpus": os.cpu_count(),
                "runnable": len(avail) >= 2,
                "requires": 2,
            }
        )

    def _handle_preflight(self) -> None:
        avail = available_cpus()
        info = inspect_elf(self.elf_path).to_dict()
        problems = []
        if len(avail) < 2:
            problems.append(
                f"可用逻辑核仅 {len(avail)} 个，少于 2 个，无法试跑"
            )
        if not info["exists"]:
            problems.append(f"ELF 样例不存在: {self.elf_path}")
        elif not info["executable"]:
            problems.append(f"ELF 样例不可执行: {self.elf_path}")
        if info["elf_class"] != "ELF64" or info["elf_machine"] != "x86-64":
            problems.append(
                f"ELF 架构不符: {info['elf_class']}/{info['elf_machine']}"
            )
        self._send_json(
            {
                "runnable": not problems,
                "available_cpus": avail,
                "available_count": len(avail),
                "elf_sample": info,
                "problems": problems,
                "message_zh": (
                    "预检通过，可以试跑" if not problems
                    else "；".join(problems)
                ),
            }
        )

    def _handle_diagnose(self) -> None:
        query, body = self._parse_request()
        params = self._merged_params(query, body)

        # —— 帧簿在线快照诊断分支 ——
        scenario = str(params.get("scenario", "")).strip().lower()
        snapshot_requested = scenario in (
            "snapshot", "framebook", "frame-book", "frame_book",
            "snapshot-diagnosis", "frame_book_snapshot_deadlock",
        ) or "frames" in body or bool(params.get("frames"))

        # 1) 带 round_id：若该 id 属于快照轮次，直接按快照动作分发
        #    （兼容把 /api/diagnose 当作快照动作端点的调用方）
        rid = body.get("round_id") or query.get("round_id")
        if rid and self.snapshot_manager is not None \
                and self.snapshot_manager.get(str(rid)) is not None:
            self._dispatch_snapshot_round(str(rid), query, body)
            return
        if rid and (snapshot_requested or str(
                body.get("api") or query.get("api") or "").startswith("snapshot")
                or body.get("action") in ("snapshot", "release", "shutdown",
                                          "resume", "escort", "raw")):
            self._dispatch_snapshot_round(str(rid), query, body)
            return

        if snapshot_requested:
            # 2) async/start：只创建并挂起轮次，立即返回 round_id 与进度，
            #    后续用 /api/runs/<id>/snapshot|control 或本端点带 round_id 驱动。
            async_flag = body.get("async", query.get("async", False))
            if isinstance(async_flag, str):
                start_only = async_flag.strip().lower() in ("1", "true", "yes", "on")
            else:
                start_only = bool(async_flag)
            start_only = (
                start_only
                or body.get("start_only") is True
                or body.get("create_only") is True
                or body.get("background") is True
                or str(body.get("action") or query.get("action") or "").lower()
                in ("start", "create", "open")
            )
            if start_only:
                self._handle_create_snapshot_run_with(query, body, status=202)
                return

            # 3) 默认：一键跑完题目规定的完整剧本并返回契约报告
            frames = body.get("frames") if "frames" in body else params.get("frames")
            report = run_snapshot_scenario(
                frames,
                raw_timeout_ms=int(params.get("raw_timeout_ms",
                                             RAW_TIMEOUT_DEFAULT_MS)),
                frame_ms=int(params.get("frame_ms", 10)),
                suspend_after_frame=int(params.get("suspend_after_frame", 2)),
                suspend_mid_frame=int(params.get("suspend_mid_frame", 4)),
                elf_path=self.snapshot_elf_path,
                manager=self.snapshot_manager,
                stderr_sink=lambda line: print(
                    f"[frame-book-elf] {line}", flush=True
                ),
            )
            self._send_json(report, status=200)
            return

        mode = (params.get("mode", "both") or "both").strip().lower()
        if mode not in MODES:
            raise ValueError(f"mode 必须是 {MODES} 之一，收到 {mode!r}")
        old_cpu = self._as_int(params, "old_cpu")
        new_cpu = self._as_int(params, "new_cpu")
        frame4_ms = self._as_int(params, "frame4_ms") or 200
        frame_ms = self._as_int(params, "frame_ms") or 20
        offset = self._as_float(params, "migrate_offset_ms")
        if offset is None:
            offset = 25.0

        # 串行执行：每轮独立 ELF 进程；避免并发轮次干扰实测与 CPU 配额
        with RUN_LOCK:
            report = run_diagnosis(
                mode=mode,
                old_cpu=old_cpu,
                new_cpu=new_cpu,
                elf_path=self.elf_path,
                frame4_ms=frame4_ms,
                frame_ms=frame_ms,
                migrate_offset_ms=offset,
                stderr_sink=lambda line: print(
                    f"[elf-stderr] {line}", flush=True
                ),
            )

        # 历史记录（完整单轮报告按 round_id 缓存）
        with HIST_LOCK:
            if report.get("mode") in ("main_only", "group"):
                rid = report.get("round_id")
                if rid:
                    _FULL_REPORTS[rid] = report
                HISTORY.append(_history_summary(report))
            elif report.get("mode") == "both":
                for r in report.get("rounds", []):
                    rid = r.get("round_id")
                    if rid:
                        _FULL_REPORTS[rid] = r
                HISTORY.append(_history_summary(report))
            else:
                HISTORY.append(
                    {
                        "kind": "not_runnable",
                        "created_at": report.get("created_at"),
                        "mode": mode,
                        "runnable": False,
                        "status": report.get("status"),
                        "message_zh": report.get("message_zh"),
                    }
                )

        self._send_json(report, status=200)


# round_id -> 完整报告（进程内缓存，供 /api/runs/<id> 查询）
_FULL_REPORTS: dict[str, dict[str, Any]] = {}


def create_server(
    host: str,
    port: int,
    elf_path: Path,
    snapshot_elf_path: Optional[Path] = None,
) -> ThreadingHTTPServer:
    snap_elf = Path(snapshot_elf_path) if snapshot_elf_path else SNAPSHOT_ELF
    manager = SnapshotRunManager(elf_path=snap_elf)
    handler = type(
        "ConfiguredHandler",
        (DiagnosticHandler,),
        {
            "elf_path": Path(elf_path),
            "snapshot_elf_path": snap_elf,
            "snapshot_manager": manager,
        },
    )
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    httpd.snapshot_manager = manager  # type: ignore[attr-defined]
    return httpd


def main(argv: Optional[list[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="录波台诊断 API（换核诊断 + 帧簿在线快照诊断，含自有 Linux ELF 实跑）"
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("HOST", "0.0.0.0"),
        help="监听地址，默认 0.0.0.0（容器）；本机验证可用 127.0.0.1",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "8080")),
        help="监听端口，默认 8080（或环境变量 PORT）",
    )
    parser.add_argument(
        "--elf",
        type=Path,
        default=Path(os.environ.get("RECORDER_ELF", str(DEFAULT_ELF))),
        help="换核诊断 ELF 样例路径，默认 sample/recorder",
    )
    parser.add_argument(
        "--snapshot-elf",
        type=Path,
        default=Path(os.environ.get("FRAMEBOOK_ELF", str(SNAPSHOT_ELF))),
        help="帧簿快照诊断 ELF 样例路径，默认 sample/frame_book",
    )
    args = parser.parse_args(argv)

    httpd = create_server(
        args.host, args.port, args.elf.resolve(), args.snapshot_elf.resolve()
    )
    print(
        f"[recorder-diag] API listening on http://{args.host}:{args.port} "
        f"(migration_elf={args.elf.resolve()}, "
        f"snapshot_elf={args.snapshot_elf.resolve()}, version={__version__})",
        flush=True,
    )

    import signal

    def _shutdown(signum: int, _frame: Any) -> None:  # noqa: ANN401
        print(f"[recorder-diag] received signal {signum}, shutting down",
              flush=True)
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        try:
            httpd.snapshot_manager.close_all()  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass
        httpd.server_close()
        print("[recorder-diag] server closed", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

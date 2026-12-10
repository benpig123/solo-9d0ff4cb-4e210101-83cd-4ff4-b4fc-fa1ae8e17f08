#!/usr/bin/env python3
"""对正在运行的诊断服务做帧簿快照剧本的 HTTP 端到端核验。

既可用于本机 ``python3 -m service.server`` 后，也可用于
``docker compose up --build`` 之后（默认 http://127.0.0.1:8080）。

用法:
  python3 scripts/verify_snapshot_http.py [BASE_URL] [raw_timeout_ms]

它会：
  A. POST /api/snapshot/diagnose 一键剧本并校验全部关键契约；
  B. 走交互式 API 完整叙事：
     POST /api/runs（8 帧值，默认挂第2帧后）
     → POST /api/runs/<id>/snapshot raw（前2帧成功）
     → POST /api/runs/<id>/control release（到达第4帧改写中途）
     → POST .../snapshot raw 限时（超时/1 线程/TID 存在性/清理）
     → GET /api/runs/<id>（有效快照仍前2帧）
     → POST .../snapshot escort（前3帧）
     → POST .../release（写完8帧）
     → POST .../shutdown（父进程退出0）
退出码 0 = 全部通过。
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from typing import Any

DEFAULT_FRAMES = [101, 202, 303, 404, 505, 606, 707, 808]


class HttpChecker:
    def __init__(self, base: str, raw_timeout_ms: int) -> None:
        self.base = base.rstrip("/")
        self.raw_timeout_ms = raw_timeout_ms
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: Any = None) -> None:
        tag = "PASS" if ok else "FAIL"
        print(f"  [{tag}] {name}" + (f" — {json.dumps(detail, ensure_ascii=False)[:300]}"
                                    if detail is not None and not ok else ""))
        if not ok:
            self.failures.append(name)

    def call(self, method: str, path: str, payload: Any = None,
             timeout: float = 60.0) -> tuple[int, dict[str, Any]]:
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"{self.base}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            try:
                return exc.code, json.loads(body)
            except json.JSONDecodeError:
                return exc.code, {"_raw": body}

    def wait_health(self, tries: int = 90) -> None:
        for _ in range(tries):
            try:
                status, health = self.call("GET", "/api/health", timeout=5)
                if status == 200 and health.get("status") == "ok" \
                        and health.get("frame_book_sample", {}).get("exists"):
                    print(f"[health] OK：{self.base} 服务与 frame_book ELF 就绪")
                    return
            except Exception:  # noqa: BLE001
                pass
            import time
            time.sleep(0.3)
        raise SystemExit(f"服务 {self.base} 健康检查超时（需要 frame_book ELF 存在）")

    def run_one_shot(self) -> None:
        print("== A. 一键剧本 POST /api/snapshot/diagnose ==")
        status, rep = self.call("POST", "/api/snapshot/diagnose", {
            "frames": DEFAULT_FRAMES, "raw_timeout_ms": self.raw_timeout_ms,
        })
        self.check("one-shot HTTP 200", status == 200, {"status": status, "rep": rep})
        self.check("one-shot passed=true", rep.get("passed") is True,
                   [a for a in rep.get("assertions", []) if not a.get("passed")])
        self.check("one-shot 最终有效快照为前3帧",
                   (rep.get("valid_snapshot") or {}).get("values") == DEFAULT_FRAMES[:3],
                   rep.get("valid_snapshot"))
        s2 = rep.get("stages", {}).get("mid_frame_raw_timeout", {})
        a2 = s2.get("attempt", {})
        self.check("one-shot raw 超时", a2.get("result") == "timeout", a2.get("result"))
        self.check("one-shot 子进程仅1线程",
                   a2.get("child_live_threads_before_timeout") == 1,
                   a2.get("child_live_threads_before_timeout"))
        self.check("one-shot 采样TID父有子无",
                   a2.get("sampler_tid_in_parent") is True
                   and a2.get("sampler_tid_in_child") is False,
                   {"p": a2.get("sampler_tid_in_parent"),
                    "c": a2.get("sampler_tid_in_child")})
        self.check("one-shot 清理无僵尸/残留",
                   a2.get("cleanup", {}).get("no_live_or_zombie_left") is True,
                   a2.get("cleanup"))
        self.check("one-shot 父进程退出0",
                   rep.get("processes", {}).get("parent_exit_code") == 0,
                   rep.get("processes"))

    def run_interactive(self) -> None:
        print("== B. 交互式叙事 /api/runs ==")
        status, view = self.call("POST", "/api/runs", {
            "frames": DEFAULT_FRAMES, "raw_timeout_ms": self.raw_timeout_ms,
        })
        self.check("创建轮次 201", status == 201, {"status": status, "view": view})
        rid = view.get("round_id")
        self.check("轮次挂在第2帧写完后",
                   view.get("state") == "suspended"
                   and (view.get("suspended_at") or {}).get("point") == "after_write"
                   and (view.get("suspended_at") or {}).get("frame") == 2,
                   view.get("suspended_at"))
        self.check("进度已写前2帧", view.get("progress", {}).get("written_frames") == [1, 2],
                   view.get("progress"))
        parent_pid = view.get("parent_pid")
        sampler_tid = view.get("sampler_tid")

        status, a1 = self.call("POST", f"/api/runs/{rid}/snapshot", {"mode": "raw"})
        self.check("第2帧 raw 快照 200", status == 200, {"status": status, "a1": a1})
        self.check("第2帧 raw 成功退出0",
                   a1.get("result") == "completed" and a1.get("exit_code") == 0,
                   {"result": a1.get("result"), "exit": a1.get("exit_code")})
        self.check("有效快照=前2帧",
                   [f["value"] for f in a1.get("snapshot_file", {}).get("frames", [])]
                   == DEFAULT_FRAMES[:2],
                   a1.get("snapshot_file", {}).get("frames"))

        status, ctrl = self.call("POST", f"/api/runs/{rid}/control",
                                 {"action": "release"})
        gate = (ctrl.get("run") or {}).get("suspended_at") or {}
        self.check("放行后到达第4帧改写中途(持锁)",
                   ctrl.get("transition", {}).get("next") == "suspended"
                   and gate.get("point") == "mid_rewrite" and gate.get("frame") == 4
                   and gate.get("book_lock_held") is True,
                   ctrl.get("transition"))

        status, a2 = self.call("POST", f"/api/runs/{rid}/snapshot",
                               {"mode": "raw", "timeout_ms": self.raw_timeout_ms})
        self.check("第4帧 raw 超时响应 200", status == 200, {"status": status})
        self.check("报超时 result=timeout", a2.get("result") == "timeout", a2.get("result"))
        self.check("返回父子PID且不同",
                   a2.get("parent_pid") == parent_pid
                   and isinstance(a2.get("child_pid"), int)
                   and a2["child_pid"] != parent_pid,
                   {"parent": a2.get("parent_pid"), "child": a2.get("child_pid")})
        self.check("超时前子进程实测1条存活线程",
                   a2.get("child_live_threads_before_timeout") == 1
                   and a2.get("child_thread_tids_at_timeout") == [a2["child_pid"]],
                   {"threads": a2.get("child_live_threads_before_timeout"),
                    "tids": a2.get("child_thread_tids_at_timeout")})
        self.check("采样线程号父进程存在/子进程不存在",
                   a2.get("sampler_tid") == sampler_tid
                   and a2.get("sampler_tid_in_parent") is True
                   and a2.get("sampler_tid_in_child") is False,
                   {"sampler_tid": sampler_tid,
                    "in_parent": a2.get("sampler_tid_in_parent"),
                    "in_child": a2.get("sampler_tid_in_child")})
        self.check("超时子进程不出文件",
                   a2.get("snapshot_file", {}).get("exists") is False)
        self.check("清理后无存活/僵尸",
                   a2.get("cleanup", {}).get("no_live_or_zombie_left") is True
                   and a2.get("cleanup", {}).get("proc_removed") is True
                   and a2.get("cleanup", {}).get("zombie_observed") is False,
                   a2.get("cleanup"))

        status, got = self.call("GET", f"/api/runs/{rid}")
        self.check("GET 轮次可查", status == 200, {"status": status})
        self.check("有效快照仍为前2帧",
                   (got.get("valid_snapshot") or {}).get("values") == DEFAULT_FRAMES[:2],
                   got.get("valid_snapshot"))

        status, a3 = self.call("POST", f"/api/runs/{rid}/snapshot",
                               {"mode": "escort"})
        self.check("护航快照 200 且按时成功",
                   status == 200 and a3.get("result") == "completed"
                   and a3.get("exit_code") == 0
                   and a3.get("elapsed_ms", 99999) < 3000,
                   {"status": status, "a3": {k: a3.get(k) for k in
                                              ("result", "exit_code", "elapsed_ms")}})
        self.check("护航有效快照更新为前3帧",
                   [f["value"] for f in a3.get("snapshot_file", {}).get("frames", [])]
                   == DEFAULT_FRAMES[:3]
                   and a3.get("valid_snapshot_updated") is True,
                   a3.get("snapshot_file", {}).get("frames"))

        status, rel = self.call("POST", f"/api/runs/{rid}/release", {})
        self.check("放行第4帧后写完8帧",
                   rel.get("transition", {}).get("next") == "frames_complete"
                   and rel.get("transition", {}).get("frames_completed")
                   == list(range(1, 9)),
                   rel.get("transition"))

        status, shut = self.call("POST", f"/api/runs/{rid}/shutdown", {})
        self.check("shutdown 后父进程退出码0",
                   status == 200 and shut.get("parent_exit_code") == 0,
                   {"status": status, "shut": shut})

        status, final = self.call("GET", f"/api/runs/{rid}")
        self.check("最终轮次 state=closed 且有效快照=前3帧",
                   final.get("state") == "closed"
                   and (final.get("valid_snapshot") or {}).get("values")
                   == DEFAULT_FRAMES[:3],
                   {"state": final.get("state"),
                    "valid": (final.get("valid_snapshot") or {}).get("values")})

    def run(self) -> int:
        self.wait_health()
        self.run_one_shot()
        self.run_interactive()
        print()
        if self.failures:
            print(f"SNAPSHOT HTTP VERIFY FAILED: {len(self.failures)} 项失败")
            for n in self.failures:
                print(f"  - {n}")
            return 1
        print("ALL SNAPSHOT HTTP CHECKS PASSED")
        return 0


def main(argv: list[str]) -> int:
    base = argv[1] if len(argv) > 1 else "http://127.0.0.1:8080"
    timeout_ms = int(argv[2]) if len(argv) > 2 else 600
    return HttpChecker(base, timeout_ms).run()


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

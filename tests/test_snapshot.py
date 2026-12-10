"""端到端测试：帧簿在线快照诊断。

真实编译并运行随仓 Linux ELF 样例 ``sample/frame_book``，逐条验证题目叙事：
  第2帧写完 raw 快照成功(前2帧) → 第4帧改写中途 raw 限时超时(1 线程/
  TID 父子存在性/清理无僵尸) → escort 护航成功(前3帧) → 放行写完8帧、
  父进程退出0；并覆盖 HTTP 交互路由与 /api/diagnose 一键剧本。

运行: python3 -m unittest tests.test_snapshot -v
  或: python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.server import create_server  # noqa: E402
from service.snapshot_diag import (  # noqa: E402
    FRAME_COUNT,
    SnapshotRunManager,
    check_snapshot_report,
    proc_exists,
    run_snapshot_scenario,
)

FRAMEBOOK_ELF = ROOT / "sample" / "frame_book"
MIGRATION_ELF = ROOT / "sample" / "recorder"
FRAMES = [11, 22, 33, 44, 55, 66, 77, 88]


def ensure_elf() -> None:
    if not FRAMEBOOK_ELF.exists() or not os.access(FRAMEBOOK_ELF, os.X_OK):
        subprocess.run(
            ["bash", str(ROOT / "scripts" / "build_sample.sh"), "gcc"],
            check=True,
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )


def _elf_static_x86_64(path: Path) -> None:
    data = path.read_bytes()
    assert data[:4] == b"\x7fELF", "缺少 ELF magic"
    assert data[4] == 2, "应为 ELF64"
    assert int.from_bytes(data[18:20], "little") == 62, "应为 x86-64"
    e_phoff = int.from_bytes(data[32:40], "little")
    e_phentsize = int.from_bytes(data[54:56], "little")
    e_phnum = int.from_bytes(data[56:58], "little")
    interp = False
    for i in range(e_phnum):
        off = e_phoff + i * e_phentsize
        if int.from_bytes(data[off:off + 4], "little") == 3:
            interp = True
    assert not interp, "交付样例应为静态链接 ELF"


class FrameBookElfArtifactTests(unittest.TestCase):
    def test_delivered_framebook_is_real_static_linux_x86_64(self) -> None:
        ensure_elf()
        _elf_static_x86_64(FRAMEBOOK_ELF)

    def test_framebook_help(self) -> None:
        ensure_elf()
        out = subprocess.run(
            [str(FRAMEBOOK_ELF), "--help"], check=True,
            capture_output=True, text=True,
        )
        self.assertIn("--suspend-mid", out.stdout)
        self.assertIn("--values-file", out.stdout)


@unittest.skipUnless(FRAMEBOOK_ELF.exists() or True, "ELF 由 ensure_elf 构建")
class ScriptedScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()

    def test_full_narrative_passes_contract(self) -> None:
        report = run_snapshot_scenario(FRAMES, raw_timeout_ms=450)
        errors = check_snapshot_report(report)
        self.assertEqual(errors, [], msg="; ".join(errors))
        self.assertTrue(report["passed"])
        self.assertEqual(report["frame_count"], 8)
        self.assertEqual(report["frames_input"], FRAMES)

        # 样例身份与父进程
        self.assertEqual(report["sample"]["program"], "frame_book_sample")
        self.assertTrue(report["sample"]["statically_linked"])
        self.assertEqual(report["sample"]["elf_machine"], "x86-64")
        parent_pid = report["processes"]["parent_pid"]
        sampler_tid = report["processes"]["sampler_tid"]
        self.assertGreater(parent_pid, 0)
        self.assertGreater(sampler_tid, 0)

        attempts = report["attempts"]
        self.assertEqual([a["seq"] for a in attempts], [1, 2, 3])

        # 阶段 1：第 2 帧写完 raw 成功 → 前 2 帧
        a1 = attempts[0]
        self.assertEqual(a1["mode"], "raw")
        self.assertEqual(a1["result"], "completed")
        self.assertEqual(a1["exit_code"], 0)
        self.assertEqual(
            [f["value"] for f in a1["snapshot_file"]["frames"]], FRAMES[:2]
        )
        self.assertTrue(a1["cleanup"]["no_live_or_zombie_left"])

        # 阶段 2：第 4 帧中途 raw 超时 + 全部实测字段
        a2 = attempts[1]
        self.assertEqual(a2["result"], "timeout")
        self.assertTrue(a2["timeout"]["timed_out"])
        self.assertEqual(a2["parent_pid"], parent_pid)
        self.assertNotEqual(a2["child_pid"], parent_pid)
        self.assertEqual(a2["child_live_threads_before_timeout"], 1)
        self.assertEqual(a2["child_thread_tids_at_timeout"], [a2["child_pid"]])
        self.assertEqual(a2["sampler_tid"], sampler_tid)
        self.assertIs(a2["sampler_tid_in_parent"], True)
        self.assertIs(a2["sampler_tid_in_child"], False)
        self.assertEqual(a2["child_state_at_timeout"], "S")
        self.assertIn("futex", (a2["child_wchan_at_timeout"] or ""))
        self.assertFalse(a2["snapshot_file"]["exists"])
        self.assertTrue(a2["cleanup"]["kill_sent"])
        self.assertEqual(a2["cleanup"]["signaled"], 9)
        self.assertTrue(a2["cleanup"]["snapshot_exited_event"])
        self.assertTrue(a2["cleanup"]["proc_removed"])
        self.assertFalse(a2["cleanup"]["zombie_observed"])
        self.assertEqual(a2["cleanup"]["remaining_child_pids_of_parent"], [])
        self.assertTrue(a2["cleanup"]["no_live_or_zombie_left"])
        self.assertFalse(a2["valid_snapshot_updated"])
        # 有效快照仍为前 2 帧（且就是 snap1）
        self.assertEqual(
            report["stages"]["mid_frame_raw_timeout"]["valid_snapshot_after"]
            ["values"],
            FRAMES[:2],
        )

        # 阶段 3：escort 护航 → 前 3 帧，按时退出
        a3 = attempts[2]
        self.assertEqual(a3["mode"], "escort")
        self.assertEqual(a3["result"], "completed")
        self.assertEqual(a3["exit_code"], 0)
        self.assertLess(a3["elapsed_ms"], 3000)
        self.assertEqual(
            [f["value"] for f in a3["snapshot_file"]["frames"]], FRAMES[:3]
        )
        self.assertTrue(a3["valid_snapshot_updated"])
        self.assertEqual(report["valid_snapshot"]["values"], FRAMES[:3])
        self.assertEqual(report["valid_snapshot"]["attempt_id"], a3["attempt_id"])

        # 阶段 4：8 帧按序、帧值一致、父进程退出 0
        s4 = report["stages"]["release_finish"]
        self.assertEqual(s4["frames_completed"], [1, 2, 3, 4, 5, 6, 7, 8])
        self.assertEqual(s4["frames_values"], FRAMES)
        self.assertTrue(s4["in_order"])
        self.assertEqual(s4["parent_exit_code"], 0)
        self.assertEqual(report["processes"]["parent_exit_code"], 0)

        # 全局清理：所有快照子进程 PID 均已不存在
        for a in attempts:
            self.assertFalse(
                proc_exists(a["child_pid"]),
                f"快照子进程 {a['child_pid']} 仍存活",
            )
        self.assertTrue(report["cleanup_summary"]["no_live_or_zombie_process"])
        self.assertEqual(report["cleanup_summary"]["leftover_child_pids"], [])
        self.assertEqual(report["warnings"], [])

        # 扁平 diagnosis 摘要：题目原始观测项在顶层即可取
        d = report["diagnosis"]
        self.assertEqual(d["stage_2_after_frame_raw_snapshot"]["valid_snapshot_frames"], FRAMES[:2])
        f2 = d["stage_3_frame4_mid_raw_timeout"]
        self.assertEqual(f2["outcome"], "timeout")
        self.assertEqual(f2["child_live_threads_before_timeout"], 1)
        self.assertIs(f2["sampler_tid_in_parent"], True)
        self.assertIs(f2["sampler_tid_in_child"], False)
        self.assertTrue(f2["cleanup_no_live_or_zombie"])
        self.assertEqual(f2["valid_snapshot_frames_after"], FRAMES[:2])
        self.assertEqual(d["stage_4_frame4_mid_escort"]["valid_snapshot_frames"], FRAMES[:3])
        self.assertEqual(d["stage_5_release_and_finish"]["parent_exit_code"], 0)
        self.assertEqual(d["final_valid_snapshot_frames"], FRAMES[:3])
        self.assertTrue(d["global_cleanup"]["no_live_or_zombie_process"])
        self.assertEqual(report["processes"]["parent_threads_at_mid_rewrite"],
                         [report["processes"]["parent_pid"], sampler_tid])

    def test_string_bool_null_frame_values(self) -> None:
        frames = ["镜头A", "镜头B", True, None, 5.5, 6, 7, 8]
        report = run_snapshot_scenario(frames, raw_timeout_ms=300)
        errors = check_snapshot_report(report)
        self.assertEqual(errors, [], msg="; ".join(errors))
        self.assertTrue(report["passed"])
        self.assertEqual(
            [f["value"] for f in report["attempts"][0]["snapshot_file"]["frames"]],
            frames[:2],
        )
        self.assertEqual(report["valid_snapshot"]["values"], frames[:3])
        self.assertEqual(report["stages"]["release_finish"]["frames_values"], frames)

    def test_bad_frame_count_rejected(self) -> None:
        with self.assertRaises(ValueError):
            run_snapshot_scenario([1, 2, 3], raw_timeout_ms=200)


class InteractiveManagerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()

    def test_interactive_lifecycle_and_cleanup(self) -> None:
        mgr = SnapshotRunManager(elf_path=FRAMEBOOK_ELF)
        run = mgr.create(FRAMES, raw_timeout_ms=400)
        try:
            view = run.view()
            self.assertEqual(view["state"], "suspended")
            self.assertEqual(view["suspended_at"]["point"], "after_write")
            self.assertEqual(view["suspended_at"]["frame"], 2)
            self.assertEqual(view["progress"]["written_frames"], [1, 2])
            self.assertIsNotNone(view["sampler_tid"])

            a1 = run.take_snapshot("raw", timeout_ms=3000)
            self.assertEqual(a1["result"], "completed")
            self.assertEqual(
                [f["value"] for f in a1["snapshot_file"]["frames"]], FRAMES[:2]
            )

            tr = run.release_gate()
            self.assertEqual(tr["next"], "suspended")
            self.assertEqual(tr["gate"]["point"], "mid_rewrite")
            self.assertEqual(tr["gate"]["frame"], 4)
            self.assertTrue(tr["gate"]["book_lock_held"])

            a2 = run.take_snapshot("raw", timeout_ms=400)
            self.assertEqual(a2["result"], "timeout")
            self.assertEqual(a2["child_live_threads_before_timeout"], 1)
            self.assertFalse(a2["cleanup"]["zombie_observed"])
            self.assertTrue(a2["cleanup"]["no_live_or_zombie_left"])
            self.assertEqual(run.valid_snapshot["values"], FRAMES[:2])

            a3 = run.take_snapshot("escort", timeout_ms=3000)
            self.assertEqual(a3["result"], "completed")
            self.assertEqual(
                [f["value"] for f in a3["snapshot_file"]["frames"]], FRAMES[:3]
            )
            self.assertEqual(run.valid_snapshot["values"], FRAMES[:3])

            tr2 = run.release_gate()
            self.assertEqual(tr2["next"], "frames_complete")
            self.assertEqual(tr2["frames_completed"], list(range(1, 9)))

            rc = run.shutdown()
            self.assertEqual(rc, 0)
            self.assertEqual(run.view()["state"], "closed")
        finally:
            if not run.closed:
                run.shutdown()

    def test_bad_mode_rejected(self) -> None:
        mgr = SnapshotRunManager(elf_path=FRAMEBOOK_ELF)
        run = mgr.create(FRAMES, wait_initial_gate=True)
        try:
            with self.assertRaises(ValueError):
                run.take_snapshot("bogus")
        finally:
            run.shutdown()


class HttpSnapshotApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()
        cls.httpd = create_server("127.0.0.1", 0, MIGRATION_ELF, FRAMEBOOK_ELF)
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.thread.join(timeout=3)

    def _get(self, path: str):
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.port}{path}", timeout=30
        ) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def _request(self, method: str, path: str, payload: dict | None = None):
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=data, headers=headers, method=method,
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_health_and_catalog(self) -> None:
        status, health = self._get("/api/health")
        self.assertEqual(status, 200)
        self.assertEqual(health["status"], "ok")
        self.assertTrue(health["elf_sample"]["exists"])
        self.assertEqual(health["elf_sample"]["elf_machine"], "x86-64")
        fb = health["frame_book_sample"]
        self.assertTrue(fb["exists"])
        self.assertEqual(fb["elf_class"], "ELF64")
        self.assertTrue(fb["statically_linked"])
        status, catalog = self._get("/api/snapshot")
        self.assertEqual(status, 200)
        self.assertEqual(catalog["scenario"], "frame_book_snapshot_deadlock")
        paths = {e["path"] for e in catalog["endpoints"]}
        self.assertIn("/api/runs/<round_id>/snapshot", paths)

    def test_one_shot_diagnose_with_frames_over_http(self) -> None:
        status, report = self._request(
            "POST", "/api/diagnose",
            {"frames": FRAMES, "raw_timeout_ms": 400},
        )
        self.assertEqual(status, 200)
        self.assertEqual(check_snapshot_report(report), [])
        self.assertTrue(report["passed"])
        rid = report["round_id"]
        # /api/runs/<id> 可查该一键轮次（服务端管理器已登记）
        status, fetched = self._get(f"/api/runs/{rid}")
        self.assertEqual(status, 200)
        self.assertEqual(fetched["round_id"], rid)
        self.assertEqual(fetched["state"], "closed")
        self.assertEqual(fetched["valid_snapshot"]["values"], FRAMES[:3])
        self.assertIn("script_report", fetched)

    def test_get_diagnose_snapshot_query(self) -> None:
        q = "?scenario=snapshot&frames=" + ",".join(map(str, FRAMES)) + "&raw_timeout_ms=300"
        status, report = self._get(f"/api/diagnose{q}")
        self.assertEqual(status, 200)
        self.assertTrue(report["passed"], msg=json.dumps(
            [a for a in report["assertions"] if not a["passed"]],
            ensure_ascii=False))

    def test_interactive_http_narrative(self) -> None:
        status, view = self._request("POST", "/api/runs", {
            "frames": FRAMES, "raw_timeout_ms": 400,
        })
        self.assertEqual(status, 201)
        rid = view["round_id"]
        self.assertEqual(view["state"], "suspended")
        self.assertEqual(view["suspended_at"]["point"], "after_write")
        self.assertEqual(view["suspended_at"]["frame"], 2)
        self.assertFalse(view["suspended_at"]["book_lock_held"])
        self.assertEqual(view["progress"]["written_frames"], [1, 2])

        status, got = self._get(f"/api/runs/{rid}")
        self.assertEqual(status, 200)
        self.assertEqual(got["round_id"], rid)

        # 第2帧后 raw 成功
        status, a1 = self._request(
            "POST", f"/api/runs/{rid}/snapshot", {"mode": "raw"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(a1["result"], "completed")
        self.assertEqual(
            [f["value"] for f in a1["snapshot_file"]["frames"]], FRAMES[:2]
        )

        # 放行 after-2 → 到达 mid-4
        status, ctrl = self._request(
            "POST", f"/api/runs/{rid}/control", {"action": "release"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(ctrl["transition"]["next"], "suspended")
        self.assertEqual(ctrl["run"]["suspended_at"]["point"], "mid_rewrite")
        self.assertEqual(ctrl["run"]["suspended_at"]["frame"], 4)

        # 第4帧中途 raw 超时诊断（顶层字段即题目要求的字段）
        status, a2 = self._request(
            "POST", f"/api/runs/{rid}/snapshot",
            {"mode": "raw", "timeout_ms": 400},
        )
        self.assertEqual(status, 200)
        self.assertEqual(a2["result"], "timeout")
        self.assertGreater(a2["parent_pid"], 0)
        self.assertGreater(a2["child_pid"], 0)
        self.assertNotEqual(a2["parent_pid"], a2["child_pid"])
        self.assertEqual(a2["child_live_threads_before_timeout"], 1)
        self.assertIs(a2["sampler_tid_in_parent"], True)
        self.assertIs(a2["sampler_tid_in_child"], False)
        self.assertTrue(a2["cleanup"]["no_live_or_zombie_left"])

        status, got = self._get(f"/api/runs/{rid}")
        self.assertEqual(got["valid_snapshot"]["values"], FRAMES[:2])

        # 护航 → 前3帧
        status, a3 = self._request(
            "POST", f"/api/runs/{rid}/snapshot", {"mode": "escort"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(a3["result"], "completed")
        self.assertEqual(
            [f["value"] for f in a3["snapshot_file"]["frames"]], FRAMES[:3]
        )

        # 别名 release → 写完 8 帧
        status, rel = self._request("POST", f"/api/runs/{rid}/release", {})
        self.assertEqual(status, 200)
        self.assertEqual(rel["transition"]["next"], "frames_complete")
        self.assertEqual(rel["transition"]["frames_completed"], list(range(1, 9)))

        # shutdown → 父进程退出 0
        status, shut = self._request("POST", f"/api/runs/{rid}/shutdown", {})
        self.assertEqual(status, 200)
        self.assertEqual(shut["parent_exit_code"], 0)

        status, final = self._get(f"/api/runs/{rid}")
        self.assertEqual(status, 200)
        self.assertEqual(final["state"], "closed")
        self.assertEqual(final["valid_snapshot"]["values"], FRAMES[:3])

    def test_diagnose_endpoint_drives_round_by_round_id(self) -> None:
        """题目点名的 /api/diagnose 在挂起时可立即驱动同一快照轮次。"""
        # async 建轮：立即返回 round_id，轮次挂在第 2 帧写完后
        status, view = self._request(
            "POST", "/api/diagnose",
            {"frames": FRAMES, "async": True, "raw_timeout_ms": 400},
        )
        self.assertEqual(status, 202)
        rid = view["round_id"]
        self.assertEqual(view["state"], "suspended")
        self.assertEqual(view["suspended_at"]["frame"], 2)
        try:
            # /api/diagnose + round_id + action=snapshot（显式 action）
            status, a1 = self._request(
                "POST", "/api/diagnose",
                {"round_id": rid, "action": "snapshot", "mode": "raw"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(a1["result"], "completed")
            self.assertEqual(
                [f["value"] for f in a1["snapshot_file"]["frames"]], FRAMES[:2]
            )

            # 放行到第 4 帧中途
            status, ctrl = self._request(
                "POST", "/api/diagnose", {"round_id": rid, "action": "release"}
            )
            self.assertEqual(status, 200)
            self.assertEqual(ctrl["transition"]["gate"]["frame"], 4)

            # 不带 action、只给 mode=raw+timeout：默认执行快照
            status, a2 = self._request(
                "POST", "/api/diagnose",
                {"round_id": rid, "mode": "raw", "timeout_ms": 400},
            )
            self.assertEqual(status, 200)
            self.assertEqual(a2["result"], "timeout")
            self.assertEqual(a2["child_live_threads_before_timeout"], 1)
            self.assertIs(a2["sampler_tid_in_child"], False)
            self.assertTrue(a2["cleanup"]["no_live_or_zombie_left"])

            status, a3 = self._request(
                "POST", "/api/diagnose",
                {"round_id": rid, "action": "snapshot", "mode": "escort"},
            )
            self.assertEqual(a3["result"], "completed")
            self.assertEqual(
                [f["value"] for f in a3["snapshot_file"]["frames"]], FRAMES[:3]
            )

            status, rel = self._request(
                "POST", "/api/diagnose", {"round_id": rid, "action": "release"}
            )
            self.assertEqual(rel["transition"]["next"], "frames_complete")

            status, shut = self._request(
                "POST", "/api/diagnose", {"round_id": rid, "action": "shutdown"}
            )
            self.assertEqual(status, 200)
            self.assertEqual(shut["parent_exit_code"], 0)
        finally:
            try:
                self._request("DELETE", f"/api/runs/{rid}", None)
            except Exception:  # noqa: BLE001
                pass

    def test_unknown_run_404_and_bad_request_400(self) -> None:
        with self.assertRaises(urllib.error.HTTPError) as cm:
            self._get("/api/runs/s-does-not-exist")
        self.assertEqual(cm.exception.code, 404)

        with self.assertRaises(urllib.error.HTTPError) as cm:
            self._request("POST", "/api/runs", {"frames": [1, 2]})
        self.assertEqual(cm.exception.code, 400)

        status, view = self._request("POST", "/api/runs", {"frames": FRAMES})
        rid = view["round_id"]
        try:
            with self.assertRaises(urllib.error.HTTPError) as cm:
                self._request(
                    "POST", f"/api/runs/{rid}/snapshot", {"mode": "nope"}
                )
            self.assertEqual(cm.exception.code, 400)
        finally:
            self._request("DELETE", f"/api/runs/{rid}", None)

    def test_affinity_diagnose_still_routed_on_same_server(self) -> None:
        # 同一服务器上旧的换核诊断路由与契约必须继续可用
        status, report = self._request(
            "POST", "/api/diagnose", {"mode": "main_only"}
        )
        self.assertEqual(status, 200)
        from service.cli import check_report

        self.assertEqual(check_report(report), [])
        self.assertEqual(report["mode"], "main_only")


if __name__ == "__main__":
    unittest.main(verbosity=2)

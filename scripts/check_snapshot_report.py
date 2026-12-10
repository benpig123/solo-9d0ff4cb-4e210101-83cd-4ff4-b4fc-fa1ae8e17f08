#!/usr/bin/env python3
"""校验帧簿在线快照诊断报告 JSON（一键剧本报告）。

用法:
  python3 scripts/check_snapshot_report.py /tmp/snapshot.json
  curl -s -X POST .../api/snapshot/diagnose -d '{...}' | python3 scripts/check_snapshot_report.py -
退出码 0 表示题目规定的全部关键契约成立，否则打印错误并返回 1。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.snapshot_diag import check_snapshot_report  # noqa: E402


def main(argv: list[str]) -> int:
    source = argv[1] if len(argv) > 1 else "-"
    if source == "-":
        report = json.load(sys.stdin)
        label = "<stdin>"
    else:
        report = json.loads(Path(source).read_text(encoding="utf-8"))
        label = source

    errors = check_snapshot_report(report)
    if errors:
        print(f"FAIL: {label}")
        for e in errors:
            print(f"  - {e}")
        return 1

    s2 = report["stages"]["mid_frame_raw_timeout"]
    s3 = report["stages"]["mid_frame_escort"]
    s4 = report["stages"]["release_finish"]
    print(f"PASS: {label} — round={report.get('round_id')} "
          f"passed={report.get('passed')} "
          f"duration={report.get('duration_total_ms')}ms")
    print(
        "  [1] 第2帧写完 raw 成功: "
        f"快照 {report['stages']['after_frame_raw']['actual_frames']}"
    )
    print(
        f"  [2] 第4帧中途 raw 超时: parent_pid={s2['parent_pid']} "
        f"child_pid={s2['child_pid']} "
        f"child_threads_before_timeout={s2['child_live_threads_before_timeout']} "
        f"sampler_in_parent={s2['sampler_tid_in_parent']} "
        f"sampler_in_child={s2['sampler_tid_in_child']} "
        f"cleanup_ok={s2['cleanup_no_live_or_zombie']} "
        f"valid_kept={s2['valid_snapshot_after']['values']}"
    )
    print(
        f"  [3] escort 护航: child_pid={s3['child_pid']} "
        f"exit_ms={s3['child_exit_elapsed_ms']} "
        f"valid_now={s3['valid_snapshot_after']['values']}"
    )
    print(
        f"  [4] 放行收尾: completed={s4['frames_completed']} "
        f"parent_exit={s4['parent_exit_code']} "
        f"global_clean={report['cleanup_summary']['no_live_or_zombie_process']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

"""帧簿在线快照诊断 CLI：一键跑题目规定的完整剧本并输出 JSON 报告。

用法:
  python3 -m service.snapshot_cli                       # 默认 8 个演示帧值
  python3 -m service.snapshot_cli --frames 11,22,33,44,55,66,77,88
  python3 -m service.snapshot_cli --frames-json '[1,"a",true,null,5,6,7,8]'
  python3 -m service.snapshot_cli --raw-timeout-ms 800 --out /tmp/snap.json
  python3 -m service.snapshot_cli --elf sample/frame_book --quiet

退出码:
  0  剧本全部断言通过且报告契约校验通过
  1  运行失败或断言/契约未通过
  2  参数错误
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Optional

from .snapshot_diag import (
    RAW_TIMEOUT_DEFAULT_MS,
    SNAPSHOT_ELF,
    check_snapshot_report,
    run_snapshot_scenario,
)


def parse_frames_arg(args: argparse.Namespace) -> Optional[list[Any]]:
    if args.frames_json is not None:
        try:
            value = json.loads(args.frames_json)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"--frames-json 不是合法 JSON: {exc}") from exc
        return value
    if args.frames is not None:
        parts = [p.strip() for p in args.frames.split(",") if p.strip() != ""]
        values: list[Any] = []
        for p in parts:
            try:
                values.append(int(p))
            except ValueError:
                try:
                    values.append(float(p))
                except ValueError:
                    values.append(p)
        return values
    return None


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="录波台帧簿在线快照诊断 CLI（真实 ELF 复现 fork 卡死与护航修复）"
    )
    parser.add_argument(
        "--frames",
        default=None,
        help="8 个帧值，逗号分隔（数字/字符串均可），如 11,22,33,44,55,66,77,88",
    )
    parser.add_argument(
        "--frames-json",
        default=None,
        help="8 个帧值的 JSON 数组，如 '[1,\"镜头A\",true,null,5,6,7,8]'",
    )
    parser.add_argument(
        "--raw-timeout-ms",
        type=int,
        default=RAW_TIMEOUT_DEFAULT_MS,
        help=f"第4帧中途原样快照的限时毫秒，默认 {RAW_TIMEOUT_DEFAULT_MS}",
    )
    parser.add_argument("--frame-ms", type=int, default=10,
                        help="普通帧模拟处理时长，默认 10ms")
    parser.add_argument("--suspend-after-frame", type=int, default=2)
    parser.add_argument("--suspend-mid-frame", type=int, default=4)
    parser.add_argument("--elf", type=Path, default=SNAPSHOT_ELF,
                        help="帧簿 ELF 样例路径，默认 sample/frame_book")
    parser.add_argument("--out", type=Path, default=None,
                        help="把 JSON 报告写入该文件（同时仍打印到 stdout）")
    parser.add_argument("--quiet", action="store_true",
                        help="不在 stderr 打印过程信息")
    args = parser.parse_args(argv)

    frames = parse_frames_arg(args)

    def sink(line: str) -> None:
        if not args.quiet:
            print(f"[frame-book-elf] {line}", file=sys.stderr, flush=True)

    try:
        report = run_snapshot_scenario(
            frames,
            raw_timeout_ms=args.raw_timeout_ms,
            frame_ms=args.frame_ms,
            suspend_after_frame=args.suspend_after_frame,
            suspend_mid_frame=args.suspend_mid_frame,
            elf_path=args.elf,
            stderr_sink=sink,
        )
    except ValueError as exc:
        print(f"参数错误: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001
        print(f"快照诊断运行失败: {exc}", file=sys.stderr)
        return 1

    text = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False)
    if args.out is not None:
        args.out.write_text(text + "\n", encoding="utf-8")
        if not args.quiet:
            print(f"[snapshot-cli] 报告已写入 {args.out}", file=sys.stderr)
    print(text)

    errors = check_snapshot_report(report)
    if errors:
        print("\n[snapshot-cli] 报告契约校验失败:", file=sys.stderr)
        for e in errors:
            print(f"  - {e}", file=sys.stderr)
        return 1
    if not report.get("passed"):
        print("[snapshot-cli] 剧本断言未全部通过", file=sys.stderr)
        return 1
    if not args.quiet:
        print(
            f"[snapshot-cli] OK: round={report['round_id']} 全部契约与断言通过 "
            f"({report['duration_total_ms']} ms)",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

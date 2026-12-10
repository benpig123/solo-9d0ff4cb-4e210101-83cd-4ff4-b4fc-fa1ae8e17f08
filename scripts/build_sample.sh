#!/usr/bin/env bash
# 构建随服务交付的自有 Linux ELF 样例（静态链接 x86-64）：
#   sample/recorder      换核诊断样例（recorder_sample.c）
#   sample/frame_book    帧簿在线快照诊断样例（frame_book_sample.c）
# 用法: scripts/build_sample.sh [cc]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# 注意：部分沙箱镜像里 /usr/local/bin/cc 是任务入口包装器而非编译器，
# 因此默认显式使用 gcc（可通过第一个参数覆盖）。
CC_BIN="${1:-gcc}"
CFLAGS="-std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static"

build_one() {
  local src="$1" out="$2"
  echo "[build] $CC_BIN $src -> $out"
  "$CC_BIN" $CFLAGS "$src" -o "$out"
  chmod +x "$out"
  echo "[build] done: $out"
  file "$out" 2>/dev/null || true
  ls -lh "$out"
  sha256sum "$out"
}

build_one "$ROOT/sample/recorder_sample.c" "$ROOT/sample/recorder"
build_one "$ROOT/sample/frame_book_sample.c" "$ROOT/sample/frame_book"

echo "[build] all delivered ELF samples are ready under $ROOT/sample"

#!/usr/bin/env bash
# 一键全量验证：
#   1. 编译两个自有 Linux ELF 样例（recorder 换核 + frame_book 帧簿快照）
#   2. 运行 unittest 端到端套件（换核 15 例 + 快照 14 例，真实跑 ELF）
#   3. CLI 换核 both + 帧簿快照剧本，分别用 check_report /
#      check_snapshot_report 校验契约
#   4. 启动 HTTP API，curl 验证 health/cores/控制台/两种换核/快照 HTTP 叙事
#   5. 在 taskset -c 0 单核亲和性下启动第二个实例，验证换核“无法试跑”
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${VERIFY_PORT:-18080}"
PORT_ONE="${VERIFY_PORT_ONE:-18081}"
WORK="$(mktemp -d /tmp/recorder-verify.XXXXXX)"
SERVER_PID=""
ONE_PID=""

cleanup() {
  [[ -z "$SERVER_PID" ]] || kill "$SERVER_PID" 2>/dev/null || true
  [[ -z "$ONE_PID" ]] || kill "$ONE_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "==================================================================="
echo "[1/6] 编译 ELF 样例（recorder + frame_book）"
echo "==================================================================="
bash scripts/build_sample.sh gcc

echo "==================================================================="
echo "[2/6] unittest 端到端套件（换核 15 例 + 帧簿快照 14 例）"
echo "==================================================================="
python3 -m unittest discover -s tests -v

echo "==================================================================="
echo "[3/6] CLI 换核 both + 帧簿快照剧本，契约校验"
echo "==================================================================="
python3 -m service.cli --mode both --quiet > "$WORK/both.json" 2>"$WORK/cli.err"
python3 scripts/check_report.py "$WORK/both.json"

# 帧簿在线快照诊断：一键完整剧本（真实 frame_book ELF：raw 超时 + escort 护航）
python3 -m service.snapshot_cli --frames 11,22,33,44,55,66,77,88 \
    --raw-timeout-ms 500 --quiet --out "$WORK/snapshot.json" \
    >"$WORK/snapshot.stdout" 2>"$WORK/snapshot.err"
python3 scripts/check_snapshot_report.py "$WORK/snapshot.json"

echo "==================================================================="
echo "[4/6] 启动 HTTP API 并 curl 验证（换核 + 帧簿快照交互叙事）"
echo "==================================================================="
python3 -m service.server --host 127.0.0.1 --port "$PORT" \
    >"$WORK/server.log" 2>&1 &
SERVER_PID=$!

for i in $(seq 1 60); do
  if curl -sf "http://127.0.0.1:$PORT/api/health" >"$WORK/health.json" 2>/dev/null; then
    break
  fi
  sleep 0.1
done
python3 -c "import json;d=json.load(open('$WORK/health.json'));assert d['status']=='ok' and d['elf_sample']['exists'];print('health OK:',d['elf_sample']['elf_class'],d['elf_sample']['elf_machine'])"

curl -sf "http://127.0.0.1:$PORT/api/cores" > "$WORK/cores.json"
python3 -c "import json;d=json.load(open('$WORK/cores.json'));assert d['runnable'] and d['available_count']>=2;print('cores OK:',d['available_cpus'])"

curl -sf "http://127.0.0.1:$PORT/" | grep -q "录波台" && echo "dashboard OK"

curl -sf -X POST "http://127.0.0.1:$PORT/api/diagnose" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"main_only"}' > "$WORK/http_main.json"
python3 scripts/check_report.py "$WORK/http_main.json"

curl -sf -X POST "http://127.0.0.1:$PORT/api/diagnose/run" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"group"}' > "$WORK/http_group.json"
python3 scripts/check_report.py "$WORK/http_group.json"

# GET 方式触发（query 参数）也应可用
curl -sf "http://127.0.0.1:$PORT/api/diagnose?mode=main_only" > "$WORK/http_get.json"
python3 scripts/check_report.py "$WORK/http_get.json" | head -1

# 帧簿在线快照诊断：HTTP 一键剧本 + 完整交互式叙事（题目规定的四阶段）
python3 scripts/verify_snapshot_http.py "http://127.0.0.1:$PORT" 500 \
    2>&1 | tee "$WORK/snapshot_http.log"

echo "==================================================================="
echo "[5/6] 单核亲和性实例：换核诊断必须报告无法试跑（快照诊断不依赖多核）"
echo "==================================================================="
if command -v taskset >/dev/null 2>&1; then
  taskset -c 0 python3 -m service.server --host 127.0.0.1 --port "$PORT_ONE" \
      >"$WORK/one.log" 2>&1 &
  ONE_PID=$!
  for i in $(seq 1 60); do
    if curl -sf "http://127.0.0.1:$PORT_ONE/api/health" >/dev/null 2>&1; then break; fi
    sleep 0.1
  done
  curl -sf -X POST "http://127.0.0.1:$PORT_ONE/api/diagnose" \
    -H 'Content-Type: application/json' -d '{"mode":"both"}' > "$WORK/one.json"
  python3 - "$WORK/one.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
assert r["runnable"] is False and r["status"] == "not_runnable", r
assert r["available_cpus"] == [0], r
assert "无法试跑" in r["message_zh"]
print("single-core OK:", r["message_zh"][:80], "...")
PY
  curl -sf "http://127.0.0.1:$PORT_ONE/api/cores" | python3 -c \
    "import json,sys;d=json.load(sys.stdin);assert d['available_count']==1 and not d['runnable'];print('single-core /api/cores OK')"
else
  echo "taskset 不可用，跳过单核实例验证（单元测试中已覆盖亲和性收缩路径）"
fi

echo ""
echo "==================================================================="
echo "ALL VERIFICATION CHECKS PASSED"
echo "==================================================================="

.PHONY: build-elf build-framebook run test test-snapshot verify verify-snapshot cli snapshot-cli docker-up docker-down clean

CC ?= gcc

build-elf: ## 编译两个随服务交付的 Linux ELF 样例（recorder + frame_book）
	bash scripts/build_sample.sh $(CC)

build-framebook: ## 仅编译帧簿快照 ELF
	$(CC) -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static \
	    sample/frame_book_sample.c -o sample/frame_book
	chmod +x sample/frame_book

run: build-elf ## 本地启动诊断 API（127.0.0.1:8080，含两套诊断）
	python3 -m service.server --host 127.0.0.1 --port 8080

test: ## 运行全部端到端测试（换核 15 例 + 帧簿快照 14 例，真实跑 ELF）
	python3 -m unittest discover -s tests -v

test-snapshot: ## 仅运行帧簿快照诊断测试
	python3 -m unittest tests.test_snapshot -v

verify: build-elf ## 一键全量验证：单测 + 两套 CLI + HTTP + 单核无法试跑
	bash scripts/verify.sh

verify-snapshot: ## 对已启动的服务跑快照 HTTP 叙事核验（BASE_URL 可用环境变量）
	python3 scripts/verify_snapshot_http.py "$${BASE_URL:-http://127.0.0.1:8080}" "$${RAW_TIMEOUT_MS:-600}"

cli: build-elf ## CLI 跑两种换核模式并输出 JSON
	python3 -m service.cli --mode both

snapshot-cli: build-elf ## CLI 跑帧簿快照完整剧本并校验契约
	python3 -m service.snapshot_cli --frames 11,22,33,44,55,66,77,88 \
	    --raw-timeout-ms 500 --out /tmp/snapshot-report.json
	python3 scripts/check_snapshot_report.py /tmp/snapshot-report.json

docker-up: ## Docker Compose 构建并启动（端口 8080）
	docker compose up --build

docker-down: ## 停止并移除 Compose 服务
	docker compose down

clean:
	rm -rf service/__pycache__ tests/__pycache__
	find . -name '*.pyc' -delete

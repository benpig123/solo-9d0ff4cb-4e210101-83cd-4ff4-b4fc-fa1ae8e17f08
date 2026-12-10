# syntax=docker/dockerfile:1
# 多阶段构建：先用 gcc 从随服务交付的 C 源码编译两个自有 Linux ELF 样例
#   sample/recorder      换核诊断样例（recorder_sample.c）
#   sample/frame_book    帧簿在线快照诊断样例（frame_book_sample.c）
# 再把 ELF 与仅依赖 Python 标准库的诊断 API 放入精简运行镜像。

FROM gcc:12-bookworm AS builder
WORKDIR /build
COPY sample/recorder_sample.c ./recorder_sample.c
COPY sample/frame_book_sample.c ./frame_book_sample.c
RUN gcc -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static \
        recorder_sample.c -o recorder \
    && gcc -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static \
        frame_book_sample.c -o frame_book \
    && chmod +x recorder frame_book \
    && sha256sum recorder frame_book > samples.sha256

FROM python:3.12-slim-bookworm AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    RECORDER_ELF=/app/sample/recorder \
    FRAMEBOOK_ELF=/app/sample/frame_book \
    FRAMEBOOK_WORKDIR=/tmp/recorder-framebook \
    HOST=0.0.0.0 \
    PORT=8080
WORKDIR /app

# 诊断 API（纯标准库）与控制台页面
COPY service ./service
COPY web ./web
COPY scripts ./scripts

# 随服务交付的自有 Linux ELF 样例（在本镜像构建时由源码编译）
COPY --from=builder /build/recorder ./sample/recorder
COPY --from=builder /build/frame_book ./sample/frame_book
COPY --from=builder /build/samples.sha256 ./sample/samples.sha256
RUN chmod +x /app/sample/recorder /app/sample/frame_book \
    && mkdir -p /tmp/recorder-framebook \
    && python -c "import os; print('ELF sizes', os.path.getsize('/app/sample/recorder'), os.path.getsize('/app/sample/frame_book'))"

EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=3s --retries=5 \
    CMD python -c "import json,urllib.request; d=json.load(urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=3)); raise SystemExit(0 if d.get('status')=='ok' and d['elf_sample']['exists'] and d['frame_book_sample']['exists'] else 1)"

# 容器内默认以 root 运行；快照诊断通过 /proc 实测线程与回收状态，
# 两个 ELF 均为静态链接 x86-64，无需额外运行时依赖。
CMD ["python", "-m", "service.server", "--host", "0.0.0.0", "--port", "8080"]

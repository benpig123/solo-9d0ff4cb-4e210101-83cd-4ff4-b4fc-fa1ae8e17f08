/*
 * frame_book_sample.c — 录波台“帧簿在线快照”诊断所用的自有 Linux ELF 样例
 *
 * 复现的故障（与题目逐条对应）：
 *   录波台采样线程是同一线程，按序把第 1～8 帧写入共享“帧簿”。帧簿由一把
 *   pthread 互斥锁 g_book_lock 保护，槽位用 seqlock 序号标识“稳定已发布 /
 *   改写中”。当采样线程在“第 4 帧改写中途”挂起时，它仍持有 g_book_lock。
 *   此时主进程派生快照子进程做“按原样(raw)”快照：fork(2) 只复制调用线程
 *   （主控制线程），子进程里没有持锁的采样线程，而锁的内存状态仍是 locked；
 *   子进程第一条快照路径就要 pthread_mutex_lock(&g_book_lock)，于是在内核
 *   futex 上永久阻塞 —— 不出快照文件，直到外部限时 SIGKILL 清理。父进程
 *   （录波台主进程）与原采样线程不受影响，放行后照常写完 8 帧并正常退出。
 *
 *   “护航模式(escort)”：同一挂起点改走无锁 seqlock 已发布前缀读路径，
 *   绝不争用 g_book_lock；改写中的第 4 帧序号为奇数被跳过，已稳定提交的
 *   前 3 帧（第 2 帧挂起点则为前 2 帧）被写入快照文件，子进程按时退出。
 *
 * 通信协议（与 service/snapshot_diag.py 通过 stdin/stdout 上的 JSON Lines）：
 *
 *   启动参数:
 *     --values-file PATH    8 行文本，每行一个帧值的 JSON 标记
 *                           （如 11 / "镜头A" / true / null）
 *     --suspend-after N     写完第 N 帧（锁已释放）后在该帧边界挂起，默认 2；
 *                           0 表示不挂起
 *     --suspend-mid N       在第 N 帧“改写中途”（持帧簿锁）挂起，默认 4；
 *                           0 表示不挂起
 *     --frame-ms MS         普通帧的模拟处理时长，默认 10
 *     --help                用法
 *
 *   stdout 事件（每行一个 JSON）:
 *     started              进程/主线程启动（pid、main_tid、参数）
 *     sampler_ready        唯一采样线程已创建（tid）
 *     frame_start          采样线程开始写某帧
 *     frame_rewrite_begin  进入某帧改写（已取得帧簿锁、seq 置奇数）
 *     suspended            到达挂起点并停车（point=after_write|mid_rewrite）
 *     frame_done           某帧写完并发布
 *     frames_complete      8 帧全部按序写完（携带 values）
 *     snapshot_spawned     主进程已 fork 出快照子进程（父子 PID、模式、输出路径）
 *     snapshot_exited      主进程 WNOHANG 回收快照子进程（退出码/信号）
 *     bye                  优雅退出
 *
 *   stdin 命令（每行一个 JSON）:
 *     {"cmd":"snapshot","attempt_id":"...","mode":"raw|escort","out":"路径"}
 *     {"cmd":"release"}                 放行当前挂起闸门（采样线程继续）
 *     {"cmd":"status"}                  回一个 status 事件
 *     {"cmd":"shutdown"}                结束（同时放行挂起闸门以便 join）
 *
 * 构建: scripts/build_sample.sh（产出静态链接 x86-64 ELF sample/frame_book）
 */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifndef SYS_gettid
#define SYS_gettid 186 /* x86_64 */
#endif

#define FRAME_COUNT 8
#define TOKEN_MAX 512
#define JSON_BUF_SIZE 16384
#define MAX_CHILDREN 64

/* ---------------- 时间 / 线程 ---------------- */

static long long now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static pid_t my_tid(void) { return (pid_t)syscall(SYS_gettid); }

/* ---------------- 帧簿状态 ---------------- */

typedef struct {
    char token[TOKEN_MAX];        /* 该帧值的 JSON 标记（原样写入快照） */
    _Atomic uint64_t seq;          /* seqlock：奇数=改写中，偶数=稳定 */
    int committed;                /* 是否已发布（仅采样线程在锁内写） */
} FrameSlot;

static FrameSlot g_book[FRAME_COUNT];
/* 本轮传入的 8 个帧值（JSON 标记）；采样线程逐帧把它们写入 g_book */
static char g_input[FRAME_COUNT][TOKEN_MAX];

/* 帧簿互斥锁：raw 快照子进程与采样线程争用的就是这把锁 */
static pthread_mutex_t g_book_lock = PTHREAD_MUTEX_INITIALIZER;

/* 挂起闸门使用独立的锁/条件变量：
 * mid_rewrite 停车时采样线程仍持有 g_book_lock，只在 g_gate_cond 上等待，
 * 因此 g_book_lock 不会因 cond_wait 而被释放。 */
static pthread_mutex_t g_gate_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_gate_cond = PTHREAD_COND_INITIALIZER;
static int g_gate_open = 0;

static atomic_int g_stop = 0;
static atomic_int g_sampler_tid = 0;

static int g_suspend_after = 2;
static int g_suspend_mid = 4;
static int g_frame_ms = 10;

static pthread_mutex_t g_emit_lock = PTHREAD_MUTEX_INITIALIZER;

/* 已 fork 的快照子进程跟踪（主进程回收用） */
typedef struct {
    pid_t pid;
    char attempt_id[64];
    int reaped;
    int exit_code;
    int signaled;
} SnapshotChild;
static SnapshotChild g_children[MAX_CHILDREN];
static int g_child_count = 0;

/* ---------------- JSON 输出（仅父进程的线程使用） ---------------- */

static void emitf(const char *fmt, ...) {
    char buf[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    pthread_mutex_lock(&g_emit_lock);
    fputs(buf, stdout);
    fputc('\n', stdout);
    fflush(stdout);
    pthread_mutex_unlock(&g_emit_lock);
}

/* ---------------- 极小 JSON 字段提取（协议由本服务自己生成） ---------------- */

static int json_string_field(const char *s, const char *key, char *out,
                             size_t outsz) {
    char pat[80];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(s, pat);
    if (!p) return -1;
    p += strlen(pat);
    while (*p && (*p == ' ' || *p == '\t' || *p == ':' || *p == '\r' ||
                  *p == '\n'))
        p++;
    if (*p != '"') return -1;
    p++;
    size_t i = 0;
    while (*p && *p != '"' && i + 1 < outsz) {
        if (*p == '\\' && p[1]) p++;
        out[i++] = *p++;
    }
    out[i] = '\0';
    return 0;
}

/* 尝试 ID 只允许安全字符，便于直接拼进 JSON 与文件名 */
static int safe_attempt_id(const char *s) {
    if (!s || !*s) return 0;
    for (const char *p = s; *p; p++) {
        char c = *p;
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '_' || c == '-'))
            return 0;
    }
    return 1;
}

/* 安全拷贝帧值标记（保证 NUL 结尾，绝不重叠） */
static void copy_token(char *dst, size_t dstsz, const char *src) {
    if (dstsz == 0) return;
    size_t n = strlen(src);
    if (n >= dstsz) n = dstsz - 1;
    memcpy(dst, src, n);
    dst[n] = '\0';
}

/* ---------------- 帧值装载（8 行，每行一个 JSON 标记） ---------------- */

static int load_values_file(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) {
        fprintf(stderr, "[frame_book] cannot open values file %s: %s\n",
                path, strerror(errno));
        return -1;
    }
    char line[TOKEN_MAX + 16];
    int idx = 0;
    while (idx < FRAME_COUNT && fgets(line, sizeof(line), f)) {
        size_t len = strlen(line);
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r'))
            line[--len] = '\0';
        if (len == 0) continue; /* 容忍空行 */
        copy_token(g_input[idx], sizeof(g_input[idx]), line);
        atomic_init(&g_book[idx].seq, 0);
        g_book[idx].committed = 0;
        g_book[idx].token[0] = '\0';
        idx++;
    }
    fclose(f);
    if (idx != FRAME_COUNT) {
        fprintf(stderr,
                "[frame_book] values file %s needs exactly %d non-empty lines, "
                "got %d\n",
                path, FRAME_COUNT, idx);
        return -1;
    }
    return 0;
}

static void load_default_values(void) {
    for (int i = 0; i < FRAME_COUNT; i++) {
        snprintf(g_input[i], sizeof(g_input[i]), "%d", i + 1);
        atomic_init(&g_book[i].seq, 0);
        g_book[i].committed = 0;
        g_book[i].token[0] = '\0';
    }
}

/* ---------------- 挂起闸门 ---------------- */

/* 采样线程到达挂起点时调用：先广播事件，再在独立闸门上停车。
 * 注意：mid_rewrite 路径调用本函数时仍持有 g_book_lock。 */
static void gate_park(const char *point, int frame) {
    emitf("{\"event\":\"suspended\",\"point\":\"%s\",\"frame\":%d,"
          "\"sampler_tid\":%d,\"book_lock_held\":%s,\"t_ns\":%lld}",
          point, frame, (int)atomic_load(&g_sampler_tid),
          strcmp(point, "mid_rewrite") == 0 ? "true" : "false", now_ns());

    pthread_mutex_lock(&g_gate_lock);
    while (!g_gate_open && !atomic_load(&g_stop)) {
        pthread_cond_wait(&g_gate_cond, &g_gate_lock);
    }
    g_gate_open = 0; /* 消费本次放行，供下一个挂起点使用 */
    pthread_mutex_unlock(&g_gate_lock);
}

static void gate_release(void) {
    pthread_mutex_lock(&g_gate_lock);
    g_gate_open = 1;
    pthread_cond_broadcast(&g_gate_cond);
    pthread_mutex_unlock(&g_gate_lock);
}

/* ---------------- 采样线程：同一线程按序写 1~8 帧 ---------------- */

static void write_one_frame(int frame) {
    const char *token = g_input[frame - 1];
    long long start = now_ns();
    emitf("{\"event\":\"frame_start\",\"frame\":%d,\"t_ns\":%lld}", frame, start);

    int mid_suspend = (g_suspend_mid == frame);
    int after_suspend = (g_suspend_after == frame);

    if (mid_suspend) {
        /* —— 第 N 帧改写中途：取帧簿锁并全程持有到挂起结束 —— */
        pthread_mutex_lock(&g_book_lock);

        FrameSlot *s = &g_book[frame - 1];
        uint64_t seq = atomic_load(&s->seq);
        atomic_store(&s->seq, seq + 1); /* 偶数 -> 奇数：改写中 */
        copy_token(s->token, sizeof(s->token), token);
        s->committed = 0;

        emitf("{\"event\":\"frame_rewrite_begin\",\"frame\":%d,"
              "\"lock\":\"g_book_lock\",\"seq\":%llu,\"t_ns\":%lld}",
              frame, (unsigned long long)atomic_load(&s->seq), now_ns());

        /* 模拟改写中的分片工作（挂起前先做一点点） */
        struct timespec slice = {0, 3 * 1000000L};
        nanosleep(&slice, NULL);

        /* 关键：停车期间不释放 g_book_lock（gate_park 用的是另一把锁） */
        gate_park("mid_rewrite", frame);
        if (atomic_load(&g_stop)) {
            pthread_mutex_unlock(&g_book_lock);
            return;
        }

        /* 放行后完成改写并发布 */
        copy_token(s->token, sizeof(s->token), token);
        s->committed = 1;
        atomic_store(&s->seq, atomic_load(&s->seq) + 1); /* 奇数 -> 偶数：稳定 */
        pthread_mutex_unlock(&g_book_lock);

        long long done = now_ns();
        emitf("{\"event\":\"frame_done\",\"frame\":%d,\"value\":%s,"
              "\"duration_ms\":%.3f,\"suspended_mid\":true,\"t_ns\":%lld}",
              frame, s->token, (double)(done - start) / 1.0e6, done);
        return;
    }

    /* —— 普通帧（含“写完后挂起”的帧）：锁内完整发布后立即放锁 —— */
    pthread_mutex_lock(&g_book_lock);
    FrameSlot *s = &g_book[frame - 1];
    atomic_store(&s->seq, atomic_load(&s->seq) + 1); /* 进入改写（奇） */
    copy_token(s->token, sizeof(s->token), token);
    s->committed = 1;
    atomic_store(&s->seq, atomic_load(&s->seq) + 1); /* 发布稳定（偶） */
    pthread_mutex_unlock(&g_book_lock);

    /* 模拟每帧处理时长（分片睡眠，及时响应停止） */
    long long deadline = start + (long long)g_frame_ms * 1000000LL;
    while (now_ns() < deadline && !atomic_load(&g_stop)) {
        long long rem = deadline - now_ns();
        long long sl = rem < 2000000LL ? rem : 2000000LL;
        if (sl > 0) {
            struct timespec ts = {0, (long)sl};
            nanosleep(&ts, NULL);
        }
    }

    long long done = now_ns();
    emitf("{\"event\":\"frame_done\",\"frame\":%d,\"value\":%s,"
          "\"duration_ms\":%.3f,\"t_ns\":%lld}",
          frame, g_book[frame - 1].token,
          (double)(done - start) / 1.0e6, done);

    if (after_suspend && !atomic_load(&g_stop)) {
        /* 帧已写完、锁已释放：在帧边界挂起，原样快照可成功 */
        gate_park("after_write", frame);
    }
}

static void *sampler_main(void *arg) {
    (void)arg;
    pid_t st = my_tid();
    atomic_store(&g_sampler_tid, (int)st);
    emitf("{\"event\":\"sampler_ready\",\"tid\":%d,\"t_ns\":%lld}",
          (int)st, now_ns());

    for (int frame = 1; frame <= FRAME_COUNT; frame++) {
        if (atomic_load(&g_stop)) break;
        write_one_frame(frame);
    }

    if (!atomic_load(&g_stop)) {
        char vals[4096];
        size_t off = 0;
        off += (size_t)snprintf(vals + off, sizeof(vals) - off, "[");
        for (int f = 0; f < FRAME_COUNT; f++) {
            off += (size_t)snprintf(vals + off, sizeof(vals) - off, "%s%s",
                                    f ? "," : "", g_book[f].token);
        }
        snprintf(vals + off, sizeof(vals) - off, "]");
        emitf("{\"event\":\"frames_complete\",\"completed\":[1,2,3,4,5,6,7,8],"
              "\"values\":%s,\"sampler_tid\":%d,\"t_ns\":%lld}",
              vals, (int)st, now_ns());
    }
    return NULL;
}

/* ---------------- 快照子进程：收集帧 + 写文件 ---------------- */

typedef struct {
    int frame;
    char token[TOKEN_MAX];
} SnapEntry;

/* raw 路径：调用方已持有 g_book_lock，收集所有已提交帧 */
static int collect_locked(SnapEntry *out, int max) {
    int n = 0;
    for (int f = 0; f < FRAME_COUNT && n < max; f++) {
        FrameSlot *s = &g_book[f];
        if (s->committed) {
            out[n].frame = f + 1;
            copy_token(out[n].token, sizeof(out[n].token), s->token);
            n++;
        }
    }
    return n;
}

/* escort 路径：无锁 seqlock 重读稳定已发布前缀；改写中的奇数序号槽跳过 */
static int collect_seqlock(SnapEntry *out, int max) {
    int n = 0;
    for (int f = 0; f < FRAME_COUNT && n < max; f++) {
        FrameSlot *s = &g_book[f];
        for (int retry = 0; retry < 200; retry++) {
            uint64_t seq1 = atomic_load(&s->seq);
            if (seq1 & 1ULL) break; /* 正在改写，本帧不进护航快照 */
            char tmp[TOKEN_MAX];
            memcpy(tmp, s->token, sizeof(tmp));
            uint64_t seq2 = atomic_load(&s->seq);
            if (seq1 == seq2 && !(seq2 & 1ULL) && s->committed) {
                out[n].frame = f + 1;
                copy_token(out[n].token, sizeof(out[n].token), tmp);
                n++;
                break;
            }
            /* 序号在读取期间变化，重试 */
        }
    }
    return n;
}

/* 把快照 JSON 直接用低级 IO 写出（子进程内不依赖 stdio 锁状态） */
static int write_snapshot_file(const char *out_path, const char *mode,
                              const char *attempt_id, pid_t parent_pid,
                              pid_t child_pid, const SnapEntry *entries, int n) {
    char buf[JSON_BUF_SIZE];
    size_t off = 0;
    off += (size_t)snprintf(
        buf + off, sizeof(buf) - off,
        "{\"format\":\"frame-book-snapshot-v1\",\"mode\":\"%s\","
        "\"attempt_id\":\"%s\",\"parent_pid\":%d,\"child_pid\":%d,"
        "\"committed_count\":%d,\"frames\":[",
        mode, attempt_id, (int)parent_pid, (int)child_pid, n);
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(buf + off, sizeof(buf) - off,
                                "%s{\"frame\":%d,\"value\":%s}",
                                i ? "," : "", entries[i].frame,
                                entries[i].token);
        if (off >= sizeof(buf) - 64) break;
    }
    snprintf(buf + off, sizeof(buf) - off, "],\"t_ns\":%lld}\n", now_ns());

    int fd = open(out_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    size_t total = strlen(buf);
    size_t written = 0;
    while (written < total) {
        ssize_t w = write(fd, buf + written, total - written);
        if (w < 0) {
            if (errno == EINTR) continue;
            close(fd);
            return -1;
        }
        written += (size_t)w;
    }
    if (close(fd) != 0) return -1;
    return 0;
}

/* 快照子进程入口（fork 返回 0 后执行）；不返回，最终 _exit */
static void snapshot_child_main(const char *mode, const char *out_path,
                                const char *attempt_id) {
    /* 子进程只保留 fork 调用线程；把协议 stdout/stderr 重定向到 /dev/null，
       避免子进程的任何输出污染父进程的 JSON Lines 流。 */
    int devnull = open("/dev/null", O_WRONLY);
    if (devnull >= 0) {
        dup2(devnull, STDOUT_FILENO);
        dup2(devnull, STDERR_FILENO);
        if (devnull > STDERR_FILENO) close(devnull);
    }

    pid_t parent_pid = getppid();
    pid_t child_pid = getpid();
    SnapEntry entries[FRAME_COUNT];
    int n = 0;
    int rc = 0;

    if (strcmp(mode, "escort") == 0) {
        /* 护航模式：无锁读已发布前缀，不等第 4 帧恢复，也不碰帧簿锁 */
        n = collect_seqlock(entries, FRAME_COUNT);
        rc = write_snapshot_file(out_path, "escort", attempt_id, parent_pid,
                                 child_pid, entries, n);
    } else {
        /* 按原样(raw)：走与正常快照完全相同的加锁路径。
         * 若采样线程正持锁改写第 4 帧且已在挂起，这里永久阻塞 —— 复现卡死。 */
        pthread_mutex_lock(&g_book_lock);
        n = collect_locked(entries, FRAME_COUNT);
        rc = write_snapshot_file(out_path, "raw", attempt_id, parent_pid,
                                 child_pid, entries, n);
        pthread_mutex_unlock(&g_book_lock);
    }
    _exit(rc == 0 ? 0 : 1);
}

/* ---------------- 快照命令（主控制线程执行 fork） ---------------- */

static void handle_snapshot(const char *line) {
    char attempt_id[64] = {0};
    char mode[24] = {0};
    char out_path[1024] = {0};
    if (json_string_field(line, "attempt_id", attempt_id, sizeof(attempt_id)) != 0
        || !safe_attempt_id(attempt_id)) {
        emitf("{\"event\":\"snapshot_failed\",\"reason\":\"bad attempt_id\","
              "\"t_ns\":%lld}", now_ns());
        return;
    }
    if (json_string_field(line, "mode", mode, sizeof(mode)) != 0) {
        snprintf(mode, sizeof(mode), "raw");
    }
    if (strcmp(mode, "asis") == 0 || strcmp(mode, "as_is") == 0 ||
        strcmp(mode, "original") == 0)
        snprintf(mode, sizeof(mode), "raw");
    if (strcmp(mode, "guard") == 0 || strcmp(mode, "convoy") == 0 ||
        strcmp(mode, "safe") == 0)
        snprintf(mode, sizeof(mode), "escort");
    if (strcmp(mode, "raw") != 0 && strcmp(mode, "escort") != 0) {
        emitf("{\"event\":\"snapshot_failed\",\"attempt_id\":\"%s\","
              "\"reason\":\"unknown mode\",\"mode\":\"%s\",\"t_ns\":%lld}",
              attempt_id, mode, now_ns());
        return;
    }
    if (json_string_field(line, "out", out_path, sizeof(out_path)) != 0 ||
        !out_path[0]) {
        emitf("{\"event\":\"snapshot_failed\",\"attempt_id\":\"%s\","
              "\"reason\":\"missing out path\",\"t_ns\":%lld}",
              attempt_id, now_ns());
        return;
    }

    pid_t parent_pid = getpid();
    pid_t child = fork();
    if (child < 0) {
        emitf("{\"event\":\"snapshot_failed\",\"attempt_id\":\"%s\","
              "\"reason\":\"fork failed\",\"errno\":%d,\"error\":\"%s\","
              "\"t_ns\":%lld}",
              attempt_id, errno, strerror(errno), now_ns());
        return;
    }
    if (child == 0) {
        snapshot_child_main(mode, out_path, attempt_id);
        /* 不可达 */
        _exit(127);
    }

    /* 父进程：登记子进程，立即回报 spawned（不阻塞命令循环） */
    if (g_child_count < MAX_CHILDREN) {
        SnapshotChild *c = &g_children[g_child_count++];
        c->pid = child;
        snprintf(c->attempt_id, sizeof(c->attempt_id), "%s", attempt_id);
        c->reaped = 0;
        c->exit_code = -1;
        c->signaled = 0;
    }
    emitf("{\"event\":\"snapshot_spawned\",\"attempt_id\":\"%s\",\"mode\":\"%s\","
          "\"parent_pid\":%d,\"child_pid\":%d,\"out\":\"%s\",\"t_ns\":%lld}",
          attempt_id, mode, (int)parent_pid, (int)child, out_path, now_ns());
}

/* 主循环每轮 WNOHANG 回收快照子进程，避免僵尸 */
static void reap_children(void) {
    for (int i = 0; i < g_child_count; i++) {
        SnapshotChild *c = &g_children[i];
        if (c->reaped) continue;
        int status = 0;
        pid_t r = waitpid(c->pid, &status, WNOHANG);
        if (r == c->pid) {
            c->reaped = 1;
            if (WIFEXITED(status)) {
                c->exit_code = WEXITSTATUS(status);
            } else if (WIFSIGNALED(status)) {
                c->signaled = WTERMSIG(status);
            }
            emitf("{\"event\":\"snapshot_exited\",\"attempt_id\":\"%s\","
                  "\"child_pid\":%d,\"reaped\":true,\"exit_code\":%d,"
                  "\"signaled\":%d,\"t_ns\":%lld}",
                  c->attempt_id, (int)c->pid, c->exit_code, c->signaled,
                  now_ns());
        }
    }
}

/* ---------------- 命令分发 ---------------- */

static void handle_command(const char *line) {
    char cmd[32] = {0};
    if (json_string_field(line, "cmd", cmd, sizeof(cmd)) != 0) {
        emitf("{\"event\":\"error\",\"reason\":\"missing cmd\",\"t_ns\":%lld}",
              now_ns());
        return;
    }
    if (strcmp(cmd, "snapshot") == 0) {
        handle_snapshot(line);
    } else if (strcmp(cmd, "release") == 0 || strcmp(cmd, "resume") == 0) {
        gate_release();
        emitf("{\"event\":\"gate_released\",\"t_ns\":%lld}", now_ns());
    } else if (strcmp(cmd, "status") == 0) {
        emitf("{\"event\":\"status\",\"pid\":%d,\"sampler_tid\":%d,"
              "\"suspend_after\":%d,\"suspend_mid\":%d,\"gate_open\":%d,"
              "\"stop\":%d,\"t_ns\":%lld}",
              (int)getpid(), (int)atomic_load(&g_sampler_tid), g_suspend_after,
              g_suspend_mid, g_gate_open, (int)atomic_load(&g_stop), now_ns());
    } else if (strcmp(cmd, "shutdown") == 0) {
        atomic_store(&g_stop, 1);
        gate_release(); /* 放行可能正停车的采样线程，使其能 join */
        emitf("{\"event\":\"shutdown_received\",\"t_ns\":%lld}", now_ns());
    } else {
        emitf("{\"event\":\"error\",\"reason\":\"unknown command\",\"cmd\":\"%s\","
              "\"t_ns\":%lld}",
              cmd, now_ns());
    }
}

static void on_signal(int sig) {
    (void)sig;
    atomic_store(&g_stop, 1);
}

static void print_usage(FILE *out) {
    fprintf(out,
            "usage: frame_book [--values-file PATH] [--suspend-after N] "
            "[--suspend-mid N] [--frame-ms N]\n"
            "  --values-file  8 lines, each a JSON value token (default 1..8)\n"
            "  --suspend-after N  park after frame N is written (default 2, 0=off)\n"
            "  --suspend-mid N   park mid-rewrite of frame N while holding the\n"
            "                    book lock (default 4, 0=off)\n"
            "  --frame-ms N      simulated per-frame work (default 10)\n");
}

/* ---------------- 入口：主线程即控制线程 ---------------- */

int main(int argc, char **argv) {
    const char *values_file = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            print_usage(stdout);
            return 0;
        } else if (strcmp(argv[i], "--values-file") == 0 && i + 1 < argc) {
            values_file = argv[++i];
        } else if (strcmp(argv[i], "--suspend-after") == 0 && i + 1 < argc) {
            g_suspend_after = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--suspend-mid") == 0 && i + 1 < argc) {
            g_suspend_mid = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--frame-ms") == 0 && i + 1 < argc) {
            g_frame_ms = atoi(argv[++i]);
        } else {
            fprintf(stderr, "[frame_book] unknown or incomplete argument: %s\n",
                    argv[i]);
            print_usage(stderr);
            return 2;
        }
    }
    if (g_suspend_after < 0 || g_suspend_mid < 0 || g_frame_ms < 1) {
        fprintf(stderr, "[frame_book] invalid suspension/frame parameters\n");
        return 2;
    }

    if (values_file) {
        if (load_values_file(values_file) != 0) return 1;
    } else {
        load_default_values();
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    pid_t main_tid = my_tid();
    emitf("{\"event\":\"started\",\"program\":\"frame_book_sample\","
          "\"version\":\"2.0.0\",\"pid\":%d,\"main_tid\":%d,"
          "\"suspend_after\":%d,\"suspend_mid\":%d,\"frame_ms\":%d,"
          "\"values_file\":\"%s\",\"t_ns\":%lld}",
          (int)getpid(), (int)main_tid, g_suspend_after, g_suspend_mid,
          g_frame_ms, values_file ? values_file : "", now_ns());

    pthread_t sampler;
    int rc = pthread_create(&sampler, NULL, sampler_main, NULL);
    if (rc != 0) {
        fprintf(stderr, "[frame_book] pthread_create(sampler) failed: %s\n",
                strerror(rc));
        return 1;
    }

    char rbuf[4096];
    char linebuf[8192];
    size_t llen = 0;

    while (!atomic_load(&g_stop)) {
        struct pollfd pfd;
        pfd.fd = STDIN_FILENO;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int pr = poll(&pfd, 1, 50);
        if (pr < 0) {
            if (errno == EINTR) {
                reap_children();
                continue;
            }
            fprintf(stderr, "[frame_book] poll failed: %s\n", strerror(errno));
            break;
        }
        reap_children();
        if (pr == 0) continue;

        ssize_t r = read(STDIN_FILENO, rbuf, sizeof(rbuf));
        if (r < 0) {
            if (errno == EINTR) continue;
            fprintf(stderr, "[frame_book] read stdin failed: %s\n",
                    strerror(errno));
            break;
        }
        if (r == 0) break; /* EOF → 收尾 */

        for (ssize_t i = 0; i < r; i++) {
            char ch = rbuf[i];
            if (ch == '\n') {
                linebuf[llen] = '\0';
                if (llen > 0) handle_command(linebuf);
                llen = 0;
            } else if (ch != '\r' && llen + 1 < sizeof(linebuf)) {
                linebuf[llen++] = ch;
            }
        }
        reap_children();
    }

    atomic_store(&g_stop, 1);
    gate_release();
    pthread_join(sampler, NULL);
    reap_children();

    emitf("{\"event\":\"bye\",\"exit_code\":0,\"t_ns\":%lld}", now_ns());
    return 0;
}

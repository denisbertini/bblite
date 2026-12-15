// bblite - daemonless, user-space checkpoint staging via LD_PRELOAD (v0).
//
// Absorb declared checkpoint files on a node-local staging tier (RAM tmpfs
// by default), drain them asynchronously to the shared store with
// commit-by-rename, pace with a staging watermark, and guarantee that
// everything is durable on the store before the process exits (the
// drain-at-exit commit barrier - the semantic anchor of the whole design).
//
// Semantics contract (v0):
//   * Files under BBLITE_STORE whose basename matches BBLITE_PATTERN are
//     transparently redirected to BBLITE_STAGING_DIR; everything else is a
//     pure passthrough. Default (BBLITE unset) = 100% passthrough.
//   * close() returns after the local spill; the drain runs on worker lanes.
//   * fsync()/fdatasync() are a real durability barrier for that file: they
//     block until the bytes are on the store (fdatasync'd, renamed into
//     place, directory fsync'd).
//   * reads of a staged file (open O_RDONLY / stat) are served from staging
//     and see the latest bytes even before the drain.
//   * unlink()/rename() of staged files are tracked (tombstone / redirect).
//   * Process exit drains everything outstanding (destructor commit barrier).
//   * O_DIRECT on a staged file is accepted and staged buffered (the O_DIRECT
//     hint targets a cache the staging tier does not use; ROMIO's direct
//     probe therefore stages instead of bypassing bblite).
//   * NOT staged (passthrough + warning once): O_TMPFILE,
//     dirfd-relative opens, rename onto a path outside the store.
//   * After fork() the child disables staging (drain workers do not exist).
//
// Threading model (v0): one global mutex over the fd/file tables; per-fd
// serialized writers (the MPI-rank case). Multi-threaded writers of the same
// fd are not the target and only need to not crash.
//
// LD_PRELOAD INIT TRAP (learned the hard way by v0-alpha): a
// __attribute__((constructor)) runs BEFORE this translation unit's ordinary
// dynamic initializers - any file-scope std::mutex/map/thread/Config object
// is still unconstructed when the constructor executes, and its later
// dynamic init CLOBBERS everything. Hence: one POD global pointer (G), all
// non-trivial state allocated inside a first-use function-local static
// (magic static = runtime init, thread-safe, immune to init-order).
//
// bblite - daemonless user-space burst buffer for HPC checkpoints
// Copyright (C) 2026 The bblite contributors
// SPDX-License-Identifier: GPL-3.0-or-later
//
// This program is free software: you can redistribute it and/or modify it
// under the terms of the GNU General Public License as published by the
// Free Software Foundation, either version 3 of the License, or (at your
// option) any later version. See LICENSE, or <https://www.gnu.org/licenses/>.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <dlfcn.h>
#include <fcntl.h>
#include <fnmatch.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/vfs.h>  // statfs + f_type/TMPFS_MAGIC (glibc's statvfs lacks it)
#ifndef TMPFS_MAGIC
#define TMPFS_MAGIC 0x01021994L
#endif
#include <dirent.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {

// ------------------------------------------------------------------ libc ---
struct RealApi {
    int (*open)(const char*, int, mode_t);
    int (*open64)(const char*, int, mode_t);
    int (*openat)(int, const char*, int, mode_t);
    int (*openat64)(int, const char*, int, mode_t);
    int (*creat)(const char*, mode_t);
    ssize_t (*write)(int, const void*, size_t);
    ssize_t (*pwrite)(int, const void*, size_t, off_t);
    ssize_t (*read)(int, void*, size_t);
    ssize_t (*pread)(int, void*, size_t, off_t);
    off_t (*lseek)(int, off_t, int);
    int (*close)(int);
    int (*dup)(int);
    int (*fsync)(int);
    int (*fdatasync)(int);
    int (*unlink)(const char*);
    int (*rename)(const char*, const char*);
    int (*mkdir)(const char*, mode_t);
    int (*stat)(const char*, struct stat*);
    int (*lstat)(const char*, struct stat*);
    int (*fstat)(int, struct stat*);
    FILE* (*fopen)(const char*, const char*);
    FILE* (*fopen64)(const char*, const char*);
    int (*fclose)(FILE*);
    int (*ftruncate)(int, off_t);
    DIR* (*opendir)(const char*);
    struct dirent* (*readdir)(DIR*);
    int (*closedir)(DIR*);
    // MPI entry points, resolved only when an MPI library is present.
    // The PMPI_* profiling entry points when exported (MPICH family),
    // otherwise the real MPI_* (Open MPI: MPI_* IS the profiling base).
    void* pmpiBarrier;
    void* pmpiFileClose;
    void* pmpiFinalize;
    bool mpiCommIsPtr; // Open MPI: MPI_Comm is a pointer; MPICH: int
};
RealApi* R = nullptr; // POD pointer; calloc'd at first use (no dynamic init)

// ------------------------------------------------------------------ state ---
struct Config {
    bool enabled = false;
    std::string store;                    // absolute prefix to stage under
    std::string stageDir;                 // node-local staging root
    std::vector<std::string> patterns;    // basename glob(s), space-separated
    int watermarkPct = 80;                // backpressure threshold on stage fs
    int lanes = 4;                        // drain worker threads
    bool verbose = false;
    bool mpiSync = false;                 // PMPI rendezvous interpose (v1)
    std::string statsPath;                // BBLITE_STATS: dump <path>.<pid>.json at exit
    int retryLimit = 8;                   // failed-drain retries per file before permanent
    bool logMode = false;                 // BBLITE_LOGMODE: per-writer sparse parts + merge
    bool probe = false;                   // BBLITE_PROBE: measure store, auto-size lanes
    bool fetch = false;                   // BBLITE_FETCH: read snapshots (fetch = drain in reverse)
    std::vector<std::string> fetchPatterns; // BBLITE_FETCH_PATTERN (default: BBLITE_PATTERN)
    long long stageMaxBytes = 0;          // BBLITE_STAGE_MAX_BYTES: tier budget
                                          // (pressure denominator; 0 = auto)
};

// Observable decisions: the envelope is the product, so every one of them
// gets a counter, exported per process as JSON (money-experiment fuel).
struct Counters {
    std::atomic<uint64_t> filesStaged{0};
    std::atomic<uint64_t> filesPublished{0};   // atomic renames (incl. re-publish)
    std::atomic<uint64_t> bytesPublished{0};   // sum over published images (re-publish counts)
    std::atomic<uint64_t> drainFailures{0};
    std::atomic<uint64_t> watermarkWaits{0};   // admissions delayed by backpressure
    std::atomic<uint64_t> commitBarriers{0};   // drainAllAndWait invocations
    std::atomic<uint64_t> fetches{0};          // node-local snapshots created
    std::atomic<uint64_t> bytesFetched{0};     // bytes copied store -> snapshot
    std::atomic<uint64_t> fetchHits{0};        // opens attached to an existing snapshot
    std::atomic<uint64_t> fetchFallbacks{0};   // fetch problem -> read served from store
    std::atomic<uint64_t> snapshotsEvicted{0}; // read cache yielded to the watermark
    std::atomic<uint64_t> capacityPassthroughs{0}; // new checkpoints written direct: tier at pressure
};

struct Entry {
    std::string finalPath;                // absolute path on the store
    std::string stagePath;                // current path on the staging tier
    int stageFd = -1;                     // private fd, survives app renames
    int refs = 0;                         // app-visible fds
    uint64_t copied = 0;                  // bytes durably renamed to store
    bool published = false;               // a final image exists on the store
    bool queued = false;
    bool tombstone = false;               // unlinked before drain completed
    unsigned retries = 0;                 // failed drain attempts
    bool permFailed = false;              // retry budget exhausted (loud!)
    int lastErr = 0;                      // errno of the last failed attempt
};
using EntryPtr = std::shared_ptr<Entry>;

// v2 prototype per-writer staging unit (see State::logFdMap comment).
struct LogEnt {
    std::string finalPath;                // logical file on the store
    std::string partPath;                 // this process's sparse part file
    int partFd = -1;                      // private fd (kept past app-close)
};
using LogEntPtr = std::shared_ptr<LogEnt>;

struct State {
    Config cfg;
    Counters cnt;
    // ---- v2 prototype: multi-writer sparse parts (BBLITE_LOGMODE=1) ----
    // Each process writes its OWN sparse part-file at NATIVE offsets, so
    // every byte path works (PLT calls, versioned-libc calls, aio, mmap):
    // the fd-inode trick again, no record format that a bypassing writer
    // could corrupt. The commit rendezvous merges all parts of one logical
    // file into the published image. See mergeAllLogs().
    std::unordered_map<int, LogEntPtr> logFdMap;                       // app fd
    std::unordered_map<std::string, std::vector<LogEntPtr>> logByFinal;
    std::mutex mtx;                       // guards everything below
    std::condition_variable cv;
    std::deque<EntryPtr> queue;
    std::unordered_map<int, EntryPtr> fdMap;   // app fd -> entry
    std::unordered_map<std::string, EntryPtr> byFinal;
    std::unordered_map<FILE*, int> ourFile;    // fdopen'd FILE* -> app fd
    std::atomic<bool> stop{false};
    std::atomic<bool> stopProbe{false};
    std::atomic<int> live{0};             // workers currently inside a drain
    std::atomic<int> permFailed{0};       // files whose retry budget is gone
    std::atomic<uint64_t> seq{0};
    std::vector<std::thread> workers;
    std::atomic<bool> wmWarned{false};
    std::atomic<bool> directWarned{false};
    std::atomic<bool> escapeWarned{false};
    std::atomic<bool> denyWarned{false};
    std::atomic<bool> enospcWarned{false};
};
State* G = nullptr; // POD: zero-initialized, no dynamic init required

// -------------------------------------------------------------- utilities ---
void logMsg(const char* fmt, ...)
{
    if (G == nullptr || !G->cfg.verbose)
        return;
    fprintf(stderr, "bblite[%d]: ", (int)getpid());
    va_list ap;
    va_start(ap, fmt);
    vfprintf(stderr, fmt, ap);
    va_end(ap);
}

std::string normalize(const std::string& p)
{
    std::string out;
    bool prevSlash = false;
    for (char ch : p)
    {
        if (ch == '/')
        {
            if (prevSlash)
                continue;
            prevSlash = true;
        }
        else
            prevSlash = false;
        out += ch;
    }
    if (out.size() > 1 && out.back() == '/')
        out.pop_back();
    return out;
}

// v0: absolute or cwd-relative paths only; true dirfd-relative -> passthrough.
std::string absPath(int dirfd, const char* path)
{
    if (path == nullptr || path[0] == 0)
        return "";
    if (path[0] == '/')
        return normalize(path);
    if (dirfd != AT_FDCWD)
        return "";
    char cwd[PATH_MAX];
    if (getcwd(cwd, sizeof cwd) == nullptr)
        return "";
    return normalize(std::string(cwd) + "/" + path);
}

bool underStore(const std::string& abs)
{
    return !G->cfg.store.empty() && abs.size() > G->cfg.store.size() + 1 &&
           abs.compare(0, G->cfg.store.size(), G->cfg.store) == 0 &&
           abs[G->cfg.store.size()] == '/';
}

bool basenameMatches(const std::string& abs)
{
    const std::string base = abs.substr(abs.rfind('/') + 1);
    for (const auto& p : G->cfg.patterns)
        if (fnmatch(p.c_str(), base.c_str(), 0) == 0)
            return true;
    return false;
}

int mkdirP(const std::string& dir)
{
    size_t pos = 1;
    for (;;)
    {
        size_t slash = dir.find('/', pos);
        std::string sub = (slash == std::string::npos) ? dir : dir.substr(0, slash);
        if (R->mkdir(sub.c_str(), 0777) != 0 && errno != EEXIST)
            return -1;
        if (slash == std::string::npos)
            return 0;
        pos = slash + 1;
    }
}

void fsyncDirOf(const std::string& path)
{
    size_t slash = path.rfind('/');
    if (slash == std::string::npos || slash == 0)
        return;
    int fd = R->open(path.substr(0, slash).c_str(), O_RDONLY, 0);
    if (fd >= 0)
    {
        R->fsync(fd);
        R->close(fd);
    }
}

// stageUsagePct(): tier filesystem usage percent (same math as the
// watermark: currency of the tier, not dd floors).
int stageUsagePct()
{
    struct statvfs vfs;
    if (statvfs(G->cfg.stageDir.c_str(), &vfs) != 0)
        return 0;
    const unsigned long long total = (unsigned long long)vfs.f_blocks * vfs.f_frsize;
    const unsigned long long avail = (unsigned long long)vfs.f_bavail * vfs.f_frsize;
    return total ? (int)(100ull * (total - avail) / total) : 0;
}

long long readNumFile(const char* path)
{ // small sysfs/procfile scalar; -1 when unreadable. R-> table: the shim
   // must never route its own diagnostics through its interposers.
    const int fd = R->open(path, O_RDONLY, 0);
    if (fd < 0)
        return -1;
    char buf[64];
    const ssize_t n = R->read(fd, buf, sizeof buf - 1);
    R->close(fd);
    if (n <= 0)
        return -1;
    buf[n] = 0;
    if (strstr(buf, "max")) // cgroup v2 "no limit"
        return -1;
    return strtoll(buf, nullptr, 10);
}

// The pressure that actually decides admission (see block comment above).
int stagePressurePct()
{
    int pct = stageUsagePct();
    struct statvfs vfs;
    if (statvfs(G->cfg.stageDir.c_str(), &vfs) != 0)
        return pct;
    if (G->cfg.stageMaxBytes > 0)
    {
        const long long used =
            (long long)(vfs.f_blocks - vfs.f_bavail) * (long long)vfs.f_frsize;
        const long long p = 100ll * used / G->cfg.stageMaxBytes;
        pct = std::max(pct, (int)std::min<long long>(100, p));
        return pct;
    }
    // TMPFS check must use statfs: struct statvfs (POSIX) has NO f_type in
    // glibc -- the field lives in struct statfs (sys/vfs.h). Caught by the
    // EL9/gcc-15 image build; the laptop lib predates this code entirely.
    struct statfs sfs;
    if (statfs(G->cfg.stageDir.c_str(), &sfs) == 0 && sfs.f_type == (long)TMPFS_MAGIC)
    {
        long long lim = readNumFile("/sys/fs/cgroup/memory.max");
        long long cur = readNumFile("/sys/fs/cgroup/memory.current");
        if (lim <= 0 || cur < 0) // cgroup v1 fallback
        {
            lim = readNumFile("/sys/fs/cgroup/memory/memory.limit_in_bytes");
            cur = readNumFile("/sys/fs/cgroup/memory/memory.usage_in_bytes");
        }
        if (lim > 0 && lim < (1LL << 60) && cur >= 0)
            pct = std::max(pct, (int)std::min<long long>(100, 100 * cur / lim));
    }
    return pct;
}

// Blocks the *app writer* while staging sits at/above the watermark and
// drains are pending: the backpressure edge of the envelope. Bounded
// (worst case ~30 s). Returns FALSE when pressure persisted: the caller
// must then write the new checkpoint DIRECTLY to the store (passthrough).
// The old doctrine ("allow growth with a warning") is withdrawn: on a
// tmpfs tier growth under pressure means ENOSPC mid-checkpoint or a
// cgroup OOM kill - the exact failure bbstage's operations paid for.
// Passthrough degrades to the no-bblite baseline: correct, just
// unprotected. Never deadlocks, never OOMs, never fails silently.
bool watermarkWait()
{
    if (G->cfg.watermarkPct >= 100)
        return true;
    for (int spin = 0; spin < 300; ++spin)
    {
        const int pct = stagePressurePct();
        if (pct < G->cfg.watermarkPct)
            return true;
        bool busy;
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            busy = !G->queue.empty() || G->live.load() > 0;
        }
        if (!busy)
        {
            if (!G->wmWarned.exchange(true))
                fprintf(stderr,
                        "bblite[%d]: WARNING staging at %d%% >= watermark %d%% with nothing "
                        "drainable pending; new checkpoints go DIRECT to the store "
                        "(grow the tier, set BBLITE_STAGE_MAX_BYTES, or use an NVMe tier)\n",
                        (int)getpid(), pct, G->cfg.watermarkPct);
            return false;
        }
        logMsg("watermark backpressure: staging at %d%%, waiting for drain\n", pct);
        G->cnt.watermarkWaits.fetch_add(1);
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return false // 30 s of pressure: passthrough, not OOM
        ;
}

// ------------------------------------------------------------------- drain ---
// Caller holds G->mtx. Copy staged bytes [from, size) to the store under a
// temp name, fdatasync, rename into place, fsync dir: the metadata-friendly
// atomic publish. Updates e.copied on success.
bool copyRange(Entry& e, uint64_t from, uint64_t size)
{
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s.bblite-tmp.%d.%llu", e.finalPath.c_str(), (int)getpid(),
             (unsigned long long)G->seq.fetch_add(1));
    const size_t slash = e.finalPath.rfind('/');
    if (slash != std::string::npos && mkdirP(e.finalPath.substr(0, slash)) != 0)
    {
        e.lastErr = errno ? errno : EIO;
        logMsg("cannot create store dir for %s (%s)\n", e.finalPath.c_str(),
               strerror(e.lastErr));
        return false;
    }
    int out = R->open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out < 0)
    {
        e.lastErr = errno ? errno : EIO;
        logMsg("cannot open %s (%s)\n", tmp, strerror(e.lastErr));
        return false;
    }
    static const size_t CHUNK = 8u << 20;
    std::vector<char> buf(CHUNK);
    uint64_t off = from;
    bool ok = true;
    while (off < size)
    {
        const size_t want = (size_t)std::min<uint64_t>(CHUNK, size - off);
        ssize_t got = R->pread(e.stageFd, buf.data(), want, (off_t)off);
        if (got <= 0)
        {
            ok = false;
            break;
        }
        ssize_t put = 0;
        while (put < got)
        {
            ssize_t w = R->pwrite(out, buf.data() + put, (size_t)(got - put), (off_t)(off + put));
            if (w <= 0)
                break;
            put += w;
        }
        if (put < got)
        {
            ok = false;
            break;
        }
        off += (uint64_t)got;
    }
    if (ok && R->fdatasync(out) != 0)
        ok = false;
    R->close(out);
    if (ok && R->rename(tmp, e.finalPath.c_str()) != 0)
        ok = false;
    if (ok)
        fsyncDirOf(e.finalPath);
    if (!ok)
    {
        const int err = errno ? errno : EIO; // capture before unlink clobbers it
        R->unlink(tmp);
        G->cnt.drainFailures.fetch_add(1);
        e.lastErr = err;
        // Per-attempt noise belongs to verbose; the loud report is the
        // FINAL failure in the worker once the retry budget is gone.
        logMsg("drain attempt on %s failed (%s)\n", e.finalPath.c_str(), strerror(err));
        return false;
    }
    e.copied = size;
    e.published = true;
    G->cnt.filesPublished.fetch_add(1);
    G->cnt.bytesPublished.fetch_add(size);
    return true;
}

bool drainEntry(Entry& e)
{
    for (;;)
    {
        // Staging fd already released (drain-completion cleanup, slot-reuse
        // reset): a published entry is done by definition; an unpublished
        // one lost its data - let the retry ladder turn that into a loud
        // failure, never a silent success.
        if (e.stageFd < 0)
            return e.published;
        struct stat st;
        if (R->fstat(e.stageFd, &st) != 0)
        {
            e.lastErr = errno ? errno : EIO;
            return false;
        }
        // Equality, not >=: a file that SHRANK since its publish (app
        // ftruncate) must be re-published, or the store keeps the oversized
        // stale image. The published flag covers the zero-size checkpoint.
        if (e.published && e.copied == (uint64_t)st.st_size)
            return true;
        // ALWAYS publish the full staged image, never a tail slice: the tmp
        // file would carry a hole over the already-published prefix and the
        // rename would clobber it with zeros (found by the split smoke test;
        // the fsync-then-continue pattern is what checkpoint libraries do).
        // Incremental drain returns with the log-structured v2 design.
        if (!copyRange(e, 0, (uint64_t)st.st_size))
            return false;
    }
}

void enqueueLocked(const EntryPtr& e)
{
    if (e->queued || e->tombstone || e->stageFd < 0)
        return;
    G->queue.push_back(e);
    e->queued = true;
    G->cv.notify_one();
}

void workerLoop()
{
    for (;;)
    {
        EntryPtr e;
        {
            std::unique_lock<std::mutex> lk(G->mtx);
            G->cv.wait(lk, [] { return G->stop.load() || !G->queue.empty(); });
            if (G->queue.empty())
                return; // stop requested and queue drained
            e = G->queue.front();
            G->queue.pop_front();
            e->queued = false;
            G->live.fetch_add(1);
        }
        bool ok = true;
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            if (!e->tombstone)
                ok = drainEntry(*e);
        }
        if (!ok)
        {
            // Retry policy: exponential backoff (200 ms .. 3.2 s), bounded
            // budget (BBLITE_RETRY_LIMIT). Exhaustion is PERMANENT and LOUD:
            // the file stays staged, the commit barrier reports failure, and
            // the exit path converts it to exit code 70. Silent loss is the
            // one outcome this design refuses.
            const int backoff =
                std::min(3200, (int)(200u << std::min<unsigned>(e->retries, 4u)));
            std::this_thread::sleep_for(std::chrono::milliseconds(backoff));
            std::lock_guard<std::mutex> lk(G->mtx);
            ++e->retries;
            if (e->retries <= (unsigned)G->cfg.retryLimit && !e->tombstone)
            {
                logMsg("retry %u for %s (%s)\n", e->retries, e->finalPath.c_str(),
                       strerror(e->lastErr));
                G->queue.push_back(e); // requeue while still counted live
                e->queued = true;
                G->cv.notify_one();
            }
            else if (!e->permFailed && !e->tombstone)
            {
                e->permFailed = true;
                G->permFailed.fetch_add(1);
                fprintf(stderr,
                        "bblite[%d]: FINAL FAILURE draining %s after %u retries: %s -- "
                        "data stays staged; commit points will report failure\n",
                        (int)getpid(), e->finalPath.c_str(), e->retries,
                        strerror(e->lastErr));
            }
            G->live.fetch_sub(1);
            G->cv.notify_all();
            continue;
        }
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            G->live.fetch_sub(1);
            struct stat st;
            const uint64_t sz =
                (e->stageFd >= 0 && R->fstat(e->stageFd, &st) == 0) ? (uint64_t)st.st_size : 0;
            if (e->refs == 0 && !e->tombstone && e->stageFd >= 0 && e->published &&
                e->copied >= sz)
            {
                R->close(e->stageFd);
                e->stageFd = -1;
                R->unlink(e->stagePath.c_str());
                auto it = G->byFinal.find(e->finalPath);
                if (it != G->byFinal.end() && it->second == e)
                    G->byFinal.erase(it);
                logMsg("drained + freed %s (%llu bytes)\n", e->finalPath.c_str(),
                       (unsigned long long)sz);
            }
            G->cv.notify_all();
        }
    }
}

// ------------------------------------------------------------------ probe ---
// BBLITE_PROBE=1 (bbstage's probe discipline in miniature): measure the
// store's BUFFERED currency (never dd oflag=direct floors - they lie by
// ~25x, DESIGN 3) with one fsync-terminated stream, then four concurrent
// ones, and grow the drain pool to the observed scaling factor. Runs on
// one process per node (local rank 0) so a 1000-rank start does not turn
// init into a store assault. Opt-in; probe files are hidden dot-files,
// unlinked on completion (a crash may leave litter, never corruption).
bool isLocalRank0()
{
    const char* v = getenv("SLURM_LOCALID");
    if (v)
        return atoi(v) == 0;
    v = getenv("PMI_LOCAL_RANK");
    if (v)
        return atoi(v) == 0;
    v = getenv("OMPI_COMM_WORLD_LOCAL_RANK");
    if (v)
        return atoi(v) == 0;
    return true; // standalone process
}

double probePhase(int streams)
{ // buffered MiB/s, fsync-terminated; wall-clock over concurrent writers
    const size_t CHUNK = 4u << 20;
    const int CHUNKS = 6; // 24 MiB per stream
    std::vector<std::thread> ts;
    const auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < streams; ++i)
        ts.emplace_back([i] {
            char p[PATH_MAX];
            snprintf(p, sizeof p, "%s/.bblite-probe.%d.%d", G->cfg.store.c_str(),
                     (int)getpid(), i);
            R->unlink(p); // own stale litter from an earlier crash
            const int fd = R->open(p, O_RDWR | O_CREAT | O_TRUNC, 0644);
            if (fd < 0)
                return;
            std::vector<char> b(CHUNK, 7);
            for (int c = 0; c < CHUNKS && !G->stopProbe.load(); ++c)
            {
                ssize_t put = 0;
                while (put < (ssize_t)CHUNK)
                {
                    const ssize_t w = R->write(fd, b.data() + put, CHUNK - put);
                    if (w <= 0)
                        break;
                    put += w;
                }
            }
            R->fsync(fd);
            R->close(fd);
            R->unlink(p);
        });
    for (auto& t : ts)
        t.join();
    const double secs =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    return (double)streams * CHUNKS * CHUNK / 1048576.0 / std::max(secs, 1e-6);
}

void probeLoop()
{
    const double r1 = probePhase(1);
    if (G->stopProbe.load() || G->stop.load())
        return;
    const double r4 = probePhase(4);
    const double scale = r4 / std::max(r1, 0.01);
    int target = (int)(scale + 0.5); // scale >= 0; no <cmath> in the shim
    if (target < 1)
        target = 1;
    if (target > 16)
        target = 16;
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        if (!G->stop.load())
            while ((int)G->workers.size() < target)
                G->workers.emplace_back(workerLoop);
    }
    fprintf(stderr,
            "bblite[%d]: probe: 1-stream %.0f MiB/s, 4-stream %.0f MiB/s (x%.1f "
            "scaling) -> drain lanes=%d\n",
            (int)getpid(), r1, r4, scale, target);
    fflush(stderr);
}

// ------------------------------------------------- v2: per-writer parts ---
// BBLITE_LOGMODE=1 (see State comment): per-writer SPARSE part files at
// native offsets + extent-overlay merge at the commit rendezvous.
//
// Why sparse parts and not (offset,len) record logs: ROMIO-style writers
// may bypass the PLT (measured on Intel MPI); a record format would be
// corrupted by such writes, while a real fd at real offsets is
// interception-independent. Record logs also force read-modify machinery
// for the app-visible file view; sparse parts give read-your-writes for
// free.
//
// Scope, stated honestly: SINGLE-NODE complete. The generation marker and
// part discovery are node-local; multi-node needs merge-owner election and
// part discovery over a shared channel (the v2 cluster work package).
std::string logSuffixPath(const std::string& abs, const char* suffix)
{
    return G->cfg.stageDir + abs.substr(G->cfg.store.size()) + suffix;
}

int openLogCommon(const std::string& abs, int flags, mode_t mode)
{
    if ((flags & O_ACCMODE) == O_RDONLY)
    {
        struct stat ms;
        if (R->stat(logSuffixPath(abs, ".bblite-merged").c_str(), &ms) == 0)
            return -1; // generation already merged: the store has the image
        std::lock_guard<std::mutex> lk(G->mtx);
        auto it = G->logByFinal.find(abs);
        if (it == G->logByFinal.end() || it->second.empty())
            return -1; // nothing of ours staged: the real store open is right
        return R->open(it->second.back()->partPath.c_str(), O_RDONLY, 0);
    }
    const std::string partPath =
        logSuffixPath(abs, (".bblite-part." + std::to_string((int)getpid())).c_str());
    const size_t slash = partPath.rfind('/');
    if (slash != std::string::npos && mkdirP(partPath.substr(0, slash)) != 0)
        return -1;
    if (flags & O_TRUNC)
    {
        // new generation for THIS writer: drop own stale part and the
        // merged-generation marker (other parts are consumed by next merge)
        R->unlink(partPath.c_str());
        R->unlink(logSuffixPath(abs, ".bblite-merged").c_str());
    }
    const int pfd = R->open(partPath.c_str(), O_RDWR | O_CREAT, mode ? mode : 0644);
    if (pfd < 0)
        return -1;
    const int fd = R->dup(pfd); // app fd = dup: writes need NO interposition
    if (fd < 0)
    {
        R->close(pfd);
        return -1;
    }
    LogEntPtr le = std::make_shared<LogEnt>();
    le->finalPath = abs;
    le->partPath = partPath;
    le->partFd = pfd;
    std::lock_guard<std::mutex> lk(G->mtx);
    G->logFdMap[fd] = le;
    G->logByFinal[abs].push_back(le);
    G->cnt.filesStaged.fetch_add(1); // log-mode staging counts like any other
    logMsg("log-mode staged %s -> %s\n", abs.c_str(), partPath.c_str());
    return fd;
}

// Merge this process's known logical files. First process to create the
// O_EXCL generation marker becomes merge winner; everyone else's commit
// is a no-op success (the winner published the complete image). Extents
// (SEEK_DATA/SEEK_HOLE) are overlaid in sorted part-name order, so later
// pids win on overlaps (undefined in MPI terms anyway).
bool mergeAllLogs()
{
    std::vector<std::string> finals;
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        for (auto& kv : G->logByFinal)
            finals.push_back(kv.first);
    }
    if (finals.empty())
        return true;
    bool allOk = true;
    static const size_t CHUNK = 8u << 20;
    std::vector<char> buf(CHUNK);
    for (const std::string& abs : finals)
    {
        const std::string marker = logSuffixPath(abs, ".bblite-merged");
        const int mk = R->open(marker.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (mk < 0)
        {
            if (errno != EEXIST)
            {
                allOk = false;
                fprintf(stderr, "bblite[%d]: cannot create merge marker %s (%s)\n",
                        (int)getpid(), marker.c_str(), strerror(errno));
            }
            continue; // EEXIST: another process won this generation
        }
        R->close(mk);

        std::string ownPart, pdir;
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            auto it = G->logByFinal.find(abs);
            ownPart = it->second.back()->partPath;
        }
        const size_t bslash = ownPart.rfind('/');
        pdir = ownPart.substr(0, bslash);
        const std::string ownBase = ownPart.substr(bslash + 1);
        const std::string pfx = ownBase.substr(0, ownBase.find(".bblite-part.")) + ".bblite-part.";
        std::vector<std::string> parts;
        if (DIR* dirp = R->opendir(pdir.c_str()))
        {
            for (struct dirent* de = R->readdir(dirp); de; de = R->readdir(dirp))
            {
                const std::string n = de->d_name;
                if (n.size() > pfx.size() && n.compare(0, pfx.size(), pfx) == 0)
                    parts.push_back(pdir + "/" + n);
            }
            R->closedir(dirp);
        }
        std::sort(parts.begin(), parts.end());

        char tmp[PATH_MAX];
        snprintf(tmp, sizeof tmp, "%s.bblite-tmp.%d.%llu", abs.c_str(), (int)getpid(),
                 (unsigned long long)G->seq.fetch_add(1));
        const size_t slash = abs.rfind('/');
        if (slash != std::string::npos)
            mkdirP(abs.substr(0, slash));
        const int out = R->open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (out < 0)
        {
            R->unlink(marker.c_str());
            allOk = false;
            continue;
        }
        uint64_t maxEnd = 0;
        bool ok = true;
        for (const std::string& p : parts)
        {
            const int pfd = R->open(p.c_str(), O_RDONLY, 0);
            if (pfd < 0)
                continue;
            struct stat pst;
            if (R->fstat(pfd, &pst) != 0)
            {
                R->close(pfd);
                continue;
            }
            if ((uint64_t)pst.st_size > maxEnd)
                maxEnd = (uint64_t)pst.st_size;
            off_t pos = 0;
            while (pos < pst.st_size && ok)
            {
                off_t d = R->lseek(pfd, pos, SEEK_DATA);
                if (d < 0 || d >= pst.st_size)
                {
                    if (errno == EINVAL)
                        d = pos; // fs without seek holes: treat remainder as data
                    else
                        break; // ENXIO: no more data
                }
                off_t h = R->lseek(pfd, d, SEEK_HOLE);
                if (h <= d || h > pst.st_size)
                    h = pst.st_size;
                off_t o = d, left = h - d;
                while (left > 0 && ok)
                {
                    const size_t want = (size_t)std::min<uint64_t>(CHUNK, (uint64_t)left);
                    const ssize_t got = R->pread(pfd, buf.data(), want, o);
                    if (got <= 0)
                    {
                        ok = false;
                        break;
                    }
                    ssize_t put = 0;
                    while (put < got)
                    {
                        const ssize_t w = R->pwrite(out, buf.data() + put, (size_t)(got - put),
                                                    o + put);
                        if (w <= 0)
                            break;
                        put += w;
                    }
                    if (put < got)
                        ok = false;
                    o += got;
                    left -= got;
                }
                pos = h;
            }
            R->close(pfd);
            if (!ok)
                break;
        }
        if (ok && maxEnd && R->ftruncate(out, (off_t)maxEnd) != 0)
            ok = false;
        if (ok && R->fdatasync(out) != 0)
            ok = false;
        R->close(out);
        if (ok && R->rename(tmp, abs.c_str()) != 0)
            ok = false;
        if (ok)
            fsyncDirOf(abs);
        if (!ok)
        {
            G->cnt.drainFailures.fetch_add(1);
            R->unlink(tmp);
            R->unlink(marker.c_str()); // let the next commit retry this generation
            fprintf(stderr, "bblite[%d]: merge of %s failed (%s)\n", (int)getpid(),
                    abs.c_str(), strerror(errno));
            allOk = false;
            continue;
        }
        G->cnt.filesPublished.fetch_add(1);
        G->cnt.bytesPublished.fetch_add(maxEnd);
        for (const std::string& p : parts)
            R->unlink(p.c_str());
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            auto it = G->logByFinal.find(abs);
            if (it != G->logByFinal.end())
            {
                for (auto& le : it->second)
                    if (le->partFd >= 0)
                    {
                        R->close(le->partFd);
                        le->partFd = -1;
                    }
                G->logByFinal.erase(it);
            }
            for (auto mit = G->logFdMap.begin(); mit != G->logFdMap.end();)
                if (mit->second->finalPath == abs)
                    mit = G->logFdMap.erase(mit);
                else
                    ++mit;
        }
        logMsg("merged %zu parts -> %s\n", parts.size(), abs.c_str());
    }
    return allOk;
}

// ------------------------------------------------- v2.x: read snapshots ---
// BBLITE_FETCH=1: reads become first-class (fetch = drain in REVERSE; the
// copy primitives are reused, the guarantees invert). A read-only open of
// a fetch-pattern store file attaches a NODE-LOCAL SNAPSHOT: the first
// reader wins an O_EXCL marker, copies store -> staging tmp -> fdatasync
// -> atomic rename (the publish mechanism: the snapshot name never names
// partial data), peers wait on the marker and attach to the same copy.
// The returned app fd IS a snapshot fd (fd-inode design again): reads,
// fstat, dup, mmap all native, zero per-read routing.
//
// Contract: snapshot-time contents, atomically complete (the store only
// ever holds atomically published generations, so a copy can never catch
// a torn file), immutable for the job, per node; multi-node needs no
// coordination because reading immutable data has no shared state. Any
// write/unlink/rename of the path through bblite invalidates the local
// snapshot: new generation => refetch. NO cross-node or cross-job
// coherence is claimed - the checkpoint immutability premise IS this
// cache's coherence protocol (same premise every burst buffer leans on).
//
// Failure doctrine (the deliberate mirror of the write side): a READ
// never fails because of the cache. Every fetch problem - marker lost,
// tier at watermark, copy error - falls back to reading the store
// directly, counted in fetch_fallbacks. Durability outranks speed:
// snapshots are the lowest-priority tier data and the watermark
// governor evicts them (LRU) before any write is ever slowed.
std::string snapPathOf(const std::string& abs)
{
    return G->cfg.stageDir + "/.bblite-snap" + abs.substr(G->cfg.store.size());
}

bool fetchMatch(const std::string& abs)
{
    if (!G->cfg.fetch)
        return false;
    const std::vector<std::string>& pats =
        G->cfg.fetchPatterns.empty() ? G->cfg.patterns : G->cfg.fetchPatterns;
    const std::string base = abs.substr(abs.rfind('/') + 1);
    for (const auto& p : pats)
        if (fnmatch(p.c_str(), base.c_str(), 0) == 0)
            return true;
    return false;
}

// New generation (write-open), deletion, or rename: the local snapshot is
// stale by definition. Two unlinks on tmpfs; and a marker unlinked while
// a peer is mid-fetch merely downgrades that peer to store reads (safe:
// fallback is always correct, just not fast).
void invalidateSnapshot(const std::string& abs)
{
    if (!G->cfg.fetch)
        return;
    const std::string snap = snapPathOf(abs);
    R->unlink(snap.c_str());
    const std::string marker = snap + ".bblite-fetching";
    R->unlink(marker.c_str());
}

// Pressure reading for the tier = the WORST of three signals, because a
// tmpfs tier has three ways to hurt the job (the OOM lesson from bbstage
// operations; the guard bblite had never ported until now):
//  1. the tier filesystem itself filling (all uses),
//  2. tmpfs usage charged to the JOB: /dev/shm pages are unswappable and
//     count against the memory cgroup -> filling it OOM-kills the whole
//     job, compute state included. When the tier is tmpfs and no explicit
//     budget is set, the job's own cgroup limit/current is the denominator
//     that actually decides survival,
//  3. an explicit operator budget (BBLITE_STAGE_MAX_BYTES).
// stageUsagePct(): tier filesystem usage, the same math as the watermark.
// LRU eviction over the snapshot subtree only: the namespace separation
// (.bblite-snap) is what makes eviction safe by construction - undrained
// WRITES can never be evicted because they live elsewhere. Peers holding
// an attached fd keep working (unlinked inode lives until close):
// eviction can only make the future slower, never a read wrong.
void evictSnapshots()
{
    const std::string root = G->cfg.stageDir + "/.bblite-snap";
    struct Snap { std::string path; time_t mtime; };
    std::vector<Snap> all;
    std::vector<std::string> dirs{root};
    while (!dirs.empty())
    {
        const std::string d = dirs.back();
        dirs.pop_back();
        DIR* dp = R->opendir(d.c_str());
        if (dp == nullptr)
            continue;
        for (struct dirent* de = R->readdir(dp); de; de = R->readdir(dp))
        {
            const std::string n = de->d_name;
            if (n == "." || n == "..")
                continue;
            const std::string p = d + "/" + n;
            struct stat st;
            if (R->stat(p.c_str(), &st) != 0)
                continue;
            if (S_ISDIR(st.st_mode))
                dirs.push_back(p);
            else if (S_ISREG(st.st_mode))
                all.push_back({p, st.st_mtime});
        }
        R->closedir(dp);
    }
    std::sort(all.begin(), all.end(),
              [](const Snap& a, const Snap& b) { return a.mtime < b.mtime; });
    for (const auto& s : all)
    {
        if (R->unlink(s.path.c_str()) == 0 || errno == ENOENT)
            G->cnt.snapshotsEvicted.fetch_add(1);
        if (stagePressurePct() < G->cfg.watermarkPct)
            break;
    }
}

// Returns a snapshot fd, or -1 => caller must pass through to the real
// store open (correct data, just slower: that is the fallback doctrine).
int openFetchCommon(const std::string& abs)
{
    if (!fetchMatch(abs))
        return -1;
    struct stat ss;
    if (R->stat(abs.c_str(), &ss) != 0 || !S_ISREG(ss.st_mode))
        return -1; // nothing to snapshot: the real open gives the right errno
    const std::string snap = snapPathOf(abs);
    int fd = R->open(snap.c_str(), O_RDONLY, 0);
    if (fd >= 0)
    {
        G->cnt.fetchHits.fetch_add(1);
        logMsg("fetch hit %s -> %s\n", abs.c_str(), snap.c_str());
        return fd;
    }
    const size_t slash = snap.rfind('/');
    if (mkdirP(snap.substr(0, slash)) != 0)
    {
        G->cnt.fetchFallbacks.fetch_add(1);
        return -1;
    }
    if (stagePressurePct() >= G->cfg.watermarkPct)
    {
        evictSnapshots(); // read cache yields FIRST, never write staging
        if (stagePressurePct() >= G->cfg.watermarkPct)
        {
            G->cnt.fetchFallbacks.fetch_add(1);
            logMsg("fetch skipped (staging at watermark): %s served from store\n",
                   abs.c_str());
            return -1;
        }
    }
    const std::string marker = snap + ".bblite-fetching";
    const int mk = R->open(marker.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
    if (mk < 0)
    {
        if (errno != EEXIST)
        {
            G->cnt.fetchFallbacks.fetch_add(1);
            return -1;
        }
        // A peer process on this node owns the fetch: wait for the atomic
        // rename, or for the marker to vanish (= its failure). Bounded at
        // ~30 s; expiry falls back to the store. A marker whose owner
        // crashed is rare (same tmpfs, same job) and costs one slow read.
        for (int i = 0; i < 3000 && !G->stop.load(); ++i)
        {
            fd = R->open(snap.c_str(), O_RDONLY, 0);
            if (fd >= 0)
            {
                G->cnt.fetchHits.fetch_add(1);
                return fd;
            }
            struct stat ms;
            if (R->stat(marker.c_str(), &ms) != 0)
            {
                fd = R->open(snap.c_str(), O_RDONLY, 0); // completion race
                if (fd >= 0)
                {
                    G->cnt.fetchHits.fetch_add(1);
                    return fd;
                }
                break; // owner failed: fallback
            }
            usleep(10000);
        }
        G->cnt.fetchFallbacks.fetch_add(1);
        return -1;
    }
    R->close(mk);
    // winner: copy the generation into the snapshot namespace atomically
    const int in = R->open(abs.c_str(), O_RDONLY, 0);
    if (in < 0)
    {
        R->unlink(marker.c_str());
        G->cnt.fetchFallbacks.fetch_add(1);
        return -1;
    }
    const std::string tmp = snap + ".bblite-tmp." + std::to_string((int)getpid()) +
                            "." + std::to_string((unsigned long long)G->seq.fetch_add(1));
    const int out = R->open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    bool ok = out >= 0;
    static const size_t CHUNK = 4u << 20;
    std::vector<char> buf(CHUNK);
    uint64_t off = 0;
    while (ok && off < (uint64_t)ss.st_size)
    {
        const size_t want = std::min(CHUNK, (size_t)((uint64_t)ss.st_size - off));
        const ssize_t got = R->pread(in, buf.data(), want, (off_t)off);
        if (got <= 0)
        {
            ok = false;
            break;
        }
        ssize_t put = 0;
        while (put < got)
        {
            const ssize_t w = R->pwrite(out, buf.data() + put, (size_t)(got - put),
                                        (off_t)(off + put));
            if (w <= 0)
                break;
            put += w;
        }
        if (put < got)
        {
            ok = false;
            break;
        }
        off += (uint64_t)got;
    }
    if (ok)
        ok = R->fdatasync(out) == 0;
    R->close(out);
    R->close(in);
    if (ok)
        ok = R->rename(tmp.c_str(), snap.c_str()) == 0;
    if (ok)
        fsyncDirOf(snap);
    if (!ok)
    {
        R->unlink(tmp.c_str());
        R->unlink(marker.c_str()); // next reader may retry the fetch
        G->cnt.fetchFallbacks.fetch_add(1);
        logMsg("fetch of %s failed (%s): served from store\n", abs.c_str(), strerror(errno));
        return -1;
    }
    R->unlink(marker.c_str());
    G->cnt.fetches.fetch_add(1);
    G->cnt.bytesFetched.fetch_add((uint64_t)ss.st_size);
    logMsg("fetched %s -> snapshot %s (%llu MiB)\n", abs.c_str(), snap.c_str(),
           (unsigned long long)(ss.st_size >> 20));
    fd = R->open(snap.c_str(), O_RDONLY, 0);
    if (fd < 0)
    {
        G->cnt.fetchFallbacks.fetch_add(1);
        return -1;
    }
    return fd;
}

// ---------------------------------------------------------------- open path ---
EntryPtr findEntry(int fd)
{
    std::lock_guard<std::mutex> lk(G->mtx);
    auto it = G->fdMap.find(fd);
    return it == G->fdMap.end() ? nullptr : it->second;
}

// Returns fd >= 0 when staged (a dup of the entry's private staging fd),
// -1 when the caller must pass through to the real libc open.
int openCommon(int dirfd, const char* path, int flags, mode_t mode)
{
    if (!G->cfg.enabled || path == nullptr)
        return -1;
    const std::string abs = absPath(dirfd, path);
    if (abs.empty() || !underStore(abs))
        return -1;
    const bool wp = basenameMatches(abs); // write-pattern (staging candidate)
    if (!wp && !fetchMatch(abs))          // fetch-pattern-only reads still enter
        return -1;
    if (flags & O_TMPFILE)
    {
        if (!G->directWarned.exchange(true))
            fprintf(stderr, "bblite[%d]: WARNING %s uses O_TMPFILE -> passthrough\n",
                    (int)getpid(), abs.c_str());
        return -1;
    }
    if (flags & O_DIRECT)
    {
        // O_DIRECT means "please bypass a page cache we do not use here":
        // the staging tier (tmpfs) is already RAM-resident and the drain
        // reads the file back buffered (measured 25x the rate of direct).
        // So: accept the open, stage it buffered, keep the fd's O_DIRECT
        // invisible to the app. This is what makes ROMIO's O_DIRECT probe
        // (and its direct data path on Intel MPI) stage instead of silently
        // bypassing bblite. Residual: fcntl(F_GETFL) on the fd reports the
        // stripped flag; acceptable for checkpoint writers, documented.
        if (!G->directWarned.exchange(true))
            fprintf(stderr,
                    "bblite[%d]: NOTE %s opened O_DIRECT -> staged buffered "
                    "on the staging tier (drain is buffered by design)\n",
                    (int)getpid(), abs.c_str());
        flags &= ~O_DIRECT;
    }
    if ((flags & O_ACCMODE) == O_RDONLY)
    {
        // Read priority is exactly: own staging (read-your-writes) > node
        // snapshot (fetch) > store. Staged data always beats a snapshot of
        // an older generation; a snapshot always beats a store round trip.
        if (wp)
        {
            if (G->cfg.logMode)
            {
                const int lfd = openLogCommon(abs, flags, mode);
                if (lfd >= 0)
                    return lfd;
            }
            else
            {
                std::lock_guard<std::mutex> lk(G->mtx);
                auto it = G->byFinal.find(abs);
                if (it != G->byFinal.end() && it->second->stageFd >= 0)
                {
                    // read-only open of a not-yet-drained staged file: serve
                    // from staging.
                    int fd = R->open(it->second->stagePath.c_str(), O_RDONLY, 0);
                    if (fd < 0)
                        return -1;
                    G->fdMap[fd] = it->second;
                    it->second->refs++;
                    return fd;
                }
            }
        }
        return openFetchCommon(abs); // -1 => the real open (or ENOENT) is right
    }

    invalidateSnapshot(abs); // a new generation starts at this write-open
    if (!wp)
        return -1; // fetch-pattern only: writes stay direct on the store
    if (G->cfg.logMode)
        return openLogCommon(abs, flags, mode);

    // Admission control for a NEWLY staged file, run outside the state
    // lock (it may sleep). Sustained pressure => this checkpoint is
    // written DIRECTLY to the store: the no-bblite baseline. (The old
    // "allow growth anyway" outcome is withdrawn: on a tmpfs tier it
    // means ENOSPC mid-checkpoint or a cgroup OOM kill.)
    bool freshCandidate;
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        auto it0 = G->byFinal.find(abs);
        freshCandidate =
            !(it0 != G->byFinal.end() && it0->second->stageFd >= 0 && !it0->second->tombstone);
    }
    if (freshCandidate && !watermarkWait())
    {
        if (!G->denyWarned.exchange(true))
            fprintf(stderr,
                    "bblite[%d]: WARNING staging at/over watermark: new checkpoints "
                    "(e.g. %s) are written DIRECTLY to the store (degraded passthrough; "
                    "fixes: NVMe tier, bigger tier, BBLITE_STAGE_MAX_BYTES, longer "
                    "checkpoint interval)\n",
                    (int)getpid(), abs.c_str());
        G->cnt.capacityPassthroughs.fetch_add(1);
        return -1; // real store open: correct, unprotected, counted
    }

    std::lock_guard<std::mutex> lk(G->mtx);
    auto it = G->byFinal.find(abs);
    if (it != G->byFinal.end())
    {
        EntryPtr e = it->second;
        if ((flags & O_TRUNC) && e->refs == 0)
        {
            // checkpoint slot reused: finish the old version first, then reset
            if (!drainEntry(*e) && !e->permFailed)
            {
                fprintf(stderr,
                        "bblite[%d]: WARNING slot reuse of %s: previous version was "
                        "NOT published (store unavailable) and is discarded\n",
                        (int)getpid(), abs.c_str());
                // The discarded version must not haunt the queue: tombstone
                // it so any already-queued drain reference completes as a
                // no-op instead of failing the run forever on lost data.
                e->tombstone = true;
            }
            if (e->stageFd >= 0)
            {
                R->close(e->stageFd);
                e->stageFd = -1;
            }
            R->unlink(e->stagePath.c_str());
            G->byFinal.erase(it);
        }
        else if (e->stageFd >= 0 && !e->tombstone)
        {
            int fd = R->dup(e->stageFd);
            if (fd >= 0)
            {
                G->fdMap[fd] = e;
                e->refs++;
                return fd;
            }
            return -1;
        }
        else
            return -1;
    }

    // fresh staging: mirror the store-relative layout under stageDir
    const std::string stagePath = G->cfg.stageDir + abs.substr(G->cfg.store.size());
    const size_t slash = stagePath.rfind('/');
    if (slash != std::string::npos && mkdirP(stagePath.substr(0, slash)) != 0)
    {
        fprintf(stderr, "bblite[%d]: staging dir mkdir failed for %s (%s) -> passthrough\n",
                (int)getpid(), abs.c_str(), strerror(errno));
        return -1;
    }
    // The private staging fd is OUR handle: always O_RDWR so the drain can
    // pread from it even when the app opened write-only.
    int sflags = O_RDWR | O_CREAT | ((flags & O_TRUNC) ? O_TRUNC : 0) |
                 ((flags & O_APPEND) ? O_APPEND : 0);
    int sfd = R->open(stagePath.c_str(), sflags, mode ? mode : 0644);
    if (sfd < 0)
        return -1;
    int fd = R->dup(sfd);
    if (fd < 0)
    {
        R->close(sfd);
        return -1;
    }
    EntryPtr e = std::make_shared<Entry>();
    e->finalPath = abs;
    e->stagePath = stagePath;
    e->stageFd = sfd;
    e->refs = 1;
    G->cnt.filesStaged.fetch_add(1);
    G->fdMap[fd] = e;
    G->byFinal[abs] = e;
    logMsg("staged %s -> %s\n", abs.c_str(), stagePath.c_str());
    return fd;
}

// --------------------------------------------------------------- close path ---
// Returns 1 if handled (fd was staged; its real close already happened when
// skipRealClose==false), 0 for passthrough.
int closeCommon(int fd, bool skipRealClose = false)
{
    if (!G->cfg.enabled)
        return 0;
    std::lock_guard<std::mutex> lk(G->mtx);
    {
        auto lit = G->logFdMap.find(fd);
        if (lit != G->logFdMap.end())
        {
            // log mode: the private part fd stays open for the merge; the
            // app-visible dup is what we forget and close here.
            G->logFdMap.erase(lit);
            if (!skipRealClose)
                R->close(fd);
            return 1;
        }
    }
    auto it = G->fdMap.find(fd);
    if (it == G->fdMap.end())
        return 0;
    EntryPtr e = it->second;
    G->fdMap.erase(it);
    e->refs--;
    if (e->refs <= 0)
    {
        if (e->tombstone)
        {
            if (e->stageFd >= 0)
            {
                R->close(e->stageFd);
                e->stageFd = -1;
            }
            auto b = G->byFinal.find(e->finalPath);
            if (b != G->byFinal.end() && b->second == e)
                G->byFinal.erase(b);
        }
        else
            enqueueLocked(e); // the async point: spill done, drain scheduled
    }
    if (!skipRealClose)
        R->close(fd);
    return 1;
}

bool syncEntry(int fd, int* status)
{
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        auto lit = G->logFdMap.find(fd);
        if (lit != G->logFdMap.end())
        {
            // log mode: fsync = MY contribution durable on the staging tier;
            // the merged object reaches the store at the commit rendezvous.
            *status = R->fdatasync(lit->second->partFd);
            if (*status != 0)
                errno = EIO;
            return true;
        }
    }
    EntryPtr e = findEntry(fd);
    if (!e)
        return false;
    std::lock_guard<std::mutex> lk(G->mtx);
    const bool ok = drainEntry(*e);
    *status = ok ? 0 : -1;
    if (!ok)
        errno = EIO;
    return true;
}

// ------------------------------------------------------------------ stdio ---
FILE* fopenCommon(const char* path, const char* mode)
{
    if (!G->cfg.enabled || path == nullptr || mode == nullptr)
        return nullptr;
    const char c0 = mode[0];
    if (c0 != 'w' && c0 != 'a')
        return nullptr; // 'r' variants: no entry -> passthrough (see DESIGN)
    int flags = (strchr(mode, '+') ? O_RDWR : O_WRONLY) | O_CREAT |
                (c0 == 'w' ? O_TRUNC : O_APPEND);
    int fd = openCommon(AT_FDCWD, path, flags, 0666);
    if (fd < 0)
        return nullptr;
    FILE* f = fdopen(fd, mode);
    if (f == nullptr)
    {
        closeCommon(fd);
        return nullptr;
    }
    std::lock_guard<std::mutex> lk(G->mtx);
    G->ourFile[f] = fd;
    return f;
}

int fcloseCommon(FILE* f, int* rc)
{
    if (!G->cfg.enabled || f == nullptr)
        return 0;
    int fd = -1;
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        auto it = G->ourFile.find(f);
        if (it == G->ourFile.end())
            return 0;
        fd = it->second;
        G->ourFile.erase(it);
    }
    *rc = R->fclose(f); // flushes the stdio buffer onto the staged fd, closes the fd
    closeCommon(fd, true);
    return 1;
}

// ------------------------------------------------------------------- MPI ---
// v1 PMPI rendezvous: the commit point of a checkpoint is wherever the MPI
// program says it is. Interposing MPI_Barrier / MPI_File_close /
// MPI_Finalize upgrades the visibility contract from "at process exit" to
//   * MPI_File_close  -> that rank's bytes are durable on the store;
//   * MPI_Barrier     -> every rank's bytes are VISIBLE on the store;
//   * MPI_Finalize    -> everything is durable before the runtime goes away.
// Opt-in via BBLITE_MPI_SYNC=1 (it adds real drain work at every barrier,
// like bbstage's "durable" CloseMode is opt-in next to the fast default).
//
// ABI without headers: no MPI header is compiled in, so the interposed
// prototypes must be width-compatible with EVERY implementation. MPI_Comm
// is `int` in the MPICH family (MPICH, Intel MPI) and a pointer in Open
// MPI; we receive a 64-bit slot (widening an int arg to it is safe on
// x86-64 SysV, and a pointer never truncates) and forward with the width
// the detected implementation expects. MPI_File* and FILE-like handle
// pointers are 64-bit addresses in both families and pass through untouched.
int realBarrier(unsigned long long comm)
{
    if (R->mpiCommIsPtr)
        return reinterpret_cast<int (*)(void*)>(R->pmpiBarrier)(
            reinterpret_cast<void*>(comm));
    return reinterpret_cast<int (*)(int)>(R->pmpiBarrier)(static_cast<int>(comm));
}

// Drains everything staged (open files included: their consistent prefix,
// exactly fsync semantics) and blocks until all lanes are idle. Returns
// false on timeout OR when any file reached permanent failure (data on the
// store is then NOT complete: callers that continue would read stale bytes).
// Never deadlocks. Used by the commit barrier at destructor time and by
// every MPI rendezvous when BBLITE_MPI_SYNC=1.
bool drainAllAndWait(int timeoutMs)
{
    G->cnt.commitBarriers.fetch_add(1);
    const bool merged = mergeAllLogs(); // log-mode generations complete here
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        for (auto& kv : G->byFinal)
            if (!kv.second->permFailed)
                enqueueLocked(kv.second);
    }
    const int spinMs = 10;
    for (int spin = 0; spin < timeoutMs / spinMs; ++spin)
    {
        bool idle;
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            idle = G->queue.empty() && G->live.load() == 0;
        }
        if (idle)
            return merged && G->permFailed.load() == 0;
        std::this_thread::sleep_for(std::chrono::milliseconds(spinMs));
    }
    fprintf(stderr, "bblite[%d]: WARNING commit barrier timed out after %d ms\n",
            (int)getpid(), timeoutMs);
    return false;
}

// A commit point whose failure cannot be survived: continuing past a
// barrier or close whose bytes did not reach the store would hand peers
// (or the restart) silently stale data. Exit code 70 (EX_SOFTWARE) is the
// loud, scheduler-visible no.
void commitOrDie(int timeoutMs, const char* where)
{
    if (drainAllAndWait(timeoutMs))
        return;
    fprintf(stderr,
            "bblite[%d]: FATAL: commit point at %s FAILED - checkpoints not fully "
            "published; refusing to continue (see FINAL FAILURE above)\n",
            (int)getpid(), where);
    fflush(stderr);
    _exit(70);
}

bool mpiSyncActive()
{
    return R && R->pmpiBarrier && G && G->cfg.enabled && G->cfg.mpiSync &&
           !G->stop.load();
}

// One-line JSON per process (rank-safe: the pid makes each file unique).
// Written at exit; call bblite_stats_dump() mid-run for an early peek.
void statsDump()
{
    if (G->cfg.statsPath.empty())
        return;
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s.%d.json", G->cfg.statsPath.c_str(), (int)getpid());
    char buf[768]; // fits the full counter set; truncated JSON would poison tooling
    const int n = snprintf(buf, sizeof buf,
                           "{\"pid\": %d, \"enabled\": %d, \"files_staged\": %llu, "
                           "\"files_published\": %llu, \"bytes_published\": %llu, "
                           "\"drain_failures\": %llu, \"perm_failed\": %d, "
                           "\"watermark_waits\": %llu, \"commit_barriers\": %llu, "
                           "\"fetches\": %llu, \"bytes_fetched\": %llu, "
                           "\"fetch_hits\": %llu, \"fetch_fallbacks\": %llu, "
                           "\"snapshots_evicted\": %llu, "
                           "\"capacity_passthroughs\": %llu}\n",
                           (int)getpid(), G->cfg.enabled ? 1 : 0,
                           (unsigned long long)G->cnt.filesStaged.load(),
                           (unsigned long long)G->cnt.filesPublished.load(),
                           (unsigned long long)G->cnt.bytesPublished.load(),
                           (unsigned long long)G->cnt.drainFailures.load(),
                           G->permFailed.load(),
                           (unsigned long long)G->cnt.watermarkWaits.load(),
                           (unsigned long long)G->cnt.commitBarriers.load(),
                           (unsigned long long)G->cnt.fetches.load(),
                           (unsigned long long)G->cnt.bytesFetched.load(),
                           (unsigned long long)G->cnt.fetchHits.load(),
                           (unsigned long long)G->cnt.fetchFallbacks.load(),
                           (unsigned long long)G->cnt.snapshotsEvicted.load(),
                           (unsigned long long)G->cnt.capacityPassthroughs.load());
    if (n <= 0)
        return;
    const int fd = R->open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
    {
        fprintf(stderr, "bblite[%d]: cannot write stats to %s (%s)\n", (int)getpid(), path,
                strerror(errno));
        return;
    }
    ssize_t put = 0;
    while (put < n)
    {
        const ssize_t w = R->write(fd, buf + put, (size_t)(n - put));
        if (w <= 0)
            break;
        put += w;
    }
    R->close(fd);
}

// ------------------------------------------------------------------ init ---
void childAfterFork()
{
    // Drain threads do not exist in the child: disable staging so the child
    // is always correct (pure passthrough) rather than silently undrained.
    if (G != nullptr)
    {
        G->stop.store(true);
        G->cfg.enabled = false;
    }
}

void initOnce()
{
    static State* s = [] {
        R = (RealApi*)calloc(1, sizeof(RealApi));
#define SYM(name) *(void**)&R->name = dlsym(RTLD_NEXT, #name)
        SYM(open);
        SYM(open64);
        SYM(openat);
        SYM(openat64);
        SYM(creat);
        SYM(write);
        SYM(pwrite);
        SYM(read);
        SYM(pread);
        SYM(lseek);
        SYM(close);
        SYM(dup);
        SYM(fsync);
        SYM(fdatasync);
        SYM(unlink);
        SYM(rename);
        SYM(mkdir);
        SYM(stat);
        SYM(lstat);
        SYM(fstat);
        SYM(fopen);
        SYM(fopen64);
        SYM(fclose);
        SYM(ftruncate);
        SYM(opendir);
        SYM(readdir);
        SYM(closedir);
#undef SYM
        // MPI runtime present? Prefer the PMPI profiling entry points
        // (MPICH family exports them); Open MPI's MPI_* are the base
        // implementation and are safe to call from an interposer.
        R->pmpiBarrier = dlsym(RTLD_NEXT, "PMPI_Barrier");
        R->pmpiFileClose = dlsym(RTLD_NEXT, "PMPI_File_close");
        R->pmpiFinalize = dlsym(RTLD_NEXT, "PMPI_Finalize");
        if (!R->pmpiBarrier)
            R->pmpiBarrier = dlsym(RTLD_NEXT, "MPI_Barrier");
        if (!R->pmpiFileClose)
            R->pmpiFileClose = dlsym(RTLD_NEXT, "MPI_File_close");
        if (!R->pmpiFinalize)
            R->pmpiFinalize = dlsym(RTLD_NEXT, "MPI_Finalize");
        R->mpiCommIsPtr = dlsym(RTLD_DEFAULT, "ompi_mpi_comm_world") != nullptr;

        State* p = new State();
        // Publish G BEFORE any worker can observe it: threads started below
        // dereference G immediately (the static's return-assignment is too late).
        G = p;
        if (!R->open || !R->write || !R->close || !R->dup)
        {
            fprintf(stderr, "bblite: FATAL: cannot resolve libc entry points -> disabled\n");
            return p;
        }
        Config& cfg = p->cfg;
        if (const char* e = getenv("BBLITE"))
            cfg.enabled = atoi(e) != 0;
        if (const char* v = getenv("BBLITE_STORE"))
            cfg.store = normalize(v);
        if (const char* v = getenv("BBLITE_STAGING_DIR"))
            cfg.stageDir = normalize(v);
        if (const char* v = getenv("BBLITE_PATTERN"))
        {
            std::string pat = v;
            size_t pos = 0;
            while (pos < pat.size())
            {
                size_t sp = pat.find(' ', pos);
                if (sp == std::string::npos)
                    sp = pat.size();
                if (sp > pos)
                    cfg.patterns.push_back(pat.substr(pos, sp - pos));
                pos = sp + 1;
            }
        }
        if (const char* v = getenv("BBLITE_WATERMARK_PCT"))
            cfg.watermarkPct = atoi(v);
        if (const char* v = getenv("BBLITE_DRAIN_LANES"))
            cfg.lanes = atoi(v);
        if (const char* v = getenv("BBLITE_VERBOSE"))
            cfg.verbose = atoi(v) != 0;
        if (const char* v = getenv("BBLITE_MPI_SYNC"))
            cfg.mpiSync = atoi(v) != 0;
        if (const char* v = getenv("BBLITE_STATS"))
            cfg.statsPath = v;
        if (const char* v = getenv("BBLITE_RETRY_LIMIT"))
            cfg.retryLimit = atoi(v);
        if (const char* v = getenv("BBLITE_LOGMODE"))
            cfg.logMode = atoi(v) != 0;
        if (const char* v = getenv("BBLITE_PROBE"))
            cfg.probe = atoi(v) != 0;
        if (const char* v = getenv("BBLITE_STAGE_MAX_BYTES"))
            cfg.stageMaxBytes = atoll(v);
        if (const char* v = getenv("BBLITE_FETCH"))
            cfg.fetch = atoi(v) != 0;
        if (const char* v = getenv("BBLITE_FETCH_PATTERN"))
        {
            std::string pat = v;
            size_t pos = 0;
            while (pos < pat.size())
            {
                size_t sp = pat.find(' ', pos);
                if (sp == std::string::npos)
                    sp = pat.size();
                if (sp > pos)
                    cfg.fetchPatterns.push_back(pat.substr(pos, sp - pos));
                pos = sp + 1;
            }
        }
        if (cfg.retryLimit < 0)
            cfg.retryLimit = 0;
        if (cfg.lanes < 1)
            cfg.lanes = 1;
        if (cfg.enabled && (cfg.store.empty() || cfg.stageDir.empty() || cfg.patterns.empty()))
        {
            fprintf(stderr, "bblite: BBLITE=1 but STORE/PATTERN/STAGING_DIR incomplete -> disabled\n");
            cfg.enabled = false;
        }
        pthread_atfork(nullptr, nullptr, childAfterFork);
        if (cfg.enabled)
        {
            for (int i = 0; i < cfg.lanes; ++i)
                p->workers.emplace_back(workerLoop);
            if (cfg.probe && isLocalRank0())
                std::thread(probeLoop).detach();
            if (cfg.verbose)
                fprintf(stderr, "bblite[%d]: ON store=%s stage=%s patterns=%zu lanes=%d wm=%d%%\n",
                        (int)getpid(), cfg.store.c_str(), cfg.stageDir.c_str(),
                        cfg.patterns.size(), cfg.lanes, cfg.watermarkPct);
        }
        return p;
    }();
    (void)s;
}

__attribute__((constructor)) void bbliteCtor()
{
    initOnce();
}

// The commit barrier: job-step boundary == process boundary in the base
// design. Everything still staged is drained before the process can
// disappear - this is what makes restart correctness hold without any
// daemon. With BBLITE_MPI_SYNC=1 the same machinery additionally runs at
// every MPI barrier / File_close / Finalize (see the MPI section above).
__attribute__((destructor)) void bbliteDtor()
{
    if (G == nullptr || !G->cfg.enabled)
        return;
    const bool published = drainAllAndWait(3600000); // up to 1 h: never exit undrained
    statsDump(); // final counters land before the process disappears
    if (!published)
    {
        fprintf(stderr,
                "bblite[%d]: FATAL: exiting with checkpoints NOT published (exit 70) - "
                "restart from the previous checkpoint, NOT from these files\n",
                (int)getpid());
        fflush(stderr);
        _exit(70);
    }
    G->stopProbe.store(true); // probe observes this between chunks; it is
    G->stop.store(true);      // detached - exit must never wait on it
    G->cv.notify_all();
    std::vector<std::thread> workers;
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        workers.swap(G->workers); // snapshot: probe cannot add past stop
    }
    for (auto& t : workers)
        if (t.joinable())
            t.join();
}

} // namespace

// =============================================================== interposed ==
extern "C" {

int open(const char* path, int flags, ...)
{
    initOnce();
    mode_t mode = 0;
    if (flags & O_CREAT)
    {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    const int fd = openCommon(AT_FDCWD, path, flags, mode);
    return fd >= 0 ? fd : R->open(path, flags, mode);
}

int open64(const char* path, int flags, ...)
{
    initOnce();
    mode_t mode = 0;
    if (flags & O_CREAT)
    {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    const int fd = openCommon(AT_FDCWD, path, flags, mode);
    return fd >= 0 ? fd : R->open64(path, flags, mode);
}

int openat(int dirfd, const char* path, int flags, ...)
{
    initOnce();
    mode_t mode = 0;
    if (flags & O_CREAT)
    {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    const int fd = openCommon(dirfd, path, flags, mode);
    return fd >= 0 ? fd : R->openat(dirfd, path, flags, mode);
}

int openat64(int dirfd, const char* path, int flags, ...)
{
    initOnce();
    mode_t mode = 0;
    if (flags & O_CREAT)
    {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    const int fd = openCommon(dirfd, path, flags, mode);
    return fd >= 0 ? fd : R->openat64(dirfd, path, flags, mode);
}

int creat(const char* path, mode_t mode)
{
    initOnce();
    const int fd = openCommon(AT_FDCWD, path, O_CREAT | O_WRONLY | O_TRUNC, mode);
    return fd >= 0 ? fd : R->creat(path, mode);
}

namespace { // diagnostics helper for the write interposers below
void stageFullMidWriteWarning()
{
    if (!G->enospcWarned.exchange(true))
        fprintf(stderr,
                "bblite[%d]: WARNING staging tier EXHAUSTED mid-write: the error is "
                "returned to the application UNCHANGED (bblite cannot fail-open here "
                "without losing the bytes already in the tier). Fix the envelope: NVMe "
                "staging tier (the bbstage default), bigger tier, or longer checkpoint "
                "interval; capacity passthrough of NEW checkpoints is already active "
                "at the watermark.\n",
                (int)getpid());
}
} // namespace

ssize_t write(int fd, const void* buf, size_t n)
{
    initOnce();
    EntryPtr e = findEntry(fd);
    const ssize_t r = R->write(e ? e->stageFd : fd, buf, n);
    if (r < 0 && e && errno == ENOSPC)
        stageFullMidWriteWarning();
    return r;
}

ssize_t pwrite(int fd, const void* buf, size_t n, off_t off)
{
    initOnce();
    EntryPtr e = findEntry(fd);
    const ssize_t r = R->pwrite(e ? e->stageFd : fd, buf, n, off);
    if (r < 0 && e && errno == ENOSPC)
        stageFullMidWriteWarning();
    return r;
}

ssize_t read(int fd, void* buf, size_t n)
{
    initOnce();
    EntryPtr e = findEntry(fd);
    return R->read(e ? e->stageFd : fd, buf, n);
}

ssize_t pread(int fd, void* buf, size_t n, off_t off)
{
    initOnce();
    EntryPtr e = findEntry(fd);
    return R->pread(e ? e->stageFd : fd, buf, n, off);
}

off_t lseek(int fd, off_t off, int whence)
{
    initOnce();
    EntryPtr e = findEntry(fd);
    return R->lseek(e ? e->stageFd : fd, off, whence);
}

int close(int fd)
{
    initOnce();
    if (closeCommon(fd))
        return 0;
    return R->close(fd);
}

int fsync(int fd)
{
    initOnce();
    int status;
    if (syncEntry(fd, &status))
        return status;
    return R->fsync(fd);
}

int fdatasync(int fd)
{
    initOnce();
    int status;
    if (syncEntry(fd, &status))
        return status;
    return R->fdatasync(fd);
}

int unlink(const char* path)
{
    initOnce();
    const std::string abs = G->cfg.enabled ? absPath(AT_FDCWD, path) : std::string();
    if (underStore(abs))
    {
        invalidateSnapshot(abs); // a deleted file must not live on in a cache
        std::lock_guard<std::mutex> lk(G->mtx);
        auto logIt = G->logByFinal.find(abs);
        if (logIt != G->logByFinal.end())
        {
            for (auto& le : logIt->second)
            {
                if (le->partFd >= 0)
                {
                    R->close(le->partFd);
                    le->partFd = -1;
                }
                R->unlink(le->partPath.c_str());
            }
            G->logByFinal.erase(logIt);
            for (auto mit = G->logFdMap.begin(); mit != G->logFdMap.end();)
                if (mit->second->finalPath == abs)
                    mit = G->logFdMap.erase(mit);
                else
                    ++mit;
            R->unlink(logSuffixPath(abs, ".bblite-merged").c_str());
            if (R->unlink(abs.c_str()) != 0 && errno != ENOENT)
                return -1;
            return 0;
        }
        auto it = G->byFinal.find(abs);
        if (it != G->byFinal.end())
        {
            EntryPtr e = it->second;
            e->tombstone = true;
            if (e->stageFd >= 0)
                R->unlink(e->stagePath.c_str());
            if (R->unlink(abs.c_str()) != 0 && errno != ENOENT)
                return -1;
            if (e->refs == 0)
            {
                if (e->stageFd >= 0)
                {
                    R->close(e->stageFd);
                    e->stageFd = -1;
                }
                G->byFinal.erase(it);
                G->cv.notify_all();
            }
            return 0;
        }
    }
    return R->unlink(path);
}

int rename(const char* from, const char* to)
{
    initOnce();
    const std::string absF = G->cfg.enabled ? absPath(AT_FDCWD, from) : std::string();
    if (underStore(absF))
    {
        invalidateSnapshot(absF);
        const std::string absT = absPath(AT_FDCWD, to);
        if (underStore(absT))
            invalidateSnapshot(absT); // rename overwrites: old target cache stale
        if (!underStore(absT))
        {
            if (!G->escapeWarned.exchange(true))
                fprintf(stderr,
                        "bblite[%d]: WARNING rename of staged %s outside the store -> "
                        "passthrough (may fail or lose undrained data)\n",
                        (int)getpid(), absF.c_str());
        }
        else
        {
            std::lock_guard<std::mutex> lk(G->mtx);
            auto it = G->byFinal.find(absF);
            if (it != G->byFinal.end())
            {
                EntryPtr e = it->second;
                std::string newStage = G->cfg.stageDir + absT.substr(G->cfg.store.size());
                const size_t slash = newStage.rfind('/');
                if (slash != std::string::npos && mkdirP(newStage.substr(0, slash)) != 0)
                    return -1;
                if (R->rename(e->stagePath.c_str(), newStage.c_str()) != 0 && errno != ENOENT)
                    return -1;
                if (e->copied > 0 && R->rename(absF.c_str(), absT.c_str()) != 0 && errno != ENOENT)
                    return -1;
                e->stagePath = newStage;
                e->finalPath = absT;
                G->byFinal.erase(it);
                G->byFinal[absT] = e;
                logMsg("renamed staged %s -> %s\n", absF.c_str(), absT.c_str());
                return 0;
            }
        }
    }
    return R->rename(from, to);
}

int stat(const char* path, struct stat* stbuf)
{
    initOnce();
    const std::string abs = G->cfg.enabled ? absPath(AT_FDCWD, path) : std::string();
    if (underStore(abs))
    {
        std::lock_guard<std::mutex> lk(G->mtx);
        auto lit = G->logByFinal.find(abs);
        if (lit != G->logByFinal.end() && !lit->second.empty() &&
            lit->second.back()->partFd >= 0)
            return R->fstat(lit->second.back()->partFd, stbuf);
        auto it = G->byFinal.find(abs);
        if (it != G->byFinal.end() && it->second->stageFd >= 0)
            return R->fstat(it->second->stageFd, stbuf);
    }
    return R->stat(path, stbuf);
}

int lstat(const char* path, struct stat* stbuf)
{
    return stat(path, stbuf); // v0: staged files are regular files, no symlink magic
}

FILE* fopen(const char* path, const char* mode)
{
    initOnce();
    FILE* f = fopenCommon(path, mode);
    return f ? f : R->fopen(path, mode);
}

FILE* fopen64(const char* path, const char* mode)
{
    initOnce();
    FILE* f = fopenCommon(path, mode);
    return f ? f : R->fopen64(path, mode);
}

int fclose(FILE* f)
{
    initOnce();
    int rc = 0;
    if (fcloseCommon(f, &rc))
        return rc;
    return R->fclose(f);
}

// -------------------------------------------------------------------- MPI ---
// Interposed only if the process actually calls these MPI entry points.
// With staging off or BBLITE_MPI_SYNC=0 they are a resolve-and-forward
// passthrough; the app's MPI semantics are never changed by bblite.

int MPI_Barrier(unsigned long long comm)
{
    initOnce();
    if (!R->pmpiBarrier) // MPI arrived after our init (dlopen/mpi4py): retry
        R->pmpiBarrier = dlsym(RTLD_NEXT, "PMPI_Barrier")
                             ? dlsym(RTLD_NEXT, "PMPI_Barrier")
                             : dlsym(RTLD_NEXT, "MPI_Barrier");
    if (!R->pmpiBarrier)
    {
        fprintf(stderr, "bblite: FATAL: cannot resolve MPI barrier entry point\n");
        _exit(127);
    }
    const int rc = realBarrier(comm); // writers have issued all their writes
    if (rc == 0 && mpiSyncActive())
    {
        commitOrDie(3600000, "MPI_Barrier"); // this rank's bytes durable...
        return realBarrier(comm); // ...then wait for every peer's drain
    }
    return rc;
}

int MPI_File_close(unsigned long long* fh)
{
    initOnce();
    if (!R->pmpiFileClose)
        R->pmpiFileClose = dlsym(RTLD_NEXT, "PMPI_File_close")
                               ? dlsym(RTLD_NEXT, "PMPI_File_close")
                               : dlsym(RTLD_NEXT, "MPI_File_close");
    if (!R->pmpiFileClose)
    {
        fprintf(stderr, "bblite: FATAL: cannot resolve MPI_File_close\n");
        _exit(127);
    }
    const int rc = reinterpret_cast<int (*)(void*)>(R->pmpiFileClose)(fh);
    // Per-rank durability at close; CROSS-rank visibility still needs the
    // next (interposed) MPI_Barrier, which checkpoint codes always have.
    if (rc == 0 && mpiSyncActive())
        commitOrDie(3600000, "MPI_File_close");
    return rc;
}

int MPI_Finalize(void)
{
    initOnce();
    if (!R->pmpiFinalize)
        R->pmpiFinalize = dlsym(RTLD_NEXT, "PMPI_Finalize")
                              ? dlsym(RTLD_NEXT, "PMPI_Finalize")
                              : dlsym(RTLD_NEXT, "MPI_Finalize");
    if (R->pmpiFinalize && G && G->cfg.enabled && !G->stop.load())
        commitOrDie(3600000, "MPI_Finalize"); // while the runtime is still alive
    return R->pmpiFinalize ? reinterpret_cast<int (*)(void)>(R->pmpiFinalize)() : 0;
}

// Public escape hatch for applications that can be linked against (or
// dlsym'd from) the shim: make every staged byte durable on the store
// before returning. 0 = everything published; -1 = NOT complete (permanent
// drain failure - the caller must treat its new checkpoints as unsound).
int bblite_commit_all(void)
{
    initOnce();
    if (G && G->cfg.enabled && !G->stop.load())
        return drainAllAndWait(3600000) ? 0 : -1;
    return 0;
}

// Write the current counters to BBLITE_STATS.<pid>.json without waiting
// for exit (the destructor does the final dump anyway).
void bblite_stats_dump(void)
{
    initOnce();
    if (G && G->cfg.enabled)
        statsDump();
}

} // extern "C"

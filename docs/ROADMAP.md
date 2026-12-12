# bblite roadmap — from skeleton to production and publication

> Companion documents: [DESIGN.md](../DESIGN.md) (semantics + measured
> envelope), [README.md](../README.md) (user-facing). This file is the
> complete plan: milestones, gates, work packages, prior art, and the
> publication track. Philosophy inherited from the sibling projects
> (bbstage engine, sdf2opmd/flash2opmd): **nothing is "done" until a gate
> proves it, nothing is skipped silently, every number is measured.**

## 0. Mission and defensible claim

Make legacy MPI-IO applications (EPOCH, FLASH, anything writing through
HDF5/pnetCDF/ROMIO) checkpoint correctly and with low jitter onto storage
substrates that need **zero out-of-tree kernel modules, zero root, zero
daemons, and no application changes** — by staging writes on a node-local
tier and draining them, paced and governed, to a pluggable store.

The publishable intersection (as of the 2025 prior-art scan; verify at
submission time — the field moves):

| property | UnifyFS | IOFive | GekkoFS | BBView | IronHide | LibCOS | **bblite** |
|---|---|---|---|---|---|---|---|
| daemonless (no per-node server, no job prologue) | ✗ | ✗ | ✗ (gekko-mond/sd via prologue) | ✗ | partial | — | ✓ |
| runs unprivileged, container-safe | partial | partial | partial (user daemons, but prologue + PMem/DAX setup) | ✗ | ✓ | ✓ | ✓ |
| staging tier + governed async drain to a **durable** store | ✓ | ✓ | ✗ **volatile by design** (DRAM/PMem, destroyed at job end) | ✓ | ✗ | ✗ | ✓ |
| drain target = pluggable user-space store (XRootD/eos/S3) | ✗ | ✗ | ✗ | ✗ | ✗ | S3-only, no staging | ✓ (v3) |
| explicit commit semantics (fsync / barrier / exit) | commit | weak | close-to-open only (no durability to promise) | close-based | — | ✗ | ✓ (v1) |
| motivated by kernel-client ops/security, not only bandwidth | ✗ | ✗ | ✗ | ✗ | ✗ | partial | ✓ |

If a competitor ships the third row with the fourth, the claim narrows to
"daemonless + explicit semantics" — still defensible, but weaker. This is
why the schedule front-loads the arXiv deposit (Publication track, §7).

## 1. Status: v0.1 (current tree)

Built and gate-tested on Linux/x86-64 (self-consistent, no dependencies
beyond libc/pthread; optional MPI runtime detected at runtime):

| gate | what it proves | status |
|---|---|---|
| `test/smoke.sh` (21 tests) | spill, stdio, fsync barrier, slot reuse, passthrough, cadence soak, disabled-mode, **split-publish regression**, shrink re-publish, sparse grow, **rename chains**, unlink-no-resurrect, stats counters, **hard store failure -> exit 70 loud failure**, **transient failure self-heal**, log-mode merge, store probe mechanics, fetch snapshots, fetch fallback doctrine, watermark priority, capacity passthrough | PASS (gcc, clang) |
| `test/run_mpi.sh mpigate` (np=2, np=4) | POSIX and MPI-IO (ROMIO) checkpoint paths written under the shim; cross-rank visibility after one `MPI_Barrier`; byte-exact verify of every rank's files by every rank | PASS (Intel MPI, MPICH/CI) |
| `test/run_mpi.sh sharedgate` (np=2, np=4) | **same-node multi-rank shared file**: N disjoint ranges of ONE logical file, barrier-commit, byte-exact full-file verify. Scope is honest: same-node only — multi-node shared files are the v2 log-merge design | PASS (Intel MPI) |
| `BBLITE_STATS` | decision counters exact (asserted by smoke 13); the money experiment's measurement channel | PASS |

Fixed/learned on the way (do not regress):
* **Split-publish corruption (v0)**: re-drain of an fsync-published file
  renamed a hole-carrying tmp over the published prefix. Now: publish
  always copies the full staged image; incremental drain returns with the
  v2 log design. Guarded by smoke test 8.
* **ROMIO O_DIRECT probe (Intel MPI 2021)**: ROMIO probes the filesystem
  with an `O_DIRECT` open and, when it succeeds, routes *all* MPI-IO data
  through direct fds. v0 passed those opens through → MPI-IO silently
  bypassed staging. Now: `O_DIRECT` is accepted and staged buffered
  (measured rationale: buffered drain is 25× the currency of direct qd=1).
* **Collective-open misuse in tests**: `MPI_File_open` over
  `MPI_COMM_WORLD` with per-rank file names is undefined behavior — the
  gate uses per-rank singleton comms so each rank is ROMIO's aggregator
  for its own file.

## 2. Version map with exit gates

Each version ships only when its gate passes; a gate that tests nothing
counts as failed (discovery guards as in the ADIOS2 fork CI).

### v1 — "the envelope is real" (goal: first public benchmark + arXiv)
Exit gate:
1. **Money experiment** on a real parallel filesystem (§6.1): same job
   ± bblite, idle vs injected co-tenant contention; bblite eliminates the
   app-time tail and smooths store load, at ≈ equal mean. Numbers published
   with methodology, like bbstage-docs.
2. **MPI validation matrix** (§6.2) green: MPICH/Intel/Open MPI ×
   aggregation on/off × sieving on/off × direct driver on/off ×
   HDF5 (POSIX + MPI_IO drivers) × ADIOS2 BP5 raw-POSIX path × pnetCDF.
3. Envelope stress: demand > drain×Δt degrades as predicted (watermark
   stalls, never ENOSPC, never data loss).
4. CI on every push: build (gcc+clang) + smoke + MPI gate (mpich and
   openmpi runners), failure logs published as issues.

### v2 — "shared files across ranks" (the crux; goal: main-conference paper)
**Prototype landed** (`BBLITE_LOGMODE=1`, see decision log): per-writer
sparse parts + extent-overlay merge + O_EXCL winner marker, gate-tested
single-node (sharedgate log-mode np=2/4 green). What remains for v2 done:
multi-node part discovery + merge-owner election, and the §6.2 matrix with
shared files at scale.
The design decision v0 defers honestly (cross-node rule). Note the
`sharedgate` already proves the SAME-NODE shared-file case (shared staging
inode + full-image publish converges); what v2 must deliver is the
MULTI-NODE case, where each node holds a partial local copy. MPI-IO shared
files mean N ranks on M nodes each own disjoint byte ranges of one logical
file; node-local staging makes M partial local copies. Solution shape
(IOFive/UnifyFS demonstrated halves; the combination with a governed
user-space drain is open):
1. **Per-writer log-structured staging**: each (rank,node) appends opaque
   `(offset,len,payload)` records to its own staging log — sequential
   writes, RAM-speed absorb, no partial-file publishing ever.
2. **PMPI commit rendezvous**: `MPI_File_close` / `MPI_Barrier` /
   `MPI_File_sync` interposes annotate completion (the v1 barrier-commit
   machinery is the hook point); the file's global completion point is
   the barrier.
3. **Merge during drain**: the drain lane materializes the final object
   by merging logs in offset order (pure sequential bulk I/O — exactly
   the traffic shape lanes are built for); publish stays atomic tmp+rename.
4. **Reader side**: read-after-barrier opens either serve from staged
   logs (same node) or trigger fetch-on-open (v3 preload).
Exit gate: ROMIO matrix green **with shared files** (the current gate
extended: all ranks writing disjoint ranges of ONE file), VerifyIO-style
trace validation of a real code's MPI-IO traffic, ≥64-rank scale run,
and byte-exact vs. run-without-bblite for EPOCH SDF and FLASH HDF5 dumps.

### v3 — "no kernel module anywhere, end to end" (goal: production on the target cluster)
1. **Drain targets behind the scheduler**: `posix-mount` (today) →
   `xrootd/eos` (reuse the feat-eosw async write pipeline + create-on-open
   semantics: here they are *easier* than BP5's — whole materialized
   objects, no sidecar dance) → `s3` (multipart upload).
2. ~~**Reader preload / stage-in**~~ **R1 landed** (`BBLITE_FETCH=1`: node-local read
   snapshots, O_EXCL election + atomic publish reused in reverse; write-open/
   unlink/rename invalidation; fallback-on-any-fetch-problem doctrine; LRU
   eviction below the watermark — snapshots yield to undrained writes).
   Gated: smoke 18-20 + `fetchgate` (2 generations, byte-exact, fetch
   economy asserted from stats: exactly one store copy per generation per
   node). Remaining: R2 stripe-parallel fetch across ranks, R3 threshold
   promotion for partial/analysis reads, restart-storm measurement on real
   Lustre. Original note: drained checkpoints fetched to the
   staging tier on restart-open; analysis (sdf2opmd/flash2opmd) consume
   drained files over the same user-space protocols — no mount needed.
3. **NVMe overflow tier, SLC-aware admission** (staging governor):
   admit only what fits SLC + drain window; tmpfs-first otherwise
   (measured cliff: 1.4–2.1 GiB/s burst → ~0.35 GiB/s sustained).
   Design settled: a WHOLE-FILE DEMOTION hierarchy (RAM absorber ->
   NVMe backlog -> store truth), NOT a block cache:
   - fd-inode law: a staged file has exactly one home at every instant,
     and only entries with refs==0 (closed, drain-queued - precisely the
     waiting files) are ever demoted; open files never move.
   - demotion = copy queued entry RAM->NVMe, flip entry stagePath, drain
     reads from wherever the file lives; NO promotion, ever; demote
     BEFORE passthrough (the capacity-passthrough guard becomes the last
     resort; OOM stays unreachable either way).
   - snapshots same law: attached fds never move; IDLE snapshots demote
     to NVMe instead of evicting => restart cache that survives the job,
     freshness via the immutable-file protocol (store stat mtime+size vs
     snapshot manifest; no coherence daemon, no cross-job invalidation
     channel needed).
   - envelope per-tier: S_ram >= one burst, S_nvme >= un-drained backlog;
     BBLITE_PROBE gains a third phase measuring the NVMe SUSTAINED
     currency (post-SLC-cliff number paces demotion, never the burst one).
4. **Fault policy**: node death with undrained staging loses data by
   design (same as page cache/daemons) — document loudly; optional
   dual-drain (second target) for critical checkpoints.
   RECOVERY-DRAIN gap named (NVMe-tier review, 2026-12): "NVMe survives
   an application crash" is only true once bblite RESCANS the staging
   tier and drains orphans; today a crashed run leaves staged files
   stranded (unlinked only by manual cleanup). Design: on init, if the
   staging dir holds entries from a previous pid/boot (name carries pid
   + boot-id marker), re-enqueue whole closed files for drain BEFORE any
   new checkpoint opens; refuse to touch files whose store mtime is
   newer than the staging copy (stale). tmpfs tiers get this for free
   (gone at reboot); NVMe tiers make it valuable - part of the tiering
   work package, and honest wording until then: crash-resilience of the
   staged copy is NOT yet a shipped property.

### v4 (contingent, pick on v2 results)
Writeback mode (read-modify-write of undrained files), checkpoint-library
native adapters (Veloc/SCR/FortIO targets), multi-tenant drain fairness
(ThemisIO-style policy on the store-admission limit), MPI-IO `read_*`
acceleration from staging.

## 3. Engineering backlog (cross-cutting)

* Correctness: ~~rename-chain stress~~ **done** (smoke 11); ~~truncate of
  staged files~~ **done** (smoke 9/10: shrink re-publishes, sparse grow
  publishes zeros); `stat`/`statx` completeness; `fallocate` interpose
  check; mmap warning instrumentation (v1: warn once per staged file
  that gets mmap'd).
* Robustness: ~~per-file drain retry with capped backoff + loud final
  failure~~ **done** (exponential 200 ms…3.2 s, `BBLITE_RETRY_LIMIT=8`;
  exhaustion = permanent, announced, keeps failing every commit point,
  exit code 70 - smoke 14/15 cover hard and transient stores);
  ~~`bblite_commit_all()` error channel~~ **done** (returns 0/-1;
  `include/bblite.h` is the public API); ~~stats export~~ **done**
  (`BBLITE_STATS` JSON incl. `perm_failed`, asserted by smoke 13) — the
  money experiment can consume it directly.
* Governor: ~~init-time store probe~~ **done** (`BBLITE_PROBE=1`: local-
  rank-0, 1-stream vs 4-stream buffered fsync-terminated phases — the
  measured-currency discipline, never dd-direct floors; pool grows to the
  scaling factor; mechanics gated by smoke 17, **calibration on the real
  store is part of cluster day**). Remaining: per-lane pacing token bucket
  so a store slowdown degrades smoothly instead of queueing full-rate
  lanes against a saturated client.
* Ops: single-header `bblite.h` for the export API; `BBLITE_LOG=<file>`
  (rank-stamped, append-safe); version stamp `BBLITE_VERSION` +
  `--bblite-version` env query for support tickets.
* Packaging: `make install` of the `.so` + docs; static CI artifact.

## 4. Prior art to beat or cite (2025 scan)

UnifyFS (LOG structured staging, GOTCHA intercept, daemons, commit
semantics, stage-out via utility; FAST/SC corpus), IOFive (log-structured
BB, LLNL), BBView (CLUSTER-W 2025: view-buffered MPI-IO, daemon scatter;
74× UnifyFS claim), CodepFS (ICS'25 collaborative BB), HadaFS (FAST'23
shared BB at 100k-node scale), GekkoFS, BeeOND, OverWrite (IBM),
IronHide (metadata-only staging), Buffer (Azure), LibCOS (HPDC'23 PMPI→S3
maps), ThemisIO (SC'23 BB sharing policy), DAOS (the new-stack answer),
page cache + dirty-ratio tuning (the implicit baseline). Vendor BBs
(DDN LDMA, WEKA, VAST) as commercial context. Our stance: cite all,
measure against UnifyFS + IOFive + raw page cache (and GekkoFS where a
scratch-data baseline is fair), position against BBView for the MPI-IO
case and against GekkoFS on the durability axis (temporary RAM filesystem
vs. relay-to-durable-store — different products, and the comparison must
say so).

## 5. Threats and mitigations

| threat | mitigation |
|---|---|
| ROMIO/Intel-MPI internals change (O_DIRECT probe just bit us) | the MPI matrix is a *gate*, not a test plan; version-pinned matrix + nightly on cluster |
| a daemon-based rival adds an object-store drain | arXiv deposit at v1; emphasize daemonless + semantics table |
| versioned-glibc-symbol bypass (ROMIO's `pwrite64@GLIBC_2.2.5` bypassed our PLT interpose in tracing) | fd-inode design makes bypassed data ops harmless; path-based ops all come through `openat`-family which we hold; matrix proves it |
| O_DIRECT stripping detected by an app (F_GETFL) | documented residual risk; warn; add `BBLITE_STRICT=1` to passthrough instead |
| RAM staging exhaustion on huge dumps | watermark v0 exists; v1 envelope governor + v3 NVMe admission |
| name collision ("bblite" R package) | decide before arXiv: keep with disambiguating title *bblite: daemonless user-space burst buffering for MPI checkpoint I/O* or rename |

## 6. Experiment designs (normative)

### 6.1 Money experiment (v1 gate 1)
Arms: (a) direct-to-store, (b) page cache only (`oflag` defaults, kernel
writeback), (c) bblite staged. Load: none / co-tenant saturating writer
(`/dev/zero` writers, as in bench/jitter.sh). Metrics: per-checkpoint app
time (median/p95/max), store-side aggregate rate CDF, watermark-stall
histogram, total makespan. Sizes: 5–512 MiB per rank × {2,8,32,128} nodes
on the target cluster; claim: tail elimination + smoothing, equal mean.

### 6.2 MPI validation matrix (v1 gate 2)
Dimensions: MPI implementation (Intel/MPICH/OpenMPI) × ROMIO hints
(`romio_ds_write` on/off, `ind_wr_buffer_size` small = aggregation off,
sieving off, direct driver on/off) × writer (raw POSIX, MPI-IO shared
file per v2, HDF5 POSIX driver, HDF5 MPI_IO driver, ADIOS2 BP5, pnetCDF)
× visibility point (fsync, MPI_Barrier, exit). Every cell = mpigate-style
byte-exact verification, not "did not crash". Cells that cannot pass go
to the README with a *reason*, never silently skipped.

## 7. Publication track (parallel to versions)

1. **Now/cheap**: bbstage engine paper (shipped + CI-gated + measured):
   FGCS/TPDS-style or SC/CLUSTER short — independent of bblite.
2. **At v1**: arXiv tech report "bblite: daemonless user-space burst
   buffering" with money-experiment numbers + semantics table (§0).
   Timestamps the claim; matches the bbstage-docs measurement style.
3. **At v2**: full submission — FAST / SC / IPDPS main track. Required
   evidence: §6.2 matrix incl. shared files, ≥2 real applications
   (EPOCH, FLASH) end-to-end byte-exact, baselines vs UnifyFS + IOFive,
   ≥64 nodes, failure-mode experiments (store stall, node death).
4. Workshop slot (CLUSTER-W / I/O in Parallel Applications) for v1 while
   v2 is in build — priority stake + reviewer feedback early.

## 8. Decision log (running)

* 2026-12: fd-inode interposition stays the core: path-based syscalls are
  interposed, fd-based ops fall through to the staging inode — this is
  what makes ROMIO's bypassed write calls harmless.
* 2026-12: publish = full-image tmp+rename until the v2 log design;
  incremental publish is correctness-hostile (split-publish incident).
* 2026-12: O_DIRECT accepted+stripped (staging has no cache to bypass;
  buffered is the measured currency). `BBLITE_STRICT` planned for apps
  that must see the flag.
* 2026-12: MPI commit points: durability at `MPI_File_close`, visibility
  at `MPI_Barrier` (double-barrier pattern, opt-in `BBLITE_MPI_SYNC=1`),
  belt-and-braces at `MPI_Finalize` and process exit. ABI-width detection
  for MPICH(int) vs OpenMPI(pointer) handles, no MPI headers compiled in.
* 2026-12: failed drains retry with bounded exponential backoff; budget
  exhaustion is PERMANENT + LOUD and converts every commit point (incl.
  process exit) into exit code 70. A run that cannot publish its
  checkpoints must fail visibly at the scheduler level; continuing would
  hand the restart path stale data, which is the one sin this design
  never commits.
* 2026-12: v2 is per-writer SPARSE part-files + extent-overlay merge at
  the commit rendezvous (`BBLITE_LOGMODE=1`), not (offset,len) record
  logs and not distributed locks. Record logs would be corrupted by
  PLT-bypassing writers (measured on Intel MPI); a real fd at real
  offsets is interception-independent and gives read-your-writes free.
  Winner election via O_EXCL generation marker on the staging tier;
  losers' commit is a no-op success; reads after a merged generation
  pass through to the store image. Prototype gate-tested single-node
  (sharedgate np=2/4 with BBLITE_LOGMODE=1); multi-node winner election
  and part discovery over a shared channel is the cluster work package.
* 2026-12: slot reuse of an unpublished slot discards loudly (WARNING)
  and tombstones the old version so its queued drain cannot retroactively
  fail the run (found by CI: the discarded entry retried forever on
  intentionally-lost data).
* 2026-12: Open MPI >= 5 dropped ROMIO (OMPIO is its only MPI-IO). Measured
  bblite under real OMPIO (Open MPI 5.0.11): ALL gates pass np=2/4 incl.
  log mode and the MCA data-path variants (num_aggregators=1 with tiny
  cycle buffer, overwrite_amode). Observer preload: OMPIO uses `writev`
  (~16/rank) and fcntl POSIX locks (~33/rank), neither interposed by
  bblite — and correctness holds because the fd-inode design makes
  non-interposed fd-based calls land on the staging inode anyway, and
  locks lock that same inode. No adaptation needed at the libc layer;
  one open design question for multi-node v2: OMPIO/ROMIO aggregation
  routes bytes for a peer's byte ranges through the AGGREGATOR's fd, so
  those bytes stage on the aggregator's node — the multi-node merge
  channel must be part-aware in that sense too. CI now gates BOTH
  MPI-IO lineages (MPICH/ROMIO job + Open MPI/OMPIO job).
* 2026-12: gates must prove their traffic goes THROUGH bblite, not merely
  produce byte-exact files (a bypassing engine writes correct files too).
  run_mpi.sh now asserts files_staged>0 from BBLITE_STATS per gate and
  prints each gate binary's libmpi linkage (a stale gate linked against a
  different MPI than intended silently tested the wrong engine - found
  when a "OMPIO" run turned out to execute an Intel-built binary: GNU ld
  resolves -lmpi through the ambient LD_LIBRARY_PATH at link time).
  Log-mode counters (files_staged/files_published) were missing and are
  now counted: stats prove winner election (N staged, 1 published).
* 2026-12: read side R1 = NODE-LOCAL SNAPSHOT FETCH (`BBLITE_FETCH=1`),
  fetch-as-drain-in-reverse: O_EXCL election + tmp/fdatasync/rename atomic
  publish reused for store->staging copies; the app fd IS the snapshot fd
  (fd-inode design again: reads/fstat/dup native, zero per-read routing).
  Freshness contract: snapshot-time, atomically complete (the store only
  holds published generations), immutable for the job, per node - the
  checkpoint immutability premise IS the coherence protocol; no
  cross-node/cross-job coherence claimed, multi-node fetch needs no
  coordination because immutable reads have no shared state. Invalidation:
  any write-open/unlink/rename of the path drops the local snapshot
  (refetch = new generation; unlink cannot resurrect). Failure doctrine
  (deliberate mirror of writes): a READ never fails because of the cache -
  every fetch problem falls back to the store, counted (`fetch_fallbacks`),
  exit 0. Tier law: snapshots are the lowest priority (own .bblite-snap
  namespace => eviction can never touch undrained writes; LRU-evicted
  before the watermark pauses a checkpoint). Rejected: Markov/predictive
  readahead (MAD2/CoCache graveyard: the app DECLARES restart reads;
  predicted offsets under MPI-IO are the engine's, not the app's; our own
  PLT-bypass measurement means the trace would be incomplete) - instead a
  BBLITE_TRACE recorder may be added cluster-day to let data adjudicate.
  Gated: smoke 18-20 (mechanics+invalidation+fallback+watermark priority)
  + fetchgate MPI gate (2 generations byte-exact; economy asserted from
  stats: exactly 1 store copy per generation per node), gcc+clang, ROMIO
  + OMPIO, np=2/4. R1 is whole-file eager BY DESIGN; R3 threshold
  promotion covers partial/analysis reads.
* 2026-12: README rewritten to plain-physics-user register (user draft,
  honesty-corrected: log-mode no longer "prototype" (shipped, single-node;
  multi-node pending), 0.4 GiB/s labeled reference-system, fetch R1
  listed, badge row + docs link kept).
* 2026-12: TIER DOCTRINE CORRECTION (user/bbstage-ops challenge: "bbstage
  stages to NVMe; RAM ends in OOM - why does bblite recommend /dev/shm?").
  bbstage's own docs encode NVMe-default + shackled tmpfs (preallocate
  fail-fast, "memory-tight jobs stay on /tmp"); bblite had inverted it
  under the page-cache framing and never ported the shackles. Fixed:
  - guidance flipped (README/docs): staging tier = node-local NVMe dir by
    default; tmpfs opt-in with the cgroup warning stated.
  - the dangerous outcome "wait 30 s, then ALLOW GROWTH" is WITHDRAWN:
    under tmpfs it means ENOSPC mid-checkpoint or (shm pages are charged
    to the job memory cgroup, unswappable) an OOM kill of the whole job.
    New doctrine: sustained pressure => new checkpoints pass THROUGH
    direct to the store (the no-bblite baseline: correct, unprotected,
    loud-once, counted capacity_passthroughs). Never OOM, never ENOSPC at
    a new open, never silent. Gated by smoke 21 (tiny BBLITE_STAGE_MAX_BYTES
    budget => passthrough, bytes exact, files_staged==0, exit 0).
  - pressure sensor = max(tier fs usage, JOB cgroup memory current/max
    when the tier is tmpfs - the charge that actually decides survival,
    cgroup v2 + v1 paths, BBLITE_STAGE_MAX_BYTES explicit-budget override);
    snapshot eviction and the fetch watermark read use the same sensor.
  - mid-write exhaustion still surfaces ENOSPC to the APPLICATION
    unchanged (fail-open cannot preserve the staged prefix; the app, not
    the shim, decides) + one loud WARNING naming the fixes.
  - multi-tier model ADOPTED as roadmap shape (RAM absorber -> NVMe
    backlog -> store truth; mirror on read: store -> NVMe cross-job
    cache -> RAM hot snapshot), governed by the whole-file demotion law
    in the backlog item above.

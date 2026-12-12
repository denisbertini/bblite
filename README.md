# bblite — burst buffer, lite

[![Docs](https://img.shields.io/badge/docs-bblite--docs-blue)](https://denisbertini.github.io/bblite-docs/) [![CI](https://github.com/denisbertini/bblite/actions/workflows/ci.yml/badge.svg)](https://github.com/denisbertini/bblite/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Daemonless, 100% user-space I/O staging that shields HPC simulations *and*
the parallel filesystem from checkpoint jitter. `LD_PRELOAD` a single shared
library; declared checkpoint files spill to a node-local staging tier at RAM
speed and drain to the shared store (Lustre, ...) asynchronously, paced and
watermarked. Zero root, zero daemons, zero cluster configuration, zero
application changes — works under any I/O stack (ADIOS2, HDF5, openPMD,
raw POSIX).

**Status: v0.1.** The staging engine, drain scheduler, watermark, commit
barrier, an optional **PMPI commit rendezvous** (`BBLITE_MPI_SYNC=1`:
durability at `MPI_File_close`, cross-rank visibility at `MPI_Barrier`),
and the POSIX semantics surface below exist and pass a correctness smoke
suite plus an MPI gate (POSIX + ROMIO MPI-IO paths, byte-exact
cross-rank verify after one barrier) on Linux/x86-64. Not yet benchmarked
on a real parallel filesystem; shared multi-rank files follow in v2.
Full plan with gates: [docs/ROADMAP.md](docs/ROADMAP.md). Semantics and
measured envelope: [DESIGN.md](DESIGN.md).

## Why (and why not just the page cache?)

When a simulation checkpoints into a contended Lustre, jitter stalls every
GPU node at the next barrier. Vendor burst buffers fix this with distributed
filesystems and privileged daemons. bblite fixes it with the 300 lines of
buffer logic that the kernel's page cache *almost* already gives you — but
without its surprises:

* **Predictable absorption.** The page cache absorbs checkpoints at ~20 GiB/s
  (measured) — and then the kernel decides *when* and *how hard* the writeback
  throttle lands on your next write. bblite absorbs into its own staging tier
  and drains on a schedule it controls: `drain_rate × Δt ≥ checkpoint_size`.
* **Metadata flattening.** One file per checkpoint appears on the store via
  tmp-write + `rename` + directory `fsync` — no partially-written files for
  lfs/scanners/quota daemons to trip over, no violent create/extend bursts.
* **Jitter insulation with an explicit degradation curve.** A store slowdown
  lengthens the drain, the staging watermark fills, and backpressure arrives
  as bounded, visible writer stalls — not as a 300 s kernel freeze on an
  unrelated write. The envelope is observable; that is the product.
* **Honest supply numbers.** A buffered drain lane reaches the store's
  buffered admission rate (measured ~0.4 GiB/s per file stream — a per-stream
  client-path ceiling; lanes are wide by design). Do not size the envelope
  with `dd oflag=direct`: O_DIRECT qd=1 measures a floor ~25× below what the
  engine currency actually gets (all figures from companion measurements,
  see DESIGN.md).
* **Staging tier: RAM first.** `/dev/shm`-class tmpfs is the primary absorb
  tier: flat speed, no cliff. Consumer/enterprise NVMe looks faster until the
  SLC cache exhausts (~2 GiB/s burst → ~0.35 GiB/s sustained at a few GiB
  written, measured) — *below* some Lustre shares, so a second checkpoint can
  land on the cliff and make things worse. NVMe support is on the roadmap and
  gated on SLC-aware admission; until then, size staging to `k × checkpoint`.

## Quick start

```bash
make                       # builds libbblite.so (no MPI, no deps beyond libc/pthread)
make test                  # correctness smoke suite

# wrap any application: store=/path/to/parallel/fs  staging=fast local dir
export BBLITE=1
export BBLITE_STORE=/lustre/rz/alice/simout
export BBLITE_STAGING_DIR=/dev/shm/bblite
export BBLITE_PATTERN='chkpt* checkpoint*'
LD_PRELOAD=/path/to/libbblite.so mpirun -np 400 ./solver inputs
```

Nothing matches → nothing changes: with `BBLITE` unset, or a file outside
`BBLITE_STORE` or not matching `BBLITE_PATTERN`, every call is a passthrough.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `BBLITE` | `0` | Master switch. `0`/unset = 100% passthrough. |
| `BBLITE_STORE` | — | Absolute store prefix. Only files under it can be staged. |
| `BBLITE_STAGING_DIR` | — | Node-local staging root (tmpfs recommended). Layout mirrored store-relative. |
| `BBLITE_PATTERN` | — | Space-separated globs matched against file **basename**. Declares what is a checkpoint. |
| `BBLITE_WATERMARK_PCT` | `80` | Staging-fs usage (%) at which new checkpoint opens wait for the drain (bounded ~30 s, then proceed with warning — never deadlocks). |
| `BBLITE_DRAIN_LANES` | `4` | Background drain threads. Per-lane throughput is store-per-stream-bound (~0.4 GiB/s measured); width is how you scale. |
| `BBLITE_MPI_SYNC` | `0` | Interpose `MPI_Barrier` / `MPI_File_close` / `MPI_Finalize`: staged bytes become durable at close and visible across ranks at every barrier (double-barrier commit). Adds real drain work at each barrier — opt in deliberately. |
| `BBLITE_RETRY_LIMIT` | `8` | Failed-drain retries per file (exponential backoff 200 ms … 3.2 s). Exhaustion is permanent and LOUD: the file stays staged, every commit point reports failure, and the process exits with code **70** instead of pretending the checkpoint exists. |
| `BBLITE_LOGMODE` | `0` | v2 prototype: multi-writer shared files via per-writer sparse part-files + extent-overlay merge at the commit rendezvous. Required for shared checkpoint files across ranks; single-node complete today, multi-node merge is the cluster work package (docs/ROADMAP.md §2-v2). |
| `BBLITE_PROBE` | `0` | One process per node (local rank 0) measures the store's buffered currency at init (1 stream, then 4, fsync-terminated) and grows the drain pool to the observed scaling factor; prints `probe: 1-stream … 4-stream … -> drain lanes=N`. Sized by measurement, not by tuning constant. |
| `BBLITE_VERBOSE` | `0` | Log staging/drain decisions to stderr. |
| `BBLITE_STATS` | — | Prefix for a per-process JSON of the decision counters (`<prefix>.<pid>.json`: files staged/published, bytes published, drain failures, watermark waits, commit barriers). Written at exit; `bblite_stats_dump()` mid-run. |

## Semantics contract (v0)

| Call | Staged file behavior |
|---|---|
| `open` (+write) | Redirects to staging; a missing parent dir is auto-mirrored. |
| `write/pwrite/lseek/read` | Operate on the staging copy; reads see your latest bytes. |
| `close` | Returns after the local spill; drain queued **per file** (async point). |
| `fsync/fdatasync` | Real durability barrier: blocks until bytes are `fdatasync`'d on the store, `rename`d into place, dir `fsync`'d. |
| `open(O_RDONLY)`, `stat` | Served from staging while undrained → you can open-your-own-checkpoint immediately. |
| `rename` | Staged copy renamed + store-side name follows the drain. Rename *out of* the store: passthrough + warning. |
| `unlink` | Staged copy dropped, drain tombstoned, store-side unlinked if already drained. |
| process exit | **Commit barrier:** all outstanding drains finish before exit. Restart-after-job-end is always correct. |
| `O_DIRECT` on a staged file | Accepted, staged **buffered** (the hint targets a cache the staging tier does not use; keeps ROMIO's direct-I/O MPI-IO paths staged instead of bypassing). |
| `O_TMPFILE`, dirfd-relative opens, `fork` children | Passthrough (warned once / disabled in child). |

**Cross-node rule:** *another rank/job must never read a file while its
writer's drain is pending.* Same-process visibility is complete; cluster
visibility begins at each writer's exit (or its explicit `fsync`). With
`BBLITE_MPI_SYNC=1` the commit point moves to the MPI program itself:
bytes are durable on the store when `MPI_File_close` returns and visible
to every rank when `MPI_Barrier` returns (`test/run_mpi.sh` gates this).

**Failure behavior (never silent):** a store error retries with bounded
backoff; when a file's retry budget is gone the failure is permanent and
announced (`FINAL FAILURE`), every later commit point keeps reporting it,
and the run ends with exit code **70** plus a `FATAL` line — a failed
checkpoint is a loud, scheduler-visible fact, never a silently stale file.
Linked-in code can also call `bblite_commit_all()` (`include/bblite.h`)
for an explicit 0/-1 commit result.

## Positioning

Adjacent prior art, all of which bblite must be measured against:
**IOFive** (LLNL; LD_PRELOAD log-structured staging — the closest ancestor),
**OverWrite** (IBM, content-addressed write staging), **IronHide**
(daemonless metadata staging), vendor burst buffers (DDN LDMA, NexGen
Cloudian; DAOS as the new-stack alternative), and the implicit baseline:
**the page cache** (see above — it is fast but ungoverned).

bblite's differentiators are the *governor*, not the intercept: measured-currency
drain scheduling, explicit degradation semantics, and the exit-commit
correctness model in ~zero-dependency user space. Its big sibling
[bbstage](https://github.com/denisbertini/ADIOS2) (documentation:
<https://denisbertini.github.io/bbstage-docs/>) does the same architecture
*inside* ADIOS2; bblite generalizes it below the framework, at the cost of
the POSIX semantics surface above.

## Roadmap

The complete plan, with exit gates and the publication track, is
[docs/ROADMAP.md](docs/ROADMAP.md). Headlines: **v1** the envelope
experiment on real Lustre + the full MPI validation matrix + CI; **v2**
multi-rank shared files (per-writer log staging + barrier-annotated
merge — the crux); **v3** user-space drain targets (XRootD/eos, S3) so
the checkpoint path needs no kernel module end to end.

Quick verification commands: `make test` (POSIX semantics smoke) and
`NP=4 make test-mpi` (MPI gate: POSIX + ROMIO paths, cross-rank
visibility at the barrier; needs `mpicc`/`mpirun`, skips when absent).

# bblite — A Lightweight Burst Buffer for Physics Simulations

[![Docs](https://img.shields.io/badge/docs-bblite--docs-blue)](https://denisbertini.github.io/bblite-docs/) [![CI](https://github.com/denisbertini/bblite/actions/workflows/ci.yml/badge.svg)](https://github.com/denisbertini/bblite/actions/workflows/ci.yml) [![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](LICENSE)

bblite keeps your HPC simulations from freezing when writing large
checkpoint files to a shared cluster filesystem (like Lustre).

It works by intercepting your simulation's file-saving calls, quickly
dumping the data into a fast node-local buffer you point it at — your
compute node's own disk is the normal choice (`/tmp` on most machines),
a RAM disk like `/dev/shm` works too once you set a memory budget — and
then quietly copying it to the shared storage in the background while
your physics calculations continue.

![bblite concept: the app writes to fast local disk, bblite moves the
checkpoint to the durable store while the run continues](docs/images/bblite-concept.jpg)

- **Zero code changes:** you do not need to edit or recompile your solver.
- **No admin privileges needed:** runs entirely in user space — no root
  access, system daemons, or cluster setup required.
- **Works with your existing tools:** compatible with ADIOS2, HDF5,
  openPMD, MPI-IO, and standard C/Fortran file I/O.

**Current status (v0.1):** correctness-verified on Linux (x86-64) for
single-process and file-per-process MPI checkpoints (under both MPI-IO
engines, ROMIO and Open MPI's OMPIO), single-node shared checkpoint
files (`BBLITE_LOGMODE=1`), and restart reads served from the local
buffer (`BBLITE_FETCH=1`). Multi-node shared files are the next
milestone. See [docs/ROADMAP.md](docs/ROADMAP.md) for milestones.

## Why do I need this? (Isn't Linux's caching enough?)

When hundreds of GPU or CPU nodes try to save massive checkpoint files
to Lustre at the exact same time, network traffic jams occur. Your
simulation stalls at the next MPI barrier, wasting expensive compute
allocation.

Linux already gives you a fast staging trick — it caches writes to the
shared filesystem in RAM — but it knows nothing about your simulation:

1. **Sudden freezes:** the kernel decides on its own when to flush the
   RAM cache to disk — often freezing your simulation for minutes right
   in the middle of a critical calculation, and hammering the shared
   filesystem with thousands of tiny fragmentary updates when it does.
   bblite takes the same trick and governs it: one steady, predictable
   background copy per checkpoint, which appears on the shared
   filesystem complete or not at all (so a crash can never leave a
   half-written checkpoint).
2. **Your local disk is not a cache — until someone governs it:** Linux
   does *not* cache writes to a node's own NVMe; a checkpoint written
   there hits the raw device, including its write cliff — the internal
   drive cache fills up and speed collapses (measured ~2 GiB/s →
   ~0.35 GiB/s sustained on a reference node: Lustre speed, mid-write,
   at the worst possible moment). bblite turns the local disk into a
   real cache: absorb the burst once, schedule the drain at the speed
   your hardware can actually sustain (`BBLITE_PROBE=1` measures it),
   and cap the buffer so a full tier means a slower job — never a dead
   one.
3. **RAM or NVMe is your choice, and it stops mattering:** whichever
   medium you point the buffer at, you get the same drain scheduling,
   the same atomic-publish semantics, and the same hard capacity guard
   (an unbounded RAM buffer is how burst buffers OOM-kill jobs; bblite
   reads your job's actual memory limit and refuses to be the cause).
   The roadmap's tier work automates the choice itself: RAM absorbs,
   NVMe overflows, the store waits.

## Quick start

### 1. Build the library

You only need a C/C++ compiler (gcc or clang) and `make`. No MPI
installation is required to build the core library.

```bash
make         # builds libbblite.so
make test    # runs the verification test suite
```

### 2. Run your simulation

Set a few environment variables to tell bblite which files are
checkpoints and where to put them, then launch your job with
`LD_PRELOAD`:

```bash
export BBLITE=1
export BBLITE_STORE=/scratch/user/run_data        # the slow, shared output dir
export BBLITE_STAGING_DIR=/tmp/bblite_buffer      # a node-local folder (own disk, or RAM with a budget)
export BBLITE_PATTERN="state_* dump_*"            # which files are checkpoints
LD_PRELOAD=$PWD/libbblite.so mpirun -np 256 ./physics_sim
```

Any file your code opens outside your target output directory — or that
does not match your filename pattern — passes straight through
untouched. Unset `BBLITE` and everything is passthrough.

## Essential settings

Everything is controlled by environment variables (a dozen or so in
total — the full table is in
[the docs](https://denisbertini.github.io/bblite-docs/configuration/)):

- **Target & buffer paths:** set `BBLITE_STORE` to your cluster folder
  and `BBLITE_STAGING_DIR` to a folder on the compute node's own disk
  (`/tmp` is usually it — same advice bbstage gives; check with `df`
  whether yours is disk or RAM). A RAM folder (`/dev/shm`) is the
  faster absorber — use it with `BBLITE_STAGE_MAX_BYTES` set, since
  RAM buffers are charged to your job's memory. Single tier today;
  automatic RAM→NVMe tiering is roadmap work.
- **File matching:** `BBLITE_PATTERN` with standard wildcards catches
  only your heavy checkpoint files and ignores small text logs.
- **Drain speed & capacity limits:** four background threads copy data out
  by default (~0.4 GiB/s per stream on the reference Lustre system —
  your store may differ; `BBLITE_PROBE=1` measures it). If the buffer
  hits its limit (80% full, or your job's memory budget), new
  checkpoints go directly to the shared filesystem — the plain,
  unprotected path — so pressure makes a job slower, never crashed.
- **MPI coordination:** `BBLITE_MPI_SYNC=1` makes background transfers
  finish at `MPI_File_close` and makes files visible to every rank at
  `MPI_Barrier` — the barrier your checkpoint code already has.
- **Fast restarts:** `BBLITE_FETCH=1` pulls a checkpoint from shared
  storage once per node into the buffer at restart-open; every rank on
  that node then reads the local copy. Any hiccup falls back to the
  shared filesystem — a read never fails because of the cache.

## Data safety & guarantees

- **Safe job exit:** when your simulation finishes, bblite holds the
  process until every buffered file has reached the shared disk — your
  restart files are always ready for the next batch job.
- **Loud error reporting:** if the shared filesystem stays broken after
  retries, the run halts with **exit code 70** — the traditional
  `EX_SOFTWARE` code for an unrecoverable infrastructure failure, one
  no solver uses for its own errors — plus a "restart from the previous
  checkpoint" message. Schedulers, workflow engines and `set -e`
  scripts all watch that number: a run that could not publish its
  checkpoints can never report success and never trigger a dependent
  restart on missing data.
- **Immediate local reads:** a process reading back a checkpoint it just
  wrote gets the fast local copy.
- **Read snapshots:** with `BBLITE_FETCH=1`, reading a published
  checkpoint (e.g. at restart) pulls it once per node into the local
  buffer; every rank then reads at local-buffer speed (RAM speed on a
  RAM tier). A fetch hiccup never fails
  a read — it falls back to the shared filesystem.
- **Cross-node rule:** another node reads a checkpoint after the writer
  exited, called `fsync`, or passed the sync barrier — never mid-copy.

## Roadmap & related tools

Unlike vendor burst buffers, bblite needs no daemons and no admin
cooperation — it is a lightweight traffic governor in user space. Its
companion [bbstage](https://github.com/denisbertini/ADIOS2) applies the
same design inside the ADIOS2 library. Upcoming releases: real-Lustre
benchmarks (v1), multi-node shared-file merging (v2), and direct
object-store targets like XRootD and S3 (v3).

To run the MPI test suite yourself (works on any machine with
`mpicc`/`mpirun`):

```bash
NP=4 make test-mpi
```

Full documentation: <https://denisbertini.github.io/bblite-docs/>

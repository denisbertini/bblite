# bblite — A Lightweight Burst Buffer for Physics Simulations

[![Docs](https://img.shields.io/badge/docs-bblite--docs-blue)](https://denisbertini.github.io/bblite-docs/) [![CI](https://github.com/denisbertini/bblite/actions/workflows/ci.yml/badge.svg)](https://github.com/denisbertini/bblite/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

bblite keeps your HPC simulations from freezing when writing large
checkpoint files to a shared cluster filesystem (like Lustre).

It works by intercepting your simulation's file-saving calls, quickly
dumping the data into a fast node-local buffer you point it at — a RAM
disk like `/dev/shm` is the intended target and all our numbers assume
it — and then quietly copying it to the shared storage in the background
while your physics calculations continue.

- **Zero code changes:** you do not need to edit or recompile your solver.
- **No admin privileges needed:** runs entirely in user space — no root
  access, system daemons, or cluster setup required.
- **Works with your existing tools:** compatible with ADIOS2, HDF5,
  openPMD, MPI-IO, and standard C/Fortran file I/O.

**Current status (v0.1):** correctness-tested for single-process and
file-per-process MPI checkpoints on Linux (x86-64), under both MPI-IO
engines (ROMIO and Open MPI's OMPIO). Multiple MPI ranks sharing one
checkpoint file work on a single node (`BBLITE_LOGMODE=1`); multi-node
shared files are the next milestone. Restart *reads* can also be served
from the local RAM buffer (`BBLITE_FETCH=1`). See
[docs/ROADMAP.md](docs/ROADMAP.md) for milestones.

## Why do I need this? (Isn't Linux RAM caching enough?)

When hundreds of GPU or CPU nodes try to save massive checkpoint files
to Lustre at the exact same time, network traffic jams occur. Your
simulation stalls at the next MPI barrier, wasting expensive compute
allocation.

While Linux normally caches writes in RAM automatically, the operating
system is unpredictable:

1. **Sudden freezes:** the Linux kernel decides on its own when to flush
   RAM to disk — often freezing your simulation for minutes right in the
   middle of a critical calculation. bblite drains data at a steady,
   predictable pace so your solver keeps moving.
2. **Cleaner file creation:** instead of hammering the shared filesystem
   with thousands of tiny file updates, bblite writes each checkpoint
   cleanly in the background and makes it appear all at once when
   finished (so a crash can never leave a half-written checkpoint).
3. **RAM over local NVMe:** bblite prioritizes node-local RAM
   (`/dev/shm`). Local NVMe drives often slow down dramatically once
   their internal cache fills up (measured ~2 GiB/s → ~0.35 GiB/s on a
   reference node), whereas RAM stays consistently fast.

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
export BBLITE_STAGING_DIR=/dev/shm/my_buffer      # the fast, node-local buffer
export BBLITE_PATTERN="state_* dump_*"            # which files are checkpoints
LD_PRELOAD=$PWD/libbblite.so mpirun -np 256 ./physics_sim
```

Any file your code opens outside your target output directory — or that
does not match your filename pattern — passes straight through
untouched. Unset `BBLITE` and everything is passthrough.

## Essential settings

Everything is controlled by environment variables (a dozen or so in
total — the full table is in
[the docs](https://denisbertini.github.io/bblite-docs/configuration.md/)):

- **Target & buffer paths:** set `BBLITE_STORE` to your cluster folder
  and `BBLITE_STAGING_DIR` to the buffer directory — use node-local RAM
  (`/dev/shm`), which is the only tier bblite implements today (an
  NVMe overflow tier is roadmap work, not shipped). Then switch on with
  `BBLITE=1`.
- **File matching:** `BBLITE_PATTERN` with standard wildcards catches
  only your heavy checkpoint files and ignores small text logs.
- **Drain speed & memory limits:** four background threads copy data out
  by default (~0.4 GiB/s per stream on the reference Lustre system —
  your store may differ; `BBLITE_PROBE=1` measures it), and new
  checkpoints pause briefly if the buffer hits 80% full, so your node
  never runs out of RAM.
- **MPI coordination:** `BBLITE_MPI_SYNC=1` makes background transfers
  finish at `MPI_File_close` and makes files visible to every rank at
  `MPI_Barrier` — the barrier your checkpoint code already has.

## Data safety & guarantees

- **Safe job exit:** when your simulation finishes, bblite holds the
  process until every buffered file has reached the shared disk — your
  restart files are always ready for the next batch job.
- **Loud error reporting:** if the shared filesystem stays broken after
  retries, the run halts with **exit code 70** and a "restart from the
  previous checkpoint" message, rather than leaving silent, incomplete
  checkpoints behind.
- **Immediate local reads:** a process reading back a checkpoint it just
  wrote gets the fast local copy.
- **Read snapshots:** with `BBLITE_FETCH=1`, reading a published
  checkpoint (e.g. at restart) pulls it once per node into the local
  buffer; every rank then reads at RAM speed. A fetch hiccup never fails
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

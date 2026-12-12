#!/usr/bin/env bash
# MPI gate: build + run mpigate under mpirun with barrier-commit enabled.
# Requires mpicc/mpirun on PATH (any of MPICH / Intel MPI / Open MPI).
#   NP=4 bash test/run_mpi.sh
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f libbblite.so ] || make -s
command -v mpicc >/dev/null || { echo "SKIP: no mpicc on PATH" >&2; exit 0; }
command -v mpirun >/dev/null || { echo "SKIP: no mpirun on PATH" >&2; exit 0; }
[ -x mpigate ] || mpicc -O2 -o mpigate test/mpigate.c

NP=${NP:-4}
ROOT=$(mktemp -d "${TMPDIR:-/tmp}/bblite-mpigate.XXXXXX")
trap 'rm -rf "$ROOT"' EXIT
STORE=$ROOT/store STAGE=$ROOT/stage
mkdir -p "$STORE" "$STAGE"
export BBLITE=1 BBLITE_STORE="$STORE" BBLITE_STAGING_DIR="$STAGE" \
       BBLITE_PATTERN='chkpt*' BBLITE_DRAIN_LANES=2 BBLITE_MPI_SYNC=1 \
       BBLITE_VERBOSE=${V:-0}
export LD_PRELOAD=$PWD/libbblite.so

# propagate LD_PRELOAD explicitly across launcher boundaries (flags differ)
OUT=$ROOT/out
if mpirun --version 2>&1 | grep -qi 'open rtem\|openmpi'; then
    mpirun -np "$NP" -x BBLITE -x BBLITE_STORE -x BBLITE_STAGING_DIR \
        -x BBLITE_PATTERN -x BBLITE_DRAIN_LANES -x BBLITE_MPI_SYNC \
        -x LD_PRELOAD ./mpigate >"$OUT" 2>&1 || true
else
    # MPICH / Intel MPI: environment is inherited; -genv for the critical one
    mpirun -np "$NP" -genv LD_PRELOAD "$PWD/libbblite.so" ./mpigate >"$OUT" 2>&1 \
      || mpirun -np "$NP" ./mpigate >"$OUT" 2>&1 || true
fi
cat "$OUT"
grep -q 'MPIGATE OK' "$OUT" || { echo "MPIGATE FAIL" >&2; exit 1; }
echo "MPIGATE OK (np=$NP)"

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
[ -x sharedgate ] || mpicc -O2 -o sharedgate test/sharedgate.c
[ -x fetchgate ] || mpicc -O2 -o fetchgate test/fetchgate.c

NP=${NP:-4}
# tripwire (learned the hard way): a stale or wrongly-linked gate tests the
# MPI you did NOT mean to test; an LD_LIBRARY_PATH leaking another MPI's
# libmpi in at link or run time is enough. Record the linkage of everything.
for b in mpigate sharedgate fetchgate; do
    ldd $b 2>/dev/null | grep -q 'libmpi\.so' && \
        echo "gate $b links: $(ldd $b | grep -m1 'libmpi\.so' | awk '{print $1, $3}')"
done
ROOT=$(mktemp -d "${TMPDIR:-/tmp}/bblite-mpigate.XXXXXX")
trap 'rm -rf "$ROOT"' EXIT
STORE=$ROOT/store STAGE=$ROOT/stage
mkdir -p "$STORE" "$STAGE"
export BBLITE=1 BBLITE_STORE="$STORE" BBLITE_STAGING_DIR="$STAGE" \
       BBLITE_PATTERN='chkpt* fchk*' BBLITE_DRAIN_LANES=2 BBLITE_MPI_SYNC=1 \
       BBLITE_WATERMARK_PCT=${BBLITE_WATERMARK_PCT:-80} \
       BBLITE_VERBOSE=${V:-0}
export LD_PRELOAD=$PWD/libbblite.so
WM0=$BBLITE_WATERMARK_PCT

# propagate LD_PRELOAD explicitly across launcher boundaries (flags differ).
# MPIRUN_EXTRA carries e.g. "--mca io_ompio_file_system direct" (OMPIO) or
# "-genv ROMIO_HINTS ..." so the gate can pin engine internals per variant.
run_gate() {  # $1 = gate binary, $2 = BBLITE_LOGMODE (0/1), $3 = BBLITE_FETCH (0/1)
    local BIN=$1 MODE=${2:-0} FETCH=${3:-0}
    local OUT=$ROOT/out.$BIN.$MODE.$FETCH
    export BBLITE_LOGMODE=$MODE BBLITE_STATS=$ROOT/stats.$BIN.$MODE.$FETCH
    export BBLITE_FETCH=$FETCH BBLITE_FETCH_PATTERN='fchk*'
    # fetchgate reads a freshly written tmpfs-heavy run: give its snapshot
    # cache headroom so the watermark never turns the gate nondeterministic
    [ "$BIN" = fetchgate ] && export BBLITE_WATERMARK_PCT=99 || export BBLITE_WATERMARK_PCT=$WM0
    rm -f "$ROOT"/stats.$BIN.$MODE.$FETCH.*.json
    if mpirun --version 2>&1 | grep -qiE 'open.?rte[m]?|open.?mpi'; then
        mpirun -np "$NP" ${MPIRUN_EXTRA:-} -x BBLITE -x BBLITE_STORE -x BBLITE_STAGING_DIR \
            -x BBLITE_PATTERN -x BBLITE_DRAIN_LANES -x BBLITE_MPI_SYNC \
            -x BBLITE_LOGMODE -x BBLITE_FETCH -x BBLITE_FETCH_PATTERN \
            -x BBLITE_WATERMARK_PCT -x BBLITE_STATS -x LD_PRELOAD ./"$BIN" >"$OUT" 2>&1 || true
    else
        # MPICH / Intel MPI: environment is inherited; -genv for the critical one
        mpirun -np "$NP" ${MPIRUN_EXTRA:-} -genv LD_PRELOAD "$PWD/libbblite.so" ./"$BIN" >"$OUT" 2>&1 \
          || mpirun -np "$NP" ${MPIRUN_EXTRA:-} ./"$BIN" >"$OUT" 2>&1 || true
    fi
    cat "$OUT"
    grep -q "${BIN^^} OK" "$OUT" || { echo "$BIN (logmode=$MODE, fetch=$FETCH) FAIL" >&2; exit 1; }
    # the gate passing is not enough: prove the traffic went THROUGH bblite,
    # not around it (an engine escaping staging still writes byte-exact data).
    # For fetchgate additionally: args 3/4 pin the fetch ECONOMY - one store
    # copy per generation on a single node (2 generations), no more.
    python3 - "$ROOT" "stats.$BIN.$MODE.$FETCH" \
              "${EXP_FETCHES:-}" "${EXP_BYTES:-}" <<'EOF' || exit 1
import glob, json, sys
root, pfx = sys.argv[1], sys.argv[2]
files = glob.glob(f"{root}/{pfx}.*.json")
def tot(k):
    return sum(json.load(open(f)).get(k, 0) for f in files)
staged, pub = tot("files_staged"), tot("files_published")
if not files or staged == 0:
    sys.exit(f"STAGED-TRAFFIC PROOF FAILED: {len(files)} stats files, files_staged={staged}")
if sys.argv[3]:
    fe, fb = int(sys.argv[3]), int(sys.argv[4])
    got_e, got_b, hits, fall = tot("fetches"), tot("bytes_fetched"), tot("fetch_hits"), tot("fetch_fallbacks")
    if got_e != fe or got_b != fb:
        sys.exit(f"FETCH ECONOMY PROOF FAILED: fetches={got_e} want {fe}, "
                 f"bytes_fetched={got_b} want {fb} (hits={hits} fallbacks={fall})")
    print(f"fetch economy proven: {got_e} fetches, {got_b} bytes, {hits} hits, "
          f"{fall} fallbacks (single node)")
print(f"staged traffic proven: {staged} files staged, {pub} published, {len(files)} rank stats")
EOF
    echo "$BIN OK (np=$NP, logmode=$MODE, fetch=$FETCH)"
}
run_gate mpigate 0
run_gate sharedgate 0
run_gate sharedgate 1   # per-writer sparse parts + extent-overlay merge (v2)
# read snapshots (R1): 2 generations, 8 MiB each, exactly one fetch per
# generation per node - the whole point of the node-local snapshot design
EXP_FETCHES=2 EXP_BYTES=$((2 * 8 * 1024 * 1024)) run_gate fetchgate 0 1

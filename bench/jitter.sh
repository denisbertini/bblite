#!/usr/bin/env bash
# bench/jitter.sh - bblite's money experiment, one command:
#   per-checkpoint app time, direct-to-store vs staged (bblite), each on an
#   idle store and under a saturating co-tenant writer. Claim under test:
#   bblite keeps the MEAN and kills the TAIL; the store sees a smoother load.
#
#   STORE=/lustre/rz/alice/bb-test SIZE=128 N=12 GAP=300 LOAD=1 bash bench/jitter.sh
#
# Arms run sequentially; co-tenant only during the *load* arms. Every number
# is printed as "CHKPT i seconds" lines plus a median/p95/max summary/arm.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f libbblite.so ] || make -s
[ -x writer ]      || make -s writer

STORE=${STORE:?set STORE=/absolute/writable/store/dir}
STAGE=${STAGE:-/dev/shm/bblite-bench.$$}
SIZE=${SIZE:-128}          # MiB per checkpoint
N=${N:-12}                 # checkpoints per arm
GAP=${GAP:-300}            # ms of fake compute between checkpoints
LOAD=${LOAD:-1}            # 0 disables the contention arms entirely
LOADMB=${LOADMB:-128}      # MiB per co-tenant dd burst
export BBLITE=1 BBLITE_STORE="$STORE" BBLITE_STAGING_DIR="$STAGE"
export BBLITE_PATTERN='jb_*' BBLITE_DRAIN_LANES=${LANES:-4}
export BBLITE_VERBOSE=${V:-0}

mkdir -p "$STORE" "$STAGE"
STOP=$STAGE/.stop; LOADPID=""

start_load() {
    [ "$LOAD" = 1 ] || return 0
    rm -f "$STOP"
    setsid bash -c '
        while [ ! -e "$1/stop" ]; do
            f="$2/.load.$RANDOM"
            dd if=/dev/urandom of="$f" bs=1M count=$3 oflag=direct status=none 2>/dev/null \
              || dd if=/dev/zero of="$f" bs=1M count=$3 conv=fsync status=none || break
            rm -f "$f"
        done' _ "$STAGE" "$STORE" "$LOADMB" &
    LOADPID=$!
    sleep 2   # let contention reach steady state
}
stop_load() {
    [ -n "$LOADPID" ] || return 0
    touch "$STOP"; kill "$LOADPID" 2>/dev/null || true
    for _ in 1 2 3 4 5 6 7 8 9 10; do pgrep -g "$LOADPID" >/dev/null 2>&1 || break; sleep 1; done
    wait "$LOADPID" 2>/dev/null || true
    rm -f "$STORE"/.load.* "$STOP"; LOADPID=""
}
trap stop_load EXIT

stats() {  # stdin: "CHKPT i s" lines
    awk '{a[++n]=$3} END{
        if (!n) { print "  NO DATA"; exit }
        for(i=1;i<=n;i++) for(j=i+1;j<=n;j++) if(a[j]<a[i]){t=a[i];a[i]=a[j];a[j]=t}
        med = int((n+1)/2)
        i95 = int(n*0.95 + 0.999); if (i95 < 1) i95 = 1; if (i95 > n) i95 = n
        printf "  n=%d  median=%.3f s  p95=%.3f s  max=%.3f s  min=%.3f s\n",
               n, a[med], a[i95], a[n], a[1] }'
}
arm() {  # $1=label  $2=preload("Y"/"N")  $3=load("Y"/"N")
    local label=$1 pre=$2 load=$3
    echo "-- arm: $label (preload=$pre, co-tenant=$load) --"
    [ "$load" = Y ] && start_load
    local envs=()
    [ "$pre" = Y ] && envs=(env LD_PRELOAD="$PWD/libbblite.so")
    local out
    out=$("${envs[@]}" ./writer loop "$STORE/jb_$label" "$SIZE" "$N" "$GAP")
    echo "$out" | sed 's/^/  /'
    echo "$out" | stats
    [ "$load" = Y ] && stop_load
    sleep 3   # settle between arms
}

echo "== bblite jitter bench: store=$STORE stage=$STAGE size=${SIZE}MiB n=$N gap=${GAP}ms =="
arm direct_idle    N N
arm staged_idle    Y N
if [ "$LOAD" = 1 ]; then
    arm direct_load  N Y
    arm staged_load  Y Y
fi

# store-side honesty check: staged files must all have landed at exit
for f in jb_staged_idle_0000 jb_staged_idle_0001; do
    [ -e "$STORE/$f" ] || echo "WARNING: staged commit missing: $f"
done
rm -f "$STORE"/jb_*
echo "== done. interpretation: compare medians (mean cost) and max/p95 (jitter exposure) =="

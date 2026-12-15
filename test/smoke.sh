#!/usr/bin/env bash
# v0 smoke: correctness of staging / drain / commit semantics through the shim.
# Run: make test   (or: bash test/smoke.sh after make)
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f libbblite.so ] || { echo "build first: make" >&2; exit 1; }
[ -x writer ] || make writer >/dev/null

ROOT=$(mktemp -d "${TMPDIR:-/tmp}/bblite-smoke.XXXXXX")
trap 'rm -rf "$ROOT"' EXIT
STORE=$ROOT/store STAGE=$ROOT/stage
mkdir -p "$STORE" "$STAGE"
export BBLITE=1 BBLITE_STORE="$STORE" BBLITE_STAGING_DIR="$STAGE" \
       BBLITE_PATTERN='chkpt*' BBLITE_WATERMARK_PCT=95 BBLITE_DRAIN_LANES=2 \
       BBLITE_STATS="$ROOT/stats" BBLITE_VERBOSE=${V:-0}
P="env LD_PRELOAD=$PWD/libbblite.so"
fail() { echo "SMOKE FAIL: $*" >&2; exit 1; }

# 1. plain spill: after process exit the file is on the store, correct,
#    and staging was reclaimed (exit = commit barrier)
$P ./writer plain "$STORE/chkpt_000000" 64
[ -f "$STORE/chkpt_000000" ]           || fail "chkpt not on store after exit"
[ "$(stat -c%s "$STORE/chkpt_000000")" = $((64*1024*1024)) ] || fail "chkpt size wrong"
./writer verify "$STORE/chkpt_000000" 64 >/dev/null || fail "content mismatch"
[ -z "$(ls -A "$STAGE")" ]             || fail "staging not reclaimed at exit"

# 2. stdio path (fopen/fwrite/fclose)
$P ./writer stdio "$STORE/chkpt_stdio" 16
./writer verify "$STORE/chkpt_stdio" 16 >/dev/null || fail "stdio content mismatch"

# 3. fsync durability barrier
$P ./writer fsync "$STORE/chkpt_fsync" 16
./writer verify "$STORE/chkpt_fsync" 16 >/dev/null || fail "fsync content mismatch"

# 4. slot reuse: rewrite same path 3x within one process (O_TRUNC must not
#    mix checkpoint versions)
$P ./writer rewrite "$STORE/chkpt_reuse" 8
[ "$(stat -c%s "$STORE/chkpt_reuse")" = $((8*1024*1024)) ] || fail "reuse: wrong size"
./writer verify "$STORE/chkpt_reuse" 8 >/dev/null || fail "reuse: content mismatch"

# 5. non-matching pattern passes through untouched
$P ./writer plain "$STORE/other_data" 4
[ "$(stat -c%s "$STORE/other_data")" = $((4*1024*1024)) ] || fail "passthrough write broken"

# 6. ten-checkpoint cadence soak
for i in $(seq 1 10); do $P ./writer plain "$STORE/chkpt_loop_$i" 4; done
for i in $(seq 1 10); do
    ./writer verify "$STORE/chkpt_loop_$i" 4 >/dev/null || fail "loop $i mismatch"
done

# 7. disabled = zero behavior change
BBLITE=0 $P ./writer plain "$STORE/chkpt_off" 4
./writer verify "$STORE/chkpt_off" 4 >/dev/null || fail "BBLITE=0 broken"

# 8. split publish: fsync publishes v1, app keeps writing the same fd,
#    exit drains the grown file. Guards against incremental-publish renaming
#    a hole-carrying tmp over the published prefix (v0 regression).
$P ./writer split "$STORE/chkpt_split" 8
[ "$(stat -c%s "$STORE/chkpt_split")" = $((16*1024*1024)) ] || fail "split: wrong size"
./writer verify "$STORE/chkpt_split" 16 >/dev/null || fail "split: prefix clobbered on re-drain"

# 9. shrink: ftruncate down after writing (no fsync in between) - the
#    published image must match the SHRUNK size, never keep a stale oversized file
$P ./writer shrink "$STORE/chkpt_shrink" 8
[ "$(stat -c%s "$STORE/chkpt_shrink")" = $((4*1024*1024)) ] || fail "shrink: stale oversized image"
./writer verifyhead "$STORE/chkpt_shrink" 4 4 >/dev/null || fail "shrink: content mismatch"

# 10. grow: sparse checkpoint - ftruncate big, fill the head; the hole
#     region must publish as zeros with the exact total size
$P ./writer grow "$STORE/chkpt_grow" 8 2
./writer verifyhead "$STORE/chkpt_grow" 2 8 >/dev/null || fail "grow: sparse publish wrong"

# 11. rename chain a->b->c pre-drain: final name holds the content, the
#     intermediate and original names must not exist on the store
$P ./writer chain "$STORE/chkpt_a" 4
./writer verify "$STORE/chkpt_a.c" 4 >/dev/null     || fail "chain: content lost"
[ ! -e "$STORE/chkpt_a" ]                            || fail "chain: original name leaked"
[ ! -e "$STORE/chkpt_a.b" ]                          || fail "chain: intermediate name leaked"
[ -z "$(ls -A "$STAGE")" ]                           || fail "chain: staging not reclaimed"

# 12. vanish: unlink before exit -> deleted checkpoint never resurrects
#     from the pending drain, and no tmp litter is left behind
$P ./writer vanish "$STORE/chkpt_gone" 4
[ ! -e "$STORE/chkpt_gone" ]                         || fail "vanish: checkpoint resurrected"
[ -z "$(find "$STORE" -name '*.bblite-tmp.*' -print -quit)" ] || fail "vanish: tmp litter"

# 13. stats: BBLITE_STATS produced exact counters for this run
rm -f "$ROOT".stats.*.json "$ROOT"/stats.*.json 2>/dev/null || true
$P ./writer plain "$STORE/chkpt_stats" 8
SF=$(ls "$ROOT"/stats.*.json 2>/dev/null | head -1)
[ -n "$SF" ] || fail "stats: no stats file written"
python3 - "$SF" <<-'EOF' || fail "stats: counters wrong"
import json, sys
d = json.load(open(sys.argv[1]))
assert d["files_staged"] >= 1 and d["drain_failures"] == 0
assert d["bytes_published"] >= 8 * 1024 * 1024   # full-image publish (may re-publish)
assert d["commit_barriers"] >= 1                 # the exit barrier counted
EOF

# 14. hard drain failure = LOUD, never silent: store unusable -> bounded
#     retries, then exit code 70 and NOTHING published (a missing file is
#     honest; a stale one would not be). FILE-AS-STORE, not chmod 500: chmod
#     blocking is a silent NO-OP for root (setuid image builds), whereas
#     ENOTDIR under a file path fails identically at every privilege.
touch "$ROOT/deadstore"
rc=0
BBLITE_RETRY_LIMIT=2 BBLITE_STORE="$ROOT/deadstore" \
    $P ./writer plain "$ROOT/deadstore/chkpt_dead" 2 2>$ROOT/dead.err || rc=$?
[ $rc -eq 70 ]                                   || fail "hard failure: exit code $rc != 70"
grep -q 'FINAL FAILURE' "$ROOT/dead.err"         || fail "hard failure: not loud"
grep -q 'FATAL' "$ROOT/dead.err"                 || fail "hard failure: no FATAL at exit"
[ -f "$ROOT/deadstore" ] && [ ! -s "$ROOT/deadstore" ] || fail "hard failure: store mutated"
rm -f "$ROOT/deadstore"

# 15. transient store failure self-heals: store blocked for ~1 s during a
#     checkpoint cadence -> retries absorb it, exit 0, ALL checkpoints present.
#     chmod-based blocking needs non-root; a root sandbox would pass this
#     gate vacuously, so it says so instead of pretending.
if [ "$(id -u)" = 0 ]; then
    echo "NOTE gate 15: chmod-store-block is a root no-op -- skipped in root" \
         "builds; covered by every unprivileged run (dev laptops)."
else
$P ./writer loop "$STORE/chkpt_heal" 2 6 300 >/dev/null &
LOOPPID=$!
sleep 0.6; chmod 500 "$STORE"
sleep 0.6; chmod 700 "$STORE"
wait $LOOPPID                                      || fail "transient: writer exit != 0"
for i in 0000 0001; do
    [ -f "$STORE/chkpt_heal_$i" ]                  || fail "transient: healed file $i missing"
done
fi

# 16. log mode (v2 prototype, single process): sparse part + merge at the
#     commit barrier publishes the image; unlink sweeps parts and marker
BBLITE_LOGMODE=1 $P ./writer plain "$STORE/chkpt_logm" 4
./writer verify "$STORE/chkpt_logm" 4 >/dev/null  || fail "logmode: merged image wrong"
BBLITE_LOGMODE=1 $P ./writer vanish "$STORE/chkpt_loggone" 2
[ ! -e "$STORE/chkpt_loggone" ]                    || fail "logmode: vanished file resurrected"
[ -z "$(find "$STAGE" -name '*.bblite-part.*' -print -quit)" ] || fail "logmode: parts leaked"

# 17. store probe (mechanics): local-rank-0 probes, prints its measurement,
#     grows the pool, leaves no probe files; checkpoints stay exact
$P env BBLITE_PROBE=1 ./writer loop "$STORE/chkpt_probe" 4 4 300 >/dev/null 2>"$ROOT/probe.err"
grep -q 'probe: 1-stream' "$ROOT/probe.err"        || fail "probe: no measurement line"
[ -z "$(find "$STORE" -name '.bblite-probe.*' -print -quit)" ] || fail "probe: litter left"
for i in 0000 0001; do
    [ -f "$STORE/chkpt_probe_$i" ]                 || fail "probe: checkpoint $i missing"
done

# 18. fetch (R1 read snapshot): bytes exact through a node-local snapshot,
#     one fetch per generation, reopen hits, unlink kills the snapshot
#     (no resurrection), a rewrite refetches the new generation
BBLITE=0 $P ./writer plain "$STORE/chkpt_fetch" 4      # generation lands straight on the store
rm -f "$ROOT"/fstats.*.json
BBLITE_FETCH=1 BBLITE_STATS="$ROOT/fstats" $P ./writer verify "$STORE/chkpt_fetch" 4 \
    || fail "fetch: verify through snapshot failed"
BBLITE_FETCH=1 BBLITE_STATS="$ROOT/fstats" $P ./writer verify "$STORE/chkpt_fetch" 4 \
    || fail "fetch: snapshot reopen failed"
python3 - "$ROOT" <<-'EOF' || fail "fetch: stats wrong"
import glob, json, sys
ds = [json.load(open(p)) for p in glob.glob(sys.argv[1] + "/fstats.*.json")]
assert ds, "no fetch stats files"
assert sum(d["fetches"] for d in ds) == 1, ds
assert sum(d["bytes_fetched"] for d in ds) == 4 * 1024 * 1024, ds
assert sum(d["fetch_hits"] for d in ds) >= 1, ds
assert sum(d["fetch_fallbacks"] for d in ds) == 0, ds
assert all(d["files_staged"] == 0 for d in ds), ds   # reads never count as staged
EOF
[ -e "$STAGE/.bblite-snap/chkpt_fetch" ]              || fail "fetch: snapshot not created"
BBLITE_FETCH=1 $P ./writer vanish "$STORE/chkpt_fetch" 4
[ ! -e "$STORE/chkpt_fetch" ]                         || fail "fetch: vanish left the store file"
[ ! -e "$STAGE/.bblite-snap/chkpt_fetch" ]            || fail "fetch: deleted file still cached"
rc=0; BBLITE_FETCH=1 $P ./writer verify "$STORE/chkpt_fetch" 4 || rc=$?
[ $rc -ne 0 ]                                         || fail "fetch: snapshot resurrected a deleted file"
BBLITE_FETCH=1 $P ./writer plain "$STORE/chkpt_fetch" 8 \
    || fail "fetch: rewrite failed"
BBLITE_FETCH=1 $P ./writer verify "$STORE/chkpt_fetch" 8 \
    || fail "fetch: new generation not refetched (stale snapshot served)"

# 19. fetch failure doctrine: a broken snapshot tier NEVER fails a read.
#     Block the snapshot namespace with a regular file: every fetch must
#     fall back to the store, counted, and the bytes must still be right.
rm -rf "$STAGE/.bblite-snap"   # test 18 left the gen-2 snapshot in place
touch "$STAGE/.bblite-snap"
rm -f "$ROOT"/fbstats.*.json
BBLITE_FETCH=1 BBLITE_STATS="$ROOT/fbstats" $P ./writer verify "$STORE/chkpt_fetch" 8 \
    || fail "fallback: read through a broken cache must still succeed"
rm -f "$STAGE/.bblite-snap"
python3 - "$ROOT" <<-'EOF' || fail "fallback: stats wrong"
import glob, json, sys
d = json.load(open(glob.glob(sys.argv[1] + "/fbstats.*.json")[0]))
assert d["fetches"] == 0 and d["fetch_fallbacks"] >= 1, d
assert d["perm_failed"] == 0, d
EOF

# 20. durability outranks speed: at the watermark the read cache yields
#     (watermark 0 => every fetch falls back); the read stays correct, exit 0
rm -f "$ROOT"/wmstats.*.json
BBLITE_FETCH=1 BBLITE_WATERMARK_PCT=0 BBLITE_STATS="$ROOT/wmstats" \
    $P ./writer verify "$STORE/chkpt_fetch" 8 \
    || fail "watermark: read must succeed on fallback"
python3 - "$ROOT" <<-'EOF' || fail "watermark: stats wrong"
import glob, json, sys
d = json.load(open(glob.glob(sys.argv[1] + "/wmstats.*.json")[0]))
assert d["fetches"] == 0 and d["fetch_fallbacks"] >= 1, d
EOF

# 21. tier pressure degrades to passthrough, NEVER to OOM/ENOSPC: with a
#     tiny explicit budget, new checkpoints are written directly to the
#     store (loud warning, counted), the run succeeds, bytes are exact
rm -f "$ROOT"/capstats.*.json
BBLITE_STAGE_MAX_BYTES=4194304 BBLITE_STATS="$ROOT/capstats" \
    $P ./writer plain "$STORE/chkpt_cap" 8              || fail "capacity: run must still succeed"
./writer verify "$STORE/chkpt_cap" 8 >/dev/null         || fail "capacity: bytes must be on the store"
python3 - "$ROOT" <<-'EOF' || fail "capacity: stats wrong"
import glob, json, sys
d = json.load(open(glob.glob(sys.argv[1] + "/capstats.*.json")[0]))
assert d["capacity_passthroughs"] >= 1, d
assert d["files_staged"] == 0, d            # never staged: straight to the store
assert d["perm_failed"] == 0, d
EOF

echo "SMOKE OK"

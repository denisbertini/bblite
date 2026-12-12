/* bblite.h - public API of the bblite staging shim (GPL-3.0-or-later, see LICENSE).
 *
 * LD_PRELOAD users never include this file; it exists for applications or
 * runtime libraries that want explicit commit control beyond the automatic
 * barriers (fsync / MPI rendezvous / process exit). All functions are safe
 * no-ops when staging is disabled.
 */
#ifndef BBLITE_H
#define BBLITE_H

#ifdef __cplusplus
extern "C" {
#endif

/* Drain every staged file and block until the store has them (atomic
 * publish). Returns 0 when everything is durable, -1 when a file reached
 * permanent drain failure - in that case the new checkpoints are NOT
 * sound and the caller must decide (abort the run, keep computing on
 * older restart points, ...). Same machinery as fsync-per-file, the MPI
 * rendezvous hooks (BBLITE_MPI_SYNC=1) and the exit commit barrier. */
int bblite_commit_all(void);

/* Write the current decision counters to BBLITE_STATS.<pid>.json without
 * waiting for process exit (the destructor performs the final dump). */
void bblite_stats_dump(void);

#ifdef __cplusplus
}
#endif

#endif /* BBLITE_H */

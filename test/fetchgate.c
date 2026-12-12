/* fetchgate.c - READ SNAPSHOT gate for bblite (BBLITE_FETCH=1, R1).
 *
 * gen 1: rank 0 writes an 8 MiB checkpoint (bblite write path: close +
 *        barrier commit publishes it). All ranks then open it READ-ONLY:
 *        exactly one process per node copies the generation into the
 *        staging tier (the snapshot); every rank attaches to that same
 *        local copy and byte-exact verifies gen 1. A second open must
 *        still serve gen 1 (snapshot hit path).
 * gen 2: rank 0 REWRITES the same path (the write-open invalidation is
 *        under test), barrier commits the new generation, and every rank
 *        must now read gen 2 - refetch, never the stale snapshot.
 *
 * The node-level fetch ECONOMY (exactly one store copy per generation on
 * a single node) is asserted from BBLITE_STATS by run_mpi.sh: fetches
 * must total exactly 2 across all ranks (one winner per generation),
 * bytes_fetched exactly 2 * SIZE. Content correctness is verified here
 * byte-exactly by every rank.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <fcntl.h>
#include <limits.h>
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define SIZE (8 * 1024 * 1024)
#define CHUNK (64 * 1024)

static unsigned char byte_at(long k, int gen)
{
    return (unsigned char)((k * 13 + k / 4096 + gen * 101) & 0xff);
}

static void write_gen(const char* path, unsigned char* buf, int gen)
{
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { perror("open write"); exit(1); }
    for (long off = 0; off < SIZE; off += CHUNK) {
        for (long i = 0; i < CHUNK; i++)
            buf[i] = byte_at(off + i, gen);
        if (write(fd, buf, CHUNK) != CHUNK) { perror("write"); exit(1); }
    }
    if (close(fd) != 0) { perror("close write"); exit(1); }
}

static int read_verify(const char* path, unsigned char* buf, int gen)
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) { perror("open read"); return 1; }
    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size != SIZE) {
        fprintf(stderr, "bad size after fetch: %lld\n", (long long)st.st_size);
        return 1;
    }
    long off = 0;
    ssize_t got;
    while ((got = read(fd, buf, CHUNK)) > 0) {
        for (ssize_t i = 0; i < got; i++)
            if (buf[i] != byte_at(off + i, gen)) {
                fprintf(stderr, "content mismatch at %ld (want gen %d)\n", off + i, gen);
                close(fd);
                return 1;
            }
        off += got;
    }
    if (got < 0 || off != SIZE) { perror("read"); close(fd); return 1; }
    if (close(fd) != 0) { perror("close read"); return 1; }
    return 0;
}

int main(int argc, char** argv)
{
    MPI_Init(&argc, &argv);
    int rank, n;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &n);
    char* store = getenv("BBLITE_STORE");
    if (!store) { fprintf(stderr, "BBLITE_STORE unset\n"); MPI_Abort(MPI_COMM_WORLD, 2); }
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/fchk_snap", store);
    unsigned char* buf = malloc(CHUNK);

    int bad = 0;
    if (rank == 0)
        write_gen(path, buf, 1);
    MPI_Barrier(MPI_COMM_WORLD);          /* commit point: gen 1 durable+visible */

    bad |= read_verify(path, buf, 1);     /* attach to snapshot (one fetch/node) */
    bad |= read_verify(path, buf, 1);     /* reopen: snapshot hit path          */
    MPI_Barrier(MPI_COMM_WORLD);

    if (rank == 0)
        write_gen(path, buf, 2);          /* write-open invalidates local snapshot */
    MPI_Barrier(MPI_COMM_WORLD);          /* commit point: gen 2 durable+visible   */

    bad |= read_verify(path, buf, 2);     /* must REFETCH, never serve gen 1    */

    int all;
    MPI_Allreduce(&bad, &all, 1, MPI_INT, MPI_LOR, MPI_COMM_WORLD);
    if (all == 0 && rank == 0)
        printf("FETCHGATE OK\n");
    else if (all != 0 && rank == 0)
        printf("FETCHGATE FAIL (bad=%d)\n", bad);
    MPI_Finalize();
    return all != 0;
}

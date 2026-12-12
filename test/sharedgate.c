/* sharedgate.c - same-node MULTI-RANK SHARED FILE gate for bblite.
 *
 * One logical file, N ranks, disjoint 4 MiB ranges: the shape of every
 * collective MPI-IO/HDF5 dump. Scope is honest: this proves the SAME-NODE
 * case (all ranks share one staging inode, publishes are full-image, so
 * the last drain wins with merged content). MULTI-NODE shared files remain
 * v2 (per-writer logs + drain merge, docs/ROADMAP.md §2) and are
 * deliberately NOT claimed here.
 *
 * Test order removes the one nondeterminism: open and write the range,
 * then barrier (all fds open: barrier-commit drains cannot free the shared
 * staging inode because refs>0), then close, then barrier-commit, verify.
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
#include <unistd.h>

#define CHUNK (4 * 1024 * 1024)

static unsigned char byte_at(long k, int seed)
{
    return (unsigned char)((k * 31 + k / 8128 + seed * 7) & 0xff);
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
    snprintf(path, sizeof path, "%s/chkpt_shared", store);

    int fd = open(path, O_WRONLY | O_CREAT, 0644);
    if (fd < 0) { perror("open"); MPI_Abort(MPI_COMM_WORLD, 1); }
    unsigned char* buf = malloc(CHUNK);
    for (long i = 0; i < CHUNK; i++)
        buf[i] = byte_at((long)rank * CHUNK + i, rank);
    if (pwrite(fd, buf, CHUNK, (off_t)rank * CHUNK) != CHUNK) { perror("pwrite"); return 1; }
    MPI_Barrier(MPI_COMM_WORLD); // all ranges written, all fds still open
    if (close(fd) != 0) { perror("close"); return 1; }
    MPI_Barrier(MPI_COMM_WORLD); // commit point (BBLITE_MPI_SYNC): merged image

    int bad = 0;
    int vfd = open(path, O_RDONLY);
    if (vfd < 0) { perror("open verify"); bad = 1; }
    long off = 0;
    ssize_t got;
    while (!bad && (got = pread(vfd, buf, CHUNK, off)) > 0) {
        for (ssize_t i = 0; i < got; i++)
            if (buf[i] != byte_at(off + i, (int)((off + i) / CHUNK))) {
                fprintf(stderr, "SHARED VERIFY MISMATCH at byte %ld\n", off + i);
                bad = 1;
            }
        off += got;
    }
    if (!bad && off != (long)n * CHUNK) {
        fprintf(stderr, "SHARED VERIFY size %ld want %ld\n", off, (long)n * CHUNK);
        bad = 1;
    }
    if (vfd >= 0) close(vfd);
    free(buf);
    int total_bad = 0;
    MPI_Allreduce(&bad, &total_bad, 1, MPI_INT, MPI_LOR, MPI_COMM_WORLD);
    if (rank == 0)
        printf(total_bad ? "SHAREDGATE FAIL\n" : "SHAREDGATE OK\n");
    MPI_Finalize();
    return total_bad ? 1 : 0;
}

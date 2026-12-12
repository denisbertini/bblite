/* mpigate.c - MPI correctness gate for bblite's PMPI rendezvous.
 *
 * Each rank writes two 4 MiB checkpoints of a rank-seeded pattern:
 *   chkpt_posix_<r>  via plain open/write/close (ROMIO-independent path),
 *   chkpt_mpiio_<r>  via MPI_File_open/write_all/close (MPI-IO path).
 * Then ONE MPI_Barrier with BBLITE_MPI_SYNC=1. Every rank then reads EVERY
 * rank's files with plain open+read from the store. With the barrier-commit
 * contract, all bytes must be present and correct immediately after that
 * barrier; a missing or zero-clobbered file fails the gate.
 *
 * build: mpicc -O2 -o mpigate test/mpigate.c
 * run:   see test/run_mpi.sh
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

#define MB (1024 * 1024)
#define SIZE (4 * MB)
#define CHUNK (256 * 1024)

static unsigned char byte_at(long k, int rank)
{
    return (unsigned char)((k * 31 + k / 8128 + rank * 7) & 0xff);
}

static int write_file_posix(const char* path, int rank)
{
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { perror("open"); return 1; }
    unsigned char* buf = malloc(CHUNK);
    for (long off = 0; off < SIZE; off += CHUNK) {
        for (long i = 0; i < CHUNK; i++) buf[i] = byte_at(off + i, rank);
        long put = 0;
        while (put < CHUNK) {
            ssize_t w = write(fd, buf + put, CHUNK - put);
            if (w <= 0) { perror("write"); return 1; }
            put += w;
        }
    }
    free(buf);
    return close(fd) == 0 ? 0 : (perror("close"), 1);
}

static int write_file_mpiio(int rank, const char* path)
{
    // own singleton communicator: a collective File_open needs ALL members
    // to pass the same file name, so each rank gets its own comm (rank r is
    // alone in it) and is necessarily ROMIO's aggregator for its own file.
    MPI_Comm own;
    MPI_Comm_split(MPI_COMM_WORLD, rank, 0, &own);
    MPI_File fh;
    int rc = MPI_File_open(own, (char*)path, MPI_MODE_CREATE | MPI_MODE_WRONLY,
                           MPI_INFO_NULL, &fh);
    if (rc != MPI_SUCCESS) { fprintf(stderr, "MPI_File_open rc=%d\n", rc); return 1; }
    unsigned char* buf = malloc(CHUNK);
    MPI_Status st;
    for (long off = 0; off < SIZE; off += CHUNK) {
        for (long i = 0; i < CHUNK; i++) buf[i] = byte_at(off + i, rank);
        rc = MPI_File_write_at_all(fh, off, buf, CHUNK, MPI_BYTE, &st);
        if (rc != MPI_SUCCESS) { fprintf(stderr, "MPI_File_write_at_all rc=%d\n", rc); return 1; }
    }
    free(buf);
    rc = MPI_File_close(&fh);
    MPI_Comm_free(&own);
    return rc == MPI_SUCCESS ? 0 : (fprintf(stderr, "MPI_File_close rc=%d\n", rc), 1);
}

static int verify_file(const char* path, int seedrank)
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) { perror(path); return 1; }
    unsigned char* buf = malloc(CHUNK);
    long off = 0;
    ssize_t got;
    while ((got = read(fd, buf, CHUNK)) > 0) {
        for (ssize_t i = 0; i < got; i++)
            if (buf[i] != byte_at(off + i, seedrank)) {
                fprintf(stderr, "VERIFY MISMATCH %s at byte %ld\n", path, off + i);
                return 1;
            }
        off += got;
    }
    if (off != SIZE) { fprintf(stderr, "VERIFY short %s: %ld\n", path, off); return 1; }
    free(buf);
    return close(fd) == 0 ? 0 : 1;
}

int main(int argc, char** argv)
{
    MPI_Init(&argc, &argv);
    int rank, n;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &n);

    char* store = getenv("BBLITE_STORE");
    if (!store) { fprintf(stderr, "BBLITE_STORE unset\n"); MPI_Abort(MPI_COMM_WORLD, 2); }

    char pposix[PATH_MAX], pmpiio[PATH_MAX];
    snprintf(pposix, sizeof pposix, "%s/chkpt_posix_%d", store, rank);
    snprintf(pmpiio, sizeof pmpiio, "%s/chkpt_mpiio_%d", store, rank);

    int bad = 0;
    bad |= write_file_posix(pposix, rank);
    bad |= write_file_mpiio(rank, pmpiio);
    if (bad) MPI_Abort(MPI_COMM_WORLD, 1);

    /* THE commit point: with BBLITE_MPI_SYNC=1 every rank's staged bytes are
     * durable on the store before this call returns on ANY rank. */
    MPI_Barrier(MPI_COMM_WORLD);

    /* every rank reads every rank's files - cross-rank visibility, mid-run */
    for (int r = 0; r < n; r++) {
        char p[PATH_MAX];
        snprintf(p, sizeof p, "%s/chkpt_posix_%d", store, r);
        bad |= verify_file(p, r);
        snprintf(p, sizeof p, "%s/chkpt_mpiio_%d", store, r);
        bad |= verify_file(p, r);
    }
    int total_bad = 0;
    MPI_Allreduce(&bad, &total_bad, 1, MPI_INT, MPI_LOR, MPI_COMM_WORLD);

    if (rank == 0)
        printf(total_bad ? "MPIGATE FAIL\n" : "MPIGATE OK\n");
    MPI_Finalize();
    return total_bad ? 1 : 0;
}

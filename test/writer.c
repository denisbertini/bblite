// writer.c - deterministic checkpoint writer/verifier for bblite tests.
// usage: writer plain|fsync|stdio|rewrite|verify <path> <MB>
// content: byte at offset k == (k*31 + k/8128) & 0xff  (position-dependent)
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define CHUNK (1024 * 1024)

static unsigned char byte_at(long k) { return (unsigned char)((k * 31 + k / 8128) & 0xff); }

static void fill(unsigned char* buf, long off)
{
    for (int i = 0; i < CHUNK; i++)
        buf[i] = byte_at(off + i);
}

static int write_pass(const char* path, long total, int do_fsync)
{
    unsigned char* buf = malloc(CHUNK);
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { perror("open"); return 1; }
    for (long off = 0; off < total; off += CHUNK) {
        fill(buf, off);
        long put = 0;
        while (put < CHUNK) {
            ssize_t w = write(fd, buf + put, CHUNK - put);
            if (w <= 0) { perror("write"); return 1; }
            put += w;
        }
    }
    free(buf);
    if (do_fsync && fsync(fd) != 0) { perror("fsync"); return 1; }
    if (close(fd) != 0) { perror("close"); return 1; }
    return 0;
}

int main(int argc, char** argv)
{
    if (argc < 4) {
        fprintf(stderr, "usage: %s plain|fsync|stdio|rewrite|verify <path> <MB>   |   loop <pathbase> <MB> <N> <gap_ms>\n",
                argv[0]);
        return 2;
    }
    const char* mode = argv[1];
    const char* path = argv[2];
    const long total = atol(argv[3]) * 1024L * 1024L;

    if (!strcmp(mode, "plain") || !strcmp(mode, "fsync"))
        return write_pass(path, total, !strcmp(mode, "fsync"));

    if (!strcmp(mode, "split")) {  // write MB, fsync (publish v1), keep
        // writing to the SAME fd another MB, close: exercises the
        // incremental re-drain of an already-published file.
        unsigned char* buf = malloc(CHUNK);
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) { perror("open split"); return 1; }
        for (int pass = 0; pass < 2; pass++) {
            for (long off = 0; off < total; off += CHUNK) {
                fill(buf, (long)pass * total + off);
                long put = 0;
                while (put < CHUNK) {
                    ssize_t w = write(fd, buf + put, CHUNK - put);
                    if (w <= 0) { perror("split write"); return 1; }
                    put += w;
                }
            }
            if (pass == 0 && fsync(fd) != 0) { perror("split fsync"); return 1; }
        }
        if (close(fd) != 0) { perror("split close"); return 1; }
        return 0;
    }

    if (!strcmp(mode, "rewrite")) {   // same slot, 3 versions, in one process
        for (int pass = 0; pass < 3; pass++)
            if (write_pass(path, total, 0))
                return 1;
        return 0;
    }

    if (!strcmp(mode, "loop")) {      // cadence: N checkpoints in ONE process
        const int n = argc > 4 ? atoi(argv[4]) : 8;          // argv[2]=path BASE
        const int gap_ms = argc > 5 ? atoi(argv[5]) : 200;   // fake compute
        unsigned char* buf = malloc(CHUNK);
        for (int i = 0; i < n; i++) {
            char p[1024];
            snprintf(p, sizeof p, "%s_%04d", path, i % 2);   // rotate 2 slots
            struct timespec t0, t1;
            clock_gettime(CLOCK_MONOTONIC, &t0);
            int fd = open(p, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd < 0) { perror("open loop"); return 1; }
            for (long off = 0; off < total; off += CHUNK) {
                fill(buf, off);
                long put = 0;
                while (put < CHUNK) {
                    ssize_t w = write(fd, buf + put, CHUNK - put);
                    if (w <= 0) { perror("write loop"); return 1; }
                    put += w;
                }
            }
            if (close(fd) != 0) { perror("close loop"); return 1; }
            clock_gettime(CLOCK_MONOTONIC, &t1);
            printf("CHKPT %d %.3f\n", i + 1,
                   (double)(t1.tv_sec - t0.tv_sec) + (t1.tv_nsec - t0.tv_nsec) / 1e9);
            fflush(stdout);
            struct timespec g = {gap_ms / 1000, (long)(gap_ms % 1000) * 1000000L};
            nanosleep(&g, 0);
        }
        return 0;
    }

    unsigned char* buf = malloc(CHUNK);
    if (!strcmp(mode, "stdio")) {
        FILE* f = fopen(path, "w");
        if (!f) { perror("fopen"); return 1; }
        for (long off = 0; off < total; off += CHUNK) {
            fill(buf, off);
            if (fwrite(buf, 1, CHUNK, f) != CHUNK) { fprintf(stderr, "fwrite short\n"); return 1; }
        }
        if (fclose(f) != 0) { perror("fclose"); return 1; }
        return 0;
    }

    if (!strcmp(mode, "verify")) {
        int fd = open(path, O_RDONLY);
        if (fd < 0) { perror("open verify"); return 1; }
        long off = 0, got;
        while ((got = read(fd, buf, CHUNK)) > 0) {
            for (long i = 0; i < got; i++)
                if (buf[i] != byte_at(off + i)) {
                    fprintf(stderr, "VERIFY MISMATCH at byte %ld\n", off + i);
                    return 1;
                }
            off += got;
        }
        unsigned char t;
        long extra = 0;
        while (read(fd, &t, 1) == 1) extra++;
        if (off != total || extra != 0) {
            fprintf(stderr, "VERIFY wrong size: %ld bytes (+%ld trailing), want %ld\n",
                    off, extra, total);
            return 1;
        }
        printf("VERIFY OK\n");
        return 0;
    }
    return 2;
}

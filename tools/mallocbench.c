/*
 * mallocbench: measures the CPU cost of one glibc malloc/free pair at the
 * size classes a measured workload actually allocates, then converts a
 * per-phase allocation histogram into the recoverable-CPU ceiling for
 * replacing glibc malloc.
 *
 * Built from the session's own size distribution (the alloc-instrument TSV),
 * never from published numbers. Single-threaded by design: glibc arenas
 * usually stay per-thread on this pipeline, so pair cost is measured without
 * cross-thread contention; the ADR records that as a bias that understates
 * the ceiling (favouring the status quo).
 *
 * usage: mallocbench <delta.tsv> <out.json> <records_in_window>
 *
 * Model: one realloc is costed as one pair at its new size. Free cost rides
 * with the allocation it belongs to, so free counts are not doubled in.
 *
 * cc -O2 -o mallocbench tools/mallocbench.c
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <time.h>

#define MAX_CLASSES 32
#define MAX_PHASES 8

static double now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1e9 + (double)ts.tv_nsec;
}

/* ns per malloc/free pair for one size, timed to at least ~60 ms or 100k pairs. */
static double measure_pair_ns(size_t size) {
    const long warmup_pairs = 10000;
    const long min_pairs = 100000;
    const double min_ns = 60e6;

    for (long i = 0; i < warmup_pairs; i++) {
        void *p = malloc(size);
        __asm__ volatile("" :: "r"(p) : "memory");
        free(p);
    }
    double elapsed = 0.0;
    long pairs = 0;
    while (elapsed < min_ns && pairs < (long)1e9) {
        double start = now_ns();
        for (long i = 0; i < min_pairs; i++) {
            void *p = malloc(size);
            __asm__ volatile("" :: "r"(p) : "memory");
            free(p);
        }
        elapsed += now_ns() - start;
        pairs += min_pairs;
    }
    return elapsed / (double)pairs;
}

int main(int argc, char **argv) {
    if (argc != 4) {
        fprintf(stderr, "usage: %s <delta.tsv> <out.json> <records_in_window>\n", argv[0]);
        return 2;
    }
    double records = atof(argv[3]);
    if (records <= 0) {
        fprintf(stderr, "records_in_window must be positive\n");
        return 2;
    }

    /* Distinct measured size classes (mean size from the distribution). */
    size_t class_size[MAX_CLASSES];
    int class_seen[MAX_CLASSES];
    int nclasses = 0;

    /* Per phase, pairs per record per class. */
    static double pairs_per_record[MAX_PHASES][MAX_CLASSES];
    const char *phase_names[MAX_PHASES] = {"other", "decode", "map", "enqueue", "writer_txn"};

    FILE *in = fopen(argv[1], "r");
    if (!in) {
        perror("open tsv");
        return 2;
    }
    char line[512];
    long rows = 0;
    while (fgets(line, sizeof line, in)) {
        if (line[0] == '#') continue;
        char phase[32];
        unsigned long bucket_max, ac, ab, rc, rb, fc, fb;
        if (sscanf(line, "%31s\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu",
                   phase, &bucket_max, &ac, &ab, &rc, &rb, &fc, &fb) != 8) {
            continue;
        }
        unsigned long pairs = ac + rc;
        if (pairs == 0) continue;
        unsigned long bytes = ab + rb;
        size_t mean = (size_t)(bytes / pairs);
        if (mean == 0) mean = 1;

        int phase_index = -1;
        for (int p = 0; p < MAX_PHASES; p++) {
            if (strcmp(phase, phase_names[p]) == 0) { phase_index = p; break; }
        }
        if (phase_index < 0) continue;

        int class_index = -1;
        for (int c = 0; c < nclasses; c++) {
            if (class_size[c] == mean) { class_index = c; break; }
        }
        if (class_index < 0) {
            if (nclasses >= MAX_CLASSES) continue;
            class_index = nclasses++;
            class_size[class_index] = mean;
            class_seen[class_index] = 1;
        }
        pairs_per_record[phase_index][class_index] += (double)pairs / records;
        rows++;
    }
    fclose(in);
    if (rows == 0) {
        fprintf(stderr, "no usable rows in %s\n", argv[1]);
        return 2;
    }

    double pair_ns[MAX_CLASSES];
    for (int c = 0; c < nclasses; c++) {
        pair_ns[c] = measure_pair_ns(class_size[c]);
    }

    FILE *out = fopen(argv[2], "w");
    if (!out) {
        perror("open out");
        return 2;
    }
    fprintf(out, "{\n");
    fprintf(out, "  \"model\": \"one glibc malloc/free pair per alloc/realloc at the measured mean size; single-threaded, no cross-arena contention\",\n");
    fprintf(out, "  \"records_in_window\": %.1f,\n", records);
    fprintf(out, "  \"size_classes\": [\n");
    for (int c = 0; c < nclasses; c++) {
        fprintf(out, "    {\"mean_size_bytes\": %zu, \"ns_per_pair\": %.2f}%s\n",
                class_size[c], pair_ns[c], c + 1 < nclasses ? "," : "");
    }
    fprintf(out, "  ],\n");
    fprintf(out, "  \"phase_ceiling_ns_per_record\": {\n");
    for (int p = 0; p < MAX_PHASES; p++) {
        double total = 0.0;
        for (int c = 0; c < nclasses; c++) total += pairs_per_record[p][c] * pair_ns[c];
        fprintf(out, "    \"%s\": %.1f%s\n", phase_names[p], total,
                p + 1 < MAX_PHASES ? "," : "");
    }
    fprintf(out, "  },\n");
    double all = 0.0;
    for (int p = 0; p < MAX_PHASES; p++) {
        for (int c = 0; c < nclasses; c++) all += pairs_per_record[p][c] * pair_ns[c];
    }
    fprintf(out, "  \"total_ceiling_ns_per_record\": %.1f\n", all);
    fprintf(out, "}\n");
    fclose(out);

    printf("mallocbench: %d size classes, records=%.0f, total ceiling %.1f ns/record\n",
           nclasses, records, all);
    return 0;
}

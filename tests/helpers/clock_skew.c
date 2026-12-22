/* LD_PRELOAD shim that adds an offset to the wall clock, for multi-master clock
 * skew tests.
 *
 * The offset is in microseconds. It is read from the file "$SKEW_FILE.<pid>"
 * if it exists (one skew for each process), else from the file in $SKEW_FILE.
 * If the variable or the files do not exist, the offset is 0.
 * The shim reads the file again at most every 50 ms.
 * Only CLOCK_REALTIME changes. Monotonic clocks do not change. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define SKEW_REFRESH_NS 50000000LL

typedef int (*gettimeofday_fn)(struct timeval *, void *);
typedef int (*clock_gettime_fn)(clockid_t, struct timespec *);

static gettimeofday_fn real_gettimeofday;
static clock_gettime_fn real_clock_gettime;

static long long skew_usec;
static long long skew_next_read_ns;

static long long readSkewFile(void) {
  const char *path = getenv("SKEW_FILE");
  if (path == NULL)
    return 0;
  char own[4096];
  snprintf(own, sizeof(own), "%s.%d", path, (int)getpid());
  FILE *fp = fopen(own, "r");
  if (fp == NULL)
    fp = fopen(path, "r");
  if (fp == NULL)
    return 0;
  long long v = 0;
  if (fscanf(fp, "%lld", &v) != 1)
    v = 0;
  fclose(fp);
  return v;
}

static long long currentSkew(void) {
  if (real_clock_gettime == NULL)
    real_clock_gettime = (clock_gettime_fn)dlsym(RTLD_NEXT, "clock_gettime");

  struct timespec mono;
  real_clock_gettime(CLOCK_MONOTONIC_COARSE, &mono);
  long long now_ns = (long long)mono.tv_sec * 1000000000LL + mono.tv_nsec;

  if (now_ns >= __atomic_load_n(&skew_next_read_ns, __ATOMIC_RELAXED)) {
    __atomic_store_n(&skew_usec, readSkewFile(), __ATOMIC_RELAXED);
    __atomic_store_n(&skew_next_read_ns, now_ns + SKEW_REFRESH_NS,
                     __ATOMIC_RELAXED);
  }
  return __atomic_load_n(&skew_usec, __ATOMIC_RELAXED);
}

int gettimeofday(struct timeval *tv, void *tz) {
  if (real_gettimeofday == NULL)
    real_gettimeofday = (gettimeofday_fn)dlsym(RTLD_NEXT, "gettimeofday");

  int ret = real_gettimeofday(tv, tz);
  if (ret != 0)
    return ret;

  long long us =
      (long long)tv->tv_sec * 1000000LL + tv->tv_usec + currentSkew();
  tv->tv_sec = us / 1000000LL;
  tv->tv_usec = us % 1000000LL;
  return ret;
}

int clock_gettime(clockid_t clk, struct timespec *ts) {
  if (real_clock_gettime == NULL)
    real_clock_gettime = (clock_gettime_fn)dlsym(RTLD_NEXT, "clock_gettime");

  int ret = real_clock_gettime(clk, ts);
  if (ret != 0)
    return ret;
  if (clk != CLOCK_REALTIME && clk != CLOCK_REALTIME_COARSE)
    return ret;

  long long ns = (long long)ts->tv_sec * 1000000000LL + ts->tv_nsec +
                 currentSkew() * 1000LL;
  ts->tv_sec = ns / 1000000000LL;
  ts->tv_nsec = ns % 1000000000LL;
  return ret;
}

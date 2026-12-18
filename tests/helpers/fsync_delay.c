/* LD_PRELOAD shim that makes fsync() and fdatasync() slow, for multi-master
 * tests of a busy disk.
 *
 * The delay is in microseconds. It is read from the file in $FSYNC_DELAY_FILE
 * at each call. If the variable or the file does not exist, the delay is 0.
 * The delay occurs in the thread that calls fsync(), before the real call. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

typedef int (*fsync_fn)(int);

static fsync_fn real_fsync;
static fsync_fn real_fdatasync;

static void fsyncDelay(void) {
  const char *path = getenv("FSYNC_DELAY_FILE");
  if (path == NULL)
    return;
  FILE *fp = fopen(path, "r");
  if (fp == NULL)
    return;
  long long us = 0;
  if (fscanf(fp, "%lld", &us) != 1)
    us = 0;
  fclose(fp);
  while (us > 0) {
    long long step = us > 1000000 ? 1000000 : us;
    usleep((useconds_t)step);
    us -= step;
  }
}

int fsync(int fd) {
  if (real_fsync == NULL)
    real_fsync = (fsync_fn)dlsym(RTLD_NEXT, "fsync");
  fsyncDelay();
  return real_fsync(fd);
}

int fdatasync(int fd) {
  if (real_fdatasync == NULL)
    real_fdatasync = (fsync_fn)dlsym(RTLD_NEXT, "fdatasync");
  fsyncDelay();
  return real_fdatasync(fd);
}

/* LD_PRELOAD shim: SIGKILL this process at an exact file-mutating syscall.
 *
 * FOLD_CRASH_AT=N     1-based index among counted calls (0 or unset: only count)
 * FOLD_CRASH_MODE=    before | after | torn   (torn: half of a write reaches the file)
 * FOLD_CRASH_MATCH=s  only count calls whose file path contains s
 * FOLD_CRASH_ARM=path counting starts once this file exists
 * FOLD_CRASH_LOG=path append one line per counted call
 *
 * SIGKILL keeps the page cache, so this models process death, not power loss.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdarg.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static long counted;

static int fd_path(int fd, char *out, size_t size) {
    char link[64];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, out, size - 1);
    if (n < 0) return 0;
    out[n] = 0;
    return 1;
}

static void die(void) {
    kill(getpid(), SIGKILL);
    for (;;) pause();
}

/* Returns 0 (not selected), or the selected mode's first letter. */
static int hit(const char *name, const char *path) {
    const char *match = getenv("FOLD_CRASH_MATCH"), *arm = getenv("FOLD_CRASH_ARM");
    if (!match || !strstr(path, match) || (arm && access(arm, F_OK))) return 0;
    long at = getenv("FOLD_CRASH_AT") ? atol(getenv("FOLD_CRASH_AT")) : 0;
    long index = __sync_add_and_fetch(&counted, 1);
    const char *log = getenv("FOLD_CRASH_LOG"), *mode = getenv("FOLD_CRASH_MODE");
    if (log) {
        char line[4400];
        int n = snprintf(line, sizeof line, "%ld %s %s\n", index, name, path);
        int fd = (int)syscall(SYS_openat, AT_FDCWD, log, O_WRONLY | O_CREAT | O_APPEND, 0600);
        if (fd >= 0) { syscall(SYS_write, fd, line, (size_t)n); close(fd); }
    }
    return index == at ? (mode ? mode[0] : 'b') : 0;
}


ssize_t write(int fd, const void *data, size_t size) {
    static ssize_t (*real)(int, const void *, size_t);
    if (!real) real = dlsym(RTLD_NEXT, "write");
    char path[4096];
    int mode = fd_path(fd, path, sizeof path) ? hit("write", path) : 0;
    if (mode == 'b') die();
    if (mode == 't') { real(fd, data, size / 2); die(); }
    ssize_t result = real(fd, data, size);
    if (mode) die();
    return result;
}

static int on_fd(const char *name, int fd, int (*call)(int)) {
    char path[4096];
    int mode = fd_path(fd, path, sizeof path) ? hit(name, path) : 0;
    if (mode && mode != 'a') die();
    int result = call(fd);
    if (mode) die();
    return result;
}
int fsync(int fd) {
    static int (*real)(int);
    if (!real) real = dlsym(RTLD_NEXT, "fsync");
    return on_fd("fsync", fd, real);
}
int fdatasync(int fd) {
    static int (*real)(int);
    if (!real) real = dlsym(RTLD_NEXT, "fdatasync");
    return on_fd("fdatasync", fd, real);
}

static int truncate_at(const char *symbol, int fd, off64_t size) {
    int (*real)(int, off64_t) = dlsym(RTLD_NEXT, symbol);
    char path[4096];
    int mode = fd_path(fd, path, sizeof path) ? hit("ftruncate", path) : 0;
    if (mode && mode != 'a') die();
    int result = real(fd, size);
    if (mode) die();
    return result;
}
int ftruncate(int fd, off_t size) { return truncate_at("ftruncate", fd, size); }
int ftruncate64(int fd, off64_t size) { return truncate_at("ftruncate64", fd, size); }

static int on_paths(const char *name, const char *from, const char *to) {
    int (*real)(const char *, const char *) = dlsym(RTLD_NEXT, name);
    int mode = hit(name, from);
    if (mode && mode != 'a') die();
    int result = real(from, to);
    if (mode) die();
    return result;
}
int rename(const char *from, const char *to) { return on_paths("rename", from, to); }
int linkat(int from_directory, const char *from, int to_directory, const char *to, int flags) {
    int (*real)(int, const char *, int, const char *, int) = dlsym(RTLD_NEXT, "linkat");
    int mode = hit("linkat", from);
    if (mode && mode != 'a') die();
    int result = real(from_directory, from, to_directory, to, flags);
    if (mode) die();
    return result;
}

int unlink(const char *path) {
    static int (*real)(const char *);
    if (!real) real = dlsym(RTLD_NEXT, "unlink");
    int mode = hit("unlink", path);
    if (mode && mode != 'a') die();
    int result = real(path);
    if (mode) die();
    return result;
}

static int open_at(const char *symbol, const char *path, int flags, mode_t mode_bits) {
    int (*real)(const char *, int, ...) = dlsym(RTLD_NEXT, symbol);
    int mode = (flags & (O_CREAT | O_TRUNC)) ? hit("open", path) : 0;
    if (mode && mode != 'a') die();
    int result = real(path, flags, mode_bits);
    if (mode) die();
    return result;
}
int open64(const char *path, int flags, ...) {
    va_list args; va_start(args, flags);
    mode_t bits = (flags & O_CREAT) ? va_arg(args, mode_t) : 0;
    va_end(args);
    return open_at("open64", path, flags, bits);
}

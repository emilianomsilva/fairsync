// Optional native window-controller bridge for the FairSync Blood GUI.
//
// The cached Blood `ui` host does not declare minimize/maximize entry points yet, so
// these symbols are referenced weakly and resolve to NULL on hosts that lack them.
// scripts/build-gui-native.sh patches the staged Linux host to define the entry points.
#define _POSIX_C_SOURCE 200809L
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(__GNUC__) || defined(__clang__)
#define FAIRSYNC_WEAK __attribute__((weak))
#else
#define FAIRSYNC_WEAK
#endif

extern uint64_t blood_ui_set_minimized(uint64_t host) FAIRSYNC_WEAK;
extern uint64_t blood_ui_toggle_maximized(uint64_t host) FAIRSYNC_WEAK;

uint64_t fairsync_window_minimize(uint64_t host) {
    if (host == 0u || !blood_ui_set_minimized) return 0u;
    return blood_ui_set_minimized(host);
}

uint64_t fairsync_window_toggle_maximize(uint64_t host) {
    if (host == 0u || !blood_ui_toggle_maximized) return 0u;
    return blood_ui_toggle_maximized(host);
}

// Opens a native OS folder picker (zenity on GTK/GNOME, fallback to kdialog on KDE)
// and writes the selected directory path to `/tmp/fairsync_pick_<slot>.txt` (0600).
// Returns 1 when a folder was selected, 0 when cancelled or unavailable.
uint64_t fairsync_window_pick_folder(uint64_t slot) {
    char out_path[128];
    snprintf(out_path, sizeof(out_path), "/tmp/fairsync_pick_%llu.txt", (unsigned long long)slot);
    unlink(out_path);

    int fd = open(out_path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) return 0u;

    pid_t pid = fork();
    if (pid < 0) {
        close(fd);
        unlink(out_path);
        return 0u;
    }
    if (pid == 0) {
        if (dup2(fd, STDOUT_FILENO) < 0) _exit(127);
        close(fd);
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) {
            dup2(devnull, STDERR_FILENO);
            close(devnull);
        }
        char *const zenity_argv[] = {
            "zenity", "--file-selection", "--directory", "--title=Select Folder", NULL
        };
        execvp("zenity", zenity_argv);
        char *const kdialog_argv[] = {
            "kdialog", "--getexistingdirectory", ".", "--title", "Select Folder", NULL
        };
        execvp("kdialog", kdialog_argv);
        _exit(127);
    }

    close(fd);
    int status = 0;
    if (waitpid(pid, &status, 0) < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        unlink(out_path);
        return 0u;
    }
    struct stat st;
    if (stat(out_path, &st) != 0 || st.st_size <= 0) {
        unlink(out_path);
        return 0u;
    }
    return 1u;
}

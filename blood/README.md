# FairSync

Adaptive multi-threaded local + Google Drive synchronization with a CLI and desktop GUI.

## Workspace layout

```text
blood/
├── workspace.blood              # workspace members + HTTP dependency grants
├── package.lock                 # verified pure-Blood dependencies
├── packages/
│   ├── core/                    # engine, planner, scheduler, local + Drive backends, SQLite state
│   │   └── src/
│   │       ├── engine.blood     # sync orchestration, versioning, worker pool + controller
│   │       ├── local.blood      # scan, transactional copy, copy_file_range, hashing
│   │       ├── db.blood         # pure-Blood SQLite (bsqlite) WAL state store
│   │       ├── scheduler.blood  # adaptive gate, AIMD controller, CPU sampler
│   │       ├── auth.blood       # OAuth PKCE, refresh, 0600 token store
│   │       ├── gdrive.blood     # Drive v3 REST API, changes, resumable upload/download
│   │       └── ...
│   ├── cli/                     # `fairsync` command line (`sync`, `copy`, `update`, `bisync`, `ls`, `auth gdrive`)
│   └── gui/                     # UI toolkit desktop GUI (profiles, comparison grid, live telemetry, modals)
├── scripts/
│   ├── benchmark.py             # reproducible benchmark script
│   ├── build-gui-native.sh      # stages locked UI packages + wgpu-native and builds native GUI
│   └── install-linux.sh         # builds and installs as fairsync-blood / fairsync-gui-blood
└── BENCHMARK_RESULTS.txt        # captured benchmark output
```

## Requirements

- Blood `0.0.25` (`~/.blood/toolchains/v0.0.25/blood`, matching `package.lock`). Pure-Blood dependencies are fetched by
  `blood pkg fetch` / `blood pkg lock`.
- Linux runtime for the GUI: Wayland/X11, `xkbcommon`, `libxcb`, `harfbuzz`,
  `fontconfig`, `freetype`.
- Optional native GUI renderer: wgpu-native v29 headers (`webgpu/webgpu.h`,
  `webgpu/wgpu.h`) and `libwgpu_native.so` under `$HOME/.local/wgpu-native`
  (override with `WGPU_NATIVE_PREFIX`), or installed under `/usr/local`. Without them
  the toolkit compiles a fallback binary (`ui.run` returns `2`); use
  `scripts/build-gui-native.sh` to build with the renderer enabled.

## Verify

From the repository root:

```bash
cd blood
~/.blood/toolchains/v0.0.25/blood pkg lock
~/.blood/toolchains/v0.0.25/blood check
~/.blood/toolchains/v0.0.25/blood test
```

Current verification (Blood 0.0.25): `blood check` passes, and `blood test` runs
59 tests across core/CLI/GUI (`59 passed, 0 failed`).

## Build

```bash
cd blood
~/.blood/bin/blood build fairsync.cli.main -o /tmp/opencode/fairsync-blood
~/.blood/bin/blood build fairsync.gui.main -o /tmp/opencode/fairsync-gui-blood
```

Install locally:

```bash
./scripts/install-linux.sh
# installs ~/.local/bin/fairsync-blood and ~/.local/bin/fairsync-gui-blood
```

## CLI usage

```bash
# Mirror local folders (deletes destination extras), adaptive workers
fairsync-blood sync /path/src /path/dst --workers auto

# Copy without deleting destination extras
fairsync-blood copy /path/src /path/dst --workers 4 --quiet --db state.db

# Update only newer source files
fairsync-blood update /path/src /path/dst --db state.db

# Bidirectional sync with SQLite state tracking
fairsync-blood bisync /path/left /path/right --pair-id my-docs --db state.db

# Filters, compare modes, dry run, JSON summary, live progress
fairsync-blood copy /path/src /path/dst --checksum --exclude '*.log' --dry-run --json

# List local or Google Drive entries
fairsync-blood ls /path/src
fairsync-blood ls /path/src --json

# Google Drive OAuth (PKCE desktop flow; token saved 0600 under ~/.config/fairsync/)
export FAIRSYNC_GDRIVE_CLIENT_ID="<client-id>"
export FAIRSYNC_GDRIVE_CLIENT_SECRET="<client-secret>"
fairsync-blood auth gdrive
fairsync-blood sync /path/docs gdrive:root --checksum
```

Supported flags: `-n/--dry-run`, `-c/--checksum`, `--size-only`, `--delete`,
`--exclude <glob>`, `--include <glob>`, `--ignore-hidden`,
`--workers auto|balanced:<pct>|<n>`,
`--max-large-file-workers <n>`, `--small-file-threshold-kib <n>`,
`--max-delete <n>`, `--fsync`, `--verify`, `--trash`, `-p/--perms`,
`--track-renames`, `--delta`, `--bwlimit <rate>`,
`--hash-algo sha256|blake3|md5`,
`--conflict-resolve none|newer|older|larger|smaller|left|right`,
`--backup-dir <dir>` / `--versioning-folder <dir>`,
`--versioning-style replace|timestamp-folder|timestamp-file`,
`--mtime-tolerance <secs>`, `--no-cleanup-temp`, `--include-google-workspace`,
`--db <path>`, `--pair-id <id>`, `-v/--verbose`, `-q/--quiet`,
`--json`, `--`, `-h/--help`, `-V/--version`.

Key safety and reliability behavior:
- Returns exit code `1` when any file transfer or deletion fails (`snapshot.files_failed > 0`).
- Rejects overlapping local roots (including symlink aliases) before writing or deleting.
- `--max-delete <n>` aborts before mutating either side if planned deletions exceed `n` (`0` forbids all deletes).
- `bisync` uses a non-blocking OS `flock` lockfile colocated with the state DB to prevent concurrent runs for the same `--pair-id`.
- `SIGINT`/`SIGTERM` are handled cooperatively via a main-thread `SignalWatcher` (mask inherited by worker threads), cleaning up temporary staging files on cancel.
- Symlinks are skipped during local scans and refused on copy (`O_NOFOLLOW`), and `--fsync` calls `fsync` on temp files and parent directories before/after atomic rename.
- Google Drive uses atomic single-request `uploadType=multipart` uploads for small files (`<= 5 MiB`, falling back to resumable on boundary collision), HTTP `308` `Range` parsing + status probe + per-chunk retry for resumable uploads, proactive and `401`-reactive OAuth token refresh, `userRateLimitExceeded` handling, root-scoped BFS scans with duplicate-name `409` rejection, optional `--trash`, `md5Checksum` lookup, and server-side rename/move for `--track-renames`.
- `FilterRules.ignore_hidden` checks every ancestor path component, and `glob_match` uses a zero-allocation iterative backtracking matcher.
- `StateDb` uses WAL mode with `PRAGMA busy_timeout = 5000`, bulk cache loads, and single-transaction batch hash writes for both `SHA-256` and `BLAKE3`.
- CLI opens `StateDb` lazily (only for `bisync` or `--checksum`), and `TwoWay` persists state directly from the executed plan without re-scanning both backends.

For slow destination drives (USB/HDD/NFS/SMB), prefer `--workers 1` or `--workers 2`
and optionally `--max-large-file-workers 1`. The adaptive controller now detects
throughput plateaus and I/O stalls and backs off instead of scaling more concurrent
writes into a slow device.

Interrupted/crashed runs leave pid-tagged `.fairsync_tmp` staging files; with
`cleanup_temp_files` enabled (default), the next run removes stale staging files older
than 10 minutes in destination roots that it writes to, while leaving fresh files from
a concurrent run untouched. Remote-to-remote `/tmp/fairsync_stage_*` leftovers are
cleaned the same way.

The SQLite schema (`sync_state`, `local_hash_cache`, `drive_tokens`) stores sync state, cached hashes, and Drive change tokens.
Google Drive tokens use a `0600` JSON file at `~/.config/fairsync/gdrive_<account>.json`
(no OS keyring dependency).

## GUI

The GUI includes a folder-pair editor, saved profiles/configs,
overview tree, comparison grid with per-item overrides, search/filter, compare/sync
modals, preferences, Google Drive OAuth target browser, live telemetry cards/plot,
event log, and CSV/JSON exports (`fairsync_file_list.csv`, `fairsync_plan.json`,
`fairsync_ls.json` in the working directory).

Recent GUI additions:
- High-contrast **Dark / Light** semantic palette and 31 crisp vector icons rendered via
  `ui.canvas.Ctx` (`packages/gui/src/theme_icons.blood`).
- Window title bar with **Minimize**, **Maximize**, and **Close** buttons wired through
  `WindowControlSys`.
- Native Linux OS folder picker (**`Browse...`** buttons via `zenity`, fallback to
  `kdialog`) for Left/Right folder paths, the Versioning folder, and the Target Browser.
- Consistent button labels across toolbar (`Time & Size (F6)`, `Mirror (F8)`,
  `Workers: Auto`, `Browse`, `Find (Ctrl+F)`, `Logs (F4)`, `Drive Auth`, `Light Mode` /
  `Dark Mode`), filters, grid (`Copy L->R`, `Copy R->L`, `Delete`, `Conflict`, `Equal`),
  and modals.

Build with the native wgpu renderer (requires wgpu-native v29 in
`~/.local/wgpu-native` or `$WGPU_NATIVE_PREFIX`):

```bash
# Stages the locked ui/ui.* packages in a temporary workspace because Blood's
# package-integrity check requires headers to stay inside each package root.
./scripts/build-gui-native.sh /tmp/opencode/fairsync-gui-blood
# libwgpu_native.so is placed next to the binary with an $ORIGIN rpath.
```

`./scripts/install-linux.sh` automatically uses `build-gui-native.sh` when the
wgpu-native prefix is present and falls back to the toolkit build otherwise.

Native GUI built and verified in this environment: `fairsync-gui-blood` launched under
the active Wayland/X11 session with `libwgpu_native.so` resolved via `$ORIGIN` and stayed
in its event loop until terminated by the timeout test (`timeout 4` → exit 124, no
startup errors). Headless draw/worker/profile tests also pass via `blood test`.

Run:

```bash
fairsync-gui-blood
```

## Benchmarks

### FairSync vs rclone & rsync (5 rounds, NVMe ext4)

Method: 12 CPU cores, 14 GiB RAM, NVMe ext4, 5 alternating rounds per case; fresh
destinations and fresh state DBs for cold cases; median wall time; output file counts
and sizes verified on cold copies. Compared against `rclone v1.60.1-DEV` and `rsync 3.5.2`.

| Case | FairSync | rclone | rsync | Speedup |
| :--- | ---: | ---: | ---: | :--- |
| Cold copy: 2000 × 8 KiB | **0.073 s** (`w=4`) / 0.076 s (`auto`) | 0.118 s (`t=12`) / 0.140 s (`t=4`) | 0.222 s | **1.61×** vs rclone / **3.03×** vs rsync |
| Warm identical sync: 2000 × 8 KiB | **0.009 s** | 0.039 s | 0.058 s | **4.14×** vs rclone / **6.16×** vs rsync |
| Warm `--checksum`: 2000 × 8 KiB (mtimes +10s) | **0.022 s** (`blake3` warm DB) / 0.136 s (cold) / 0.144 s (`sha256` cold) | 0.098 s | 0.315 s | **4.50×** vs rclone / **14.55×** vs rsync (warm DB); **2.32×** vs rsync (cold) |
| Cold copy: 100 × 2 MiB | **0.040 s** (`w=4`) / 0.056 s (`auto`) | 0.200 s | 0.207 s | **4.94×** vs rclone / **5.12×** vs rsync |
| Cold copy: 1 × 512 MiB | **0.178 s** (`w=1`/`auto`) | 0.960 s | 0.486 s | **5.40×** vs rclone / **2.73×** vs rsync |
| Durable copy (`--fsync`): 1 × 256 MiB | **0.829 s** | N/A | 0.957 s | **1.16×** vs rsync |
| Delta update: 256 MiB (64 KiB changed) | **0.263 s** (`--delta`) | 1.581 s (whole) | 0.833 s (whole) / 2.521 s (delta) | **6.01×** vs rclone / **3.17×** vs rsync whole / **9.59×** vs rsync delta |
| Rename tracking: 100 MiB moved | **0.051 s** (`--track-renames`) | 0.480 s | 0.140 s (del+copy) | **9.48×** vs rclone / **2.76×** vs rsync |
| Peak RSS (2000 × 8 KiB cold) | **6.9 MiB** | 54.1 MiB | 8.3 MiB | **7.84× less RAM** than rclone / **1.20× less** than rsync |

The 1 GiB copy path uses `copy_file_range` on Linux with a buffered read/write fallback
for filesystems/tests that do not support it.

## Known differences / limitations

- Token storage is a `0600` file instead of the OS keyring.
- Folder picker on Linux uses `zenity` (falling back to `kdialog`); if neither is installed, paths can still be typed directly.
- Exports are written to the current working directory.
- Stale staging cleanup uses a 10-minute age guard to avoid disturbing a concurrent
  slow transfer; run one sync per destination to avoid temp-file collisions.
- Versioning archives are retained indefinitely; prune the versioning folder manually
  or use it only when needed.
- Worker→UI updates are bounded to 1024 queued entries, displayed logs to 300 lines,
  and telemetry plot history to 240 samples.
- A native window requires wgpu-native v29. `build-gui-native.sh` supports a
  user-local prefix without root; without it `ui.run` reports the missing renderer
  and returns `2`.

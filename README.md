<div align="center">

<img src="assets/fairsync.svg" alt="FairSync Logo" width="140" />

# FairSync

**High-speed multi-threaded file synchronization and backup in 100% Rust — Local + Google Drive with adaptive worker scaling.**

[![Rust](https://img.shields.io/badge/Rust-2024_Edition-000000?style=for-the-badge&logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Tokio](https://img.shields.io/badge/Async-Tokio-000000?style=for-the-badge&logo=rust&logoColor=white)](https://tokio.rs/)
[![GUI](https://img.shields.io/badge/GUI-egui_%2F_eframe-38bdf8?style=for-the-badge)](https://github.com/emilk/egui)
[![SQLite](https://img.shields.io/badge/State-SQLite_WAL-003B57?style=for-the-badge&logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![Google Drive](https://img.shields.io/badge/Cloud-Google_Drive_API_v3-4285F4?style=for-the-badge&logo=googledrive&logoColor=white)](https://developers.google.com/drive/api/v3/about-sdk)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg?style=for-the-badge)](https://www.gnu.org/licenses/gpl-3.0)

</div>

---

## Overview

**FairSync** is a cross-platform file synchronization and backup tool inspired by FreeFileSync, built from the ground up in **100% pure Rust**. It combines a **dynamic AIMD adaptive worker scheduler** (scaling concurrency up to full hardware/network utilization without thrashing) with both an **`rsync`/`rclone`-compatible CLI** and a **FreeFileSync-style desktop GUI**.

### Key Capabilities

* **Adaptive Multi-Thread Worker Scaling (`AutoMax` / `Balanced` / `Fixed`)**:
  * Continuously samples throughput (`bytes/s`), CPU utilization, and remote `HTTP 429/403` rate-limit signals.
  * Prioritizes small files for high IOPS while capping concurrent large-file streams (`max_large_file_workers`) to avoid mechanical disk head thrashing.
* **Linux Zero-Copy & Crash-Safe Transfers**:
  * Uses `copy_file_range` in 4 MiB kernel chunks (with buffered fallback) + file preallocation (`set_len`) + `.fairsync_tmp` transactional staging and atomic `rename`.
* **Sync & Versioning Modes**:
  * **Mirror** (exact Left → Right mirror), **Update** (incremental newer/missing), **Copy** (no deletes), and **Two-Way** (SQLite WAL state tracking for deletions & conflicts).
  * **FreeFileSync-style Versioning**: `Permanent` or `Versioning` (`TimestampFolder`, `TimestampFile`, `Replace`).
* **Native Google Drive Integration (100% Rust)**:
  * OAuth 2.0 Desktop PKCE flow with OS keyring / `0600` fallback (`~/.config/fairsync/fairsync.env`).
  * `files.list`, `changes.list` (`startPageToken`), `sha256Checksum` verification, and Resumable Uploads (`> 5 MiB`).
* **Polished Desktop GUI (`egui` / `eframe`)**:
  * Saved configurations sidebar, Overview folder tree, multi-pair folder bar (`⇄ Swap`), dual-side virtualized comparison grid with per-item overrides, `F4`–`F9` shortcuts, Dark/Light themes, real-time `egui_plot` worker/throughput graph, Target Browser (`ls`), and CSV/JSON export.

---

## Workspace Architecture

```text
fairsync/
├── assets/fairsync.svg          # Vector app icon (auto-converted at build time)
├── scripts/
│   ├── generate-icon.sh         # SVG -> PNG rasterizer
│   └── install-linux.sh         # Release build + Ubuntu/Linux desktop & icon installer
└── crates/
    ├── fairsync-core/           # SyncEngine, AdaptiveController, LocalBackend, GoogleDriveBackend, SQLite StateDb
    ├── fairsync-cli/            # CLI (`sync`, `copy`, `update`, `bisync`, `ls`, `auth gdrive`)
    └── fairsync-gui/            # Desktop UI (`eframe` / `egui` / `egui_extras` / `egui_plot`)
```

---

## Benchmark (1.7 GiB NVMe → SATA HDD w/ `sync`)

| Tool / Policy | Total Time (with `sync`) | Effective Throughput |
| :--- | :---: | :---: |
| `rsync -a` | 22.90 s | 75.8 MiB/s |
| `rclone copy (--transfers=8)` | 22.50 s | 77.2 MiB/s |
| `fairsync copy (--workers auto)` | 22.52 s | 77.1 MiB/s |
| `fairsync copy (--workers 4)` | **21.53 s** | **80.6 MiB/s** |

---

## Installation (Linux / Ubuntu)

```bash
# Build release binaries, generate icons from assets/fairsync.svg, and install .desktop entry
./scripts/install-linux.sh
```

Or run directly with Cargo:

```bash
cargo test --workspace
cargo run --release -p fairsync-gui
```

---

## CLI Usage

```bash
# Mirror local folders with adaptive auto-scaling
fairsync sync /path/to/source /path/to/backup --workers auto

# Copy without deleting extraneous destination files (balanced 75% CPU cap)
fairsync copy /path/to/source /path/to/backup --workers balanced:75

# Two-way sync using SQLite state tracking
fairsync bisync /path/to/left /path/to/right --pair-id my-docs

# Authorize Google Drive (saves credentials to ~/.config/fairsync/fairsync.env)
fairsync auth gdrive --client-id "<CLIENT_ID>" --client-secret "<CLIENT_SECRET>"

# List or sync with Google Drive
fairsync ls gdrive:root
fairsync sync /path/to/docs gdrive:root --checksum
```

---

## License

Licensed under **GPL-3.0-or-later**.

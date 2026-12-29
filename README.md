# FairSync

High-speed multi-threaded file synchronization and backup (Local + Google Drive) with adaptive worker scaling, CLI, and native desktop GUI.

See [blood/README.md](blood/README.md) for full documentation, build instructions, CLI usage, and benchmarks.

## Quick start

```bash
cd blood
~/.blood/toolchains/v0.0.25/blood check
~/.blood/toolchains/v0.0.25/blood test

# Build CLI and native GUI
~/.blood/toolchains/v0.0.25/blood build fairsync.cli.main -o /tmp/opencode/fairsync
./scripts/build-gui-native.sh /tmp/opencode/fairsync-gui
```

## Latest benchmark (FairSync vs rclone & rsync, 5 rounds NVMe ext4)

5 alternating rounds per case on NVMe ext4 (12 cores, 14 GiB RAM), median wall time;
compared against `rclone v1.60.1-DEV` and `rsync 3.5.2`:

| Case | FairSync | rclone | rsync | Speedup |
| :--- | ---: | ---: | ---: | :--- |
| Cold copy: 2000 × 8 KiB | **0.073 s** (`w=4`) | 0.118 s (`t=12`) | 0.222 s | **1.61×** vs rclone / **3.03×** vs rsync |
| Warm identical sync: 2000 × 8 KiB | **0.009 s** | 0.039 s | 0.058 s | **4.14×** vs rclone / **6.16×** vs rsync |
| Warm `--checksum`: 2000 × 8 KiB (mtimes +10s) | **0.022 s** (`blake3` warm DB) / 0.136 s (cold) | 0.098 s | 0.315 s | **4.50×** vs rclone / **14.55×** vs rsync |
| Cold copy: 100 × 2 MiB | **0.040 s** (`w=4`) | 0.200 s | 0.207 s | **4.94×** vs rclone / **5.12×** vs rsync |
| Cold copy: 1 × 512 MiB | **0.178 s** (`w=1`/`auto`) | 0.960 s | 0.486 s | **5.40×** vs rclone / **2.73×** vs rsync |
| Durable copy (`--fsync`): 1 × 256 MiB | **0.829 s** | N/A | 0.957 s | **1.16×** vs rsync |
| Delta update: 256 MiB (64 KiB changed) | **0.263 s** (`--delta`) | 1.581 s (whole) | 0.833 s (whole) / 2.521 s (delta) | **6.01×** vs rclone / **3.17×** vs rsync whole / **9.59×** vs rsync delta |
| Rename tracking: 100 MiB moved | **0.051 s** (`--track-renames`) | 0.480 s | 0.140 s (del+copy) | **9.48×** vs rclone / **2.76×** vs rsync |
| Peak RSS (2000 × 8 KiB cold) | **6.9 MiB** | 54.1 MiB | 8.3 MiB | **7.84× less RAM** than rclone / **1.20× less** than rsync |

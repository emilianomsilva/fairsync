#!/usr/bin/env bash
# Build and install the Blood implementation of FairSync without touching existing
# Rust `fairsync` / `fairsync-gui` binaries.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "$ROOT_DIR/.." && pwd)"
BLOOD="${BLOOD:-$HOME/.blood/bin/blood}"
BIN_DIR="${BIN_DIR:-$HOME/.local/bin}"
ICON_BASE="${ICON_BASE:-$HOME/.local/share/icons/hicolor}"
APP_DIR="${APP_DIR:-$HOME/.local/share/applications}"
BUILD_DIR="$(mktemp -d "${TMPDIR:-/tmp}/fairsync-blood-build.XXXXXX")"
trap 'rm -rf "$BUILD_DIR"' EXIT

if [[ ! -x "$BLOOD" ]]; then
    echo "error: Blood compiler not found at $BLOOD (set BLOOD=/path/to/blood)" >&2
    exit 1
fi

echo "Locking and checking Blood dependencies..."
(cd "$ROOT_DIR" && "$BLOOD" pkg lock >/dev/null && "$BLOOD" check)


echo "Building fairsync CLI..."
(cd "$ROOT_DIR" && "$BLOOD" build fairsync.cli.main -o "$BUILD_DIR/fairsync-blood")

echo "Building fairsync GUI..."
WGPU_PREFIX="${WGPU_NATIVE_PREFIX:-$HOME/.local/wgpu-native}"
if [[ -f "$WGPU_PREFIX/include/webgpu/webgpu.h" && -f "$WGPU_PREFIX/include/webgpu/wgpu.h" ]]; then
    echo "Building native wgpu renderer GUI with $WGPU_PREFIX..."
    WGPU_NATIVE_PREFIX="$WGPU_PREFIX" BLOOD="$BLOOD" \
        "$ROOT_DIR/scripts/build-gui-native.sh" "$BUILD_DIR/fairsync-gui-blood"
else
    echo "wgpu-native v29 not found at $WGPU_PREFIX; building toolkit fallback GUI"
    (cd "$ROOT_DIR" && "$BLOOD" build fairsync.gui.main -o "$BUILD_DIR/fairsync-gui-blood")
fi

mkdir -p "$BIN_DIR"
install -Dm755 "$BUILD_DIR/fairsync-blood" "$BIN_DIR/fairsync-blood"
install -Dm755 "$BUILD_DIR/fairsync-gui-blood" "$BIN_DIR/fairsync-gui-blood"
if [[ -f "$BUILD_DIR/libwgpu_native.so" ]]; then
    install -Dm755 "$BUILD_DIR/libwgpu_native.so" "$BIN_DIR/libwgpu_native.so"
fi

echo "Installing FairSync (Blood) icon and desktop entry..."
if [[ -f "$REPO_ROOT/assets/fairsync.svg" ]]; then
    install -Dm644 "$REPO_ROOT/assets/fairsync.svg" "$ICON_BASE/scalable/apps/fairsync-blood.svg"
fi

mkdir -p "$APP_DIR"
cat > "$APP_DIR/fairsync-blood.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=FairSync (Blood)
Comment=High-speed multi-threaded file synchronization and backup (Blood build)
Exec=$BIN_DIR/fairsync-gui-blood
Icon=fairsync-blood
Terminal=false
Categories=Utility;Archiving;FileTools;
StartupNotify=false
StartupWMClass=fairsync-gui-blood
EOF

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$APP_DIR" || true
fi

echo "Installed:"
echo "  $BIN_DIR/fairsync-blood"
echo "  $BIN_DIR/fairsync-gui-blood"
echo "(Existing Rust fairsync/fairsync-gui binaries were not modified.)"

#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="${HOME}/.local/bin"
ICON_BASE="${HOME}/.local/share/icons/hicolor"
APP_DIR="${HOME}/.local/share/applications"

echo "Building release binaries..."
cargo build --release --workspace --manifest-path "$ROOT_DIR/Cargo.toml"

install -Dm755 "$ROOT_DIR/target/release/fairsync-cli" "$BIN_DIR/fairsync"
ln -sf "$BIN_DIR/fairsync" "$BIN_DIR/fairsync-cli"
install -Dm755 "$ROOT_DIR/target/release/fairsync-gui" "$BIN_DIR/fairsync-gui"

echo "Installing FairSync icons from assets/fairsync.svg..."
install -Dm644 "$ROOT_DIR/assets/fairsync.svg" "$ICON_BASE/scalable/apps/fairsync.svg"
for sz in 48 128 256; do
    mkdir -p "$ICON_BASE/${sz}x${sz}/apps"
    bash "$ROOT_DIR/scripts/generate-icon.sh" \
        "$ROOT_DIR/assets/fairsync.svg" \
        "$ICON_BASE/${sz}x${sz}/apps/fairsync.png" \
        "$sz"
done

if command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -f -t "$ICON_BASE" || true
fi

echo "Installing desktop entry..."
mkdir -p "$APP_DIR"
rm -f "$APP_DIR/fairsync.desktop"
cat <<EOF > "$APP_DIR/fairsync-gui.desktop"
[Desktop Entry]
Type=Application
Name=FairSync
Comment=High-speed multi-threaded file synchronization and backup
Exec=$BIN_DIR/fairsync-gui
Icon=fairsync
Terminal=false
Categories=Utility;Archiving;FileTools;
StartupNotify=false
StartupWMClass=fairsync-gui
EOF

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$APP_DIR" || true
fi

echo "Installed FairSync successfully!"

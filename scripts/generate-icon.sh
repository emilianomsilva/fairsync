#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_SVG="${1:-$ROOT_DIR/assets/fairsync.svg}"
OUT_PNG="${2:-$ROOT_DIR/assets/fairsync_256.png}"
SIZE="${3:-256}"

if command -v magick >/dev/null 2>&1; then
    magick -background none -density 384 "$SRC_SVG" -resize "${SIZE}x${SIZE}" "$OUT_PNG"
elif command -v rsvg-convert >/dev/null 2>&1; then
    rsvg-convert -w "$SIZE" -h "$SIZE" "$SRC_SVG" -o "$OUT_PNG"
elif command -v inkscape >/dev/null 2>&1; then
    inkscape "$SRC_SVG" --export-type=png --export-width="$SIZE" --export-height="$SIZE" --export-filename="$OUT_PNG" >/dev/null 2>&1
else
    echo "Error: no SVG rasterizer found (need magick, rsvg-convert, or inkscape)" >&2
    exit 1
fi

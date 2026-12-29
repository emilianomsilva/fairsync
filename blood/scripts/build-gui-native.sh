#!/usr/bin/env bash
# Build the FairSync Blood GUI with the wgpu-native renderer enabled.
#
# Blood's package integrity check forbids headers outside a package root for fetched
# packages. If wgpu-native v29 headers/libs are not installed under /usr/local, this script
# stages the locked `ui`/`ui.*` packages as local workspace members in a temporary build
# tree, adds the wgpu-native headers/libs inside the staged `ui` package, and links the
# renderer. The resulting binary and libwgpu_native.so are placed next to each other and
# use an $ORIGIN rpath.
#
# Usage: scripts/build-gui-native.sh [OUTPUT_PATH]
# Env:   BLOOD=/path/to/blood  WGPU_NATIVE_PREFIX=/path/to/wgpu-native
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BLOOD="${BLOOD:-$HOME/.blood/bin/blood}"
WGPU_NATIVE_PREFIX="${WGPU_NATIVE_PREFIX:-$HOME/.local/wgpu-native}"
if [[ $# -ge 1 ]]; then
    mkdir -p "$(dirname "$1")"
    PREFIX="$(cd "$(dirname "$1")" && pwd)"
    OUTPUT="$PREFIX/$(basename "$1")"
else
    PREFIX="$(pwd)"
    OUTPUT="$PREFIX/fairsync-gui-blood"
fi

if [[ ! -x "$BLOOD" ]]; then
    echo "error: Blood compiler not found at $BLOOD (set BLOOD=/path/to/blood)" >&2
    exit 1
fi
if [[ ! -f "$WGPU_NATIVE_PREFIX/include/webgpu/webgpu.h" || ! -f "$WGPU_NATIVE_PREFIX/include/webgpu/wgpu.h" ]]; then
    echo "error: wgpu-native v29 headers not found in $WGPU_NATIVE_PREFIX/include/webgpu" >&2
    echo "       set WGPU_NATIVE_PREFIX to the unpacked wgpu-native v29 prefix" >&2
    exit 1
fi
if [[ ! -f "$WGPU_NATIVE_PREFIX/lib/libwgpu_native.so" && ! -f "$WGPU_NATIVE_PREFIX/lib/libwgpu_native.a" ]]; then
    echo "error: libwgpu_native not found in $WGPU_NATIVE_PREFIX/lib" >&2
    exit 1
fi
mkdir -p "$PREFIX"

case "${XDG_CACHE_HOME:-$HOME/.cache}" in
    /*) CACHE_BASE="${XDG_CACHE_HOME:-$HOME/.cache}" ;;
    *) CACHE_BASE="$HOME/.cache" ;;
esac
BLOOD_PKGS="$CACHE_BASE/blood/v1/pkgs"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/fairsync-gui-native-build.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

cp -a "$ROOT_DIR/packages" "$WORK/packages"
cp -a "$ROOT_DIR/workspace.blood" "$WORK/workspace.blood"
mkdir -p "$WORK/vendor"

if ! command -v python3 >/dev/null 2>&1; then
    echo "error: python3 is required to stage the locked UI packages" >&2
    exit 1
fi

python3 - "$ROOT_DIR" "$WORK" "$BLOOD_PKGS" "$WGPU_NATIVE_PREFIX" <<'PY'
import os
import re
import shutil
import sys

root_dir, work, pkgs_dir, wgpu_prefix = sys.argv[1:5]
lock = open(os.path.join(root_dir, "package.lock")).read()
entries = {}
for m in re.finditer(r'LockedDep \{(.*?)\n    \}', lock, re.S):
    block = m.group(1)
    name = re.search(r'name: "([^"]+)"', block)
    digest = re.search(r'hash: "blake3:([^"]+)"', block)
    if name and digest:
        entries[name.group(1)] = digest.group(1)

ui_pkgs = {n: h for n, h in entries.items() if n == "ui" or n.startswith("ui.")}
if not ui_pkgs:
    raise SystemExit("error: no ui packages found in package.lock")
missing = [n for n, h in ui_pkgs.items() if not os.path.isdir(os.path.join(pkgs_dir, h))]
if missing:
    raise SystemExit(
        "error: missing cached Blood packages: " + ", ".join(missing)
        + "\n       run `blood pkg fetch` in the blood directory first"
    )

for name, digest in sorted(ui_pkgs.items()):
    src = os.path.join(pkgs_dir, digest)
    dst = os.path.join(work, "vendor", name)
    shutil.copytree(src, dst, dirs_exist_ok=True)
    for dp, _dns, fns in os.walk(dst):
        for fn in fns:
            p = os.path.join(dp, fn)
            try:
                os.chmod(p, os.stat(p).st_mode | 0o200)
            except OSError:
                pass
    # Fetched package sources are flattened and referenced with pkg/ui/*.blood batch
    # globs. Local workspace packages load from src/ and do not need batches.
    for dp, _dns, fns in os.walk(dst):
        for fn in list(fns):
            if not fn.endswith(".blood"):
                continue
            srcfile = os.path.join(dp, fn)
            if srcfile == os.path.join(dst, "package.blood"):
                continue
            rel = os.path.relpath(srcfile, dst)
            if rel.startswith("src" + os.sep):
                continue
            target = os.path.join(dst, "src", rel)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            shutil.move(srcfile, target)
    for dp, _dns, fns in os.walk(dst):
        for fn in list(fns):
            if fn.endswith("_tests.blood"):
                os.remove(os.path.join(dp, fn))
    for dp, dns, fns in os.walk(dst, topdown=False):
        if dp in (dst, os.path.join(dst, "src")):
            continue
        rel = os.path.relpath(dp, dst)
        if rel.startswith("src"):
            continue
        if not os.listdir(dp):
            os.rmdir(dp)

    manifest = os.path.join(dst, "package.blood")
    s = open(manifest).read()
    s = re.sub(r'\n    batches: \[.*?\n    \]', '', s, flags=re.S)

    def fix_dep(m):
        whole = m.group(0)
        dep_name = re.search(r'name: "([^"]+)"', whole).group(1)
        if dep_name in ui_pkgs:
            if "source:" in whole:
                whole = re.sub(r'source: \.[A-Za-z]+(?: \{[^}]*\})?',
                               f'source: .Path {{ path: "../{dep_name}" }}', whole)
            else:
                whole = whole.replace(f'name: "{dep_name}"',
                                      f'name: "{dep_name}", source: .Path {{ path: "../{dep_name}" }}')
        elif "source:" not in whole:
            whole = whole.replace(f'name: "{dep_name}"',
                                  f'name: "{dep_name}", source: .Blood')
        return whole

    s = re.sub(r'Dep \{ name: "[^"]+"[^}]*\}', fix_dep, s)
    if name == "ui":
        s = s.replace('include_dirs: ["linux", "linux/third_party", "mac"]',
                      'include_dirs: ["linux", "linux/third_party", "mac", "third_party"]')
        s = s.replace('ld_flags: ["-L/usr/local/lib", "-Wl,-rpath,/usr/local/lib"]',
                      'ld_flags: ["-L/usr/local/lib", "-Wl,-rpath,/usr/local/lib", "-Lvendor/lib"]')
    open(manifest, "w").write(s)

# Point the GUI package at the staged local ui packages.
gui_manifest = os.path.join(work, "packages", "gui", "package.blood")
s = open(gui_manifest).read()
for name in ("ui", "ui.app", "ui.tokens"):
    def fix_gui_dep(m, name=name):
        whole = m.group(0)
        if name in ui_pkgs:
            whole = re.sub(r'source: \.[A-Za-z]+', f'source: .Path {{ path: "../../vendor/{name}" }}', whole)
            whole = whole.replace(', allow_callbacks: ["blood_ui_live_relayout_cb"]', '')
        return whole
    s = re.sub(r'Dep \{ name: "' + re.escape(name) + r'"[^}]*\}', fix_gui_dep, s)
open(gui_manifest, "w").write(s)

# Register all staged UI packages in the workspace.
ws = os.path.join(work, "workspace.blood")
s = open(ws).read()
members = '["packages/core", "packages/cli", "packages/gui", ' + ', '.join(
    f'"vendor/{n}"' for n in sorted(ui_pkgs)) + ']'
s = re.sub(r'members: \[[^\]]*\]', f'members: {members}', s)
open(ws, "w").write(s)

# Put wgpu-native headers and libraries inside the staged ui package root.
webgpu_dir = os.path.join(work, "vendor", "ui", "third_party", "webgpu")
os.makedirs(webgpu_dir, exist_ok=True)
for fn in ("webgpu.h", "wgpu.h"):
    shutil.copy2(os.path.join(wgpu_prefix, "include", "webgpu", fn),
                 os.path.join(webgpu_dir, fn))
lib_dir = os.path.join(work, "vendor", "ui", "vendor", "lib")
os.makedirs(lib_dir, exist_ok=True)
for fn in ("libwgpu_native.so", "libwgpu_native.a"):
    src = os.path.join(wgpu_prefix, "lib", fn)
    if os.path.exists(src):
        shutil.copy2(src, os.path.join(lib_dir, fn))

# Add optional minimize/maximize entry points to the staged Linux host. The cached
# `ui` host only exposes fullscreen; FairSync's C bridge calls these weakly, so
# hosts built outside this script keep working without them.
def patch_file(path, replacements):
    path = os.path.join(work, "vendor", "ui", path)
    text = open(path).read()
    for old, new in replacements:
        if old not in text:
            raise SystemExit(f"error: expected host patch anchor not found in {path}: {old[:80]!r}")
        text = text.replace(old, new, 1)
    open(path, "w").write(text)

patch_file("linux/shell_linux.h", [
    (
        "    bool                  pending_full;\n"
        "    bool                  acked_full; // the last acked configure was fullscreen\n",
        "    bool                  pending_full;\n"
        "    bool                  acked_full; // the last acked configure was fullscreen\n"
        "    bool                  pending_max;\n"
        "    bool                  acked_max; // the last acked configure was maximized\n"
        "    bool                  maximized;\n",
    ),
    (
        "    xcb_atom_t        wm_protocols, wm_delete, net_state, net_full, net_above, net_workarea;\n",
        "    xcb_atom_t        wm_protocols, wm_delete, net_state, net_full, net_above, net_workarea;\n"
        "    xcb_atom_t        net_max_vert, net_max_horz, wm_change_state;\n",
    ),
    (
        "UI_LINUX_INTERNAL uint64_t wayland_toggle_fullscreen(LinuxShell *s);\n",
        "UI_LINUX_INTERNAL uint64_t wayland_toggle_fullscreen(LinuxShell *s);\n"
        "UI_LINUX_INTERNAL uint64_t wayland_set_minimized(LinuxShell *s);\n"
        "UI_LINUX_INTERNAL uint64_t wayland_toggle_maximized(LinuxShell *s);\n",
    ),
    (
        "UI_LINUX_INTERNAL uint64_t x11_toggle_fullscreen(LinuxShell *s);\n",
        "UI_LINUX_INTERNAL uint64_t x11_toggle_fullscreen(LinuxShell *s);\n"
        "UI_LINUX_INTERNAL uint64_t x11_toggle_maximized(LinuxShell *s);\n"
        "UI_LINUX_INTERNAL uint64_t x11_minimize(LinuxShell *s);\n",
    ),
])

patch_file("linux/wayland_linux.c", [
    (
        "    s->pending_full = false;\n"
        "    const uint32_t *st;\n"
        "    wl_array_for_each(st, states) {\n"
        "        if (*st == XDG_TOPLEVEL_STATE_FULLSCREEN) s->pending_full = true;\n"
        "    }\n",
        "    s->pending_full = false;\n"
        "    s->pending_max = false;\n"
        "    const uint32_t *st;\n"
        "    wl_array_for_each(st, states) {\n"
        "        if (*st == XDG_TOPLEVEL_STATE_FULLSCREEN) s->pending_full = true;\n"
        "        if (*st == XDG_TOPLEVEL_STATE_MAXIMIZED) s->pending_max = true;\n"
        "    }\n",
    ),
    (
        "    if (s->acked_full != s->pending_full) s->fullscreen = s->acked_full = s->pending_full;\n",
        "    if (s->acked_full != s->pending_full) s->fullscreen = s->acked_full = s->pending_full;\n"
        "    if (s->acked_max != s->pending_max) s->maximized = s->acked_max = s->pending_max;\n",
    ),
    (
        "    s->pending_full = false;\n"
        "    s->acked_full = false;\n"
        "}\n",
        "    s->pending_full = false;\n"
        "    s->acked_full = false;\n"
        "    s->pending_max = false;\n"
        "    s->acked_max = false;\n"
        "}\n",
    ),
    (
        "    if (s->fullscreen) xdg_toplevel_set_fullscreen(s->xdg_top, NULL);\n",
        "    if (s->fullscreen) xdg_toplevel_set_fullscreen(s->xdg_top, NULL);\n"
        "    if (s->maximized) xdg_toplevel_set_maximized(s->xdg_top);\n",
    ),
    (
        "UI_LINUX_INTERNAL uint64_t wayland_toggle_fullscreen(LinuxShell *s) {\n"
        "    if (s->dead || !s->xdg_base) return 0;\n"
        "    // A shown window leaves the state it is in, so a refused request can be made again. A hidden one\n"
        "    // has no toplevel: showing it asks for the state kept here.\n"
        "    s->fullscreen = s->xdg_top ? !s->acked_full : !s->fullscreen;\n"
        "    if (!s->xdg_top) return 1;\n"
        "    if (s->fullscreen) xdg_toplevel_set_fullscreen(s->xdg_top, NULL);\n"
        "    else xdg_toplevel_unset_fullscreen(s->xdg_top);\n"
        "    wl_display_flush(s->wl_dpy);\n"
        "    return 1;\n"
        "}\n",
        "UI_LINUX_INTERNAL uint64_t wayland_toggle_fullscreen(LinuxShell *s) {\n"
        "    if (s->dead || !s->xdg_base) return 0;\n"
        "    // A shown window leaves the state it is in, so a refused request can be made again. A hidden one\n"
        "    // has no toplevel: showing it asks for the state kept here.\n"
        "    s->fullscreen = s->xdg_top ? !s->acked_full : !s->fullscreen;\n"
        "    if (!s->xdg_top) return 1;\n"
        "    if (s->fullscreen) xdg_toplevel_set_fullscreen(s->xdg_top, NULL);\n"
        "    else xdg_toplevel_unset_fullscreen(s->xdg_top);\n"
        "    wl_display_flush(s->wl_dpy);\n"
        "    return 1;\n"
        "}\n"
        "\n"
        "UI_LINUX_INTERNAL uint64_t wayland_set_minimized(LinuxShell *s) {\n"
        "    if (s->dead || !s->xdg_top) return 0;\n"
        "    xdg_toplevel_set_minimized(s->xdg_top);\n"
        "    if (s->wl_dpy) wl_display_flush(s->wl_dpy);\n"
        "    return 1;\n"
        "}\n"
        "\n"
        "UI_LINUX_INTERNAL uint64_t wayland_toggle_maximized(LinuxShell *s) {\n"
        "    if (s->dead || !s->xdg_base) return 0;\n"
        "    s->maximized = s->xdg_top ? !s->acked_max : !s->maximized;\n"
        "    if (!s->xdg_top) return 1;\n"
        "    if (s->maximized) xdg_toplevel_set_maximized(s->xdg_top);\n"
        "    else xdg_toplevel_unset_maximized(s->xdg_top);\n"
        "    if (s->wl_dpy) wl_display_flush(s->wl_dpy);\n"
        "    return 1;\n"
        "}\n",
    ),
])

patch_file("linux/x11_linux.c", [
    (
        "    s->wm_delete = intern(s->xcb, \"WM_DELETE_WINDOW\");\n",
        "    s->wm_delete = intern(s->xcb, \"WM_DELETE_WINDOW\");\n"
        "    s->wm_change_state = intern(s->xcb, \"WM_CHANGE_STATE\");\n",
    ),
    (
        "    s->net_full = intern(s->xcb, \"_NET_WM_STATE_FULLSCREEN\");\n",
        "    s->net_full = intern(s->xcb, \"_NET_WM_STATE_FULLSCREEN\");\n"
        "    s->net_max_vert = intern(s->xcb, \"_NET_WM_STATE_MAXIMIZED_VERT\");\n"
        "    s->net_max_horz = intern(s->xcb, \"_NET_WM_STATE_MAXIMIZED_HORZ\");\n",
    ),
    (
        "    s->fullscreen = !s->fullscreen;\n"
        "    return 1;\n"
        "}\n"
        "\n"
        "// Core X11 \"cursor\" font glyph indices",
        "    s->fullscreen = !s->fullscreen;\n"
        "    return 1;\n"
        "}\n"
        "\n"
        "UI_LINUX_INTERNAL uint64_t x11_toggle_maximized(LinuxShell *s) {\n"
        "    if (!s->xcb || s->net_state == XCB_ATOM_NONE) return 0u;\n"
        "    if (s->net_max_vert == XCB_ATOM_NONE || s->net_max_horz == XCB_ATOM_NONE) return 0u;\n"
        "    xcb_client_message_event_t cm;\n"
        "    memset(&cm, 0, sizeof(cm));\n"
        "    cm.response_type = XCB_CLIENT_MESSAGE;\n"
        "    cm.format = 32;\n"
        "    cm.window = s->xwin;\n"
        "    cm.type = s->net_state;\n"
        "    cm.data.data32[0] = 2u; // _NET_WM_STATE_TOGGLE\n"
        "    cm.data.data32[1] = s->net_max_vert;\n"
        "    cm.data.data32[2] = s->net_max_horz;\n"
        "    cm.data.data32[3] = 1u;\n"
        "    xcb_send_event(s->xcb, 0, s->xroot,\n"
        "                   XCB_EVENT_MASK_SUBSTRUCTURE_REDIRECT | XCB_EVENT_MASK_SUBSTRUCTURE_NOTIFY,\n"
        "                   (const char *)&cm);\n"
        "    xcb_flush(s->xcb);\n"
        "    return 1u;\n"
        "}\n"
        "\n"
        "UI_LINUX_INTERNAL uint64_t x11_minimize(LinuxShell *s) {\n"
        "    if (!s->xcb || !s->xwin || s->wm_change_state == XCB_ATOM_NONE) return 0u;\n"
        "    xcb_client_message_event_t cm;\n"
        "    memset(&cm, 0, sizeof(cm));\n"
        "    cm.response_type = XCB_CLIENT_MESSAGE;\n"
        "    cm.format = 32;\n"
        "    cm.window = s->xwin;\n"
        "    cm.type = s->wm_change_state;\n"
        "    cm.data.data32[0] = 3u; // IconicState\n"
        "    xcb_send_event(s->xcb, 0, s->xroot,\n"
        "                   XCB_EVENT_MASK_SUBSTRUCTURE_REDIRECT | XCB_EVENT_MASK_SUBSTRUCTURE_NOTIFY,\n"
        "                   (const char *)&cm);\n"
        "    xcb_flush(s->xcb);\n"
        "    return 1u;\n"
        "}\n"
        "\n"
        "// Core X11 \"cursor\" font glyph indices",
    ),
])

patch_file("linux/shell_linux.c", [
    (
        "static uint64_t toggle_fullscreen(LinuxShell *s) {\n"
        "    if (s->is_panel) return 0;\n"
        "    if (s->kind == UI_SURFACE_WAYLAND) return wayland_toggle_fullscreen(s);\n"
        "    if (s->kind == UI_SURFACE_XCB) return x11_toggle_fullscreen(s);\n"
        "    return 0;\n"
        "}\n",
        "static uint64_t toggle_fullscreen(LinuxShell *s) {\n"
        "    if (s->is_panel) return 0;\n"
        "    if (s->kind == UI_SURFACE_WAYLAND) return wayland_toggle_fullscreen(s);\n"
        "    if (s->kind == UI_SURFACE_XCB) return x11_toggle_fullscreen(s);\n"
        "    return 0;\n"
        "}\n"
        "\n"
        "static uint64_t minimize_window(LinuxShell *s) {\n"
        "    if (s->is_panel) return 0;\n"
        "    if (s->kind == UI_SURFACE_WAYLAND) return wayland_set_minimized(s);\n"
        "    if (s->kind == UI_SURFACE_XCB) return x11_minimize(s);\n"
        "    return s->kind == UI_SURFACE_HEADLESS ? 1u : 0u;\n"
        "}\n"
        "\n"
        "static uint64_t toggle_maximized(LinuxShell *s) {\n"
        "    if (s->is_panel) return 0;\n"
        "    if (s->kind == UI_SURFACE_WAYLAND) return wayland_toggle_maximized(s);\n"
        "    if (s->kind == UI_SURFACE_XCB) return x11_toggle_maximized(s);\n"
        "    return s->kind == UI_SURFACE_HEADLESS ? 1u : 0u;\n"
        "}\n",
    ),
    (
        "uint64_t blood_linux_toggle_fullscreen(uint64_t host) {\n"
        "    BORROW_SHELL(s, host);\n"
        "    return s ? toggle_fullscreen(s) : 0;\n"
        "}\n",
        "uint64_t blood_linux_toggle_fullscreen(uint64_t host) {\n"
        "    BORROW_SHELL(s, host);\n"
        "    return s ? toggle_fullscreen(s) : 0;\n"
        "}\n"
        "\n"
        "uint64_t blood_linux_set_minimized(uint64_t host) {\n"
        "    BORROW_SHELL(s, host);\n"
        "    return s && !s->dead ? minimize_window(s) : 0;\n"
        "}\n"
        "\n"
        "uint64_t blood_linux_toggle_maximized(uint64_t host) {\n"
        "    BORROW_SHELL(s, host);\n"
        "    return s && !s->dead ? toggle_maximized(s) : 0;\n"
        "}\n",
    ),
    (
        "uint64_t blood_linux_toggle_fullscreen(uint64_t host) {\n"
        "    (void)host;\n"
        "    errno = ENOSYS;\n"
        "    return 0;\n"
        "}\n",
        "uint64_t blood_linux_toggle_fullscreen(uint64_t host) {\n"
        "    (void)host;\n"
        "    errno = ENOSYS;\n"
        "    return 0;\n"
        "}\n"
        "\n"
        "uint64_t blood_linux_set_minimized(uint64_t host) {\n"
        "    (void)host;\n"
        "    errno = ENOSYS;\n"
        "    return 0;\n"
        "}\n"
        "\n"
        "uint64_t blood_linux_toggle_maximized(uint64_t host) {\n"
        "    (void)host;\n"
        "    errno = ENOSYS;\n"
        "    return 0;\n"
        "}\n",
    ),
    (
        "uint64_t blood_ui_toggle_fullscreen(uint64_t host) { return blood_linux_toggle_fullscreen(host); }\n",
        "uint64_t blood_ui_toggle_fullscreen(uint64_t host) { return blood_linux_toggle_fullscreen(host); }\n"
        "uint64_t blood_ui_set_minimized(uint64_t host) { return blood_linux_set_minimized(host); }\n"
        "uint64_t blood_ui_toggle_maximized(uint64_t host) { return blood_linux_toggle_maximized(host); }\n",
    ),
])
PY

cat > "$WORK/cc" <<EOF
#!/bin/sh
exec clang -Wl,-rpath,'\$ORIGIN' "\$@"
EOF
chmod +x "$WORK/cc"

echo "Building FairSync GUI with wgpu-native renderer..."
(cd "$WORK" && "$BLOOD" pkg lock >/dev/null && BLOOD_CC="$WORK/cc" "$BLOOD" build fairsync.gui.main -o "$OUTPUT")

LIB_SO="$WGPU_NATIVE_PREFIX/lib/libwgpu_native.so"
if [[ -f "$LIB_SO" ]]; then
    install -Dm755 "$LIB_SO" "$PREFIX/libwgpu_native.so"
    echo "Built: $OUTPUT (with $PREFIX/libwgpu_native.so)"
else
    echo "Built: $OUTPUT (statically linked against libwgpu_native.a)"
fi

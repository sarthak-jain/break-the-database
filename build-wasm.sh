#!/usr/bin/env bash
# Build the browser bundle into web/pkg/.
#
# Run from the repo root. On Windows, run it inside WSL: Smart App Control
# blocks freshly built, unsigned build scripts on the Windows side, so the
# native toolchain cannot link anything. See README, "Building".
set -euo pipefail

cd "$(dirname "$0")"

# Keeping the target directory off /mnt/c matters: every file operation there
# crosses the 9p boundary and the build takes minutes instead of seconds.
: "${CARGO_TARGET_DIR:=$HOME/bmd-target}"
export CARGO_TARGET_DIR

wasm-pack build --target web --out-dir web/pkg

# wasm-pack writes a .gitignore containing `*` into its output directory,
# which is right for an npm package and wrong for GitHub Pages: Pages serves
# what is committed and never runs a build, so the .wasm has to be in git.
rm -f web/pkg/.gitignore

echo
echo "Built $(du -h web/pkg/break_the_database_bg.wasm | cut -f1) of WebAssembly."
echo "Serve it with:  python3 -m http.server 8731 --directory web"
echo "Then open:      http://localhost:8731/"

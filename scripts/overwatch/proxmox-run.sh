#!/usr/bin/env bash
# Run the OpenClaw-on-Overwatch demo on a real Overwatch node, for example an
# ow-node LXC on Proxmox. Run it as root inside that container:
#
#   curl -fsSL https://raw.githubusercontent.com/andrewhopper/openclawonair/overwatch/remote-inference/scripts/overwatch/proxmox-run.sh | bash
#
# or, from the Proxmox host:   pct exec 112 -- bash -lc '<the line above>'
#
# What it does, all under $OPENCLAW_DEMO_ROOT (default /opt/openclaw-overwatch):
#   1. Node 24 from nodejs.org (checksum verified), unless Node 24+ is already on PATH
#   2. clones this fork's branch and runs pnpm install + build
#   3. runs scripts/overwatch/demo/demo.py with the node's own overwatchd binary
#
# The demo starts its own overwatchd under a throwaway OVERWATCH_HOME, so the node's
# running daemon, its link to ow-control and its e-stop are left alone. No API key is
# needed: a scripted model answers. Exit 0 when both acts pass.
#
# Settings (env): OPENCLAW_FORK, OPENCLAW_BRANCH, OPENCLAW_DEMO_ROOT, OVERWATCH_BIN
# (directory holding overwatchd and ow-broker; default /opt/overwatch/.venv/bin, then PATH).
# File UUID: 9c4d2e71-5b3a-4f08-8e6d-1a7f3c9b2d54
set -euo pipefail

FORK="${OPENCLAW_FORK:-https://github.com/andrewhopper/openclawonair.git}"
BRANCH="${OPENCLAW_BRANCH:-overwatch/remote-inference}"
ROOT="${OPENCLAW_DEMO_ROOT:-/opt/openclaw-overwatch}"
log() { printf '[proxmox-run] %s\n' "$*" >&2; }

mkdir -p "$ROOT"

# -- 1. Node 24 -------------------------------------------------------------------------
node_ok() { command -v node >/dev/null && node -e 'process.exit(+process.versions.node.split(".")[0] >= 24 ? 0 : 1)'; }
if ! node_ok; then
  case "$(uname -m)" in
    x86_64) arch=x64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) log "unsupported CPU $(uname -m)"; exit 1 ;;
  esac
  if [ ! -x "$ROOT/node/bin/node" ]; then
    base=https://nodejs.org/dist/latest-v24.x
    sums="$(curl -fsSL "$base/SHASUMS256.txt")"
    file="$(printf '%s\n' "$sums" | awk -v a="linux-$arch.tar.xz" '$2 ~ a"$" {print $2; exit}')"
    [ -n "$file" ] || { log "no Node 24 build for linux-$arch"; exit 1; }
    log "installing $file into $ROOT/node"
    tmp="$(mktemp -d)"
    curl -fsSL "$base/$file" -o "$tmp/$file"
    want="$(printf '%s\n' "$sums" | awk -v f="$file" '$2 == f {print $1}')"
    got="$(sha256sum "$tmp/$file" | awk '{print $1}')"
    [ "$want" = "$got" ] || { log "checksum mismatch for $file"; exit 1; }
    mkdir -p "$ROOT/node"
    tar -xJf "$tmp/$file" -C "$ROOT/node" --strip-components=1
    rm -rf "$tmp"
  fi
  export PATH="$ROOT/node/bin:$PATH"
fi
log "node $(node -v)"

# -- 2. the fork -------------------------------------------------------------------------
src="$ROOT/openclaw"
if [ -d "$src/.git" ]; then
  git -C "$src" fetch --depth 1 origin "$BRANCH"
  git -C "$src" checkout -q -B "$BRANCH" FETCH_HEAD
else
  git clone --depth 1 --branch "$BRANCH" "$FORK" "$src"
fi
log "openclaw $(git -C "$src" rev-parse --short HEAD) from $FORK $BRANCH"
cd "$src"
export COREPACK_ENABLE_DOWNLOAD_PROMPT=0
corepack pnpm install --frozen-lockfile
corepack pnpm build

# -- 3. the demo -------------------------------------------------------------------------
ow_bin="${OVERWATCH_BIN:-}"
if [ -z "$ow_bin" ]; then
  if [ -x /opt/overwatch/.venv/bin/overwatchd ]; then
    ow_bin=/opt/overwatch/.venv/bin
  elif command -v overwatchd >/dev/null; then
    ow_bin="$(dirname "$(command -v overwatchd)")"
  else
    log "overwatchd not found; set OVERWATCH_BIN"; exit 1
  fi
fi
log "overwatch from $ow_bin on $(hostname)"
exec python3 -I scripts/overwatch/demo/demo.py --openclaw-dir "$src" \
  --overwatch-bin "$ow_bin" --node-bin "$(dirname "$(command -v node)")"

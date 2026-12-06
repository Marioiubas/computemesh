#!/bin/sh
# Installs the `cmesh` binary from a ComputeMesh GitHub release.
#
#   curl -fsSL https://raw.githubusercontent.com/Marioiubas/computemesh/main/install.sh | sh
#
# Environment:
#   CMESH_VERSION      release tag to install, e.g. v1.2.0 (default: latest)
#   CMESH_INSTALL_DIR  where to put the binary (default: ~/.local/bin)
#
# The archive is checked against the SHA-256 published next to it in the
# release before anything is installed. Nothing runs as root and nothing
# outside CMESH_INSTALL_DIR is touched. Windows: download the .zip from the
# releases page instead.
set -eu

REPO="Marioiubas/computemesh"
VERSION="${CMESH_VERSION:-latest}"
INSTALL_DIR="${CMESH_INSTALL_DIR:-$HOME/.local/bin}"

say() { printf 'cmesh-install: %s\n' "$*" >&2; }
die() { say "error: $*"; exit 1; }

need() { command -v "$1" > /dev/null 2>&1 || die "'$1' is required"; }
need uname
need tar
need mktemp

if command -v curl > /dev/null 2>&1; then
    fetch() { curl -fsSL --proto '=https,file' --tlsv1.2 -o "$2" "$1"; }
    fetch_stdout() { curl -fsSL --proto '=https' --tlsv1.2 "$1"; }
elif command -v wget > /dev/null 2>&1; then
    fetch() { wget -q --https-only -O "$2" "$1"; }
    fetch_stdout() { wget -q --https-only -O - "$1"; }
else
    die "curl or wget is required"
fi

if command -v sha256sum > /dev/null 2>&1; then
    sha256() { sha256sum "$1" | cut -d ' ' -f 1; }
elif command -v shasum > /dev/null 2>&1; then
    sha256() { shasum -a 256 "$1" | cut -d ' ' -f 1; }
else
    die "sha256sum or shasum is required to verify the download"
fi

os=$(uname -s)
arch=$(uname -m)
case "$os/$arch" in
    Linux/x86_64 | Linux/amd64) target=x86_64-unknown-linux-gnu ;;
    Linux/aarch64 | Linux/arm64) target=aarch64-unknown-linux-gnu ;;
    Darwin/arm64) target=aarch64-apple-darwin ;;
    Darwin/x86_64) target=x86_64-apple-darwin ;;
    *) die "no prebuilt binary for $os/$arch; build from source: cargo install computemesh" ;;
esac

if [ "$VERSION" = latest ]; then
    # The "latest" redirect points at /releases/tag/<tag>; read the tag from
    # the API instead so this works with both curl and wget.
    VERSION=$(fetch_stdout "https://api.github.com/repos/$REPO/releases/latest" |
        sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' | head -n 1)
    [ -n "$VERSION" ] || die "could not find the latest release (none published yet?); set CMESH_VERSION"
fi

name="cmesh-$VERSION-$target"
# CMESH_DOWNLOAD_BASE overrides where archives come from (a mirror, or a
# local directory as file:///path for testing).
base="${CMESH_DOWNLOAD_BASE:-https://github.com/$REPO/releases/download/$VERSION}"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-install.XXXXXX")
trap 'rm -rf "$tmp"' EXIT INT TERM

say "downloading $name.tar.gz"
fetch "$base/$name.tar.gz" "$tmp/$name.tar.gz" || die "download failed: $base/$name.tar.gz"
fetch "$base/$name.tar.gz.sha256" "$tmp/$name.tar.gz.sha256" || die "checksum download failed"

want=$(cut -d ' ' -f 1 < "$tmp/$name.tar.gz.sha256")
got=$(sha256 "$tmp/$name.tar.gz")
[ "$want" = "$got" ] || die "checksum mismatch for $name.tar.gz (expected $want, got $got)"

tar -xzf "$tmp/$name.tar.gz" -C "$tmp"
mkdir -p "$INSTALL_DIR"
# Install via a temporary name and rename, so a running cmesh is never
# half-overwritten.
cp "$tmp/$name/cmesh" "$INSTALL_DIR/.cmesh.new"
chmod 755 "$INSTALL_DIR/.cmesh.new"
mv -f "$INSTALL_DIR/.cmesh.new" "$INSTALL_DIR/cmesh"

say "installed $("$INSTALL_DIR/cmesh" --version 2>/dev/null || echo cmesh) to $INSTALL_DIR/cmesh"
case ":$PATH:" in
    *":$INSTALL_DIR:"*) ;;
    *) say "note: $INSTALL_DIR is not on your PATH; add it, e.g. export PATH=\"$INSTALL_DIR:\$PATH\"" ;;
esac

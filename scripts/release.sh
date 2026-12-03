#!/usr/bin/env bash
# Cuts a release: verifies the tree, bumps versions, tags, and (optionally)
# publishes.
#
#   ./scripts/release.sh 0.2.0            # verify + bump + commit + tag
#   ./scripts/release.sh 0.2.0 --publish  # ... and `cargo publish`
#
# Refuses to run on a dirty tree, because a release commit that also contains
# unrelated changes is impossible to review after the fact.

set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v cargo >/dev/null 2>&1; then
    export PATH="$HOME/.cargo/bin:$PATH"
fi

VERSION="${1:-}"
PUBLISH=0
[[ "${2:-}" == "--publish" ]] && PUBLISH=1

if [[ -z "$VERSION" ]]; then
    echo "usage: $0 <version> [--publish]" >&2
    exit 2
fi
if ! [[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
    echo "error: '$VERSION' is not a semver version" >&2
    exit 2
fi

echo "==> checking working tree"
if [[ -n "$(git status --porcelain)" ]]; then
    echo "error: working tree is dirty; commit or stash first" >&2
    git status --short >&2
    exit 1
fi

echo "==> running checks"
./scripts/check.sh quick

echo "==> bumping workspace version to $VERSION"
# Only the workspace manifest pins the version; members inherit it.
sed -i.bak -E "s/^version = \"[^\"]+\"/version = \"$VERSION\"/" Cargo.toml
rm -f Cargo.toml.bak

echo "==> updating lockfile"
cargo update --workspace --offline 2>/dev/null || cargo update --workspace

echo "==> verifying the packages build with the new version"
cargo build --workspace --all-features

echo "==> committing"
git add Cargo.toml Cargo.lock
git commit -m "release: v$VERSION"

echo "==> tagging"
git tag -a "v$VERSION" -m "ember v$VERSION"

if [[ $PUBLISH -eq 1 ]]; then
    echo "==> publishing"
    # ember-macros must be published first: ember depends on it by version.
    cargo publish -p ember-macros
    echo "waiting for crates.io to index ember-macros..."
    sleep 30
    cargo publish -p ember
else
    echo
    echo "tagged v$VERSION locally. To publish:"
    echo "  git push origin main --tags"
    echo "  cargo publish -p ember-macros && cargo publish -p ember"
fi

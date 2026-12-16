#!/usr/bin/env bash
set -Eeuo pipefail

if ! command -v slirp4netns >/dev/null || ! command -v runc >/dev/null || ! command -v newuidmap >/dev/null; then
  sudo apt-get update
  sudo apt-get install -y --no-install-recommends slirp4netns runc uidmap
fi

work=$(mktemp -d "$RUNNER_TEMP/tc-podman.XXXXXXXX")
url=https://github.com/mgoltzsche/podman-static/releases/download/v5.4.2/podman-linux-amd64.tar.gz
curl --fail --silent --show-error --location --retry 3 "$url" --output "$work/podman.tar.gz"
# SHA-256 of the publisher's GPG-verified v5.4.2 Linux amd64 release asset.
printf '%s  %s\n' 3c6f75a3dbbba9126ce98012b0b33b5b0d3c4509c9c44ae7c9ec9a3da2ecd433 "$work/podman.tar.gz" | sha256sum --check
tar --extract --gzip --file "$work/podman.tar.gz" --directory "$work" --no-same-owner --no-same-permissions
prefix="$work/podman-linux-amd64/usr/local"
# Use the distro executable path covered by the runner's Podman AppArmor profile.
sudo install -m 0755 "$prefix/bin/podman" /usr/bin/podman
printf 'TC_PODMAN_BIN=/usr/bin/podman\n' >> "$GITHUB_ENV"
printf 'TC_PODMAN_HELPER_DIR=%s\n' "$prefix/lib/podman" >> "$GITHUB_ENV"
printf 'TC_PODMAN_OCI_RUNTIME=%s\n' "$(command -v runc)" >> "$GITHUB_ENV"
test "$(/usr/bin/podman --version)" = "podman version 5.4.2"
runc --version

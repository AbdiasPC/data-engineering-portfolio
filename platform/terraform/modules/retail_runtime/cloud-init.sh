#!/bin/bash
# First boot of the runtime VM (Amazon Linux 2023, x86_64 or arm64): Docker
# with the Compose and Buildx plugins, git and make. Everything else (the
# repository, Airflow, Superset) is set up by make targets run through Systems
# Manager, so changing them never needs a new VM.
# Output: /var/log/cloud-init-output.log
set -euo pipefail

COMPOSE_VERSION=v5.8.1
BUILDX_VERSION=v0.39.1
case "$(uname -m)" in
  x86_64)
    compose_file=docker-compose-linux-x86_64
    COMPOSE_SHA256=cf2713394ca63900da5d00e0be12045634cea93a504e1ab2f2ae24eed7f2d359
    buildx_file=buildx-$BUILDX_VERSION.linux-amd64
    BUILDX_SHA256=903090816da68f8bc1a2ff5346dd163a5adacfce4548d003c75df42cd47a9bf4
    ;;
  aarch64)
    compose_file=docker-compose-linux-aarch64
    COMPOSE_SHA256=e169103deb35aa6633a78eca0a2a0658275d573dd689a33c839c71badfa00cce
    buildx_file=buildx-$BUILDX_VERSION.linux-arm64
    BUILDX_SHA256=05c88e0f9152825e609a1cdb391faf14d5f94d23d071eaecb87bae69d98da8b8
    ;;
  *) echo "Unsupported processor: $(uname -m)" >&2; exit 1 ;;
esac

dnf install -y docker git make
systemctl enable --now docker

# Docker CLI plugins, checked against checksums pinned here
plugins=/usr/local/lib/docker/cli-plugins
mkdir -p "$plugins"
fetch() {
  curl -fsSL --retry 5 -o "$plugins/$1" "$2"
  echo "$3  $plugins/$1" | sha256sum -c -
  chmod 0755 "$plugins/$1"
}
fetch docker-compose \
  "https://github.com/docker/compose/releases/download/$COMPOSE_VERSION/$compose_file" "$COMPOSE_SHA256"
fetch docker-buildx \
  "https://github.com/docker/buildx/releases/download/$BUILDX_VERSION/$buildx_file" "$BUILDX_SHA256"

# Systems Manager sessions sign in as ssm-user. Create it now so it can use
# Docker; the agent then skips creating it, so give it the same sudo rights
# the agent would.
id ssm-user >/dev/null 2>&1 || useradd --create-home ssm-user
usermod -aG docker ssm-user
echo 'ssm-user ALL=(ALL) NOPASSWD:ALL' >/etc/sudoers.d/ssm-agent-users
chmod 0440 /etc/sudoers.d/ssm-agent-users

# 2 GiB of swap: a safety margin for image builds on a 4 GiB machine
if [ ! -f /swapfile ]; then
  dd if=/dev/zero of=/swapfile bs=1M count=2048 status=none
  chmod 0600 /swapfile
  mkswap /swapfile
  echo '/swapfile none swap defaults 0 0' >>/etc/fstab
fi
swapon -a

echo "retail runtime ready: $(docker --version), $(docker compose version)"

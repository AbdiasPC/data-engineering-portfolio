#!/usr/bin/env bash
# Download kind, kubectl, helm and terraform at pinned versions into a folder inside the
# repository (default .tools/bin), checking each download against the checksum
# its project publishes. Nothing is installed system-wide, and tools already
# at the right version are skipped. Run through `make tools`.
set -euo pipefail

: "${KIND_VERSION:?}" "${KUBECTL_VERSION:?}" "${HELM_VERSION:?}" "${TERRAFORM_VERSION:?}"
DEST=${TOOLS_BIN:-.tools/bin}

os=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$os" in darwin | linux) ;; *) echo "Unsupported system: $os" >&2; exit 1 ;; esac
case "$(uname -m)" in
  x86_64 | amd64) arch=amd64 ;;
  arm64 | aarch64) arch=arm64 ;;
  *) echo "Unsupported processor: $(uname -m)" >&2; exit 1 ;;
esac

sha256() {
  if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

# download URL to FILE, then check it against the first word of CHECKSUM_URL
download() {
  local url=$1 file=$2 checksum_url=$3 expected actual
  curl -fsSL --retry 3 -o "$file" "$url"
  expected=$(curl -fsSL --retry 3 "$checksum_url" | awk '{print $1}')
  actual=$(sha256 "$file")
  if [[ "$expected" != "$actual" ]]; then
    echo "Checksum mismatch for $url" >&2
    rm -f "$file"
    exit 1
  fi
}

# true when DEST/TOOL exists and reports VERSION
current() {
  [[ -x "$DEST/$1" ]] && "$DEST/$1" "${@:3}" 2>/dev/null | grep -q -- "$2"
}

mkdir -p "$DEST"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

if current kind "$KIND_VERSION" version; then
  echo "kind $KIND_VERSION already installed"
else
  echo "Downloading kind $KIND_VERSION ($os/$arch)"
  url="https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-$os-$arch"
  download "$url" "$tmp/kind" "$url.sha256sum"
  install -m 0755 "$tmp/kind" "$DEST/kind"
fi

if current kubectl "$KUBECTL_VERSION" version --client; then
  echo "kubectl $KUBECTL_VERSION already installed"
else
  echo "Downloading kubectl $KUBECTL_VERSION ($os/$arch)"
  url="https://dl.k8s.io/release/$KUBECTL_VERSION/bin/$os/$arch/kubectl"
  download "$url" "$tmp/kubectl" "$url.sha256"
  install -m 0755 "$tmp/kubectl" "$DEST/kubectl"
fi

if current helm "$HELM_VERSION" version --short; then
  echo "helm $HELM_VERSION already installed"
else
  echo "Downloading helm $HELM_VERSION ($os/$arch)"
  url="https://get.helm.sh/helm-$HELM_VERSION-$os-$arch.tar.gz"
  download "$url" "$tmp/helm.tar.gz" "$url.sha256sum"
  tar -xzf "$tmp/helm.tar.gz" -C "$tmp"
  install -m 0755 "$tmp/$os-$arch/helm" "$DEST/helm"
fi

# HashiCorp publishes one checksum file per release, listing every platform
tf_version=${TERRAFORM_VERSION#v}
if current terraform "v$tf_version" version; then
  echo "terraform $tf_version already installed"
else
  echo "Downloading terraform $tf_version ($os/$arch)"
  zip="terraform_${tf_version}_${os}_${arch}.zip"
  base="https://releases.hashicorp.com/terraform/$tf_version"
  curl -fsSL --retry 3 -o "$tmp/$zip" "$base/$zip"
  expected=$(curl -fsSL --retry 3 "$base/terraform_${tf_version}_SHA256SUMS" | awk -v f="$zip" '$2 == f {print $1}')
  if [[ -z "$expected" || "$expected" != "$(sha256 "$tmp/$zip")" ]]; then
    echo "Checksum mismatch for $base/$zip" >&2
    exit 1
  fi
  unzip -q -o "$tmp/$zip" terraform -d "$tmp"
  install -m 0755 "$tmp/terraform" "$DEST/terraform"
fi

echo "Tools ready in $DEST"

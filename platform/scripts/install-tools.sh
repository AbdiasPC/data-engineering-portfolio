#!/usr/bin/env bash
# Download kind, kubectl, helm, terraform, the AWS CLI and its Session Manager
# plugin at pinned versions into a folder inside the repository (default
# .tools/bin), checking each download against the checksum or signature its
# project publishes. Nothing is installed system-wide, and tools already at the
# right version are skipped. Run through `make tools`.
set -euo pipefail

: "${KIND_VERSION:?}" "${KUBECTL_VERSION:?}" "${HELM_VERSION:?}" "${TERRAFORM_VERSION:?}" "${AWSCLI_VERSION:?}"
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

# The AWS CLI publishes no checksums: Linux zips carry a PGP signature from the
# AWS CLI team (key kept in keys/, its fingerprint pinned here), and the macOS
# package is signed with Amazon's Apple developer ID and notarized by Apple. It installs into
# .tools/aws-cli with a link in $DEST, never system-wide.
AWSCLI_FINGERPRINT=FB5DB77FD5C118B80511ADA8A6310ACC4672475C
AWSCLI_APPLE_TEAM=94KV3E626L
aws_home="$(dirname "$DEST")/aws-cli"
if current aws "aws-cli/$AWSCLI_VERSION " --version; then
  echo "aws-cli $AWSCLI_VERSION already installed"
else
  echo "Downloading aws-cli $AWSCLI_VERSION ($os/$arch)"
  rm -rf "$aws_home"
  if [[ "$os" == darwin ]]; then
    pkg="$tmp/AWSCLIV2.pkg"
    curl -fsSL --retry 3 -o "$pkg" "https://awscli.amazonaws.com/AWSCLIV2-$AWSCLI_VERSION.pkg"
    signature=$(pkgutil --check-signature "$pkg" || true)
    # Match Amazon's Apple team ID: the company name on the certificate varies
    # (AMZN Mobile LLC today), the team ID doesn't
    if ! grep -qE "Developer ID Installer: .*\($AWSCLI_APPLE_TEAM\)" <<<"$signature" \
      || ! grep -q "signed by a developer certificate issued by Apple" <<<"$signature" \
      || ! grep -q "Notarization: trusted by the Apple notary service" <<<"$signature"; then
      echo "The AWS CLI package isn't signed by Amazon:" >&2
      echo "$signature" >&2
      exit 1
    fi
    # Install for this user only, into the parent of aws_home (no sudo)
    mkdir -p "$(dirname "$aws_home")"
    parent=$(cd "$(dirname "$aws_home")" && pwd)
    cat >"$tmp/choices.xml" <<XML
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
  <array>
    <dict>
      <key>choiceAttribute</key>
      <string>customLocation</string>
      <key>attributeSetting</key>
      <string>$parent</string>
      <key>choiceIdentifier</key>
      <string>default</string>
    </dict>
  </array>
</plist>
XML
    installer -pkg "$pkg" -target CurrentUserHomeDirectory -applyChoiceChangesXML "$tmp/choices.xml" >/dev/null
  else
    command -v gpg >/dev/null || { echo "gpg is needed to verify the AWS CLI download" >&2; exit 1; }
    case "$arch" in amd64) aws_arch=x86_64 ;; arm64) aws_arch=aarch64 ;; esac
    url="https://awscli.amazonaws.com/awscli-exe-linux-$aws_arch-$AWSCLI_VERSION.zip"
    curl -fsSL --retry 3 -o "$tmp/awscli.zip" "$url"
    curl -fsSL --retry 3 -o "$tmp/awscli.zip.sig" "$url.sig"
    mkdir -m 700 "$tmp/gnupg"
    gpg --homedir "$tmp/gnupg" --quiet --import "$(dirname "$0")/keys/aws-cli-team.asc" 2>/dev/null
    if ! gpg --homedir "$tmp/gnupg" --status-fd 1 --verify "$tmp/awscli.zip.sig" "$tmp/awscli.zip" 2>/dev/null \
      | grep -q "^\[GNUPG:\] VALIDSIG $AWSCLI_FINGERPRINT "; then
      echo "Signature check failed for $url" >&2
      exit 1
    fi
    unzip -q -o "$tmp/awscli.zip" -d "$tmp"
    "$tmp/aws/install" --install-dir "$aws_home" --bin-dir "$tmp/aws-bin" >/dev/null
  fi
  ln -sfn "$(cd "$aws_home" && pwd)/$([[ "$os" == darwin ]] && echo aws || echo v2/current/bin/aws)" "$DEST/aws"
fi

# The Session Manager plugin, which the AWS CLI runs for `ssm start-session`
# (make vm-shell, vm-airflow-ui, vm-superset). The macOS binary must be signed by
# a certificate Apple issued to Amazon's team ID; codesign checks the whole chain.
# On Linux, only CI runs this script and it never opens sessions: install the
# plugin with your package manager if you need it there.
if [[ -n "${SSM_PLUGIN_VERSION:-}" ]]; then
  if current session-manager-plugin "$SSM_PLUGIN_VERSION" --version; then
    echo "session-manager-plugin $SSM_PLUGIN_VERSION already installed"
  elif [[ "$os" == darwin ]]; then
    echo "Downloading session-manager-plugin $SSM_PLUGIN_VERSION ($os/$arch)"
    case "$arch" in amd64) ssm_platform=mac ;; arm64) ssm_platform=mac_arm64 ;; esac
    curl -fsSL --retry 3 -o "$tmp/ssm.zip" \
      "https://s3.amazonaws.com/session-manager-downloads/plugin/$SSM_PLUGIN_VERSION/$ssm_platform/sessionmanager-bundle.zip"
    unzip -q -o "$tmp/ssm.zip" -d "$tmp"
    ssm_bin="$tmp/sessionmanager-bundle/bin/session-manager-plugin"
    if ! codesign --verify --strict \
      -R="anchor apple generic and certificate leaf[subject.OU] = \"$AWSCLI_APPLE_TEAM\"" "$ssm_bin" 2>/dev/null; then
      echo "The Session Manager plugin isn't signed by Amazon" >&2
      exit 1
    fi
    install -m 0755 "$ssm_bin" "$DEST/session-manager-plugin"
  else
    echo "session-manager-plugin: skipped on $os (install it with your package manager to use make vm-shell)"
  fi
fi

echo "Tools ready in $DEST"

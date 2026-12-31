#!/usr/bin/env bash
# Reads the versions of .versions.yaml, installs the tools of CI, and writes the checksums of their downloads.
#
# Usage:
#   hack/tools.sh version <key>
#       Prints the value of the key.
#   hack/tools.sh install <directory> <tool>...
#       Downloads each tool for linux/amd64, and stops when the sha256 checksum of the download is not the value of
#       <tool>_sha256. Then it puts the binary of the tool in the directory.
#   hack/tools.sh checksums [<tool>...]
#       Downloads each tool, and writes the sha256 checksum of the download as the value of <tool>_sha256. Without a
#       tool, it does this for each tool with a checksum. It skips a tool without a checksum, and the path in front of
#       a name, as in the depName of Renovate (tilt-dev/tilt).
set -euo pipefail

versions=$(dirname "$0")/../.versions.yaml

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# value prints the value of a key.
value() {
    local result
    result=$(sed -n "s/^ *$1: *'\([^']*\)'.*/\1/p" "$versions")
    if [ -z "$result" ]; then
        echo ".versions.yaml has no key $1" >&2
        return 1
    fi
    echo "$result"
}

# url prints the address of the linux/amd64 download of a tool.
url() {
    local version
    version=$(value "$1")
    case $1 in
    actionlint) echo "https://github.com/rhysd/actionlint/releases/download/$version/actionlint_${version#v}_linux_amd64.tar.gz" ;;
    ctlptl) echo "https://github.com/tilt-dev/ctlptl/releases/download/$version/ctlptl.${version#v}.linux.x86_64.tar.gz" ;;
    gitleaks) echo "https://github.com/gitleaks/gitleaks/releases/download/$version/gitleaks_${version#v}_linux_x64.tar.gz" ;;
    grype) echo "https://github.com/anchore/grype/releases/download/$version/grype_${version#v}_linux_amd64.tar.gz" ;;
    helm) echo "https://get.helm.sh/helm-$version-linux-amd64.tar.gz" ;;
    kind) echo "https://github.com/kubernetes-sigs/kind/releases/download/$version/kind-linux-amd64" ;;
    tilt) echo "https://github.com/tilt-dev/tilt/releases/download/$version/tilt.${version#v}.linux.x86_64.tar.gz" ;;
    zizmor) echo "https://github.com/zizmorcore/zizmor/releases/download/$version/zizmor-x86_64-unknown-linux-gnu.tar.gz" ;;
    *)
        echo "hack/tools.sh has no download address for $1" >&2
        return 1
        ;;
    esac
}

# download writes the download of a tool to a file.
download() {
    local address
    address=$(url "$1")
    curl --fail --silent --show-error --location --retry 3 --output "$2" "$address"
}

# install_tools installs each tool in the directory.
install_tools() {
    local directory=$1 tool file sum binary
    shift
    mkdir -p "$directory"
    for tool in "$@"; do
        file=$work/$tool.download
        download "$tool" "$file"
        sum=$(value "${tool}_sha256")
        if ! echo "$sum  $file" | sha256sum --check --strict --status; then
            echo "The download of $tool $(value "$tool") does not have the checksum of .versions.yaml" >&2
            return 1
        fi
        binary=$file
        if [[ $(url "$tool") == *.tar.gz ]]; then
            mkdir "$work/$tool"
            tar -xzf "$file" -C "$work/$tool"
            binary=$(find "$work/$tool" -type f -name "$tool" -print -quit)
        fi
        if [ -z "$binary" ]; then
            echo "The download of $tool has no file $tool" >&2
            return 1
        fi
        install -m 0755 "$binary" "$directory/$tool"
        echo "Installed $tool $(value "$tool") in $directory"
    done
}

# write_checksums writes the checksum of each tool.
write_checksums() {
    local tool sum
    local tools=("$@")
    if [ ${#tools[@]} -eq 0 ]; then
        mapfile -t tools < <(sed -n "s/^ *\([a-z0-9_]*\)_sha256: .*/\1/p" "$versions")
    fi
    for tool in "${tools[@]}"; do
        tool=${tool##*/}
        if ! grep -q "^ *${tool}_sha256: " "$versions"; then
            continue
        fi
        download "$tool" "$work/$tool"
        sum=$(sha256sum "$work/$tool" | cut -d ' ' -f 1)
        sed -i "s/^\( *${tool}_sha256: *\)'[^']*'/\1'$sum'/" "$versions"
        echo "Wrote the checksum of $tool $(value "$tool")"
    done
}

case ${1:-} in
version) value "$2" ;;
install) install_tools "${@:2}" ;;
checksums) write_checksums "${@:2}" ;;
*)
    echo "usage: $0 version <key> | install <directory> <tool>... | checksums [<tool>...]" >&2
    exit 2
    ;;
esac

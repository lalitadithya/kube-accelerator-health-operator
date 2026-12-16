#!/usr/bin/env bash
# Prints the IP address that KWOK gives to its fake nodes: the second to last
# address of the Docker network of kind, which no container uses. It is a copy
# of tilt/kwok-node-ip.sh of NVSentinel.
#
# Without an address, KWOK gives its own pod IP to the fake nodes. kindnetd
# cannot route through a pod IP, and restarts in a loop
# (kubernetes-sigs/kwok#819). Set KWOK_NODE_IP to use another address.
set -euo pipefail

KIND_NETWORK=${KIND_EXPERIMENTAL_DOCKER_NETWORK:-kind}

if [ -n "${KWOK_NODE_IP:-}" ]; then
    echo "$KWOK_NODE_IP"
    exit 0
fi

subnet=$(docker network inspect "$KIND_NETWORK" \
    --format '{{range .IPAM.Config}}{{.Subnet}}{{"\n"}}{{end}}' |
    grep -m1 -E '^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+/[0-9]+$') || {
    echo "Error: no IPv4 subnet found on Docker network $KIND_NETWORK" >&2
    exit 1
}

IFS=./ read -r a b c d prefix <<< "$subnet"
if [ "$prefix" -gt 30 ]; then
    echo "Error: Docker network $KIND_NETWORK subnet $subnet is too small" >&2
    exit 1
fi

size=$((1 << (32 - prefix)))
address=$(( ((a << 24) | (b << 16) | (c << 8) | d) & ~(size - 1) & 0xFFFFFFFF ))
address=$((address + size - 2))
node_ip="$(( (address >> 24) & 255 )).$(( (address >> 16) & 255 )).$(( (address >> 8) & 255 )).$(( address & 255 ))"

used=$(docker network inspect "$KIND_NETWORK" \
    --format '{{range .IPAM.Config}}{{.Gateway}}{{"\n"}}{{end}}{{range .Containers}}{{.IPv4Address}}{{"\n"}}{{end}}' |
    cut -d/ -f1)
if grep -qxF "$node_ip" <<< "$used"; then
    echo "Error: $node_ip is in use on Docker network $KIND_NETWORK; set KWOK_NODE_IP to an unused address" >&2
    exit 1
fi

echo "$node_ip"

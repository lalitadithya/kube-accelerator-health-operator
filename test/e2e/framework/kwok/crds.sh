#!/usr/bin/env bash
# Applies the CRDs of the KWOK chart to the cluster of a kubectl context, and
# waits until each CRD is established. The Tiltfile runs it before the Stages
# and the KWOK controller, so that the controller finds its Stages at its
# start. KWOK v0.8.0 can miss a Stage that comes later.
#
# Usage: crds.sh CONTEXT REPOSITORY VERSION
set -euo pipefail

context=$1
repository=$2
version=$3

crds=$(helm show crds kwok --repo "$repository" --version "$version")

kubectl --context "$context" apply --server-side --force-conflicts --filename - <<< "$crds"
kubectl --context "$context" wait --for condition=Established --timeout 60s --filename - <<< "$crds"

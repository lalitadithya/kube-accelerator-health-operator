//go:build e2e

// Package drainer holds the end-to-end tests of the drain stage. They port the end-to-end tests of node-drainer of
// NVSentinel. The conditions of the Incident replace the state label of NVSentinel.
//
// Each Ordered container applies its own policies, as each test of NVSentinel applies its own ConfigMap. It restarts
// each controller that reads the policies, so the controllers read only the policies of the container. The drain
// rules match only a node with the drain label of the specs.
//
// One drain moves the pods of each mode and of each pod policy, and a restart of the drainer does not stop it. The
// first pod policy that selects a pod gives its mode. A drain section with `enabled: false` stops the drain, as
// drain.stop of NVSentinel. A drain plugin moves the pods of the mode External: the spec is the plugin, which moves
// the pods of the DrainRequest and sets DrainComplete, as the custom drain test of NVSentinel does.
package drainer

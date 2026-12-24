//go:build e2e

// Package drainer holds the end-to-end tests of the drain stage. The specs check the conditions of the Incident, not a
// state label of the node.
//
// Each Ordered container applies its own policies. It restarts each controller that reads the policies, so the
// controllers read only the policies of the container. The drain rules match only a node with the drain label of the
// specs.
//
// One drain moves the pods of each mode and of each pod policy, and a restart of the drainer does not stop it. The
// first pod policy that selects a pod gives its mode. A drain section with `enabled: false` stops the drain. A drain
// plugin moves the pods of the mode External: the spec is the plugin, which moves the pods of the DrainRequest and
// sets DrainComplete.
package drainer

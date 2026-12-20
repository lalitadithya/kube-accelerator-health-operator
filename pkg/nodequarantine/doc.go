// Package nodequarantine applies a quarantine to a Node: the taints, the cordon and the labels that the status of an
// Incident records.
//
// It ports the Node part of the FaultQuarantineClient of fault-quarantine of NVSentinel. Apply changes the Node in
// place. The quarantine stage calls it in an update of the Node, and the drain stage calls it on a copy of the Node.
// Thus the drain stage sees the Node as the quarantine leaves it.
//
// A taint with the key and the effect of a taint of the Node replaces the value of that taint. Apply also removes the
// duplicates of a key and an effect from the Node, because the API server rejects them. Apply keeps a cordon that the
// Node already has.
//
// The spec of the taints also creates the Node, so that the API server checks the result. The suite waits 20 seconds
// in Eventually, because envtest is slower when other suites run at the same time.
package nodequarantine

// Package nodequarantine applies the quarantine plan of an Incident to a Node, and lifts it: the taints, the cordon and
// the labels of the plan.
//
// It ports the Node part of the FaultQuarantineClient of fault-quarantine of NVSentinel. Apply and Lift change the Node
// in place, and return the parts that they changed. The quarantine stage calls them on a copy of the cached Node, and
// patches the difference.
//
// Apply adds only the parts that the Node lacks. It keeps a cordon that the Node already has. It does not add a taint
// of the plan when the Node has a taint with its key and its effect and another value. Lift removes the cordon, each
// taint with its key, effect and value, and each label key of the plan. It also removes them when the Node had them
// before the quarantine.
//
// The spec of the taints also creates the Node, so that the API server checks the result. The suite waits 20 seconds
// in Eventually, because envtest is slower when other suites run at the same time.
package nodequarantine

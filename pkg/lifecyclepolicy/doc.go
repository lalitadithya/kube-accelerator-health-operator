// Package lifecyclepolicy reads the LifecyclePolicies, and gives each trigger the rule that decides a node or a pod.
//
// Each process calls Load once, when it starts. Thus a change of a policy takes effect at the next start. Load
// compiles the rules of all the triggers, so a bad rule stops the process. So does a groupBy key or a gang key that
// the API server refuses. No component writes a status into a LifecyclePolicy.
//
// The rules of all the policies have one order: the highest priority first, then the policy name, then the place of
// the rule in its policy. For a trigger, the first rule of the trigger that matches decides. A Periodic or a NewNode
// rule reads a Node, and a Preflight or a Postflight rule reads a pod. A NewNode rule also has the CEL environment of
// the criteria of package celrule: the ResourceSlices of the node, quantity() and now().
//
// A rule that fails to evaluate does not match, but the error names it, so the caller can refuse to decide.
// CheckTests refuses a rule, other than a Preflight rule, that names a test with a Pod template: only the preflight
// webhook runs such a test.
package lifecyclepolicy

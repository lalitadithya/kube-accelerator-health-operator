// Package controller moves the workloads off the quarantined node of each Incident, as the PipelinePolicies say, with
// the condition Drained.
//
// A level-triggered reconcile trusts the cache and holds the lock of pkg/incident/lock. It acts on an Incident that is
// not deleted or paused, with Quarantined Succeeded at the generation. At a new generation, or with no plan stored,
// plan makes the DrainPlan of stage.SelectedEntry from its rule and the cached Node. No unresolved entry or no rule on
// gives no write. Drained has the generation of the stored plan, also after a plan error, so the later stages wait.
//
// apply runs the new plan, never the stored plan: an eviction cannot be undone. It moves the selected pods, also after
// Succeeded. The first step records its start, from which DeleteAfterTimeout counts. A PodDisruptionBudget that
// refuses evictions is a wait of budgetRetry at most.
//
// The pods of the mode External go to a drain plugin in the one DrainRequest of the node.
//
// A TRIPPED breaker of its rule stops the reconcile with no write. A change of a pod, a DrainRequest, or a Node label
// of a drain rule before a plan, or a time limit, queues the reconcile.
package controller

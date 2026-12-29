// Package controller moves the workloads off the quarantined node of each Incident, as the PipelinePolicies say, with
// the condition Drained.
//
// A pass is level triggered, trusts the cache, and holds the lock of pkg/incident/lock. It acts on an Incident that
// is not deleted or paused, with Quarantined Succeeded at the generation. For a new generation, plan makes the
// DrainPlan of stage.SelectedEntry, with its occurrence, from its rule and the cached Node. No rule on gives no write.
// A plan error gives Drained Failed, and keeps the stored plan.
//
// apply runs the new plan, never the stored plan: an eviction cannot be undone. A nil plan gives Stopped. Else apply
// moves the selected pods, also after Succeeded. The first step of a plan records its start, from which
// DeleteAfterTimeout counts. One write records the result. A PodDisruptionBudget that refuses evictions is a wait of
// budgetRetry at most, with no error.
//
// The pods of the mode External go to a drain plugin in a DrainRequest, which the Incident controls, one at a time.
//
// A TRIPPED breaker of the policy of the plan stops apply. A change of a pod or a DrainRequest, or a time limit, queues
// the pass. So does a change of a Node label of a drain rule, for a generation with no plan.
package controller

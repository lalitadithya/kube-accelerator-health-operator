// Package controller collects the logs of the node of a drained Incident in a pod, with the condition LogCollected.
//
// A pass is level triggered, trusts the cache, and holds the lock of pkg/incident/lock. It acts when the Incident
// is not deleted or paused, and Drained is Succeeded at the generation. When the generation changed, plan keeps the
// type of stage.SelectedEntry when its rule is on. A plan error shows in LogCollected InProgress with the stored plan.
//
// With no rule on, LogCollected is Succeeded and the remediation goes on, where other stages write nothing. The
// remediation needs this controller: it starts after LogCollected is Succeeded.
//
// apply makes one pod for each occurrence of an entry from the pod file: a repeat or escalation gets a new pod. Over
// the file, apply sets the name, namespace, owner, label, node and a 5-minute deadline. A pod that ended, is older than
// its deadline, or that the API server refuses, gives Succeeded. Other errors show in LogCollected InProgress, and the
// pass retries. apply never deletes a pod, and makes a deleted pod again. While the pod runs, a pass writes nothing,
// unless LogCollected shows an error or a breaker wait: the end writes the plan and the condition.
//
// A TRIPPED breaker of the policy gives InProgress with breaker.WaitMessage, and no pod. A LogCollected that ended at
// the generation stays. A change of a pod with the label queues its Incident.
package controller

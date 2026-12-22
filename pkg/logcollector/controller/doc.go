// Package controller collects the logs of the node of a drained Incident in a pod, with the condition LogCollected. It
// ports the log collector of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It holds the lock of package incidentlock. It acts when the Incident
// is not deleted or paused, and Drained is Succeeded at the generation. When the generation changed, plan keeps the
// type of stage.SelectedEntry when its rule is on.
//
// With no rule on, LogCollected is Succeeded and the remediation goes on, where other stages write nothing. The
// remediation needs this controller: it starts only after LogCollected is Succeeded.
//
// apply makes one pod for each Incident and type from the pod file. Thus an escalation to a new entry gets a new pod.
// Over the file, apply sets the name, namespace, owner, label, node and a 5-minute deadline. A pod that ended, or that
// is older than its deadline, gives Succeeded. So does a pod that the API server refuses, with the cause in the
// message. apply never deletes a pod, and makes a deleted pod again.
//
// A change of a pod with the label queues the Incident of its node. A deadline gives a requeue.
package controller

// Package evaluator decides the drain of a node and its next step, as the drain sections of the PipelinePolicies say.
//
// A drain section that does not compile, or needs a feature that the drainer does not support yet, stops the start.
//
// The top rule that matches the entry of a plan, with a drain section, gives its section. With `enabled: false` or
// no rule, there is no drain. A rule that fails to evaluate returns the error: it could have won.
//
// The first pod policy that selects a pod gives its mode. A step moves the pods of one mode: Evict, then
// DeleteAfterTimeout with the shortest timeout first, then WaitForCompletion. A timeout of DeleteAfterTimeout counts
// from the creation of the Incident. The eviction timeout is the grace period of an eviction. The step Evict
// force-deletes only the pods past the eviction timeout after their deletion time. The drain ignores a pod with no pod
// policy, or of the mode Skip. Each result gives the External pods to a drain plugin.
//
// onlyPodRequestingDevices needs a device kind. In a full drain, its policy also ignores a pod with no device.
package evaluator

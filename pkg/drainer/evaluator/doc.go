// Package evaluator decides the drain of a node and its next step, as the drain sections of the PipelinePolicies say.
// It ports the evaluator of node-drainer.
//
// A drain section that does not compile, or needs a feature that the drainer does not support yet, stops the start.
//
// The top rule that matches the failure of a plan, with a drain section, gives its section. With `enabled: false` or
// no rule, there is no drain. A rule that fails to evaluate returns the error: it could have won.
//
// The first pod policy that selects a pod gives its mode. A step moves the pods of one mode: Evict, then
// DeleteAfterTimeout with the shortest timeout first, then WaitForCompletion. Each timeout counts from the creation
// of the Incident. Overdue Evict pods get a forced deletion step. The drain ignores a pod with no pod policy, or of
// the mode Skip. Each result gives the External pods to a drain plugin.
//
// onlyPodRequestingDevices ports drainOnlyConfiguredDevicePods (drainGPUPods) of NVSentinel, and needs a device kind.
// In a full drain, its policy also ignores a pod with none of these: a device annotation, a limit of a resource name,
// and a claim of a DeviceClass of the device kinds.
package evaluator

// Package options holds the flags of the node-agent, as the flags of the controller-manager.
//
// --device-config, the YAML file of a DeviceConfiguration, and --kubelet-host are required. --node-name is required
// when a device kind has a DRA entry, because the node-agent reads the ResourceSlices of its node. The chart sets
// --node-name and --kubelet-host from the node of the pod. The node-agent never reads the default kubeconfig: with no
// --kubeconfig, it uses the in-cluster configuration. The QPS and the burst of the client of the API server are the
// defaults of client-go.
package options

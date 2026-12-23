// Package options holds the flags of the node-agent, as the flags of the controller-manager.
//
// --device-config, the YAML file of a DeviceConfiguration, --kubelet-host and --node-name are required. The node-agent
// reads the ResourceSlices of its node, and the incident relay reports only for its node. The relay also needs its
// socket, and the address, the CA file and the token file of the incident gRPC API.
// The chart sets --node-name and --kubelet-host from the node of the pod. The node-agent never reads the default
// kubeconfig: with no --kubeconfig, it uses the in-cluster configuration. The QPS and the burst of the client of the
// API server are the defaults of client-go.
package options

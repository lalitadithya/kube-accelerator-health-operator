// Package incident is the Go code of the incident gRPC API, which protoc generates from the proto file incident.proto.
//
// The doc comments of the proto give the contract of an agent. The token of a call gives the agent. The token of a
// node-local client gives the node of the call, and a privileged client sends the node in NodeMetadataKey. An impact
// with the scope NODE names that node, with the component kind ComponentKindNode.
package incident

// Package models is the Go code of the incident gRPC API, which protoc generates from the proto file incident.proto.
//
// The doc comments of the proto give the contract of an agent. The token of a call gives the agent. The node of the
// call is the node in NodeMetadataKey, or else the node of the token. An impact with the scope NODE names that node,
// with the component kind ComponentKindNode.
package models

package incident

// NodeMetadataKey is the gRPC metadata key in which a privileged client sends the node of a call.
const NodeMetadataKey = "accelerator-health-node"

// ComponentKindNode is the component kind of an impact with the scope NODE: the node of the call.
const ComponentKindNode = "node"

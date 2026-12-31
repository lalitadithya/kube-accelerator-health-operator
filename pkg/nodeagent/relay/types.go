package relay

import (
	"time"
)

// stopTimeout is the longest wait for the calls in flight at the stop.
// NVSentinel: platform-connectors/pkg/nodelocal/role.go: stopTimeout
const stopTimeout = 10 * time.Second

// socketMode lets each user of the node connect to the socket, because the checks run with many user IDs.
// NVSentinel: platform-connectors/pkg/nodelocal/role.go: listen
const socketMode = 0o666

// Options are the options of a Relay.
type Options struct {
	// Socket is the path of the unix socket.
	Socket string
	// NodeName is the node of the node-agent.
	NodeName string
	// Address is the address of the incident gRPC API of the apiserver, as host:port.
	Address string
	// CAFile is the CA file of the certificate of the incident gRPC API.
	CAFile string
	// TokenFile is the token file of the node-agent for the incident gRPC API.
	TokenFile string
	// InfoOnly sets the status of each relayed incident to INFO.
	InfoOnly bool
}

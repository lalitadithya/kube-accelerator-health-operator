package mongodbtest

import (
	"net"
	"strconv"
)

// replicaSetMember is a member of a ReplicaSet: its container and its port.
type replicaSetMember struct {
	// container is the name of the container of the member.
	container string

	// port is the port of the member on 127.0.0.1.
	port int
}

// address returns the address of the member: 127.0.0.1 and its port.
func (m replicaSetMember) address() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(m.port))
}

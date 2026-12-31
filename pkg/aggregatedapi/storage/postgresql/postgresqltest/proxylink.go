package postgresqltest

import (
	"net"
	"sync/atomic"
)

// proxyLink is one client connection and its server connection.
type proxyLink struct {
	// client is the connection of the client.
	client net.Conn

	// server is the connection to the server.
	server net.Conn

	// frozen tells that the link drops the data of both directions, and keeps both connections open.
	frozen atomic.Bool
}

// forward copies the data from source to target until an error, and drops it while the link is frozen.
func (l *proxyLink) forward(source, target net.Conn) {
	buffer := make([]byte, proxyBuffer)

	for {
		n, err := source.Read(buffer)
		if err != nil {
			if !l.frozen.Load() {
				_ = target.Close()
			}

			return
		}

		if l.frozen.Load() {
			continue
		}

		if _, err := target.Write(buffer[:n]); err != nil {
			return
		}
	}
}

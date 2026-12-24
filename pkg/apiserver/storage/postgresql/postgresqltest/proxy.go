package postgresqltest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

// proxyBuffer is the size of the buffer of one direction of a link of a Proxy.
const proxyBuffer = 32 * 1024

// Proxy forwards TCP connections to a server. Freeze stops the links that it holds, as a network partition does.
type Proxy struct {
	// listener takes the connections of the clients.
	listener net.Listener

	// target is the address of the server.
	target string

	// mu guards links.
	mu sync.Mutex

	// links are the connections that the proxy forwards.
	links []*proxyLink

	// done waits for the goroutines of the proxy.
	done sync.WaitGroup
}

// proxyLink is one client connection and its server connection.
type proxyLink struct {
	// client is the connection of the client.
	client net.Conn

	// server is the connection to the server.
	server net.Conn

	// frozen tells that the link drops the data of both directions, and keeps both connections open.
	frozen atomic.Bool
}

// StartProxy starts a proxy on a free port of 127.0.0.1 that forwards each connection to target.
func StartProxy(ctx context.Context, target string) (*Proxy, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("failed to listen on a free port: %w", err)
	}

	proxy := &Proxy{
		listener: listener,
		target:   target,
	}

	proxy.done.Go(func() { proxy.serve(ctx) })

	return proxy, nil
}

// Address returns the address of the proxy, as host:port.
func (p *Proxy) Address() string {
	return p.listener.Addr().String()
}

// Freeze makes each link of the proxy drop its data: the clients get no answer. New connections still work.
func (p *Proxy) Freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, link := range p.links {
		link.frozen.Store(true)
	}
}

// Close stops the proxy, closes its links, and waits for its goroutines.
func (p *Proxy) Close() error {
	err := p.listener.Close()

	p.mu.Lock()

	for _, link := range p.links {
		err = errors.Join(err, link.client.Close(), link.server.Close())
	}

	p.mu.Unlock()
	p.done.Wait()

	if err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("failed to close the proxy: %w", err)
	}

	return nil
}

// serve forwards each new connection until the listener closes.
func (p *Proxy) serve(ctx context.Context) {
	var dialer net.Dialer

	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}

		server, err := dialer.DialContext(ctx, "tcp", p.target)
		if err != nil {
			_ = client.Close()

			continue
		}

		link := &proxyLink{
			client: client,
			server: server,
		}

		p.mu.Lock()
		p.links = append(p.links, link)
		p.mu.Unlock()

		p.done.Go(func() { link.forward(client, server) })
		p.done.Go(func() { link.forward(server, client) })
	}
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

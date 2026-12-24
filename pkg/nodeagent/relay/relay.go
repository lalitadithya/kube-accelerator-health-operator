package relay

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"k8s.io/klog/v2"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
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

// Relay serves the incident gRPC API on a unix socket, and relays each call to the apiserver. Concurrent use is safe.
type Relay struct {
	incidentv1.UnimplementedIncidentServiceV1Server

	// socket is the path of the unix socket.
	socket string
	// nodeName is the name of the node of the node-agent.
	nodeName string
	// infoOnly sets the status of each relayed incident to INFO.
	infoOnly bool
	// conn is the connection to the incident gRPC API of the apiserver.
	conn *grpc.ClientConn
}

// New returns a Relay with a connection to the apiserver, which opens at the first call, and no socket.
func New(opts Options) (*Relay, error) {
	transport, err := transportCredentials(opts.CAFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the CA of the incident gRPC API: %w", err)
	}

	conn, err := grpc.NewClient(
		opts.Address,
		grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(tokenFile(opts.TokenFile)),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(traceContext()...)),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the incident gRPC API: %w", err)
	}

	return &Relay{
		socket:   opts.Socket,
		nodeName: opts.NodeName,
		infoOnly: opts.InfoOnly,
		conn:     conn,
	}, nil
}

// Start serves the socket until ctx ends, and then stops the server and closes the connection to the apiserver.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: serve
func (r *Relay) Start(ctx context.Context) error {
	logger := klog.FromContext(ctx)

	defer func() {
		if err := r.conn.Close(); err != nil {
			logger.Error(err, "Failed to close the connection to the apiserver")
		}
	}()

	listener, err := listen(ctx, r.socket)
	if err != nil {
		return fmt.Errorf("failed to open the socket of the relay: %w", err)
	}

	server := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler(traceContext()...)))
	incidentv1.RegisterIncidentServiceV1Server(server, r)

	served := make(chan error, 1)

	go func() { served <- server.Serve(listener) }()

	logger.Info("Serving the incident relay", "socket", r.socket, "infoOnly", r.infoOnly)

	select {
	case err := <-served:
		return fmt.Errorf("failed to serve the socket %s: %w", r.socket, err)
	case <-ctx.Done():
	}

	shutdown(ctx, server)

	return nil
}

// Report relays the call to the apiserver for the node of the node-agent, and returns the reply of the apiserver.
func (r *Relay) Report(ctx context.Context, call *incidentv1.Incidents) (*emptypb.Empty, error) {
	logger := klog.FromContext(ctx)

	md, _ := metadata.FromIncomingContext(ctx)
	for _, nodeName := range md.Get(incidentv1.NodeMetadataKey) {
		if nodeName != r.nodeName {
			logger.V(2).Info("Refused a call for another node", "node", nodeName)

			return nil, status.Errorf(
				codes.PermissionDenied,
				"the relay of the node %q reports only for its node, not for %q",
				r.nodeName,
				nodeName,
			)
		}
	}

	if r.infoOnly {
		for _, incident := range call.GetIncidents() {
			incident.Status = incidentv1.IncidentStatus_INFO
		}
	}

	reply, err := incidentv1.NewIncidentServiceV1Client(r.conn).Report(ctx, call)
	if err != nil {
		logger.V(2).Info("The apiserver did not take a relayed call", "code", status.Code(err), "err", err)

		return nil, relayError(err)
	}

	logger.V(4).Info("Relayed a call", "incidents", len(call.GetIncidents()))

	return reply, nil
}

// traceContext returns the options that carry the W3C trace context of a caller to the apiserver, and record nothing.
func traceContext() []otelgrpc.Option {
	return []otelgrpc.Option{
		otelgrpc.WithTracerProvider(tracenoop.NewTracerProvider()),
		otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()),
		otelgrpc.WithPropagators(tracing.Propagator()),
	}
}

// relayError returns the status of an error of the apiserver, with its code and details, and a message of the relay.
func relayError(err error) error {
	reply := status.Convert(err).Proto()
	reply.Message = "failed to relay the call to the apiserver: " + reply.GetMessage()

	return status.ErrorProto(reply)
}

// listen removes the socket file of an earlier process, opens the unix socket, and lets each user of the node use it.
// NVSentinel: platform-connectors/pkg/nodelocal/role.go: listen
func listen(ctx context.Context, socket string) (net.Listener, error) {
	if err := os.Remove(socket); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("failed to remove the socket file of an earlier process: %w", err)
	}

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(ctx, "unix", socket)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on the unix socket %s: %w", socket, err)
	}

	if err := os.Chmod(socket, socketMode); err != nil {
		if closeErr := listener.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("failed to close the listener: %w", closeErr))
		}

		return nil, fmt.Errorf("failed to set the mode of the socket: %w", err)
	}

	return listener, nil
}

// shutdown lets the calls in flight end for up to stopTimeout, then stops the server, which removes the socket file.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: shutdown
func shutdown(ctx context.Context, server *grpc.Server) {
	done := make(chan struct{})

	go func() {
		server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(stopTimeout):
		klog.FromContext(ctx).Info("The calls in flight did not end in time, so the relay stops them",
			"timeout", stopTimeout)
		server.Stop()
	}
}

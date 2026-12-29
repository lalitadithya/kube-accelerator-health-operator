package options

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	cliflag "k8s.io/component-base/cli/flag"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
)

// SecureServingOptions are the options of the gRPC listener, of its connections and of its TLS.
// NVSentinel: platform-connectors/pkg/central/config.go: Options
// NVSentinel: platform-connectors/pkg/central/config.go: settings
type SecureServingOptions struct {
	// BindAddress is the IP address that the gRPC server listens on, or an unspecified address for all the interfaces.
	BindAddress net.IP
	// BindPort is the TCP port that the gRPC server listens on.
	BindPort int
	// Listener is a bound listener in place of BindAddress and BindPort, with no flag.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/serving.go: SecureServingOptions.Listener
	Listener net.Listener

	// CertFile is the certificate file of the secure port.
	CertFile string
	// KeyFile is the key file of the certificate.
	KeyFile string
	// CipherSuites are the cipher suites of the TLS handshake, as for the secure port.
	CipherSuites []string
	// MinTLSVersion is the minimum TLS version, as for the secure port.
	MinTLSVersion string

	// MaxConnectionAge is the longest age of a connection.
	MaxConnectionAge time.Duration
	// MaxConnectionAgeGrace is the time after MaxConnectionAge that the calls of a connection have to end.
	MaxConnectionAgeGrace time.Duration
	// MaxConnectionIdle is the longest idle time of a connection.
	MaxConnectionIdle time.Duration
	// ConnectionTimeout is the longest time of the TLS handshake and the HTTP/2 setup of a new connection.
	ConnectionTimeout time.Duration
	// MaxConcurrentStreams is the most calls of one connection at one time.
	MaxConcurrentStreams uint32
	// MaxHeaderListBytes is the most bytes of the headers of a call.
	MaxHeaderListBytes uint32
	// KeepaliveMinTime is the shortest time between two pings of a client: a client that pings more often is closed.
	KeepaliveMinTime time.Duration
	// KeepalivePermitWithoutStream lets a client ping a connection with no call.
	KeepalivePermitWithoutStream bool
	// ReadBufferBytes is the size of the read buffer of each connection, in bytes.
	ReadBufferBytes int
	// WriteBufferBytes is the size of the write buffer of each connection, in bytes.
	WriteBufferBytes int
}

// NewSecureServingOptions returns the default options of the gRPC listener and of its connections.
func NewSecureServingOptions() *SecureServingOptions {
	return &SecureServingOptions{
		BindAddress:           net.ParseIP("0.0.0.0"),
		BindPort:              50051,
		MinTLSVersion:         "VersionTLS12",
		MaxConnectionAge:      10 * time.Minute,
		MaxConnectionAgeGrace: 30 * time.Second,
		MaxConnectionIdle:     30 * time.Second,
		ConnectionTimeout:     10 * time.Second,
		MaxConcurrentStreams:  100,
		MaxHeaderListBytes:    16384,
		KeepaliveMinTime:      5 * time.Minute,
		ReadBufferBytes:       0,
		WriteBufferBytes:      8192,
	}
}

// AddFlags adds the flags of the gRPC listener to fs.
func (s *SecureServingOptions) AddFlags(fs *pflag.FlagSet) {
	fs.IPVar(
		&s.BindAddress,
		"grpc-bind-address",
		s.BindAddress,
		"Set the IP address that the incident gRPC API listens on.",
	)
	fs.IntVar(&s.BindPort, "grpc-port", s.BindPort, "Set the port of the incident gRPC API.")
	fs.DurationVar(
		&s.MaxConnectionAge,
		"grpc-max-connection-age",
		s.MaxConnectionAge,
		"Set the longest age of a gRPC connection.",
	)
	fs.DurationVar(
		&s.MaxConnectionAgeGrace,
		"grpc-max-connection-age-grace",
		s.MaxConnectionAgeGrace,
		"Set the time after --grpc-max-connection-age that the calls of a gRPC connection have to end.",
	)
	fs.DurationVar(
		&s.MaxConnectionIdle,
		"grpc-max-connection-idle",
		s.MaxConnectionIdle,
		"Set the longest idle time of a gRPC connection.",
	)
	fs.DurationVar(
		&s.ConnectionTimeout,
		"grpc-connection-timeout",
		s.ConnectionTimeout,
		"Set the longest time of the TLS handshake and the HTTP/2 setup of a new gRPC connection.",
	)
	fs.Uint32Var(
		&s.MaxConcurrentStreams,
		"grpc-max-concurrent-streams",
		s.MaxConcurrentStreams,
		"Set the most calls of one gRPC connection at one time.",
	)
	fs.Uint32Var(
		&s.MaxHeaderListBytes,
		"grpc-max-header-list-bytes",
		s.MaxHeaderListBytes,
		"Set the most bytes of the headers of a gRPC call.",
	)
	fs.DurationVar(
		&s.KeepaliveMinTime,
		"grpc-keepalive-min-time",
		s.KeepaliveMinTime,
		"Set the shortest time between two pings of a gRPC client. The server closes a client that pings more often.",
	)
	fs.BoolVar(
		&s.KeepalivePermitWithoutStream,
		"grpc-keepalive-permit-without-stream",
		s.KeepalivePermitWithoutStream,
		"Let a gRPC client ping a connection that has no call.",
	)
	fs.IntVar(
		&s.ReadBufferBytes,
		"grpc-read-buffer-bytes",
		s.ReadBufferBytes,
		"Set the size of the read buffer of each gRPC connection, in bytes, or 0 for no read buffer.",
	)
	fs.IntVar(
		&s.WriteBufferBytes,
		"grpc-write-buffer-bytes",
		s.WriteBufferBytes,
		"Set the size of the write buffer of each gRPC connection, in bytes.",
	)
}

// Validate checks the options and returns every error that it finds.
func (s *SecureServingOptions) Validate() []error {
	var errs []error

	if s.Listener == nil && (s.BindPort < 1 || s.BindPort > 65535) {
		errs = append(errs, fmt.Errorf("--grpc-port %v must be between 1 and 65535, inclusive", s.BindPort))
	}

	return append(errs, s.validateConnections()...)
}

// validateConnections checks the connection lifetimes and buffers, and accepts a read buffer of 0.
// NVSentinel: platform-connectors/pkg/central/config.go: settingsFromConfig
// NVSentinel: platform-connectors/pkg/central/config.go: positiveInt
// NVSentinel: platform-connectors/pkg/central/config.go: positiveDuration
func (s *SecureServingOptions) validateConnections() []error {
	var errs []error

	for _, d := range []struct {
		flag  string
		value time.Duration
	}{
		{"--grpc-max-connection-age", s.MaxConnectionAge},
		{"--grpc-max-connection-age-grace", s.MaxConnectionAgeGrace},
		{"--grpc-max-connection-idle", s.MaxConnectionIdle},
		{"--grpc-connection-timeout", s.ConnectionTimeout},
		{"--grpc-keepalive-min-time", s.KeepaliveMinTime},
	} {
		if d.value <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %s", d.flag, d.value))
		}
	}

	if s.MaxConcurrentStreams == 0 {
		errs = append(errs, errors.New("--grpc-max-concurrent-streams must be positive, got 0"))
	}

	if s.MaxHeaderListBytes == 0 {
		errs = append(errs, errors.New("--grpc-max-header-list-bytes must be positive, got 0"))
	}

	if s.ReadBufferBytes < 0 {
		errs = append(errs, fmt.Errorf("--grpc-read-buffer-bytes must be 0 or more, got %d", s.ReadBufferBytes))
	}

	if s.WriteBufferBytes <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-write-buffer-bytes must be positive, got %d", s.WriteBufferBytes))
	}

	return errs
}

// ApplyTo binds the listener, unless Listener is set, and fills in config with the connection options and the TLS.
// NVSentinel: platform-connectors/pkg/central/role.go: role.Server
// NVSentinel: platform-connectors/pkg/central/role.go: role.serverOptions
func (s *SecureServingOptions) ApplyTo(ctx context.Context, config **grpcserver.SecureServingInfo) error {
	info := &grpcserver.SecureServingInfo{
		ServerOptions: []grpc.ServerOption{
			grpc.KeepaliveParams(keepalive.ServerParameters{
				MaxConnectionAge:      s.MaxConnectionAge,
				MaxConnectionAgeGrace: s.MaxConnectionAgeGrace,
				MaxConnectionIdle:     s.MaxConnectionIdle,
			}),
			grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
				MinTime:             s.KeepaliveMinTime,
				PermitWithoutStream: s.KeepalivePermitWithoutStream,
			}),
			grpc.ConnectionTimeout(s.ConnectionTimeout),
			grpc.MaxConcurrentStreams(s.MaxConcurrentStreams),
			grpc.MaxHeaderListSize(s.MaxHeaderListBytes),
			grpc.ReadBufferSize(s.ReadBufferBytes),
			grpc.WriteBufferSize(s.WriteBufferBytes),
		},
	}

	if err := s.applyTLS(info); err != nil {
		return fmt.Errorf("failed to configure the TLS of the gRPC API: %w", err)
	}

	info.Listener = s.Listener
	if info.Listener == nil {
		address := net.JoinHostPort(s.host(), strconv.Itoa(s.BindPort))

		var listenConfig net.ListenConfig

		listener, err := listenConfig.Listen(ctx, "tcp", address)
		if err != nil {
			return fmt.Errorf("failed to listen on %s: %w", address, err)
		}

		info.Listener = listener
	}

	*config = info

	return nil
}

// applyTLS adds the TLS credentials to info, and the task of their certificate watcher to its background tasks.
// NVSentinel: platform-connectors/pkg/central/tls.go: newCertWatcher
// NVSentinel: platform-connectors/pkg/central/role.go: role.Server
func (s *SecureServingOptions) applyTLS(info *grpcserver.SecureServingInfo) error {
	cipherSuites, err := cliflag.TLSCipherSuites(s.CipherSuites)
	if err != nil {
		return fmt.Errorf("failed to parse --tls-cipher-suites: %w", err)
	}

	minTLSVersion, err := cliflag.TLSVersion(s.MinTLSVersion)
	if err != nil {
		return fmt.Errorf("failed to parse --tls-min-version: %w", err)
	}

	certWatcher, err := certwatcher.New(s.CertFile, s.KeyFile)
	if err != nil {
		return fmt.Errorf("failed to load TLS certificate %s: %w", s.CertFile, err)
	}

	tlsConfig := &tls.Config{
		GetCertificate: certWatcher.GetCertificate,
		CipherSuites:   cipherSuites,
		MinVersion:     minTLSVersion,
	}

	info.ServerOptions = append(info.ServerOptions, grpc.Creds(credentials.NewTLS(tlsConfig)))

	info.Background = append(info.Background, func(ctx context.Context) error {
		if err := certWatcher.Start(ctx); err != nil && ctx.Err() == nil {
			return fmt.Errorf("failed to watch the certificate files: %w", err)
		}

		return nil
	})

	return nil
}

// host returns the host part of the listen address, or empty for all the interfaces, IPv4 and IPv6.
func (s *SecureServingOptions) host() string {
	if s.BindAddress == nil || s.BindAddress.IsUnspecified() {
		return ""
	}

	return s.BindAddress.String()
}

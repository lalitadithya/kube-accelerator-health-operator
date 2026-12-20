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
	// MaxConnectionIdle is the longest idle time of a connection.
	MaxConnectionIdle time.Duration
	// ReadBufferBytes is the size of the read buffer of each connection, in bytes.
	ReadBufferBytes int
	// WriteBufferBytes is the size of the write buffer of each connection, in bytes.
	WriteBufferBytes int
}

// NewSecureServingOptions returns the SecureServingOptions with the defaults of the platform connector of NVSentinel.
func NewSecureServingOptions() *SecureServingOptions {
	return &SecureServingOptions{
		BindAddress:       net.ParseIP("0.0.0.0"),
		BindPort:          50051,
		MinTLSVersion:     "VersionTLS12",
		MaxConnectionAge:  10 * time.Minute,
		MaxConnectionIdle: 5 * time.Minute,
		ReadBufferBytes:   8192,
		WriteBufferBytes:  8192,
	}
}

// AddFlags adds the flags of the gRPC listener to fs.
func (s *SecureServingOptions) AddFlags(fs *pflag.FlagSet) {
	if s == nil {
		return
	}

	fs.IPVar(&s.BindAddress, "grpc-bind-address", s.BindAddress,
		"Set the IP address that the incident gRPC API listens on.")
	fs.IntVar(&s.BindPort, "grpc-port", s.BindPort, "Set the port of the incident gRPC API.")
	fs.DurationVar(&s.MaxConnectionAge, "grpc-max-connection-age", s.MaxConnectionAge,
		"Set the longest age of a gRPC connection.")
	fs.DurationVar(&s.MaxConnectionIdle, "grpc-max-connection-idle", s.MaxConnectionIdle,
		"Set the longest idle time of a gRPC connection.")
	fs.IntVar(&s.ReadBufferBytes, "grpc-read-buffer-bytes", s.ReadBufferBytes,
		"Set the size of the read buffer of each gRPC connection, in bytes.")
	fs.IntVar(&s.WriteBufferBytes, "grpc-write-buffer-bytes", s.WriteBufferBytes,
		"Set the size of the write buffer of each gRPC connection, in bytes.")
}

// Validate checks the options and returns every error that it finds.
func (s *SecureServingOptions) Validate() []error {
	if s == nil {
		return nil
	}

	var errs []error

	if s.Listener == nil && (s.BindPort < 1 || s.BindPort > 65535) {
		errs = append(errs, fmt.Errorf("--grpc-port %v must be between 1 and 65535, inclusive", s.BindPort))
	}

	return append(errs, s.validateConnections()...)
}

// validateConnections checks the lifetimes and the buffer sizes of the connections.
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
		{"--grpc-max-connection-idle", s.MaxConnectionIdle},
	} {
		if d.value <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %s", d.flag, d.value))
		}
	}

	for _, n := range []struct {
		flag  string
		value int
	}{
		{"--grpc-read-buffer-bytes", s.ReadBufferBytes},
		{"--grpc-write-buffer-bytes", s.WriteBufferBytes},
	} {
		if n.value <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %d", n.flag, n.value))
		}
	}

	return errs
}

// ApplyTo binds the listener, unless Listener is set, and fills in config with the connection options and the TLS.
// NVSentinel: platform-connectors/pkg/central/role.go: New
// NVSentinel: platform-connectors/pkg/central/role.go: role.Server
// NVSentinel: platform-connectors/pkg/central/role.go: role.serverOptions
func (s *SecureServingOptions) ApplyTo(ctx context.Context, config **grpcserver.SecureServingInfo) error {
	if s == nil {
		return nil
	}

	if s.CertFile == "" || s.KeyFile == "" {
		return errors.New("the gRPC API needs the files of the certificate and of the key of the secure port: set " +
			"--tls-cert-file and --tls-private-key-file, or --cert-dir")
	}

	info := &grpcserver.SecureServingInfo{
		ServerOptions: []grpc.ServerOption{
			grpc.KeepaliveParams(keepalive.ServerParameters{
				MaxConnectionAge:  s.MaxConnectionAge,
				MaxConnectionIdle: s.MaxConnectionIdle,
			}),
			grpc.ReadBufferSize(s.ReadBufferBytes),
			grpc.WriteBufferSize(s.WriteBufferBytes),
		},
	}

	if err := s.applyTLS(info); err != nil {
		return err
	}

	info.Listener = s.Listener
	if info.Listener == nil {
		address := net.JoinHostPort(s.host(), strconv.Itoa(s.BindPort))

		var lc net.ListenConfig

		listener, err := lc.Listen(ctx, "tcp", address)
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
		return fmt.Errorf("--tls-cipher-suites: %w", err)
	}

	minTLSVersion, err := cliflag.TLSVersion(s.MinTLSVersion)
	if err != nil {
		return fmt.Errorf("--tls-min-version: %w", err)
	}

	cw, err := certwatcher.New(s.CertFile, s.KeyFile)
	if err != nil {
		return fmt.Errorf("failed to load TLS certificate %s: %w", s.CertFile, err)
	}

	info.ServerOptions = append(info.ServerOptions, grpc.Creds(credentials.NewTLS(&tls.Config{
		GetCertificate: cw.GetCertificate,
		CipherSuites:   cipherSuites,
		MinVersion:     minTLSVersion,
	})))

	info.Background = append(info.Background, func(ctx context.Context) error {
		if err := cw.Start(ctx); err != nil && ctx.Err() == nil {
			return fmt.Errorf("certificate watcher: %w", err)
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

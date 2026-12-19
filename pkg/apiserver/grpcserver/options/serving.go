// Package options holds the flags and the options of the gRPC server of the
// apiserver, as k8s.io/apiserver/pkg/server/options does for kube-apiserver.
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

// SecureServingOptions are the options of the gRPC listener. Their flags are
// the flags of the secure port of kube-apiserver, with the prefix grpc-: the
// HTTPS port of the API has the flags with no prefix. The TLS options have no
// flags: the gRPC port serves the certificate and the TLS settings of the
// secure port, so the apiserver has one certificate for all its ports.
// NVSentinel: platform-connectors/pkg/central/config.go: Options
// NVSentinel: platform-connectors/pkg/central/config.go: settings
type SecureServingOptions struct {
	// BindAddress is the IP address that the gRPC server listens on. An
	// unspecified address (0.0.0.0 or ::) listens on all interfaces.
	BindAddress net.IP
	// BindPort is the TCP port that the gRPC server listens on.
	BindPort int
	// Listener is a bound listener, which ApplyTo uses in place of BindAddress
	// and BindPort. It has no flag: the tests set it.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/serving.go: SecureServingOptions.Listener
	Listener net.Listener

	// CertFile and KeyFile are the certificate of the server and its key: the
	// files of the secure port. The server loads them again when they change,
	// for example when cert-manager rotates them. ApplyTo requires them,
	// because the token of a plugin crosses the pod network.
	CertFile string
	KeyFile  string
	// CipherSuites and MinTLSVersion limit the TLS handshake. They are the
	// settings of the secure port, with the names that kube-apiserver takes.
	CipherSuites  []string
	MinTLSVersion string

	// MaxConnectionAge and MaxConnectionIdle close the connections, so that a
	// rollout spreads the plugins over the new replicas. gRPC changes the age
	// of each connection by up to 10 percent. Thus the connections of a fleet
	// do not expire at the same time.
	MaxConnectionAge  time.Duration
	MaxConnectionIdle time.Duration
	// ReadBufferBytes and WriteBufferBytes are the sizes, in bytes, of the two
	// buffers that gRPC keeps for each connection. They set most of the memory
	// that each connected plugin costs.
	ReadBufferBytes  int
	WriteBufferBytes int
}

// NewSecureServingOptions returns the SecureServingOptions with the defaults of
// the deployment platform connector of NVSentinel.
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
		"The IP address on which to listen for the --grpc-port port. An unspecified address (0.0.0.0 or ::) "+
			"listens on all interfaces.")
	fs.IntVar(&s.BindPort, "grpc-port", s.BindPort, "The port on which to serve the incident gRPC API. It serves "+
		"TLS with the certificate, the cipher suites and the minimum version of the secure port.")
	fs.DurationVar(&s.MaxConnectionAge, "grpc-max-connection-age", s.MaxConnectionAge,
		"How long a connection lives before the server closes it, so that a rollout spreads the plugins "+
			"over the new replicas.")
	fs.DurationVar(&s.MaxConnectionIdle, "grpc-max-connection-idle", s.MaxConnectionIdle,
		"How long a connection can be idle before the server closes it.")
	fs.IntVar(&s.ReadBufferBytes, "grpc-read-buffer-bytes", s.ReadBufferBytes,
		"Size of the read buffer that gRPC keeps for each connection.")
	fs.IntVar(&s.WriteBufferBytes, "grpc-write-buffer-bytes", s.WriteBufferBytes,
		"Size of the write buffer that gRPC keeps for each connection.")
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

// validateConnections checks the lifetimes and the buffer sizes of the
// connections.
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

// ApplyTo binds the listener, unless Listener is set, and fills in config: the
// connection lifetimes, the buffers and the TLS credentials. It loads the
// certificate now, so that a bad certificate stops the start, and not the
// first handshake. The gRPC API always serves TLS: the token of a plugin
// crosses the pod network.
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

// applyTLS adds the TLS credentials to info. Their certificate watcher loads
// the certificate and the key again when they change. The handshakes use the
// last pair that parsed, so a rotation in steps, such as a delete and then a
// write, does not stop them. The watcher reads the files again on each file
// event, and on a periodic poll.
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

	// The watcher finds the rotations of the certificate only while it runs.
	// Without this task, the listener serves the first pair forever.
	info.Background = append(info.Background, func(ctx context.Context) error {
		if err := cw.Start(ctx); err != nil && ctx.Err() == nil {
			return fmt.Errorf("certificate watcher: %w", err)
		}

		return nil
	})

	return nil
}

// host returns the host part of the listen address. It is empty for an
// unspecified address, so that the server listens on all interfaces, IPv4 and
// IPv6.
func (s *SecureServingOptions) host() string {
	if s.BindAddress == nil || s.BindAddress.IsUnspecified() {
		return ""
	}

	return s.BindAddress.String()
}

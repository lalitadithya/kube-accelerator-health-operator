// Package options contains the flags and options of the gRPC server of the
// router, as k8s.io/apiserver/pkg/server/options does for kube-apiserver.
package options

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server"
)

// SecureServingOptions are the settings of the gRPC listener: the serving
// flags of kube-apiserver that apply to a gRPC server, and the flags and
// connection settings of the deployment platform connector of NVSentinel.
type SecureServingOptions struct {
	// BindAddress is the IP address that the gRPC server listens on. An
	// unspecified address (0.0.0.0 or ::) listens on all interfaces.
	BindAddress net.IP
	// BindPort is the TCP port that the gRPC server listens on.
	BindPort int

	// CertFile and KeyFile are the serving certificate and its key. They are
	// reloaded when they change, for example when cert-manager rotates them.
	// They are required unless InsecureDevelopmentMode is set, because the
	// token of a caller will cross the pod network.
	CertFile string
	KeyFile  string
	// CipherSuites and MinTLSVersion restrict the TLS handshake. They take the
	// names that kube-apiserver takes.
	CipherSuites  []string
	MinTLSVersion string
	// InsecureDevelopmentMode serves plaintext. Never use it outside
	// development.
	InsecureDevelopmentMode bool

	// MaxConnectionAge and MaxConnectionIdle close connections, so that a
	// rollout spreads the plugins over the new replicas. gRPC spreads the age
	// by plus or minus 10 percent per connection, so the connections of a
	// fleet do not expire in waves.
	MaxConnectionAge  time.Duration
	MaxConnectionIdle time.Duration
	// ReadBufferBytes and WriteBufferBytes are the two buffers that gRPC keeps
	// for each connection: the main lever on the memory that each connected
	// plugin costs.
	ReadBufferBytes  int
	WriteBufferBytes int
}

// NewSecureServingOptions returns the serving options with the defaults of the
// deployment platform connector of NVSentinel.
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

// AddFlags adds the serving flags to fs.
func (s *SecureServingOptions) AddFlags(fs *pflag.FlagSet) {
	if s == nil {
		return
	}

	fs.IPVar(&s.BindAddress, "bind-address", s.BindAddress,
		"The IP address on which to listen for the --secure-port port. If unspecified (0.0.0.0 or ::), "+
			"all interfaces are used.")
	fs.IntVar(&s.BindPort, "secure-port", s.BindPort, "The port on which to serve the incident gRPC API.")
	fs.StringVar(&s.CertFile, "tls-cert-file", s.CertFile,
		"File containing the x509 certificate for TLS, reloaded when it changes. "+
			"Required unless --tls-insecure-development-mode is set.")
	fs.StringVar(&s.KeyFile, "tls-private-key-file", s.KeyFile,
		"File containing the x509 private key matching --tls-cert-file.")
	fs.StringSliceVar(&s.CipherSuites, "tls-cipher-suites", s.CipherSuites,
		"Comma-separated list of cipher suites for the server. If omitted, the default Go cipher suites will be used.\n"+
			"Preferred values: "+strings.Join(cliflag.PreferredTLSCipherNames(), ", ")+".\n"+
			"Insecure values: "+strings.Join(cliflag.InsecureTLSCipherNames(), ", ")+".")
	fs.StringVar(&s.MinTLSVersion, "tls-min-version", s.MinTLSVersion,
		"Minimum TLS version supported. Possible values: "+strings.Join(cliflag.TLSPossibleVersions(), ", "))
	fs.BoolVar(&s.InsecureDevelopmentMode, "tls-insecure-development-mode", s.InsecureDevelopmentMode,
		"Serve the incident gRPC API in plaintext. Never use this outside development.")
	fs.DurationVar(&s.MaxConnectionAge, "max-connection-age", s.MaxConnectionAge,
		"How long a connection lives before the server closes it, so that a rollout spreads the plugins "+
			"over the new replicas.")
	fs.DurationVar(&s.MaxConnectionIdle, "max-connection-idle", s.MaxConnectionIdle,
		"How long a connection can be idle before the server closes it.")
	fs.IntVar(&s.ReadBufferBytes, "grpc-read-buffer-bytes", s.ReadBufferBytes,
		"Size of the read buffer that gRPC keeps for each connection.")
	fs.IntVar(&s.WriteBufferBytes, "grpc-write-buffer-bytes", s.WriteBufferBytes,
		"Size of the write buffer that gRPC keeps for each connection.")
}

// Validate checks the serving options and returns every error that it finds.
func (s *SecureServingOptions) Validate() []error {
	if s == nil {
		return nil
	}

	var errs []error

	if s.BindPort < 1 || s.BindPort > 65535 {
		errs = append(errs, fmt.Errorf("--secure-port %v must be between 1 and 65535, inclusive", s.BindPort))
	}

	if (s.CertFile == "") != (s.KeyFile == "") {
		errs = append(errs, errors.New("--tls-cert-file and --tls-private-key-file must be set together"))
	}

	if s.CertFile == "" && !s.InsecureDevelopmentMode {
		errs = append(errs, errors.New("--tls-cert-file is required unless --tls-insecure-development-mode is set: "+
			"the caller token crosses the pod network"))
	}

	if _, err := cliflag.TLSCipherSuites(s.CipherSuites); err != nil {
		errs = append(errs, fmt.Errorf("--tls-cipher-suites: %w", err))
	}

	if _, err := cliflag.TLSVersion(s.MinTLSVersion); err != nil {
		errs = append(errs, fmt.Errorf("--tls-min-version: %w", err))
	}

	for _, d := range []struct {
		flag  string
		value time.Duration
	}{
		{"--max-connection-age", s.MaxConnectionAge},
		{"--max-connection-idle", s.MaxConnectionIdle},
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

// ApplyTo binds the listener and fills in config: the connection lifetimes,
// the buffers and the TLS credentials. The certificate is loaded here, so a
// missing or invalid certificate fails the start rather than the first
// handshake.
func (s *SecureServingOptions) ApplyTo(ctx context.Context, config **server.SecureServingInfo) error {
	if s == nil {
		return nil
	}

	info := &server.SecureServingInfo{
		ServerOptions: []grpc.ServerOption{
			grpc.KeepaliveParams(keepalive.ServerParameters{
				MaxConnectionAge:  s.MaxConnectionAge,
				MaxConnectionIdle: s.MaxConnectionIdle,
			}),
			grpc.ReadBufferSize(s.ReadBufferBytes),
			grpc.WriteBufferSize(s.WriteBufferBytes),
		},
	}

	if s.CertFile == "" {
		klog.FromContext(ctx).Info("WARNING: serving PLAINTEXT because --tls-insecure-development-mode is set; " +
			"never use this outside development")
	} else if err := s.applyTLS(info); err != nil {
		return err
	}

	address := net.JoinHostPort(s.host(), strconv.Itoa(s.BindPort))

	var lc net.ListenConfig

	listener, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", address, err)
	}

	info.Listener = listener
	*config = info

	return nil
}

// applyTLS adds the TLS credentials to info, with a certificate source that
// reloads the certificate and the key when they change. Handshakes are served
// from the cached pair, which survives non-atomic rotations (including
// delete-then-write): the watcher re-reads on file events with a periodic poll
// as fallback, and replaces the cache only once a complete pair parses.
func (s *SecureServingOptions) applyTLS(info *server.SecureServingInfo) error {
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

	// The watcher's event and polling loops are what pick up certificate
	// rotations; without them the listener would serve the startup pair
	// forever.
	info.Background = append(info.Background, func(ctx context.Context) error {
		if err := cw.Start(ctx); err != nil && ctx.Err() == nil {
			return fmt.Errorf("certificate watcher: %w", err)
		}

		return nil
	})

	return nil
}

// host is the host part of the listen address: empty for an unspecified
// address, so that the server listens on every interface, IPv4 and IPv6.
func (s *SecureServingOptions) host() string {
	if s.BindAddress == nil || s.BindAddress.IsUnspecified() {
		return ""
	}

	return s.BindAddress.String()
}

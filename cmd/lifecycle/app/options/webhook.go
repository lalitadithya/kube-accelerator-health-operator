package options

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/spf13/pflag"
	cliflag "k8s.io/component-base/cli/flag"
)

// WebhookServingOptions are the options of the webhook server, which serves
// the admission webhooks of the lifecycle stage over TLS. They are the flags
// of the secure port of kube-apiserver that apply to a webhook server, as in
// the router.
type WebhookServingOptions struct {
	// BindAddress is the address that the webhook server binds to, such as
	// :9443. 0 disables the server, and with it the admission webhooks.
	BindAddress string

	// CertFile and KeyFile are the certificate of the server and its key. The
	// server loads them again when they change, for example when cert-manager
	// rotates them. With no certificate, the server serves a self-signed
	// certificate for localhost, which the API server does not trust.
	CertFile string
	KeyFile  string

	// CipherSuites and MinTLSVersion limit the TLS handshake. They take the
	// names that kube-apiserver takes.
	CipherSuites  []string
	MinTLSVersion string
}

// NewWebhookServingOptions returns the WebhookServingOptions with the default
// values. The default port is the port of the webhook servers of
// controller-runtime.
func NewWebhookServingOptions() *WebhookServingOptions {
	return &WebhookServingOptions{
		BindAddress:   ":9443",
		MinTLSVersion: "VersionTLS12",
	}
}

// AddFlags adds the flags of the webhook server to fs.
func (s *WebhookServingOptions) AddFlags(fs *pflag.FlagSet) {
	if s == nil {
		return
	}

	fs.StringVar(&s.BindAddress, "webhook-bind-address", s.BindAddress,
		"The address that the webhook server binds to, such as :9443. 0 disables it, and with it the admission "+
			"webhooks.")
	fs.StringVar(&s.CertFile, "webhook-tls-cert-file", s.CertFile,
		"The file of the x509 certificate of the webhook server. The server loads it again when it changes. If "+
			"you omit it, the server serves a self-signed certificate for localhost, which the API server does not "+
			"trust.")
	fs.StringVar(&s.KeyFile, "webhook-tls-private-key-file", s.KeyFile,
		"The file of the x509 private key of --webhook-tls-cert-file.")
	fs.StringSliceVar(&s.CipherSuites, "webhook-tls-cipher-suites", s.CipherSuites,
		"Comma-separated list of cipher suites for the webhook server. If you omit it, the server uses the "+
			"default Go cipher suites.\n"+
			"Preferred values: "+strings.Join(cliflag.PreferredTLSCipherNames(), ", ")+".\n"+
			"Insecure values: "+strings.Join(cliflag.InsecureTLSCipherNames(), ", ")+".")
	fs.StringVar(&s.MinTLSVersion, "webhook-tls-min-version", s.MinTLSVersion,
		"The minimum TLS version of the webhook server. Possible values: "+
			strings.Join(cliflag.TLSPossibleVersions(), ", "))
}

// Enabled reports whether the webhook server runs.
func (s *WebhookServingOptions) Enabled() bool {
	return s != nil && s.BindAddress != "0"
}

// HostPort returns the host and the port of the bind address. Validate checks
// that the address has them.
func (s *WebhookServingOptions) HostPort() (string, int) {
	host, port, _ := net.SplitHostPort(s.BindAddress)
	number, _ := strconv.Atoi(port)

	return host, number
}

// Validate checks the options and returns every error that it finds.
func (s *WebhookServingOptions) Validate() []error {
	if !s.Enabled() {
		return nil
	}

	errs := validateBindAddress("--webhook-bind-address", s.BindAddress)
	if len(errs) == 0 {
		if _, port := s.HostPort(); port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("--webhook-bind-address %q must have a port between 1 and 65535",
				s.BindAddress))
		}
	}

	if (s.CertFile == "") != (s.KeyFile == "") {
		errs = append(errs, errors.New("--webhook-tls-cert-file and --webhook-tls-private-key-file must be set "+
			"together"))
	}

	if _, err := cliflag.TLSCipherSuites(s.CipherSuites); err != nil {
		errs = append(errs, fmt.Errorf("--webhook-tls-cipher-suites: %w", err))
	}

	if _, err := cliflag.TLSVersion(s.MinTLSVersion); err != nil {
		errs = append(errs, fmt.Errorf("--webhook-tls-min-version: %w", err))
	}

	return errs
}

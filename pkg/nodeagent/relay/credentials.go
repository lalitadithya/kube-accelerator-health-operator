package relay

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/credentials"
)

// tokenFile is the token in a file, as gRPC credentials that read the file for each call: the kubelet renews it.
type tokenFile string

// GetRequestMetadata returns the authorization header of the token.
func (f tokenFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	token, err := os.ReadFile(string(f))
	if err != nil {
		return nil, fmt.Errorf("failed to read the token file: %w", err)
	}

	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(token))}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (tokenFile) RequireTransportSecurity() bool {
	return true
}

// transportCredentials returns the TLS credentials that check the certificate of the apiserver with the CA file.
func transportCredentials(caFile string) (credentials.TransportCredentials, error) {
	bundle, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the CA file: %w", err)
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle) {
		return nil, fmt.Errorf("the CA file %s has no PEM certificate", caFile)
	}

	return credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}), nil
}

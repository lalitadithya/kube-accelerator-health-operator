package mongodb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
)

// NewTLSConfig returns the TLS of the CA file, else the system CAs, and of the client certificate and key files.
// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: constructDynamicTLSConfig
// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: constructStaticTLSConfig
func NewTLSConfig(ctx context.Context, caFile, certFile, keyFile string) (*tls.Config, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}

	if caFile != "" {
		pool, err := caPool(caFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read the CA certificates: %w", err)
		}

		config.RootCAs = pool
	}

	if certFile == "" && keyFile == "" {
		return config, nil
	}

	watcher, err := certwatcher.New(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the client certificate %s with the key %s: %w", certFile, keyFile, err)
	}

	go func() {
		if err := watcher.Start(ctx); err != nil && ctx.Err() == nil {
			klog.ErrorS(err, "Failed to watch the client certificate of MongoDB: the apiserver keeps the loaded one",
				"certFile", certFile)
		}
	}()

	config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return watcher.GetCertificate(nil)
	}

	return config, nil
}

// caPool returns the pool of the PEM certificates of file.
// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: loadCACertPool
func caPool(file string) (*x509.CertPool, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %w", file, err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("the file %s has no PEM certificate", file)
	}

	return pool, nil
}

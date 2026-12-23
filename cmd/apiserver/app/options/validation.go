package options

import (
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
)

// Validate checks the options and returns every error that it finds.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Validate
func (s CompletedOptions) Validate() []error {
	var errs []error

	errs = append(errs, s.GenericServerRunOptions.Validate()...)
	errs = append(errs, s.RecommendedOptions.Validate()...)

	errs = append(errs, s.validateStorages()...)
	errs = append(errs, s.GRPC.Validate()...)
	errs = append(errs, s.validateAuth()...)
	errs = append(errs, s.validateLimits()...)

	if host, port, err := net.SplitHostPort(s.IncidentServiceAddress); err != nil || host == "" || port == "" {
		errs = append(errs, fmt.Errorf("--incident-service-address must be host:port, the address of the incident "+
			"gRPC API for the preflight checks, got %q", s.IncidentServiceAddress))
	}

	if s.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", s.KubeAPIQPS))
	}

	if s.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", s.KubeAPIBurst))
	}

	return errs
}

// validateStorages checks the flags of MongoDB: they need --mongodb-uri-file, but the timeout has a default.
func (s CompletedOptions) validateStorages() []error {
	if s.MongoDB() {
		return s.validateMongoDB()
	}

	if s.MongoDBDatabase != "" {
		return []error{errors.New("--mongodb-database needs --mongodb-uri-file: with no file, the apiserver keeps " +
			"nothing in MongoDB")}
	}

	return nil
}

// validateMongoDB checks the options of the MongoDB mode, with the rules of MongoDB for a database name.
func (s CompletedOptions) validateMongoDB() []error {
	var errs []error

	switch {
	case s.MongoDBDatabase == "":
		errs = append(errs, errors.New("--mongodb-database is necessary with --mongodb-uri-file"))
	case strings.ContainsAny(s.MongoDBDatabase, "/\\. \"$\x00") || len(s.MongoDBDatabase) > maxDatabaseName:
		errs = append(errs, fmt.Errorf("--mongodb-database %q is not a database name of MongoDB: it must have at "+
			"most %d bytes, and no character of /\\. \"$", s.MongoDBDatabase, maxDatabaseName))
	}

	if s.MongoDBTimeout <= 0 {
		errs = append(errs, fmt.Errorf("--mongodb-timeout must be more than 0, got %s", s.MongoDBTimeout))
	}

	return errs
}

// maxDatabaseName is the longest name of a database of MongoDB, in bytes.
const maxDatabaseName = 63

// validateAuth checks the options of the authentication of the incident gRPC API, which always needs an audience.
func (s CompletedOptions) validateAuth() []error {
	var errs []error

	if s.TokenAudience == "" {
		errs = append(errs, errors.New("--grpc-token-audience must not be empty: a TokenReview with no audience "+
			"accepts the token of the kube-apiserver that each pod has"))
	}

	if _, err := grpcauth.PrivilegedUsernames(s.PrivilegedServiceAccounts); err != nil {
		errs = append(errs, fmt.Errorf("failed to parse --grpc-privileged-service-accounts: %w", err))
	}

	if s.IncidentControllerServiceAccount != "" {
		if _, err := grpcauth.ServiceAccountUsername(s.IncidentControllerServiceAccount); err != nil {
			errs = append(errs, fmt.Errorf("failed to parse --incident-controller-service-account: %w", err))
		}
	}

	if s.TokenCacheSize <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-token-cache-size must be positive, got %d", s.TokenCacheSize))
	}

	if s.TokenReviewQPS <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-token-review-qps must be positive, got %v", s.TokenReviewQPS))
	}

	if s.TokenReviewBurst <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-token-review-burst must be positive, got %d", s.TokenReviewBurst))
	}

	return errs
}

// validateLimits checks the limits of the incident gRPC API, also the values of a rate limit that is off.
func (s CompletedOptions) validateLimits() []error {
	var errs []error

	for _, limit := range []struct {
		flag  string
		value float64
	}{
		{"--grpc-primary-rate-limit-per-minute", s.PrimaryLimits.PerMinute},
		{"--grpc-primary-rate-limit-info-per-minute", s.PrimaryLimits.InfoPerMinute},
	} {
		if limit.value <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %v", limit.flag, limit.value))
		}
	}

	for _, limit := range []struct {
		flag  string
		value int
	}{
		{"--grpc-max-calls-in-flight", s.MaxCallsInFlight},
		{"--grpc-primary-rate-limit-burst", s.PrimaryLimits.Burst},
		{"--grpc-primary-rate-limit-info-burst", s.PrimaryLimits.InfoBurst},
		{"--grpc-secondary-rate-limit-changes", s.SecondaryLimits.Changes},
	} {
		if limit.value <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %d", limit.flag, limit.value))
		}
	}

	if s.SecondaryLimits.Window <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-secondary-rate-limit-window must be positive, got %s",
			s.SecondaryLimits.Window))
	}

	return errs
}

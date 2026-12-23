package options

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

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
	errs = append(errs, s.validateAudit()...)

	if socket := s.IncidentRelaySocket; !filepath.IsAbs(socket) || filepath.Clean(socket) != socket ||
		filepath.Dir(socket) == socket {
		errs = append(errs, fmt.Errorf("--incident-relay-socket must be the absolute path of a file, the socket of "+
			"the incident relay for the preflight checks, got %q", s.IncidentRelaySocket))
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

	var errs []error

	if s.MongoDBDatabase != "" {
		errs = append(errs, errors.New("--mongodb-database needs --mongodb-uri-file: with no file, the apiserver "+
			"keeps nothing in MongoDB"))
	}

	if s.MongoDBCAFile != "" || s.MongoDBCertFile != "" || s.MongoDBKeyFile != "" {
		errs = append(errs, errors.New("--mongodb-ca-file, --mongodb-cert-file and --mongodb-key-file need "+
			"--mongodb-uri-file: with no file, the apiserver connects to no MongoDB"))
	}

	return errs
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

	switch {
	case s.MongoDBCertFile != "" && s.MongoDBKeyFile == "":
		errs = append(errs, errors.New("--mongodb-cert-file needs --mongodb-key-file: the key of the client "+
			"certificate"))
	case s.MongoDBCertFile == "" && s.MongoDBKeyFile != "":
		errs = append(errs, errors.New("--mongodb-key-file needs --mongodb-cert-file: the client certificate of "+
			"the key"))
	}

	return errs
}

// validateAudit checks the audit options: the policy file and the log path go together.
func (s CompletedOptions) validateAudit() []error {
	errs := s.Audit.Validate()

	switch {
	case s.Audit.PolicyFile != "" && s.Audit.LogOptions.Path == "":
		errs = append(errs, errors.New("--audit-policy-file needs --audit-log-path: with no log, the apiserver "+
			"writes no audit event"))
	case s.Audit.PolicyFile == "" && s.Audit.LogOptions.Path != "":
		errs = append(errs, errors.New("--audit-log-path needs --audit-policy-file: with no policy, the apiserver "+
			"writes no audit event"))
	}

	return errs
}

// maxDatabaseName is the longest name of a database of MongoDB, in bytes.
const maxDatabaseName = 63

// validateAuth checks the options of the authentication and of the authorization of the incident gRPC API.
func (s CompletedOptions) validateAuth() []error {
	var errs []error

	if s.TokenAudience == "" {
		errs = append(errs, errors.New("--grpc-token-audience must not be empty: a TokenReview with no audience "+
			"accepts the token of the kube-apiserver that each pod has"))
	}

	if problems := validation.IsDNS1123Label(s.AuthorizationNamespace); len(problems) > 0 {
		errs = append(errs, fmt.Errorf("--grpc-authorization-namespace must be the name of a namespace, got %q: %s",
			s.AuthorizationNamespace, strings.Join(problems, ", ")))
	}

	if s.IncidentControllerServiceAccount != "" {
		if _, err := grpcauth.ServiceAccountUsername(s.IncidentControllerServiceAccount); err != nil {
			errs = append(errs, fmt.Errorf("failed to parse --incident-controller-service-account: %w", err))
		}
	}

	if s.TokenCacheSize <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-token-cache-size must be positive, got %d", s.TokenCacheSize))
	}

	if s.AuthReviewQPS <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-auth-review-qps must be positive, got %v", s.AuthReviewQPS))
	}

	if s.AuthReviewBurst <= 0 {
		errs = append(errs, fmt.Errorf("--grpc-auth-review-burst must be positive, got %d", s.AuthReviewBurst))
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

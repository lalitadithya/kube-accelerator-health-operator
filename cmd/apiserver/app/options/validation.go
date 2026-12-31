package options

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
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

	socket := s.IncidentRelaySocket
	cleanAbsolutePath := filepath.IsAbs(socket) && filepath.Clean(socket) == socket
	rootPath := filepath.Dir(socket) == socket

	if !cleanAbsolutePath || rootPath {
		errs = append(errs, fmt.Errorf("--incident-relay-socket must be the absolute path of a file, got %q", socket))
	}

	if s.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", s.KubeAPIQPS))
	}

	if s.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", s.KubeAPIBurst))
	}

	if s.HistoryMaxWatches <= 0 {
		errs = append(errs, fmt.Errorf("--history-max-watches must be positive, got %d", s.HistoryMaxWatches))
	}

	if s.HistoryRetention <= 0 {
		errs = append(errs, fmt.Errorf("--history-retention must be positive, got %s", s.HistoryRetention))
	}

	if s.IncidentWebhookEnabled && s.IncidentsInDatabase() {
		errs = append(errs, fmt.Errorf(
			"--incident-webhook-enabled needs --incidents-storage=crd: the apiserver checks the Incidents of its database: %w",
			sharederrors.ErrInvalid,
		))
	}

	return errs
}

// validateStorages checks the places of the resources and the flags of the databases: one database at most.
func (s CompletedOptions) validateStorages() []error {
	var errs []error

	errs = append(errs, s.validatePlaces()...)
	errs = append(errs, s.validateDatabaseUse()...)

	if s.MongoDB() && s.PostgreSQL() {
		errs = append(errs, fmt.Errorf(
			"--mongodb-uri-file and --postgresql-uri-file exclude each other: %w",
			sharederrors.ErrInvalid,
		))
	}

	if s.MongoDB() {
		errs = append(errs, s.validateMongoDB()...)
	} else {
		errs = append(errs, s.unusedMongoDBFlags()...)
	}

	if s.PostgreSQL() {
		errs = append(errs, s.validatePostgreSQL()...)
	} else {
		errs = append(errs, s.unusedPostgreSQLFlags()...)
	}

	return errs
}

// validatePlaces checks the values of --incidents-storage and --history-storage, and their pair.
func (s CompletedOptions) validatePlaces() []error {
	var errs []error

	if !slices.Contains(storages, s.IncidentsStorage) {
		errs = append(errs, fmt.Errorf("--incidents-storage must be crd or database, got %q", s.IncidentsStorage))
	}

	if !slices.Contains(storages, s.HistoryStorage) {
		errs = append(errs, fmt.Errorf("--history-storage must be crd or database, got %q", s.HistoryStorage))
	}

	reportsInCRDs := s.HistoryEnabled && !s.ReportsInDatabase()
	if s.IncidentsInDatabase() && reportsInCRDs {
		errs = append(errs, fmt.Errorf(
			"--history-enabled with --incidents-storage=database needs --history-storage=database: the history of Incidents in "+
				"a database does not go into custom resources: %w",
			sharederrors.ErrInvalid,
		))
	}

	return errs
}

// validateDatabaseUse checks that a resource in the database has a database, and that a database has a resource.
func (s CompletedOptions) validateDatabaseUse() []error {
	var errs []error

	if s.IncidentsInDatabase() && !s.Database() {
		errs = append(errs, fmt.Errorf(
			"--incidents-storage=database needs --mongodb-uri-file or --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	if s.ReportsInDatabase() && !s.Database() {
		errs = append(errs, fmt.Errorf(
			"--history-storage=database needs --mongodb-uri-file or --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	unusedDatabase := s.Database() && !s.IncidentsInDatabase() && !s.ReportsInDatabase()
	if unusedDatabase {
		errs = append(errs, fmt.Errorf(
			"--mongodb-uri-file and --postgresql-uri-file need --incidents-storage=database or --history-storage=database: %w",
			sharederrors.ErrInvalid,
		))
	}

	return errs
}

// unusedMongoDBFlags returns the errors of the flags of MongoDB with no --mongodb-uri-file. The timeout has a default.
func (s CompletedOptions) unusedMongoDBFlags() []error {
	var errs []error

	if s.MongoDBDatabase != "" {
		errs = append(errs, fmt.Errorf("--mongodb-database needs --mongodb-uri-file: %w", sharederrors.ErrInvalid))
	}

	if s.MongoDBCAFile != "" || s.MongoDBCertFile != "" || s.MongoDBKeyFile != "" {
		errs = append(errs, fmt.Errorf(
			"--mongodb-ca-file, --mongodb-cert-file and --mongodb-key-file need --mongodb-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	if s.ValkeyAddress != "" || s.ValkeyPasswordFile != "" || s.ValkeyCAFile != "" {
		errs = append(errs, fmt.Errorf(
			"--valkey-address, --valkey-password-file and --valkey-ca-file need --mongodb-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	return errs
}

// validateMongoDB checks the options of MongoDB, with the rules of MongoDB for a database name.
func (s CompletedOptions) validateMongoDB() []error {
	var errs []error

	forbiddenCharacter := strings.ContainsAny(s.MongoDBDatabase, "/\\. \"$\x00")
	tooLong := len(s.MongoDBDatabase) > maxDatabaseName

	switch {
	case s.MongoDBDatabase == "":
		errs = append(errs, fmt.Errorf(
			"--mongodb-database is necessary with --mongodb-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	case forbiddenCharacter || tooLong:
		errs = append(errs, fmt.Errorf("--mongodb-database %q is not a database name of MongoDB", s.MongoDBDatabase))
	}

	if s.MongoDBTimeout <= 0 {
		errs = append(errs, fmt.Errorf("--mongodb-timeout must be positive, got %s", s.MongoDBTimeout))
	}

	if s.MongoDBStartTimeout < 0 {
		errs = append(errs, fmt.Errorf("--mongodb-start-timeout must not be negative, got %s", s.MongoDBStartTimeout))
	}

	errs = append(errs, validateGroupCaps("mongodb", s.MongoDBGroupMaxWrites, s.MongoDBGroupMaxBytes)...)
	errs = append(errs, s.validateValkeyLock()...)

	switch {
	case s.MongoDBCertFile != "" && s.MongoDBKeyFile == "":
		errs = append(errs, fmt.Errorf("--mongodb-cert-file needs --mongodb-key-file: %w", sharederrors.ErrInvalid))
	case s.MongoDBCertFile == "" && s.MongoDBKeyFile != "":
		errs = append(errs, fmt.Errorf("--mongodb-key-file needs --mongodb-cert-file: %w", sharederrors.ErrInvalid))
	}

	return errs
}

// validateValkeyLock checks the options of the lock in Valkey: a password file with an address, and a positive TTL.
func (s CompletedOptions) validateValkeyLock() []error {
	var errs []error

	switch {
	case s.ValkeyAddress != "" && s.ValkeyPasswordFile == "":
		errs = append(errs, fmt.Errorf("--valkey-address needs --valkey-password-file: %w", sharederrors.ErrInvalid))
	case s.ValkeyAddress == "" && (s.ValkeyPasswordFile != "" || s.ValkeyCAFile != ""):
		errs = append(errs, fmt.Errorf(
			"--valkey-password-file and --valkey-ca-file need --valkey-address: %w",
			sharederrors.ErrInvalid,
		))
	}

	if s.ValkeyLockTTL <= 0 {
		errs = append(errs, fmt.Errorf("--valkey-lock-ttl must be positive, got %s", s.ValkeyLockTTL))
	}

	return errs
}

// validatePostgreSQL checks the options of PostgreSQL: the schema, the sslmode, the timeout and the TLS files.
func (s CompletedOptions) validatePostgreSQL() []error {
	var errs []error

	reservedSchema := strings.HasPrefix(s.PostgreSQLSchema, "pg_")
	invalidSchema := len(s.PostgreSQLSchema) > maxSchemaName || strings.ContainsRune(s.PostgreSQLSchema, 0)

	switch {
	case s.PostgreSQLSchema == "":
		errs = append(errs, fmt.Errorf(
			"--postgresql-schema is necessary with --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	case reservedSchema || invalidSchema:
		errs = append(errs, fmt.Errorf("--postgresql-schema %q is not a schema name of PostgreSQL", s.PostgreSQLSchema))
	}

	switch {
	case s.PostgreSQLSSLMode == "":
		errs = append(errs, fmt.Errorf(
			"--postgresql-sslmode is necessary with --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	case !slices.Contains(postgresql.SSLModes, s.PostgreSQLSSLMode):
		errs = append(errs, fmt.Errorf(
			"--postgresql-sslmode %q is not one of %s",
			s.PostgreSQLSSLMode,
			strings.Join(postgresql.SSLModes, ", "),
		))
	}

	if s.PostgreSQLTimeout <= 0 {
		errs = append(errs, fmt.Errorf("--postgresql-timeout must be positive, got %s", s.PostgreSQLTimeout))
	}

	if s.PostgreSQLStatementsFile == "" {
		errs = append(errs, fmt.Errorf(
			"--postgresql-statements-file is necessary with --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	errs = append(errs, s.validatePostgreSQLPool()...)
	errs = append(errs, validateGroupCaps("postgresql", s.PostgreSQLGroupMaxWrites, s.PostgreSQLGroupMaxBytes)...)

	return append(errs, s.validatePostgreSQLTLS()...)
}

// validatePostgreSQLPool checks the timeouts of the connections to PostgreSQL, and the limits of their pool.
func (s CompletedOptions) validatePostgreSQLPool() []error {
	var errs []error

	if s.PostgreSQLConnectTimeout <= 0 {
		errs = append(errs, fmt.Errorf(
			"--postgresql-connect-timeout must be positive, got %s",
			s.PostgreSQLConnectTimeout,
		))
	}

	if s.PostgreSQLStartTimeout < 0 {
		errs = append(errs, fmt.Errorf(
			"--postgresql-start-timeout must not be negative, got %s",
			s.PostgreSQLStartTimeout,
		))
	}

	if s.PostgreSQLMaxOpenConnections <= 0 {
		errs = append(errs, fmt.Errorf(
			"--postgresql-max-open-connections must be positive, got %d",
			s.PostgreSQLMaxOpenConnections,
		))
	}

	idleOutOfRange := s.PostgreSQLMaxIdleConnections < 0 ||
		s.PostgreSQLMaxIdleConnections > s.PostgreSQLMaxOpenConnections
	if idleOutOfRange {
		errs = append(errs, fmt.Errorf(
			"--postgresql-max-idle-connections must be from 0 to --postgresql-max-open-connections, got %d",
			s.PostgreSQLMaxIdleConnections,
		))
	}

	if s.PostgreSQLConnectionLifetime <= 0 {
		errs = append(errs, fmt.Errorf(
			"--postgresql-connection-lifetime must be positive, got %s",
			s.PostgreSQLConnectionLifetime,
		))
	}

	return errs
}

// validatePostgreSQLTLS checks that a client certificate has its key, and that the TLS files have an sslmode with TLS.
func (s CompletedOptions) validatePostgreSQLTLS() []error {
	var errs []error

	switch {
	case s.PostgreSQLCertFile != "" && s.PostgreSQLKeyFile == "":
		errs = append(errs, fmt.Errorf("--postgresql-cert-file needs --postgresql-key-file: %w", sharederrors.ErrInvalid))
	case s.PostgreSQLCertFile == "" && s.PostgreSQLKeyFile != "":
		errs = append(errs, fmt.Errorf("--postgresql-key-file needs --postgresql-cert-file: %w", sharederrors.ErrInvalid))
	}

	tlsFiles := s.PostgreSQLCAFile != "" || s.PostgreSQLCertFile != "" || s.PostgreSQLKeyFile != ""
	if tlsFiles && s.PostgreSQLSSLMode == sharedtypes.PostgreSQLSSLModeDisable {
		errs = append(errs, fmt.Errorf(
			"--postgresql-ca-file, --postgresql-cert-file and --postgresql-key-file need an sslmode with TLS: %w",
			sharederrors.ErrInvalid,
		))
	}

	return errs
}

// unusedPostgreSQLFlags returns the errors of the flags of PostgreSQL with no --postgresql-uri-file.
func (s CompletedOptions) unusedPostgreSQLFlags() []error {
	var errs []error

	if s.PostgreSQLSchema != "" {
		errs = append(errs, fmt.Errorf("--postgresql-schema needs --postgresql-uri-file: %w", sharederrors.ErrInvalid))
	}

	if s.PostgreSQLSSLMode != "" {
		errs = append(errs, fmt.Errorf("--postgresql-sslmode needs --postgresql-uri-file: %w", sharederrors.ErrInvalid))
	}

	if s.PostgreSQLCAFile != "" || s.PostgreSQLCertFile != "" || s.PostgreSQLKeyFile != "" {
		errs = append(errs, fmt.Errorf(
			"--postgresql-ca-file, --postgresql-cert-file and --postgresql-key-file need --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	if s.PostgreSQLStatementsFile != "" {
		errs = append(errs, fmt.Errorf(
			"--postgresql-statements-file needs --postgresql-uri-file: %w",
			sharederrors.ErrInvalid,
		))
	}

	return errs
}

// validateAudit checks the audit options: the policy file and the log path go together.
func (s CompletedOptions) validateAudit() []error {
	errs := s.Audit.Validate()

	switch {
	case s.Audit.PolicyFile != "" && s.Audit.LogOptions.Path == "":
		errs = append(errs, fmt.Errorf("--audit-policy-file needs --audit-log-path: %w", sharederrors.ErrInvalid))
	case s.Audit.PolicyFile == "" && s.Audit.LogOptions.Path != "":
		errs = append(errs, fmt.Errorf("--audit-log-path needs --audit-policy-file: %w", sharederrors.ErrInvalid))
	}

	return errs
}

// validateAuth checks the options of the authentication and of the authorization of the incident gRPC API.
func (s CompletedOptions) validateAuth() []error {
	var errs []error

	if s.TokenAudience == "" {
		errs = append(errs, fmt.Errorf("--grpc-token-audience must not be empty: %w", sharederrors.ErrInvalid))
	}

	if problems := validation.IsDNS1123Label(s.AuthorizationNamespace); len(problems) > 0 {
		errs = append(errs, fmt.Errorf(
			"--grpc-authorization-namespace must be the name of a namespace, got %q: %s",
			s.AuthorizationNamespace,
			strings.Join(problems, ", "),
		))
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
		errs = append(errs, fmt.Errorf(
			"--grpc-secondary-rate-limit-window must be positive, got %s",
			s.SecondaryLimits.Window,
		))
	}

	return errs
}

// validateGroupCaps checks the caps of the groups of the database whose flags start with the prefix.
func validateGroupCaps(prefix string, maxWrites, maxBytes int) []error {
	var errs []error

	if maxWrites <= 0 {
		errs = append(errs, fmt.Errorf("--%s-group-max-writes must be positive, got %d", prefix, maxWrites))
	}

	if maxBytes <= 0 {
		errs = append(errs, fmt.Errorf("--%s-group-max-bytes must be positive, got %d", prefix, maxBytes))
	}

	return errs
}

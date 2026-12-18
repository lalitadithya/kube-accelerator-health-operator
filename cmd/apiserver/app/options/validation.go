package options

import (
	"errors"
	"fmt"
	"strings"
)

// Validate checks the options and returns every error that it finds.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Validate
func (s CompletedOptions) Validate() []error {
	var errs []error

	errs = append(errs, s.GenericServerRunOptions.Validate()...)
	errs = append(errs, s.RecommendedOptions.Validate()...)

	errs = append(errs, s.validateStorages()...)
	errs = append(errs, s.GRPC.Validate()...)

	if s.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", s.KubeAPIQPS))
	}

	if s.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", s.KubeAPIBurst))
	}

	return errs
}

// validateStorages checks the flags of MongoDB. They need --mongodb-uri-file, which selects the MongoDB mode: in the
// CRD mode, a flag with no effect stops the start. The timeout has a default, so only its value counts.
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

// validateMongoDB checks the options of the MongoDB mode. A database name of MongoDB has no character of /\. "$ and
// no NUL.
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

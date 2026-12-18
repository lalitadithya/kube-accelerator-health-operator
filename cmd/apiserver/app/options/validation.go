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

	return append(errs, s.validateHistory()...)
}

// validateHistory checks the flags of the history, also when the history is off.
func (s CompletedOptions) validateHistory() []error {
	var errs []error

	history := s.History

	if history.Workers <= 0 {
		errs = append(errs, fmt.Errorf("--history-workers must be positive, got %d", history.Workers))
	}

	if history.QueueSize <= 0 || history.QueueSize < history.Workers {
		errs = append(errs, fmt.Errorf("--history-queue-size must be positive and at least --history-workers (%d), "+
			"so that each worker has a place in the queue, got %d", history.Workers, history.QueueSize))
	}

	if history.Timeout <= 0 {
		errs = append(errs, fmt.Errorf("--history-timeout must be positive, got %s", history.Timeout))
	}

	if history.CacheSize <= 0 {
		errs = append(errs, fmt.Errorf("--history-cache-size must be positive, got %d", history.CacheSize))
	}

	return errs
}

// validateStorages checks the storages of the resources. The IncidentReports are in exactly one storage: the SQLite
// file of --sqlite-path, or else MongoDB. The MongoDB flags with --sqlite-path are for --serve-incidents only. The
// Incidents of --serve-incidents are in MongoDB.
func (s CompletedOptions) validateStorages() []error {
	mongoDB := s.MongoDBURIFile != "" || s.MongoDBDatabase != ""

	switch {
	case s.ServeIncidents:
		return s.validateMongoDB("with --serve-incidents")
	case s.SQLitePath == "" && !mongoDB:
		return []error{errors.New("the IncidentReports need a storage: --sqlite-path for a SQLite file, or else " +
			"--mongodb-uri-file and --mongodb-database for MongoDB")}
	case s.SQLitePath == "":
		return s.validateMongoDB("for the IncidentReports with no --sqlite-path")
	case mongoDB:
		return []error{errors.New("the IncidentReports need exactly one storage, but --sqlite-path and the MongoDB " +
			"flags are both set: with --sqlite-path, the MongoDB flags are only for --serve-incidents")}
	default:
		return nil
	}
}

// validateMongoDB checks the options of MongoDB. need tells why the apiserver needs MongoDB. A database name of
// MongoDB has no character of /\. "$ and no NUL.
func (s CompletedOptions) validateMongoDB(need string) []error {
	var errs []error

	if s.MongoDBURIFile == "" {
		errs = append(errs, errors.New("--mongodb-uri-file is necessary "+need))
	}

	switch {
	case s.MongoDBDatabase == "":
		errs = append(errs, errors.New("--mongodb-database is necessary "+need))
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

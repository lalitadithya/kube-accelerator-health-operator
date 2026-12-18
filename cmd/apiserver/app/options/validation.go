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

	if s.SQLitePath == "" {
		errs = append(errs, errors.New("--sqlite-path is necessary: the apiserver keeps the IncidentReports in this "+
			"SQLite file"))
	}

	if s.ServeIncidents {
		errs = append(errs, s.validateMongoDB()...)
	}

	return errs
}

// validateMongoDB checks the options of MongoDB, which keeps the Incidents of --serve-incidents. A database name of
// MongoDB has no character of /\. "$ and no NUL.
func (s CompletedOptions) validateMongoDB() []error {
	var errs []error

	if s.MongoDBURIFile == "" {
		errs = append(errs, errors.New("--mongodb-uri-file is necessary with --serve-incidents"))
	}

	switch {
	case s.MongoDBDatabase == "":
		errs = append(errs, errors.New("--mongodb-database is necessary with --serve-incidents"))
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

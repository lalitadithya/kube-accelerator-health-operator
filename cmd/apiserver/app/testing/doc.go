// Package `testing` starts the apiserver in process for the tests of the apiserver.
//
// A test server delegates its authentication and its authorization to the API server of envtest, with the rights that
// the chart gives to the apiserver. ReleaseNamespace holds the Roles of the callers of the incident gRPC API of the
// chart. envtest has no aggregator, so the clients send their requests to the test server directly.
//
// A test server with MongoDB keeps its resources in a new database, unless --mongodb-database names one. Then two test
// servers share a database, as two replicas do. PostgreSQL is the same, with a new schema unless --postgresql-schema
// names one. With no flag of the storages, the reports live in the database, and with MongoDB the Incidents too.
//
// The apiserver reads the client CA of the API server when it starts, and keeps a refusal for 10 seconds. Thus the
// helpers wait until the API server publishes the CA, and until the apiserver accepts a new user.
package testing

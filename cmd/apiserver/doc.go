// Command apiserver serves the APIs of the accelerator health pipeline: the incident gRPC API, the preflight webhook,
// and with a database the aggregated API of its resources: the Incidents in MongoDB, the IncidentReports in MongoDB or
// PostgreSQL.
//
// The blank import of package logfields registers the JSON log format, with the module and the version on each line.
package main

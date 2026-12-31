// Package postgresqltest gives the tests a PostgreSQL server: the tests of the driver of the history, and of the
// apiserver with the history in PostgreSQL.
//
// Server is a new container that the package starts with the docker CLI. PostgreSQL never runs on the host. The
// container keeps its data on tmpfs, and it ends with the suite. Each spec uses a new schema of the database postgres.
//
// With no TLS, the container accepts the password of a user, with SCRAM. With Options.TLSDir, the container accepts
// only TLS connections, with the authentication of Options.TLSAuth: a client certificate whose common name is the name
// of the user, the password, or both.
//
// Server.Pause freezes the container until Server.Unpause, as a frozen server does.
//
// A Proxy can freeze its connections, as a network partition does. StatementsFile gives the SQL of the chart.
package postgresqltest

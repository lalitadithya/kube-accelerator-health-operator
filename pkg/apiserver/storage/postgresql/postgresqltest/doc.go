// Package postgresqltest gives the tests a PostgreSQL server: the tests of the storage layer, and of the apiserver in
// the PostgreSQL mode.
//
// Server is a new container that the package starts with the docker CLI. PostgreSQL never runs on the host. The
// container keeps its data on tmpfs, and it ends with the suite. Each spec uses a new schema of the database postgres.
//
// With no TLS, the container accepts the password of a user, with SCRAM. With Options.TLSDir, the container accepts
// only TLS connections, with the authentication of Options.TLSAuth: a client certificate whose common name is the name
// of the user, the password, or both.
//
// With Options.Restartable, the data is on a volume, and the server uses its own port of the host network. A restart
// then keeps the data and the address, as after a crash. The methods of Server restart and pause the container,
// terminate the server processes of connections, and abandon a transaction, as a frozen process does.
//
// A Proxy can freeze its connections, as a network partition does. StatementsFile gives the SQL of the chart.
package postgresqltest

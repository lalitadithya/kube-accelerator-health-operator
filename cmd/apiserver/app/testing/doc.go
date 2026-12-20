// Package `testing` starts the apiserver in process for the tests of the apiserver and of its clients, as
// cmd/kube-apiserver/app/testing starts kube-apiserver.
//
// A test server delegates its authentication and its authorization to the API server of envtest, with the rights that
// the chart gives to the apiserver. envtest has no aggregator, so the clients send their requests to the test server
// directly.
//
// A test server in the MongoDB mode keeps the Incidents and the reports in a new database, unless --mongodb-database
// names one. Then two test servers share a database, as two replicas do. The circuit breakers are in the namespace
// default, unless a flag sets another one.
//
// The apiserver reads the client CA of the API server when it starts, and keeps a refusal for 10 seconds. Thus the
// helpers wait until the API server publishes the CA, and until the apiserver accepts a new user.
package testing

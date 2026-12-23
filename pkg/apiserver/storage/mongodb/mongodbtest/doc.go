// Package mongodbtest gives the tests a MongoDB replica set: the tests of the storage layer, and of the apiserver in
// the MongoDB mode.
//
// Server is the replica set of MONGODB_URI, or a new container that the package starts with the docker CLI. MongoDB
// never runs on the host. The container has a replica set of one member, with its data on tmpfs, and it ends with the
// suite. Each run uses new databases, so two runs can share the replica set of MONGODB_URI. With Options.TLSDir, the
// container needs TLS and a client certificate.
//
// ReplicaSet has three members in containers, for the robustness tests. Each member uses the host network and its own
// port of 127.0.0.1, so the members and the tests use the same addresses. The data of a member is on a volume,
// so a restart keeps it, as after a crash. The methods of ReplicaSet step down the primary, restart and pause members,
// kill the cursors of change streams, and abandon a transaction.
//
// The members have short limits, so a fault ends soon: an election timeout of 2 seconds, and a transaction
// lifetime of 10 seconds. The containers run with enableTestCommands, for the fail points of the specs.
package mongodbtest

package mongodbtest

import (
	"time"
)

// replicaSetMembers is the number of the members of a ReplicaSet: a majority survives the loss of one member.
const replicaSetMembers = 3

// electionTimeout is the election timeout of a ReplicaSet, shorter than the default of 10 seconds.
const electionTimeout = 2 * time.Second

// stateTimeout is the longest wait for the state of one member. A paused member does not answer.
const stateTimeout = 2 * time.Second

// The limits of a step-down.
const (
	// catchUpSeconds is the longest catch-up period of the secondaries, in seconds.
	catchUpSeconds = 5

	// stepDownGrace is the time of the step-down command after the catch-up period.
	stepDownGrace = 10 * time.Second

	// electionWait is the longest wait for a new primary.
	electionWait = time.Minute

	// stepDownAttempts is the number of the attempts of a step-down when no secondary catches up.
	stepDownAttempts = 3
)

// transactionLifetime is transactionLifetimeLimitSeconds of the members: the server aborts an older transaction.
const transactionLifetime = "10"

// startAttempts is the number of the attempts of StartReplicaSet: an attempt fails with errPortTaken on a taken port.
const startAttempts = 3

// The states of a member: from its hello command, or no answer.
const (
	// statePrimary is a writable primary.
	statePrimary = "PRIMARY"

	// stateSecondary is a secondary.
	stateSecondary = "SECONDARY"

	// stateOther is any other state of a member that answers.
	stateOther = "OTHER"

	// stateDown is a member with no answer, or with the answer of another replica set that took its port.
	stateDown = "DOWN"
)

const (
	// URIEnv names the environment variable with the URI of a replica set for the tests, which then start no container.
	URIEnv = "MONGODB_URI"

	// Image is the image of the containers. Change it together with the image of test/mongodb/mongodb.yaml.
	//
	//renovate:datasource=docker depName=docker.io/library/mongo
	Image = "docker.io/library/mongo:8.0.17@sha256:9814652e33f0cf8b9fddea8b46dfc9d8e19b130dcfdd7b510ca58bb0d40c8b71"

	// Label marks the containers of the tests. "make mongodb-test-clean" removes the containers with it.
	Label = "kube-accelerator-health-operator.test=mongodb"
)

const (
	// containerReplicaSet is the name of the replica set of the container.
	containerReplicaSet = "rs0"

	// containerMember is the member of the replica set of the container, as the container sees it.
	containerMember = "127.0.0.1:27017"

	// codeAlreadyInitialized tells that the replica set has a configuration.
	codeAlreadyInitialized = 23

	// openFiles is the limit of the open files of the container: the minimum that MongoDB recommends.
	openFiles = "64000"
)

// The files of Options.TLSDir.
const (
	// TLSServerFile is the certificate and the key of the server, in one PEM file.
	TLSServerFile = "server.pem"
	// TLSClientFile is the certificate and the key of the admin client, in one PEM file.
	TLSClientFile = "client.pem"
)

// tlsMount is the folder of the TLS files in the container.
const tlsMount = "/etc/mongodb-tls"

// Options select the replica set of the tests.
type Options struct {
	// URI is the connection string of a replica set, the value of MONGODB_URI, or empty for a container of Image.
	URI string

	// TLSDir holds the CA, TLSServerFile and TLSClientFile for a container that needs TLS, or is empty for no TLS.
	TLSDir string

	// Standalone starts a container with no replica set: a server that the apiserver refuses.
	Standalone bool
}

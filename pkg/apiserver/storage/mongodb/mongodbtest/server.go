// Package mongodbtest gives the tests a MongoDB replica set: the tests of the storage layer, and of the apiserver in
// the MongoDB mode. The replica set is the one of MONGODB_URI, or a new container of the MongoDB image, which the
// package starts with the docker CLI. A container has a replica set of one member, with its data on tmpfs, and it ends
// with the suite. MongoDB never runs on the host.
package mongodbtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"k8s.io/apimachinery/pkg/util/uuid"
)

const (
	// URIEnv is the environment variable with the connection string of a replica set for the tests, for example the
	// service container of a CI job. Then the tests start no container.
	URIEnv = "MONGODB_URI"

	// Image is the image of the container. It is the image of test/mongodb/mongodb.yaml: change the two together.
	Image = "docker.io/library/mongo:8.0.17"

	// Label marks the containers of the tests. "make mongodb-test-clean" removes the containers with it.
	Label = "kube-accelerator-health-operator.test=mongodb"
)

const (
	// replicaSet is the name of the replica set of the container, and member is its member, as the container sees it.
	replicaSet = "rs0"
	member     = "127.0.0.1:27017"

	// startTimeout is the longest wait for a writable primary.
	startTimeout = time.Minute

	// stopTimeout is the longest wait for the end of the container.
	stopTimeout = time.Minute

	// pollInterval is the time between two checks of a wait.
	pollInterval = 100 * time.Millisecond

	// codeAlreadyInitialized tells that the replica set has a configuration.
	codeAlreadyInitialized = 23

	// openFiles is the limit of the open files of the container: the minimum that MongoDB recommends.
	openFiles = "64000"

	// dockerCLI is the name of the docker CLI in the PATH.
	dockerCLI = "docker"
)

// Options select the replica set of the tests.
type Options struct {
	// URI is the connection string of a replica set to use, the value of MONGODB_URI. With no URI, Start runs a
	// container of Image.
	URI string
}

// Server is the replica set of the tests.
type Server struct {
	// URI is the connection string of the replica set. For a container, it connects directly to the one member: the
	// member name 127.0.0.1:27017 of the replica set has another port on the host.
	URI string

	// container is the name of the container. It is empty with a URI of the options.
	container string

	// admin is a client of the server, for the commands of the tests.
	admin *mongo.Client

	// prefix starts the names of the databases of NewDatabase, and databases counts them.
	prefix    string
	databases atomic.Int64
}

// Start returns the replica set of the options. Without a URI, it starts a container of Image, initiates its replica
// set, and waits until the member is a writable primary. It fails with a clear error when docker is not available:
// the tests need a real server.
func Start(ctx context.Context, opts Options) (*Server, error) {
	s := &Server{prefix: "test-" + string(uuid.NewUUID())[:8] + "-"}

	if opts.URI != "" {
		return s, s.connect(ctx, opts.URI)
	}

	if _, err := exec.LookPath(dockerCLI); err != nil {
		return nil, fmt.Errorf("the tests need a MongoDB replica set: set %s to its connection string, or install "+
			"docker to run the image %s: %w", URIEnv, Image, err)
	}

	s.container = "kube-accelerator-health-operator-mongodb-" + string(uuid.NewUUID())[:8]

	if err := s.run(ctx, Image); err != nil {
		return nil, errors.Join(err, s.Stop())
	}

	return s, nil
}

// run starts the container, initiates its replica set, and waits until its member is a writable primary. Each
// database of a spec opens about seven files, and the default soft limit of docker is 1024 open files. mongod stops
// at that limit, so the container gets the minimum that MongoDB recommends.
func (s *Server) run(ctx context.Context, image string) error {
	if _, err := s.command(ctx, "run", "-d", "--rm", "--name", s.container, "--label", Label,
		"--tmpfs", "/data/db", "--ulimit", "nofile="+openFiles+":"+openFiles, "-p", "127.0.0.1::27017", image,
		"--replSet", replicaSet, "--bind_ip_all", "--setParameter", "enableTestCommands=1",
		"--setParameter", "periodicNoopIntervalSecs=1"); err != nil {
		return err
	}

	port, err := s.command(ctx, "port", s.container, "27017/tcp")
	if err != nil {
		return err
	}

	// docker port prints one line for each address, such as 127.0.0.1:32768.
	host, _, _ := strings.Cut(strings.TrimSpace(port), "\n")
	if _, _, err := net.SplitHostPort(host); err != nil {
		return fmt.Errorf("the port of the container %s is %q: %w", s.container, port, err)
	}

	if err := s.connect(ctx, "mongodb://"+host+"/?directConnection=true"); err != nil {
		return err
	}

	return s.initiate(ctx)
}

// command runs the docker CLI with args, and returns its output.
func (s *Server) command(ctx context.Context, args ...string) (string, error) {
	return docker(ctx, args...)
}

// docker runs the docker CLI with args, and returns its output.
func docker(ctx context.Context, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer

	cmd := exec.CommandContext(ctx, dockerCLI, args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr

	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}

	return stdout.String(), nil
}

// connect connects the admin client to uri, and waits until the server answers.
func (s *Server) connect(ctx context.Context, uri string) error {
	var err error

	if s.admin, err = mongo.Connect(options.Client().ApplyURI(uri)); err != nil {
		return err
	}

	s.URI = uri

	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	if err := poll(ctx, func() bool { return s.admin.Ping(ctx, readpref.Nearest()) == nil }); err != nil {
		return fmt.Errorf("MongoDB does not answer: %w", err)
	}

	return nil
}

// initiate initiates the replica set with its one member, and waits until the member is a writable primary.
func (s *Server) initiate(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	admin := s.admin.Database("admin")

	err := admin.RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: bson.D{{Key: fieldID, Value: replicaSet},
		{Key: "members", Value: bson.A{bson.D{{Key: fieldID, Value: 0}, {Key: "host", Value: member}}}}}}}).Err()

	var commandErr mongo.CommandError
	if err != nil && (!errors.As(err, &commandErr) || commandErr.Code != codeAlreadyInitialized) {
		return fmt.Errorf("failed to initiate the replica set: %w", err)
	}

	if err := poll(ctx, func() bool {
		var hello struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}

		err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)

		return err == nil && hello.IsWritablePrimary
	}); err != nil {
		return fmt.Errorf("the member did not become a writable primary: %w", err)
	}

	return nil
}

// poll calls done at each pollInterval until it reports true, or until ctx ends.
func poll(ctx context.Context, done func() bool) error {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for !done() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}

	return nil
}

// Stop stops the container of Start: docker removes a stopped container, with its data. On the replica set of a URI,
// Stop drops the databases of NewDatabase. Then it disconnects the admin client.
func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()

	var errs []error

	if s.admin != nil {
		if s.container == "" {
			errs = append(errs, s.dropDatabases(ctx))
		}

		errs = append(errs, s.admin.Disconnect(ctx))
	}

	if s.container != "" {
		if _, err := s.command(ctx, "stop", s.container); err != nil {
			_, rmErr := s.command(ctx, "rm", "--force", s.container)
			errs = append(errs, errors.Join(err, rmErr))
		}
	}

	return errors.Join(errs...)
}

// dropDatabases drops the databases of NewDatabase.
func (s *Server) dropDatabases(ctx context.Context) error {
	names, err := s.admin.ListDatabaseNames(ctx, bson.D{{Key: "name", Value: bson.D{
		{Key: "$regex", Value: "^" + regexp.QuoteMeta(s.prefix)}}}})
	if err != nil {
		return err
	}

	var errs []error
	for _, name := range names {
		errs = append(errs, s.admin.Database(name).Drop(ctx))
	}

	return errors.Join(errs...)
}

// Container returns the name of the container of Start, or an empty name for a URI of the options.
func (s *Server) Container() string {
	return s.container
}

// NewDatabase returns the name of a new database. Each spec uses its own database. The names of two runs differ, so
// two runs can share a replica set of MONGODB_URI.
func (s *Server) NewDatabase() string {
	return s.prefix + strconv.FormatInt(s.databases.Add(1), 10)
}

// Admin returns the client of the server, for the commands of the tests.
func (s *Server) Admin() *mongo.Client {
	return s.admin
}

// FailCommand turns on the fail point failCommand of the server for the next count commands with one of the names.
// data holds the other fields of the fail point, such as {errorCode: 286} or {closeConnection: true}. A count of 0
// turns it on until FailCommandOff. The server needs the parameter enableTestCommands, as the container has.
func (s *Server) FailCommand(ctx context.Context, count int, commands []string, data bson.D) error {
	var mode any = "alwaysOn"
	if count > 0 {
		mode = bson.D{{Key: "times", Value: count}}
	}

	return s.admin.Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: mode},
		{Key: "data", Value: append(bson.D{{Key: "failCommands", Value: commands}}, data...)}}).Err()
}

// FailCommandOff turns off the fail point failCommand.
func (s *Server) FailCommandOff(ctx context.Context) error {
	return s.admin.Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: "off"}}).Err()
}

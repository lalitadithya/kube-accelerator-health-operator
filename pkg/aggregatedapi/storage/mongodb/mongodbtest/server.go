package mongodbtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"path/filepath"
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

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Server is the replica set of the tests, or a standalone server of Options.Standalone.
type Server struct {
	// URI is the connection string of the replica set: for a container, a direct connection to its member.
	URI string

	// container is the name of the container. It is empty with a URI of the options.
	container string

	// tlsDir is the folder of the TLS files of the container, or empty for no TLS.
	tlsDir string

	// standalone is true for a container with no replica set.
	standalone bool

	// admin is a client of the server, for the commands of the tests.
	admin *mongo.Client

	// prefix starts the names of the databases of NewDatabase.
	prefix string

	// databases counts the databases of NewDatabase.
	databases atomic.Int64
}

// Start returns the replica set of the options, or of a new container of Image when the options have no URI.
func Start(ctx context.Context, opts Options) (*Server, error) {
	server := &Server{prefix: "test-" + string(uuid.NewUUID())[:8] + "-"}

	if opts.URI != "" && opts.TLSDir != "" {
		return nil, fmt.Errorf("the TLS folder %s needs a container, and %s names a replica set", opts.TLSDir, URIEnv)
	}

	if opts.URI != "" {
		if err := server.connect(ctx, opts.URI); err != nil {
			return nil, fmt.Errorf("failed to connect to the replica set of %s: %w", URIEnv, err)
		}

		return server, nil
	}

	server.tlsDir = opts.TLSDir
	server.standalone = opts.Standalone

	if _, err := exec.LookPath(sharedtypes.DockerCLI); err != nil {
		return nil, fmt.Errorf("failed to find docker to run the image %s: %w", Image, err)
	}

	server.container = "kube-accelerator-health-operator-mongodb-" + string(uuid.NewUUID())[:8]

	if err := server.run(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to start the container %s: %w", server.container, err), server.Stop())
	}

	return server, nil
}

// run starts the container of Image, and initiates its replica set and waits for a writable primary, if it has one.
func (s *Server) run(ctx context.Context) error {
	args := []string{
		"run",
		"-d",
		"--rm",
		"--name",
		s.container,
		"--label",
		Label,
		"--tmpfs",
		"/data/db",
		"--ulimit",
		"nofile=" + openFiles + ":" + openFiles,
		"-p",
		"127.0.0.1::27017",
	}
	mongod := []string{
		"--bind_ip_all",
		"--setParameter",
		"enableTestCommands=1",
		"--setParameter",
		"periodicNoopIntervalSecs=1",
	}
	query := "directConnection=true"

	if !s.standalone {
		mongod = append(mongod, "--replSet", containerReplicaSet)
	}

	if s.tlsDir != "" {
		args = append(args, "-v", s.tlsDir+":"+tlsMount+":ro")
		mongod = append(
			mongod,
			"--tlsMode",
			"requireTLS",
			"--tlsCertificateKeyFile",
			tlsMount+"/"+TLSServerFile,
			"--tlsCAFile",
			tlsMount+"/"+sharedtypes.ContainerTLSCAFile,
		)
		query += "&tls=true&tlsCAFile=" + url.QueryEscape(filepath.Join(s.tlsDir, sharedtypes.ContainerTLSCAFile))
		query += "&tlsCertificateKeyFile=" + url.QueryEscape(filepath.Join(s.tlsDir, TLSClientFile))
	}

	if _, err := docker(ctx, append(append(args, Image), mongod...)...); err != nil {
		return fmt.Errorf("failed to run the image %s: %w", Image, err)
	}

	addresses, err := docker(ctx, "port", s.container, "27017/tcp")
	if err != nil {
		return fmt.Errorf("failed to read the port of the container: %w", err)
	}

	address, _, _ := strings.Cut(strings.TrimSpace(addresses), "\n")
	if _, _, err := net.SplitHostPort(address); err != nil {
		return fmt.Errorf("failed to parse the port %q of the container: %w", addresses, err)
	}

	if err := s.connect(ctx, "mongodb://"+address+"/?"+query); err != nil {
		return fmt.Errorf("failed to connect to the container: %w", err)
	}

	if s.standalone {
		return nil
	}

	if err := s.initiate(ctx); err != nil {
		return fmt.Errorf("failed to prepare the replica set: %w", err)
	}

	return nil
}

// docker runs the docker CLI with args, and returns its output.
func docker(ctx context.Context, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer

	//nolint:gosec // The command is the constant sharedtypes.DockerCLI, and the arguments come from the test helper.
	cmd := exec.CommandContext(ctx, sharedtypes.DockerCLI, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errorOutput := strings.TrimSpace(stderr.String())

		return "", fmt.Errorf("failed to run docker %s (stderr %q): %w", args[0], errorOutput, err)
	}

	return stdout.String(), nil
}

// connect connects the admin client to uri, and waits until the server answers.
func (s *Server) connect(ctx context.Context, uri string) error {
	var err error

	if s.admin, err = mongo.Connect(options.Client().ApplyURI(uri)); err != nil {
		return fmt.Errorf("failed to create the admin client: %w", err)
	}

	s.URI = uri

	ctx, cancel := context.WithTimeout(ctx, sharedtypes.ContainerStartTimeout)
	defer cancel()

	answers := func() bool {
		return s.admin.Ping(ctx, readpref.Nearest()) == nil
	}

	if err := poll(ctx, answers); err != nil {
		return fmt.Errorf("failed to wait for an answer of MongoDB: %w", err)
	}

	return nil
}

// initiate initiates the replica set with its one member, and waits until the member is a writable primary.
func (s *Server) initiate(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, sharedtypes.ContainerStartTimeout)
	defer cancel()

	admin := s.admin.Database("admin")
	members := bson.A{bson.D{{Key: sharedtypes.MongoDBIDField, Value: 0}, {Key: "host", Value: containerMember}}}
	config := bson.D{{Key: sharedtypes.MongoDBIDField, Value: containerReplicaSet}, {Key: "members", Value: members}}

	err := admin.RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: config}}).Err()
	if err != nil {
		var commandErr mongo.CommandError

		alreadyInitialized := errors.As(err, &commandErr) && commandErr.Code == codeAlreadyInitialized
		if !alreadyInitialized {
			return fmt.Errorf("failed to initiate the replica set: %w", err)
		}
	}

	writablePrimary := func() bool {
		var hello struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}

		err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)

		return err == nil && hello.IsWritablePrimary
	}

	if err := poll(ctx, writablePrimary); err != nil {
		return fmt.Errorf("failed to wait for a writable primary: %w", err)
	}

	return nil
}

// poll calls done at each sharedtypes.ContainerPollInterval until it reports true, or until ctx ends.
func poll(ctx context.Context, done func() bool) error {
	ticker := time.NewTicker(sharedtypes.ContainerPollInterval)
	defer ticker.Stop()

	for !done() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to wait for the condition: %w", ctx.Err())
		case <-ticker.C:
		}
	}

	return nil
}

// Stop stops the container, which docker then removes with its data, or drops the databases of NewDatabase on a URI.
func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), sharedtypes.ContainerStopTimeout)
	defer cancel()

	var errs []error

	if s.admin != nil && s.container == "" {
		if err := s.dropDatabases(ctx); err != nil {
			errs = append(errs, fmt.Errorf("failed to drop the databases of the tests: %w", err))
		}
	}

	if s.admin != nil {
		if err := s.admin.Disconnect(ctx); err != nil {
			errs = append(errs, fmt.Errorf("failed to disconnect the admin client: %w", err))
		}
	}

	if s.container != "" {
		if _, err := docker(ctx, "stop", s.container); err != nil {
			errs = append(errs, fmt.Errorf("failed to stop the container %s: %w", s.container, err))

			if _, err := docker(ctx, "rm", "--force", s.container); err != nil {
				errs = append(errs, fmt.Errorf("failed to remove the container %s: %w", s.container, err))
			}
		}
	}

	return errors.Join(errs...)
}

// dropDatabases drops the databases of NewDatabase.
func (s *Server) dropDatabases(ctx context.Context) error {
	prefixFilter := bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^" + regexp.QuoteMeta(s.prefix)}}}}

	names, err := s.admin.ListDatabaseNames(ctx, prefixFilter)
	if err != nil {
		return fmt.Errorf("failed to list the databases: %w", err)
	}

	var errs []error

	for _, name := range names {
		if err := s.admin.Database(name).Drop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("failed to drop the database %s: %w", name, err))
		}
	}

	return errors.Join(errs...)
}

// Container returns the name of the container of Start, or an empty name for a URI of the options.
func (s *Server) Container() string {
	return s.container
}

// NewDatabase returns the name of a new database for a spec, with the prefix of the run.
func (s *Server) NewDatabase() string {
	return s.prefix + strconv.FormatInt(s.databases.Add(1), 10)
}

// Admin returns the client of the server, for the commands of the tests.
func (s *Server) Admin() *mongo.Client {
	return s.admin
}

// FailCommand turns on the fail point failCommand for count commands of the names, or until FailCommandOff for 0.
func (s *Server) FailCommand(ctx context.Context, count int, commands []string, data bson.D) error {
	var mode any = "alwaysOn"
	if count > 0 {
		mode = bson.D{{Key: "times", Value: count}}
	}

	failPoint := bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: mode},
		{Key: "data", Value: append(bson.D{{Key: "failCommands", Value: commands}}, data...)},
	}

	err := s.admin.Database("admin").
		RunCommand(ctx, failPoint).
		Err()
	if err != nil {
		return fmt.Errorf("failed to turn on the fail point failCommand: %w", err)
	}

	return nil
}

// FailCommandOff turns off the fail point failCommand.
func (s *Server) FailCommandOff(ctx context.Context) error {
	failPointOff := bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}

	err := s.admin.Database("admin").
		RunCommand(ctx, failPointOff).
		Err()
	if err != nil {
		return fmt.Errorf("failed to turn off the fail point failCommand: %w", err)
	}

	return nil
}

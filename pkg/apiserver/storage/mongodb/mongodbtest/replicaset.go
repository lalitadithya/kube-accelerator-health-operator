package mongodbtest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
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

// fieldID is the field of the ID of a document, and of the configuration of a replica set.
const fieldID = "_id"

// startAttempts is the number of the attempts of StartReplicaSet: an attempt fails with errPortTaken on a taken port.
const startAttempts = 3

// errPortTaken tells that a mongod of another replica set answers at the port of a member.
var errPortTaken = errors.New("a mongod of another replica set answers at the port of the member")

// ReplicaSet is a replica set of three members in containers, for the robustness tests.
type ReplicaSet struct {
	// URI is the connection string of the replica set, with the three members.
	URI string

	// name is the name of the replica set.
	name string

	// members are the containers and the ports of the members.
	members []replicaSetMember

	// admin is a client of the replica set, for the commands of the tests.
	admin *mongo.Client

	// direct has a client of each member alone, for the state of the member.
	direct []*mongo.Client

	// prefix starts the names of the databases of NewDatabase.
	prefix string

	// databases counts the databases of NewDatabase.
	databases atomic.Int64
}

// replicaSetMember is a member of a ReplicaSet: its container and its port.
type replicaSetMember struct {
	// container is the name of the container of the member.
	container string

	// port is the port of the member on 127.0.0.1.
	port int
}

// address returns the address of the member: 127.0.0.1 and its port.
func (m replicaSetMember) address() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(m.port))
}

// StartReplicaSet starts a ReplicaSet in containers with Label, and waits for a primary and two secondaries.
func StartReplicaSet(ctx context.Context) (*ReplicaSet, error) {
	var errs []error

	for range startAttempts {
		started, err := startReplicaSet(ctx)
		if err == nil {
			return started, nil
		}

		errs = append(errs, err)

		if !errors.Is(err, errPortTaken) {
			break
		}
	}

	return nil, fmt.Errorf("failed to start the replica set in %d attempts: %w", len(errs), errors.Join(errs...))
}

// startReplicaSet is one attempt of StartReplicaSet.
func startReplicaSet(ctx context.Context) (*ReplicaSet, error) {
	runID := string(uuid.NewUUID())[:8]
	replicaSet := &ReplicaSet{name: "rs-" + runID, prefix: "test-" + runID + "-"}

	for memberID := range replicaSetMembers {
		container := fmt.Sprintf("kube-accelerator-health-operator-mongodb-%s-m%d", runID, memberID)

		port, err := freePort(ctx)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("failed to find a port for %s: %w", container, err), replicaSet.Stop())
		}

		member := replicaSetMember{container: container, port: port}
		replicaSet.members = append(replicaSet.members, member)

		_, err = docker(
			ctx,
			"run",
			"-d",
			"--name",
			member.container,
			"--label",
			Label,
			"--network",
			"host",
			"-v",
			"/data/db",
			"--ulimit",
			"nofile="+openFiles+":"+openFiles,
			Image,
			"--replSet",
			replicaSet.name,
			"--port",
			strconv.Itoa(port),
			"--bind_ip",
			"127.0.0.1",
			"--setParameter",
			"enableTestCommands=1",
			"--setParameter",
			"periodicNoopIntervalSecs=1",
			"--setParameter",
			"transactionLifetimeLimitSeconds="+transactionLifetime,
		)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("failed to run the container %s: %w", container, err), replicaSet.Stop())
		}
	}

	if err := replicaSet.initiate(ctx); err != nil {
		prepareErr := fmt.Errorf("failed to prepare the replica set %s: %w", replicaSet.name, err)

		return nil, errors.Join(prepareErr, replicaSet.Stop())
	}

	return replicaSet, nil
}

// freePort returns a TCP port of 127.0.0.1 that no process uses now.
func freePort(ctx context.Context) (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("failed to listen on a free port: %w", err)
	}

	port := listener.Addr().(*net.TCPAddr).Port

	if err := listener.Close(); err != nil {
		return 0, fmt.Errorf("failed to close the listener on the port %d: %w", port, err)
	}

	return port, nil
}

// initiate initiates the replica set on its first member, connects the admin client, and waits until it is healthy.
func (r *ReplicaSet) initiate(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	for _, member := range r.members {
		clientOptions := options.Client().
			ApplyURI("mongodb://" + member.address() + "/?directConnection=true").
			SetTimeout(stateTimeout)

		client, err := mongo.Connect(clientOptions)
		if err != nil {
			return fmt.Errorf("failed to create the client of the member %s: %w", member.address(), err)
		}

		r.direct = append(r.direct, client)

		answers := func() bool {
			return client.Ping(ctx, readpref.Nearest()) == nil
		}

		if err := poll(ctx, answers); err != nil {
			return fmt.Errorf("failed to wait for an answer of the member %s: %w", member.address(), err)
		}

		if err := r.checkOwner(ctx, client); err != nil {
			return fmt.Errorf("failed to check the owner of the member %s: %w", member.address(), err)
		}
	}

	members := bson.A{}
	for i, member := range r.members {
		members = append(members, bson.D{{Key: fieldID, Value: i}, {Key: "host", Value: member.address()}})
	}

	config := bson.D{
		{Key: fieldID, Value: r.name},
		{Key: "members", Value: members},
		{Key: "settings", Value: bson.D{{Key: "electionTimeoutMillis", Value: electionTimeout.Milliseconds()}}},
	}

	err := r.direct[0].Database("admin").
		RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: config}}).
		Err()
	if err != nil {
		return fmt.Errorf("failed to initiate the replica set: %w", err)
	}

	addresses := make([]string, 0, len(r.members))
	for _, member := range r.members {
		addresses = append(addresses, member.address())
	}

	r.URI = "mongodb://" + strings.Join(addresses, ",") + "/?replicaSet=" + r.name

	admin, err := mongo.Connect(options.Client().ApplyURI(r.URI))
	if err != nil {
		return fmt.Errorf("failed to create the admin client: %w", err)
	}

	r.admin = admin

	if err := r.WaitHealthy(ctx); err != nil {
		return fmt.Errorf("failed to wait for the health of the replica set: %w", err)
	}

	return nil
}

// checkOwner returns errPortTaken when the command line of the mongod of client does not name the replica set.
func (r *ReplicaSet) checkOwner(ctx context.Context, client *mongo.Client) error {
	var cmdLine struct {
		Argv []string `bson:"argv"`
	}

	err := client.Database("admin").
		RunCommand(ctx, bson.D{{Key: "getCmdLineOpts", Value: 1}}).
		Decode(&cmdLine)
	if err != nil {
		return fmt.Errorf("failed to read the command line of the mongod: %w", err)
	}

	if !slices.Contains(cmdLine.Argv, r.name) {
		return errPortTaken
	}

	return nil
}

// WaitHealthy waits until the members tell their own states: a primary and two secondaries, or until ctx ends.
func (r *ReplicaSet) WaitHealthy(ctx context.Context) error {
	healthy := func() bool {
		states := slices.Sorted(slices.Values(r.states(ctx)))

		return slices.Equal(states, []string{statePrimary, stateSecondary, stateSecondary})
	}

	if err := poll(ctx, healthy); err != nil {
		return fmt.Errorf("failed to wait for a primary and two secondaries: %w", err)
	}

	return nil
}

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

// states returns the state of each member from its own hello command, in the order of the members.
func (r *ReplicaSet) states(ctx context.Context) []string {
	states := make([]string, len(r.direct))

	for i, client := range r.direct {
		var hello struct {
			SetName   string `bson:"setName"`
			Primary   bool   `bson:"isWritablePrimary"`
			Secondary bool   `bson:"secondary"`
		}

		err := client.Database("admin").
			RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).
			Decode(&hello)

		switch {
		case err != nil || hello.SetName != r.name:
			states[i] = stateDown
		case hello.Primary:
			states[i] = statePrimary
		case hello.Secondary:
			states[i] = stateSecondary
		default:
			states[i] = stateOther
		}
	}

	return states
}

// Primary returns the index of the primary, or an error when no member, or more than one, is the primary now.
func (r *ReplicaSet) Primary(ctx context.Context) (int, error) {
	states := r.states(ctx)
	if strings.Count(strings.Join(states, ","), statePrimary) != 1 {
		return 0, fmt.Errorf("the replica set has no single primary: %v", states)
	}

	return slices.Index(states, statePrimary), nil
}

// StepDown steps down the primary for seconds, and waits for another primary, with stepDownAttempts attempts.
func (r *ReplicaSet) StepDown(ctx context.Context, seconds int) error {
	var err error

	for range stepDownAttempts {
		if err = r.stepDown(ctx, seconds); err == nil {
			return nil
		}
	}

	return fmt.Errorf("failed to step down the primary in %d attempts: %w", stepDownAttempts, err)
}

// stepDown asks the primary once to step down, and waits at most electionWait for another primary.
func (r *ReplicaSet) stepDown(ctx context.Context, seconds int) error {
	primary, err := r.Primary(ctx)
	if err != nil {
		return fmt.Errorf("failed to find the primary: %w", err)
	}

	commandCtx, cancel := context.WithTimeout(ctx, catchUpSeconds*time.Second+stepDownGrace)
	defer cancel()

	stepDownCommand := bson.D{
		{Key: "replSetStepDown", Value: seconds},
		{Key: "secondaryCatchUpPeriodSecs", Value: min(seconds, catchUpSeconds)},
	}

	err = r.direct[primary].Database("admin").
		RunCommand(commandCtx, stepDownCommand).
		Err()

	if err != nil && !mongo.IsNetworkError(err) {
		return fmt.Errorf("failed to step down the primary: %w", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, electionWait)
	defer cancelWait()

	anotherPrimary := func() bool {
		next, err := r.Primary(ctx)

		return err == nil && next != primary
	}

	if err := poll(waitCtx, anotherPrimary); err != nil {
		return fmt.Errorf("failed to wait for another primary after the step-down: %w", err)
	}

	return nil
}

// AbandonTransaction updates the document of filter in a transaction with no end, and returns the wait for its abort.
func (r *ReplicaSet) AbandonTransaction(
	ctx context.Context,
	database string,
	collection string,
	filter bson.D,
	update bson.D,
) (time.Duration, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(r.URI))
	if err != nil {
		return 0, fmt.Errorf("failed to create the client of the transaction: %w", err)
	}

	startCtx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	holds := func() bool {
		return holdDocument(ctx, client, database, collection, filter, update)
	}

	if err := poll(startCtx, holds); err != nil {
		return 0, errors.Join(fmt.Errorf("failed to hold the document in a transaction: %w", err), client.Disconnect(ctx))
	}

	if err := client.Disconnect(ctx); err != nil {
		return 0, fmt.Errorf("failed to disconnect the client of the transaction: %w", err)
	}

	held := time.Now()

	waitCtx, cancelWait := context.WithTimeout(ctx, startTimeout+stopTimeout)
	defer cancelWait()

	updatable := func() bool {
		return r.canUpdate(ctx, database, collection, filter, update)
	}

	if err := poll(waitCtx, updatable); err != nil {
		return 0, fmt.Errorf("failed to wait for the abort of the abandoned transaction: %w", err)
	}

	return time.Since(held), nil
}

// holdDocument updates the document of filter in a transaction that stays open, and reports whether the update worked.
func holdDocument(ctx context.Context, client *mongo.Client, database, collection string, filter, update bson.D) bool {
	session, err := client.StartSession()
	if err != nil {
		return false
	}

	if err := session.StartTransaction(); err != nil {
		session.EndSession(ctx)

		return false
	}

	sessionCtx := mongo.NewSessionContext(ctx, session)

	err = client.Database(database).
		Collection(collection).
		FindOneAndUpdate(sessionCtx, filter, update).
		Err()
	if err != nil {
		_ = session.AbortTransaction(sessionCtx)
		session.EndSession(ctx)

		return false
	}

	return true
}

// canUpdate reports whether a transaction can update the document of filter, and then aborts that transaction.
func (r *ReplicaSet) canUpdate(ctx context.Context, database, collection string, filter, update bson.D) bool {
	session, err := r.admin.StartSession()
	if err != nil {
		return false
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	if err := session.StartTransaction(); err != nil {
		return false
	}

	sessionCtx := mongo.NewSessionContext(ctx, session)
	err = r.admin.Database(database).
		Collection(collection).
		FindOneAndUpdate(sessionCtx, filter, update).
		Err()
	abortErr := session.AbortTransaction(sessionCtx)

	return err == nil && abortErr == nil
}

// Restart kills the container of the member of memberIndex, and starts it again with its data, as after a crash.
func (r *ReplicaSet) Restart(ctx context.Context, memberIndex int) error {
	container := r.members[memberIndex].container
	if _, err := docker(ctx, "restart", "--time", "0", container); err != nil {
		return fmt.Errorf("failed to restart the container %s: %w", container, err)
	}

	return nil
}

// Pause freezes the processes of the member of memberIndex: it answers no heartbeat and no command until Unpause.
func (r *ReplicaSet) Pause(ctx context.Context, memberIndex int) error {
	container := r.members[memberIndex].container
	if _, err := docker(ctx, "pause", container); err != nil {
		return fmt.Errorf("failed to pause the container %s: %w", container, err)
	}

	return nil
}

// Unpause lets the processes of the member of memberIndex run again.
func (r *ReplicaSet) Unpause(ctx context.Context, memberIndex int) error {
	container := r.members[memberIndex].container
	if _, err := docker(ctx, "unpause", container); err != nil {
		return fmt.Errorf("failed to unpause the container %s: %w", container, err)
	}

	return nil
}

// KillChangeStreams kills the cursors of the change streams of database on each member, and returns their number.
func (r *ReplicaSet) KillChangeStreams(ctx context.Context, database string) (int, error) {
	killed := 0
	cursors := 0

	var errs []error

	for i, client := range r.direct {
		killedOnMember, cursorsOnMember, err := killChangeStreams(ctx, client, database)
		killed += killedOnMember
		cursors += cursorsOnMember

		if err != nil {
			container := r.members[i].container
			errs = append(errs, fmt.Errorf("failed to kill the change streams in the container %s: %w", container, err))
		}
	}

	if killed == 0 {
		errs = append(errs, fmt.Errorf("no cursor of a change stream on %s in %d cursors", database, cursors))
	}

	return killed, errors.Join(errs...)
}

// killChangeStreams kills the change stream cursors of database on a member, and returns the killed and all cursors.
func killChangeStreams(ctx context.Context, client *mongo.Client, database string) (int, int, error) {
	listCursors := bson.D{{Key: "allUsers", Value: true}, {Key: "idleCursors", Value: true}}
	matchCursors := bson.D{
		{Key: "ns", Value: bson.D{{Key: "$regex", Value: "^" + database + `\.`}}},
		{Key: "cursor.cursorId", Value: bson.D{{Key: "$exists", Value: true}}},
	}
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$currentOp", Value: listCursors}},
		bson.D{{Key: "$match", Value: matchCursors}},
	}

	cursor, err := client.Database("admin").Aggregate(ctx, pipeline)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to list the cursors: %w", err)
	}

	var operations []bson.Raw
	if err := cursor.All(ctx, &operations); err != nil {
		return 0, 0, fmt.Errorf("failed to decode the cursors: %w", err)
	}

	killed := 0

	var errs []error

	for _, raw := range operations {
		var operation currentOp
		if err := bson.Unmarshal(raw, &operation); err != nil {
			errs = append(errs, fmt.Errorf("failed to decode a cursor: %w", err))

			continue
		}

		cursorDatabase, cursorCollection, ok := strings.Cut(operation.Namespace, ".")
		if !ok || !operation.changeStream() {
			continue
		}

		killCursors := bson.D{
			{Key: "killCursors", Value: cursorCollection},
			{Key: "cursors", Value: bson.A{operation.Cursor.ID}},
		}

		err := client.Database(cursorDatabase).
			RunCommand(ctx, killCursors).
			Err()
		if err != nil {
			killErr := fmt.Errorf("failed to kill the cursor %d of %s: %w", operation.Cursor.ID, operation.Namespace, err)
			errs = append(errs, killErr)

			continue
		}

		killed++
	}

	return killed, len(operations), errors.Join(errs...)
}

// currentOp is an operation or an idle cursor of $currentOp.
type currentOp struct {
	// Namespace is the namespace of the cursor: <database>.<collection>.
	Namespace string `bson:"ns"`

	// Cursor is the cursor of the operation.
	Cursor struct {
		// ID is the ID of the cursor.
		ID int64 `bson:"cursorId"`

		// Command is the command that opened the cursor.
		Command struct {
			// Pipeline is the pipeline of the command: $changeStream first for a change stream.
			Pipeline []bson.Raw `bson:"pipeline"`
		} `bson:"originatingCommand"`
	} `bson:"cursor"`
}

// changeStream reports whether the cursor of the operation is the cursor of a change stream.
func (op currentOp) changeStream() bool {
	if len(op.Cursor.Command.Pipeline) == 0 {
		return false
	}

	_, err := op.Cursor.Command.Pipeline[0].LookupErr("$changeStream")

	return err == nil
}

// NewDatabase returns the name of a new database.
func (r *ReplicaSet) NewDatabase() string {
	return r.prefix + strconv.FormatInt(r.databases.Add(1), 10)
}

// Stop removes the containers of the members, with their volumes, and disconnects the clients.
func (r *ReplicaSet) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()

	var errs []error

	if r.admin != nil {
		if err := r.admin.Disconnect(ctx); err != nil {
			errs = append(errs, fmt.Errorf("failed to disconnect the admin client: %w", err))
		}
	}

	for i, client := range r.direct {
		if err := client.Disconnect(ctx); err != nil {
			address := r.members[i].address()
			errs = append(errs, fmt.Errorf("failed to disconnect the client of the member %s: %w", address, err))
		}
	}

	for _, member := range r.members {
		if _, err := docker(ctx, "rm", "--force", "--volumes", member.container); err != nil {
			errs = append(errs, fmt.Errorf("failed to remove the container %s: %w", member.container, err))
		}
	}

	return errors.Join(errs...)
}

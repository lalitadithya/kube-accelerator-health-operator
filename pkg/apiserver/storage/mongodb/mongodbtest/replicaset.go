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

// electionTimeout is the election timeout of a ReplicaSet. It is shorter than the default of 10 seconds, so that a
// paused primary loses its role soon.
const electionTimeout = 2 * time.Second

// stateTimeout is the longest wait for the state of one member. A paused member does not answer.
const stateTimeout = 2 * time.Second

// The limits of a step-down: the catch-up period of the secondaries, and the time of the command after it. Then the
// longest wait for a new primary, and the number of the attempts when no secondary catches up.
const (
	catchUpSeconds   = 5
	stepDownGrace    = 10 * time.Second
	electionWait     = time.Minute
	stepDownAttempts = 3
)

// transactionLifetime is transactionLifetimeLimitSeconds of the members: the server aborts a transaction that is
// older. The default is 60 seconds. The server looks for old transactions each half of the limit. Thus with 10
// seconds, a transaction of a process that died holds its documents for at most 15 seconds.
const transactionLifetime = "10"

// fieldID is the field of the ID of a document, and of the configuration of a replica set.
const fieldID = "_id"

// startAttempts is the number of the attempts of StartReplicaSet. Two replica sets that start at the same time on one
// host can get the same free port. Then the mongod of one member does not start, and the start fails with
// errPortTaken.
const startAttempts = 3

// errPortTaken tells that a mongod of another replica set answers at the port of a member.
var errPortTaken = errors.New("a mongod of another replica set answers at the port of the member")

// ReplicaSet is a replica set of three members in containers, for the robustness tests. Each member is a container on
// the network of the host, and listens on its own port of 127.0.0.1. Thus the members and the tests reach each other
// at the same addresses. The data of a member is on a volume of its container, so a restart keeps it, as after a
// crash. The tests step down the primary, restart a member, pause a member, and kill the cursors of the change
// streams.
type ReplicaSet struct {
	// URI is the connection string of the replica set, with the three members.
	URI string

	// name is the name of the replica set, and members are the containers and the ports of its members.
	name    string
	members []replicaSetMember

	// admin is a client of the replica set, for the commands of the tests. direct has a client of each member alone,
	// for the state of the member.
	admin  *mongo.Client
	direct []*mongo.Client

	// prefix starts the names of the databases of NewDatabase, and databases counts them.
	prefix    string
	databases atomic.Int64
}

// replicaSetMember is a member of a ReplicaSet: its container and its port.
type replicaSetMember struct {
	container string
	port      int
}

// address returns the address of the member: 127.0.0.1 and its port.
func (m replicaSetMember) address() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(m.port))
}

// StartReplicaSet starts the three members of a ReplicaSet in containers with the label of the tests. It initiates the
// replica set, and waits until it has a primary and two secondaries. It needs docker. When another replica set has the
// port of a member, it removes the containers and starts again with other ports.
func StartReplicaSet(ctx context.Context) (*ReplicaSet, error) {
	var errs []error

	for range startAttempts {
		r, err := startReplicaSet(ctx)
		if err == nil {
			return r, nil
		}

		errs = append(errs, err)

		if !errors.Is(err, errPortTaken) {
			break
		}
	}

	return nil, errors.Join(errs...)
}

// startReplicaSet is one attempt of StartReplicaSet.
func startReplicaSet(ctx context.Context) (*ReplicaSet, error) {
	id := string(uuid.NewUUID())[:8]
	r := &ReplicaSet{name: "rs-" + id, prefix: "test-" + id + "-"}

	for i := range replicaSetMembers {
		port, err := freePort(ctx)
		if err != nil {
			return nil, errors.Join(err, r.Stop())
		}

		member := replicaSetMember{container: fmt.Sprintf("kube-accelerator-health-operator-mongodb-%s-m%d", id, i),
			port: port}
		r.members = append(r.members, member)

		if _, err := docker(ctx, "run", "-d", "--name", member.container, "--label", Label,
			"--network", "host", "-v", "/data/db", "--ulimit", "nofile="+openFiles+":"+openFiles, Image,
			"--replSet", r.name, "--port", strconv.Itoa(port), "--bind_ip", "127.0.0.1",
			"--setParameter", "enableTestCommands=1", "--setParameter", "periodicNoopIntervalSecs=1",
			"--setParameter", "transactionLifetimeLimitSeconds="+transactionLifetime); err != nil {
			return nil, errors.Join(err, r.Stop())
		}
	}

	if err := r.initiate(ctx); err != nil {
		return nil, errors.Join(err, r.Stop())
	}

	return r, nil
}

// freePort returns a TCP port of 127.0.0.1 that no process uses now.
func freePort(ctx context.Context) (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}

	port := listener.Addr().(*net.TCPAddr).Port

	return port, listener.Close()
}

// initiate waits until each member answers, and initiates the replica set on its first member. Then it connects the
// admin client to the three members, and waits until the replica set has a primary and two secondaries.
func (r *ReplicaSet) initiate(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	for i, member := range r.members {
		client, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + member.address() +
			"/?directConnection=true").SetTimeout(stateTimeout))
		if err != nil {
			return err
		}

		r.direct = append(r.direct, client)

		if err := poll(ctx, func() bool { return client.Ping(ctx, readpref.Nearest()) == nil }); err != nil {
			return fmt.Errorf("the member %d does not answer: %w", i, err)
		}

		if err := r.checkOwner(ctx, client); err != nil {
			return fmt.Errorf("the member %d at %s: %w", i, member.address(), err)
		}
	}

	direct := r.direct[0]

	members := bson.A{}
	for i, member := range r.members {
		members = append(members, bson.D{{Key: fieldID, Value: i}, {Key: "host", Value: member.address()}})
	}

	config := bson.D{{Key: fieldID, Value: r.name}, {Key: "members", Value: members},
		{Key: "settings", Value: bson.D{{Key: "electionTimeoutMillis", Value: electionTimeout.Milliseconds()}}}}

	err := direct.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: config}}).Err()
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
		return err
	}

	r.admin = admin

	return r.WaitHealthy(ctx)
}

// checkOwner returns errPortTaken when the mongod that client reaches is not a member of r: the command line of that
// mongod does not have the name of r.
func (r *ReplicaSet) checkOwner(ctx context.Context, client *mongo.Client) error {
	var opts struct {
		Argv []string `bson:"argv"`
	}

	err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "getCmdLineOpts", Value: 1}}).Decode(&opts)
	if err != nil {
		return err
	}

	if !slices.Contains(opts.Argv, r.name) {
		return errPortTaken
	}

	return nil
}

// WaitHealthy waits until the replica set has a primary and two secondaries, or until ctx ends. Each member tells its
// own state, so a stale view of another member does not count.
func (r *ReplicaSet) WaitHealthy(ctx context.Context) error {
	if err := poll(ctx, func() bool {
		states := r.states(ctx)

		return slices.Equal(slices.Sorted(slices.Values(states)), []string{statePrimary, stateSecondary,
			stateSecondary})
	}); err != nil {
		return fmt.Errorf("the replica set has no primary with two secondaries: %w", err)
	}

	return nil
}

// The states of a member: from its hello command, or no answer.
const (
	statePrimary   = "PRIMARY"
	stateSecondary = "SECONDARY"
	stateOther     = "OTHER"
	stateDown      = "DOWN"
)

// states returns the state of each member, in the order of the members, from the hello command of each member. A
// member that answers with the name of another replica set is down: another replica set can take the port of a member
// while the member restarts.
func (r *ReplicaSet) states(ctx context.Context) []string {
	states := make([]string, len(r.direct))

	for i, client := range r.direct {
		var hello struct {
			SetName   string `bson:"setName"`
			Primary   bool   `bson:"isWritablePrimary"`
			Secondary bool   `bson:"secondary"`
		}

		err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)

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

// StepDown asks the primary to step down, and not to stand for an election for seconds. It waits until another member
// is the primary. When no secondary catches up within the catch-up period, the primary stays, and StepDown asks again,
// up to stepDownAttempts times.
func (r *ReplicaSet) StepDown(ctx context.Context, seconds int) error {
	var err error

	for range stepDownAttempts {
		if err = r.stepDown(ctx, seconds); err == nil {
			return nil
		}
	}

	return err
}

// stepDown asks the primary once to step down, and waits at most electionWait for another primary.
func (r *ReplicaSet) stepDown(ctx context.Context, seconds int) error {
	primary, err := r.Primary(ctx)
	if err != nil {
		return err
	}

	// The context is longer than the catch-up period, so the timeout of the direct client does not end the command.
	commandCtx, cancel := context.WithTimeout(ctx, catchUpSeconds*time.Second+stepDownGrace)
	defer cancel()

	err = r.direct[primary].Database("admin").RunCommand(commandCtx, bson.D{{Key: "replSetStepDown", Value: seconds},
		{Key: "secondaryCatchUpPeriodSecs", Value: min(seconds, catchUpSeconds)}}).Err()

	// The primary can close the connections of its clients when it steps down, also the connection of the command.
	if err != nil && !mongo.IsNetworkError(err) {
		return fmt.Errorf("failed to step down the primary: %w", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, electionWait)
	defer cancelWait()

	if err := poll(waitCtx, func() bool {
		next, err := r.Primary(ctx)

		return err == nil && next != primary
	}); err != nil {
		return fmt.Errorf("no other member is the primary after the step-down: %w", err)
	}

	return nil
}

// AbandonTransaction starts a transaction on a client of its own, and updates the document of filter in collection
// of database. It starts again after a conflict with another transaction. Then it disconnects with no commit and no
// abort, as a process that dies. The server keeps the transaction and the document until transactionLifetime. Until
// then, the transactions of other clients that write the document conflict.
// AbandonTransaction returns when another transaction can update the document, with the time of the wait.
func (r *ReplicaSet) AbandonTransaction(ctx context.Context, database, collection string, filter, update bson.D) (
	time.Duration, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(r.URI))
	if err != nil {
		return 0, err
	}

	startCtx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	if err := poll(startCtx, func() bool {
		return holdDocument(ctx, client, database, collection, filter, update)
	}); err != nil {
		return 0, errors.Join(fmt.Errorf("no transaction could update the document: %w", err), client.Disconnect(ctx))
	}

	// The session stays open: the process died.
	if err := client.Disconnect(ctx); err != nil {
		return 0, err
	}

	held := time.Now()

	waitCtx, cancelWait := context.WithTimeout(ctx, startTimeout+stopTimeout)
	defer cancelWait()

	if err := poll(waitCtx, func() bool { return r.canUpdate(ctx, database, collection, filter, update) }); err != nil {
		return 0, fmt.Errorf("the abandoned transaction still holds the document: %w", err)
	}

	return time.Since(held), nil
}

// holdDocument starts a transaction on client, and updates the document of filter in it. It reports whether the update
// succeeded. After a failure, it aborts the transaction. After a success, the transaction and its session stay open.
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
	if err := client.Database(database).Collection(collection).FindOneAndUpdate(sessionCtx, filter, update).
		Err(); err != nil {
		_ = session.AbortTransaction(sessionCtx)
		session.EndSession(ctx)

		return false
	}

	return true
}

// canUpdate reports whether a transaction can update the document of filter. It aborts the transaction, so the
// document does not change.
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
	err = r.admin.Database(database).Collection(collection).FindOneAndUpdate(sessionCtx, filter, update).Err()
	abortErr := session.AbortTransaction(sessionCtx)

	return err == nil && abortErr == nil
}

// Restart kills the container of member i, and starts it again with its data, as after a crash.
func (r *ReplicaSet) Restart(ctx context.Context, i int) error {
	_, err := docker(ctx, "restart", "--time", "0", r.members[i].container)

	return err
}

// Pause freezes the processes of member i: it answers no heartbeat and no command until Unpause.
func (r *ReplicaSet) Pause(ctx context.Context, i int) error {
	_, err := docker(ctx, "pause", r.members[i].container)

	return err
}

// Unpause lets the processes of member i run again.
func (r *ReplicaSet) Unpause(ctx context.Context, i int) error {
	_, err := docker(ctx, "unpause", r.members[i].container)

	return err
}

// KillChangeStreams kills the cursors of the change streams on the collections of database, on each member. A cursor
// stays on its member when the member steps down, so the change stream can go on there. Each change stream then fails
// at its next read. It returns the number of the cursors that it killed, and the error of each member that failed.
// $currentOp lists the cursors, also the idle ones. A cursor is of a change stream when the first stage of its
// pipeline is $changeStream. With no such cursor, the error also describes the cursors of database.
func (r *ReplicaSet) KillChangeStreams(ctx context.Context, database string) (int, error) {
	killed := 0

	var (
		errs []error
		seen []bson.Raw
	)

	for i, client := range r.direct {
		n, ops, err := killChangeStreams(ctx, client, database)
		seen = append(seen, ops...)

		killed += n

		if err != nil {
			errs = append(errs, fmt.Errorf("member %d: %w", i, err))
		}
	}

	if killed == 0 {
		errs = append(errs, fmt.Errorf("no cursor of a change stream on %s in %d cursors: %v", database, len(seen),
			seen))
	}

	return killed, errors.Join(errs...)
}

// killChangeStreams kills the cursors of the change streams on the collections of database on the member of client.
// It returns the number of the cursors that it killed, the cursors of database, and the errors of the kills.
func killChangeStreams(ctx context.Context, client *mongo.Client, database string) (int, []bson.Raw, error) {
	cursor, err := client.Database("admin").Aggregate(ctx, mongo.Pipeline{
		bson.D{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleCursors", Value: true}}}},
		bson.D{{Key: "$match", Value: bson.D{
			{Key: "ns", Value: bson.D{{Key: "$regex", Value: "^" + database + `\.`}}},
			{Key: "cursor.cursorId", Value: bson.D{{Key: "$exists", Value: true}}},
		}}},
	})
	if err != nil {
		return 0, nil, err
	}

	var ops []bson.Raw
	if err := cursor.All(ctx, &ops); err != nil {
		return 0, nil, err
	}

	killed := 0

	var errs []error

	for _, raw := range ops {
		var op currentOp
		if err := bson.Unmarshal(raw, &op); err != nil {
			errs = append(errs, err)

			continue
		}

		db, collection, ok := strings.Cut(op.Namespace, ".")
		if !ok || !op.changeStream() {
			continue
		}

		if err := client.Database(db).RunCommand(ctx, bson.D{{Key: "killCursors", Value: collection},
			{Key: "cursors", Value: bson.A{op.Cursor.ID}}}).Err(); err != nil {
			errs = append(errs, fmt.Errorf("failed to kill the cursor %d of %s: %w", op.Cursor.ID, op.Namespace, err))

			continue
		}

		killed++
	}

	return killed, ops, errors.Join(errs...)
}

// currentOp is an operation or an idle cursor of $currentOp.
type currentOp struct {
	Namespace string `bson:"ns"`
	Cursor    struct {
		ID      int64 `bson:"cursorId"`
		Command struct {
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

// Admin returns the client of the replica set, for the commands of the tests.
func (r *ReplicaSet) Admin() *mongo.Client {
	return r.admin
}

// Stop removes the containers of the members, with their volumes, and disconnects the clients.
func (r *ReplicaSet) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()

	var errs []error

	if r.admin != nil {
		errs = append(errs, r.admin.Disconnect(ctx))
	}

	for _, client := range r.direct {
		errs = append(errs, client.Disconnect(ctx))
	}

	for _, member := range r.members {
		if _, err := docker(ctx, "rm", "--force", "--volumes", member.container); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

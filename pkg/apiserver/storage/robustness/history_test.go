package robustness

import (
	"container/heap"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/watch"
)

// maxErrors is the largest number of errors that one check reports.
const maxErrors = 20

// commit is one write that the database committed: an event of the reference watch, at its revision.
type commit struct {
	// revision is the revision of the write.
	revision int64

	// kind is the type of the event of the write.
	kind watch.EventType

	// key is the key of the write.
	key string

	// token is the token of the value of the write, or of the last value for a delete.
	token string

	// prev is the token of the version that an update replaced, or empty for a create and a delete.
	prev string
}

// itemState is the version of a key in a read: the mod revision and the token of its value.
type itemState struct {
	// revision is the mod revision of the version.
	revision int64

	// token is the token of the value.
	token string
}

// opKind is the kind of an operation of a client.
type opKind int

// The kinds of operations.
const (
	// opCreate is a create.
	opCreate opKind = iota

	// opUpdate is an update.
	opUpdate

	// opDelete is a delete.
	opDelete

	// opGet is a get.
	opGet

	// opList is a list.
	opList
)

// String returns the name of the kind.
func (k opKind) String() string {
	return [...]string{"create", "update", "delete", "get", "list"}[k]
}

// isWrite reports whether the kind is a write.
func (k opKind) isWrite() bool {
	return k == opCreate || k == opUpdate || k == opDelete
}

// outcome is the result of an operation: done, refused with no write, unknown, or unsent.
type outcome int

// The outcomes of an operation.
const (
	// outcomeDone is an operation that is done.
	outcomeDone outcome = iota

	// outcomeRefused is a write that the storage refused with no write, or a read that failed.
	outcomeRefused

	// outcomeUnknown is a write with an unknown outcome, as after a timeout.
	outcomeUnknown

	// outcomeUnsent is a write that never got to the database, as after a failed connect: it has no effect.
	outcomeUnsent
)

// String returns the name of the outcome.
func (o outcome) String() string {
	return [...]string{"done", "refused", "unknown", "unsent"}[o]
}

// readMode is the guarantee of a read.
type readMode int

// The modes of a read.
const (
	// readConsistent is a read at the current revision, which must be linearizable.
	readConsistent readMode = iota

	// readCached is a read at any revision of the run, such as a read of the watch cache at the resourceVersion 0.
	readCached

	// readExact is a list at the revision of its request.
	readExact
)

// String returns the name of the mode.
func (m readMode) String() string {
	return [...]string{"consistent", "cached", "exact"}[m]
}

// op is one operation of a client, with its times from the start of the run.
type op struct {
	// client is the name of the client.
	client string

	// kind is the kind of the operation.
	kind opKind

	// key is the key of a write or of a get.
	key string

	// start is the time of the call.
	start time.Duration

	// end is the time of the return.
	end time.Duration

	// outcome is the outcome of the operation.
	outcome outcome

	// token is the token of the value of a create or an update.
	token string

	// revision is the revision of a write that is done, or the revision of a list.
	revision int64

	// prev is the token of the version that a done update or a done delete replaced, as the write returns it.
	prev string

	// mode is the guarantee of a read.
	mode readMode

	// requested is the revision that an exact read asks for.
	requested int64

	// items is the result of a list: the version of each key.
	items map[string]itemState

	// keys are the keys of a list, in the order of the list.
	keys []string

	// found tells that a get has an object.
	found bool

	// item is the version that a get found.
	item itemState

	// path names the read for the report, such as "store get".
	path string

	// err is the error of an operation that failed, for the report.
	err string
}

// session is a part of a watch: the events from the revision start, until the watch or the run ended.
type session struct {
	// start is the revision after which the session sends the events.
	start int64

	// events are the events of the session.
	events []commit

	// relisted tells that the client listed again before the session, which then does not continue the one before.
	relisted bool
}

// history is the record of a run.
type history struct {
	// start is the revision before the run.
	start int64

	// initial is the state at start.
	initial map[string]itemState

	// commits are the writes of the database in the order of their revisions.
	commits []commit

	// ops are the operations of the clients.
	ops []op

	// watches are the sessions of each watch, by the name of the watch.
	watches map[string][]session

	// resumable names the watches that must never list again: a watch of the store resumes at its last revision.
	resumable map[string]bool
}

// check runs every check of the history, and returns the errors.
func (h *history) check() []error {
	var errs []error

	errs = append(errs, firstErrors(h.checkDense())...)
	errs = append(errs, firstErrors(h.checkVersions())...)
	errs = append(errs, firstErrors(h.checkWrites())...)
	errs = append(errs, firstErrors(h.checkWatches())...)
	errs = append(errs, firstErrors(h.checkReads())...)

	return errs
}

// firstErrors returns the first maxErrors errors, and one more error that counts the others.
func firstErrors(errs []error) []error {
	if len(errs) <= maxErrors {
		return errs
	}

	return append(errs[:maxErrors:maxErrors], fmt.Errorf("and %d more errors of the same check", len(errs)-maxErrors))
}

// last returns the revision of the last commit, or start.
func (h *history) last() int64 {
	if len(h.commits) == 0 {
		return h.start
	}

	return h.commits[len(h.commits)-1].revision
}

// versions returns, for each key, the versions of the key in the order of the commits, from the initial state.
func (h *history) versions() map[string][]commit {
	byKey := map[string][]commit{}

	for _, key := range slices.Sorted(maps.Keys(h.initial)) {
		item := h.initial[key]
		byKey[key] = append(byKey[key], commit{
			revision: item.revision,
			kind:     watch.Added,
			key:      key,
			token:    item.token,
		})
	}

	for _, c := range h.commits {
		byKey[c.key] = append(byKey[c.key], c)
	}

	return byKey
}

// statesAt returns the state of the keys at each revision of revisions: the fold of the commits up to it.
func (h *history) statesAt(revisions []int64) map[int64]map[string]itemState {
	slices.Sort(revisions)

	states := map[int64]map[string]itemState{}
	state := maps.Clone(h.initial)

	if state == nil {
		state = map[string]itemState{}
	}

	next := 0

	for _, revision := range slices.Compact(revisions) {
		for ; next < len(h.commits) && h.commits[next].revision <= revision; next++ {
			nextCommit := h.commits[next]
			if nextCommit.kind == watch.Deleted {
				delete(state, nextCommit.key)
			} else {
				state[nextCommit.key] = itemState{revision: nextCommit.revision, token: nextCommit.token}
			}
		}

		states[revision] = maps.Clone(state)
	}

	return states
}

// checkDense checks that the revisions of the commits are dense and in order from start+1.
func (h *history) checkDense() []error {
	var errs []error

	previous := h.start

	for _, c := range h.commits {
		if c.revision != previous+1 {
			errs = append(errs, fmt.Errorf(
				"the commit after the revision %d has the revision %d: the revisions are not dense",
				previous,
				c.revision,
			))
		}

		previous = c.revision
	}

	return errs
}

// checkVersions checks the compare-and-swap of each commit against the version of its key before it: no lost update.
func (h *history) checkVersions() []error {
	var errs []error

	byKey := h.versions()

	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		versions := byKey[key]

		for i, c := range versions {
			var before *commit
			if i > 0 && versions[i-1].kind != watch.Deleted {
				before = &versions[i-1]
			}

			switch {
			case c.kind == watch.Added && before != nil:
				errs = append(errs, fmt.Errorf(
					"the revision %d creates %s, which has the version %d",
					c.revision,
					key,
					before.revision,
				))
			case c.kind == watch.Modified && (before == nil || before.token != c.prev):
				errs = append(errs, fmt.Errorf(
					"the revision %d updates %s from the token %q, which is not the version before it: a lost update",
					c.revision,
					key,
					c.prev,
				))
			case c.kind == watch.Deleted && (before == nil || before.token != c.token):
				errs = append(errs, fmt.Errorf(
					"the revision %d deletes %s with the token %q, which is not its last value",
					c.revision,
					key,
					c.token,
				))
			}
		}
	}

	return errs
}

// checkWrites checks the writes of the clients against the commits, and the commits against the writes.
func (h *history) checkWrites() []error {
	var errs []error

	byToken := map[string][]commit{}
	byRevision := map[int64]commit{}

	for _, c := range h.commits {
		byRevision[c.revision] = c
		if c.kind != watch.Deleted {
			byToken[c.token] = append(byToken[c.token], c)
		}
	}

	written := map[string]bool{}
	claimed := map[int64]*op{}

	for i := range h.ops {
		write := &h.ops[i]
		if !write.kind.isWrite() {
			continue
		}

		if write.token != "" {
			written[write.token] = true
		}

		other, claimedBefore := claimed[write.revision]

		switch {
		case claimedBefore && write.outcome == outcomeDone:
			errs = append(errs, fmt.Errorf(
				"the %s of %s by %s and the %s of %s by %s are both done at the revision %d, which is one commit",
				other.kind,
				other.key,
				other.client,
				write.kind,
				write.key,
				write.client,
				write.revision,
			))
		case write.outcome == outcomeDone:
			claimed[write.revision] = write
		}

		errs = append(errs, checkWrite(write, byToken, byRevision)...)
	}

	for _, token := range slices.Sorted(maps.Keys(byToken)) {
		if !written[token] {
			errs = append(errs, fmt.Errorf(
				"the revision %d writes the token %q, which no client wrote",
				byToken[token][0].revision,
				token,
			))
		}
	}

	_, deleteErrs := h.deleteWriters()
	errs = append(errs, deleteErrs...)
	errs = append(errs, h.checkRealTime(byToken)...)

	return errs
}

// checkWrite checks one write against the commits.
func checkWrite(write *op, byToken map[string][]commit, byRevision map[int64]commit) []error {
	var commits []commit
	if write.token != "" {
		commits = byToken[write.token]
	}

	noEffect := write.outcome == outcomeRefused || write.outcome == outcomeUnsent

	switch {
	case len(commits) > 1:
		return []error{fmt.Errorf(
			"the %s of %s with the token %q has %d commits",
			write.kind,
			write.key,
			write.token,
			len(commits),
		)}
	case noEffect && len(commits) > 0:
		return []error{fmt.Errorf(
			"the %s %s of %s with the token %q has the commit %d",
			write.outcome,
			write.kind,
			write.key,
			write.token,
			commits[0].revision,
		)}
	case write.outcome != outcomeDone:
		return nil
	}

	committed, ok := byRevision[write.revision]
	otherWrite := committed.key != write.key || committed.kind != kindOf(write.kind)

	switch {
	case !ok:
		return []error{fmt.Errorf(
			"the %s of %s has the revision %d, which has no commit",
			write.kind,
			write.key,
			write.revision,
		)}
	case otherWrite:
		return []error{fmt.Errorf(
			"the %s of %s has the revision %d, which is a %s of %s",
			write.kind,
			write.key,
			write.revision,
			committed.kind,
			committed.key,
		)}
	case write.token != "" && committed.token != write.token:
		return []error{fmt.Errorf(
			"the %s of %s has the revision %d, whose token %q is not %q",
			write.kind,
			write.key,
			write.revision,
			committed.token,
			write.token,
		)}
	case write.kind != opCreate && write.prev != replaced(committed):
		return []error{fmt.Errorf(
			"the %s of %s at the revision %d replaced the token %q, but its commit replaced %q",
			write.kind,
			write.key,
			write.revision,
			write.prev,
			replaced(committed),
		)}
	default:
		return nil
	}
}

// replaced returns the token of the version that the commit of an update or a delete replaced.
func replaced(committed commit) string {
	if committed.kind == watch.Deleted {
		return committed.token
	}

	return committed.prev
}

// kindOf returns the type of the event of a write.
func kindOf(kind opKind) watch.EventType {
	switch kind {
	case opCreate:
		return watch.Added
	case opDelete:
		return watch.Deleted
	default:
		return watch.Modified
	}
}

// deleteWriters returns the start of the delete of each commit of a delete, and an error for a commit with no delete.
func (h *history) deleteWriters() (map[int64]time.Duration, []error) {
	done := doneWrites(h.ops)
	starts := map[int64]time.Duration{}
	unknown := map[string][]time.Duration{}

	for _, o := range h.ops {
		switch {
		case o.kind == opDelete && o.outcome == outcomeDone:
			starts[o.revision] = o.start
		case o.kind == opDelete && o.outcome == outcomeUnknown:
			unknown[o.key] = append(unknown[o.key], o.start)
		}
	}

	for key := range unknown {
		slices.Sort(unknown[key])
	}

	var errs []error

	for _, c := range h.commits {
		if _, ok := starts[c.revision]; ok || c.kind != watch.Deleted {
			continue
		}

		free := unknown[c.key]
		if len(free) == 0 || done.maxBefore(free[0]) >= c.revision {
			errs = append(errs, fmt.Errorf(
				"the revision %d deletes %s, but no delete of a client can do it: no delete with an unknown outcome "+
					"is free, or each one started after a write of a later revision ended",
				c.revision,
				c.key,
			))

			continue
		}

		starts[c.revision] = free[0]
		unknown[c.key] = free[1:]
	}

	return starts, errs
}

// checkRealTime checks that the revisions of the writes follow their real-time order.
func (h *history) checkRealTime(byToken map[string][]commit) []error {
	var errs []error

	done := doneWrites(h.ops)

	for _, o := range h.ops {
		if !o.kind.isWrite() {
			continue
		}

		revision := o.revision

		switch commits := byToken[o.token]; {
		case o.outcome == outcomeUnknown && o.token != "" && len(commits) == 1:
			revision = commits[0].revision
		case o.outcome != outcomeDone:
			continue
		}

		if before := done.maxBefore(o.start); before >= revision {
			errs = append(errs, fmt.Errorf(
				"the %s of %s at %v has the revision %d, but a write that ended before it started has the revision %d",
				o.kind,
				o.key,
				o.start,
				revision,
				before,
			))
		}
	}

	return errs
}

// writeTimes are the writes that are done, by the time of their end, with the largest revision up to each one.
type writeTimes struct {
	// ends are the ends of the writes, in order.
	ends []time.Duration

	// max is the largest revision of the writes up to each end.
	max []int64
}

// doneWrites returns the writes of ops that are done, in the order of their end.
func doneWrites(ops []op) writeTimes {
	var done []op

	for _, o := range ops {
		if o.kind.isWrite() && o.outcome == outcomeDone {
			done = append(done, o)
		}
	}

	sort.Slice(done, func(i, j int) bool { return done[i].end < done[j].end })

	times := writeTimes{ends: make([]time.Duration, len(done)), max: make([]int64, len(done))}

	var largest int64

	for i, o := range done {
		largest = max(largest, o.revision)
		times.ends[i] = o.end
		times.max[i] = largest
	}

	return times
}

// maxBefore returns the largest revision of the writes that ended before at, or 0.
func (t writeTimes) maxBefore(at time.Duration) int64 {
	firstAfter := sort.Search(len(t.ends), func(i int) bool { return t.ends[i] >= at })
	if firstAfter == 0 {
		return 0
	}

	return t.max[firstAfter-1]
}

// commitStarts are the starts of the writes of the commits, in the order of the revisions.
type commitStarts struct {
	// revisions are the revisions of the commits.
	revisions []int64

	// latest is the latest start of the writes of the commits up to each revision.
	latest []time.Duration

	// writer is the revision of the write of each latest start.
	writer []int64
}

// commitStarts returns the start of the write of each commit: the write with its token, or its delete.
func (h *history) commitStarts() commitStarts {
	byToken := map[string]time.Duration{}

	for _, o := range h.ops {
		if o.kind == opCreate || o.kind == opUpdate {
			byToken[o.token] = o.start
		}
	}

	deletes, _ := h.deleteWriters()

	starts := commitStarts{}
	latest := time.Duration(-1)

	var writer int64

	for _, c := range h.commits {
		at := byToken[c.token]
		if c.kind == watch.Deleted {
			at = deletes[c.revision]
		}

		if at > latest {
			latest = at
			writer = c.revision
		}

		starts.revisions = append(starts.revisions, c.revision)
		starts.latest = append(starts.latest, latest)
		starts.writer = append(starts.writer, writer)
	}

	return starts
}

// latestUpTo returns the latest start of the writes of the commits up to revision and its revision, or -1 for none.
func (s commitStarts) latestUpTo(revision int64) (time.Duration, int64) {
	firstAfter := sort.Search(len(s.revisions), func(i int) bool { return s.revisions[i] > revision })
	if firstAfter == 0 {
		return -1, 0
	}

	return s.latest[firstAfter-1], s.writer[firstAfter-1]
}

// checkWatches checks the sessions of each watch, their starts, and that the last session ends at the last commit.
func (h *history) checkWatches() []error {
	var errs []error

	byRevision := map[int64]commit{}
	for _, c := range h.commits {
		byRevision[c.revision] = c
	}

	for _, name := range slices.Sorted(maps.Keys(h.watches)) {
		sessions := h.watches[name]

		endsAtLastCommit := len(sessions) > 0 && sessions[len(sessions)-1].last() == h.last()
		if !endsAtLastCommit {
			errs = append(errs, fmt.Errorf("the watch %s does not end at the last commit %d", name, h.last()))
		}

		for i, s := range sessions {
			if i > 0 && s.relisted && h.resumable[name] {
				errs = append(errs, fmt.Errorf(
					"the watch %s listed again at the revision %d: it skips %d commits, but it must resume at its last revision",
					name,
					s.start,
					s.start-sessions[i-1].last(),
				))
			}

			if i > 0 && !s.relisted {
				if last := sessions[i-1].last(); s.start != last {
					errs = append(errs, fmt.Errorf("the watch %s resumes at %d after the revision %d", name, s.start, last))
				}
			}

			if s.start < h.start {
				errs = append(errs, fmt.Errorf("the watch %s starts at %d, before the run", name, s.start))
			}

			errs = append(errs, checkSession(name, s, byRevision)...)
		}
	}

	return errs
}

// last returns the revision of the last event of the session, or its start.
func (s session) last() int64 {
	if len(s.events) > 0 {
		return s.events[len(s.events)-1].revision
	}

	return s.start
}

// checkSession checks the events of one session: each revision after its start, once, in order, as the commits are.
func checkSession(name string, watchSession session, byRevision map[int64]commit) []error {
	var errs []error

	for j, event := range watchSession.events {
		want := watchSession.start + 1 + int64(j)

		committed, ok := byRevision[event.revision]
		otherWrite := committed.kind != event.kind || committed.key != event.key || committed.token != event.token

		switch {
		case event.revision != want:
			return append(errs, fmt.Errorf("the watch %s sends the revision %d where %d must be", name, event.revision, want))
		case !ok:
			errs = append(errs, fmt.Errorf("the watch %s sends the revision %d, which has no commit", name, event.revision))
		case otherWrite:
			errs = append(errs, fmt.Errorf(
				"the watch %s sends %s %s %q at %d, where the commit is %s %s %q",
				name,
				event.kind,
				event.key,
				event.token,
				event.revision,
				committed.kind,
				committed.key,
				committed.token,
			))
		}
	}

	return errs
}

// checkReads checks the result of each done read, then the order of the consistent reads and of the refused writes.
func (h *history) checkReads() []error {
	var (
		errs       []error
		consistent []*op
		revisions  []int64
	)

	for _, o := range h.ops {
		if o.kind == opList && o.outcome == outcomeDone {
			revisions = append(revisions, o.revision)
		}
	}

	versions := h.versions()
	states := h.statesAt(revisions)

	for i := range h.ops {
		operation := &h.ops[i]
		if operation.kind.isWrite() && operation.outcome == outcomeRefused {
			consistent = append(consistent, operation)

			continue
		}

		if operation.outcome != outcomeDone || operation.kind.isWrite() {
			continue
		}

		var err error

		switch {
		case operation.kind == opList && !sorted(operation.keys):
			err = fmt.Errorf(
				"the %s list of %s at the revision %d has a key twice, or keys out of order: %v",
				operation.mode,
				operation.client,
				operation.revision,
				operation.keys,
			)
		case operation.kind == opGet:
			if _, ok := place(operation, versions[operation.key], h.start); !ok {
				err = fmt.Errorf(
					"the %s get of %s %s has the version %v (found %t), which the key never has in the run",
					operation.mode,
					operation.client,
					operation.key,
					operation.item,
					operation.found,
				)
			}
		case operation.revision < h.start:
			err = fmt.Errorf(
				"the %s list of %s has the revision %d, before the run",
				operation.mode,
				operation.client,
				operation.revision,
			)
		case operation.mode == readExact && operation.revision != operation.requested:
			err = fmt.Errorf(
				"the exact list of %s at %d has the revision %d",
				operation.client,
				operation.requested,
				operation.revision,
			)
		case !maps.Equal(states[operation.revision], operation.items):
			err = fmt.Errorf(
				"the %s list of %s at the revision %d is not the fold of the commits up to it: %s",
				operation.mode,
				operation.client,
				operation.revision,
				diff(states[operation.revision], operation.items),
			)
		}

		switch {
		case err != nil:
			errs = append(errs, err)
		case operation.mode == readConsistent:
			consistent = append(consistent, operation)
		}
	}

	return append(errs, h.checkConsistentReads(consistent, versions)...)
}

// checkConsistentReads checks that the consistent reads are linearizable: it places each one, in the order of starts.
func (h *history) checkConsistentReads(reads []*op, versions map[string][]commit) []error {
	var errs []error

	done := doneWrites(h.ops)
	starts := h.commitStarts()

	sort.SliceStable(reads, func(i, j int) bool { return reads[i].start < reads[j].start })

	ended := &placedReads{}
	floor := h.start
	floorOf := ""

	for _, r := range reads {
		for ended.Len() > 0 && (*ended)[0].end < r.start {
			if popped, ok := heap.Pop(ended).(placedRead); ok && popped.revision > floor {
				floor = popped.revision
				floorOf = popped.client
			}
		}

		written := done.maxBefore(r.start)

		revision, ok := place(r, versions[r.key], max(floor, written))

		switch started, writer := starts.latestUpTo(revision); {
		case !ok && r.kind.isWrite():
			errs = append(errs, refusedWrite(r, max(floor, written)))

			continue
		case !ok:
			errs = append(errs, staleRead(r, written, floor, floorOf))

			continue
		case started >= r.end && r.kind.isWrite():
			errs = append(errs, fmt.Errorf(
				"the refused %s of %s by %s from %v to %v (%s) has its state first at the revision %d, after the "+
					"write of the revision %d, which started at %v, after the refusal ended",
				r.kind,
				r.key,
				r.client,
				r.start,
				r.end,
				r.err,
				revision,
				writer,
				started,
			))

			continue
		case started >= r.end:
			errs = append(errs, fmt.Errorf(
				"the consistent %s of %s %s from %v to %v is at the revision %d: it has the write of the revision %d, "+
					"which started at %v, after the read ended",
				r.kind,
				r.client,
				r.key,
				r.start,
				r.end,
				revision,
				writer,
				started,
			))

			continue
		}

		heap.Push(ended, placedRead{
			end:      r.end,
			revision: revision,
			client:   r.client,
		})
	}

	return errs
}

// sorted reports whether each key of a list comes after the key before it: no key twice, and the order of the keys.
func sorted(keys []string) bool {
	for i := 1; i < len(keys); i++ {
		if keys[i] <= keys[i-1] {
			return false
		}
	}

	return true
}

// refusedWrite returns the error of a refused write whose key has the reported state at no revision of its time.
func refusedWrite(refused *op, lower int64) error {
	state := "no object"
	if refused.kind == opCreate {
		state = "an object"
	}

	return fmt.Errorf(
		"the refused %s of %s by %s from %v to %v (%s) reports %s, but the key has %s at no revision from %d that its "+
			"time allows",
		refused.kind,
		refused.key,
		refused.client,
		refused.start,
		refused.end,
		refused.err,
		state,
		state,
		lower,
	)
}

// staleRead returns the error of a consistent read whose result is older than a write or a read before it.
func staleRead(read *op, written, floor int64, floorOf string) error {
	result := fmt.Sprintf("the revision %d", read.revision)
	if read.kind == opGet {
		result = fmt.Sprintf("the version %v (found %t)", read.item, read.found)
	}

	if written >= floor {
		return fmt.Errorf(
			"the consistent %s of %s %s at %v has %s, but a write that ended before it started has the revision %d: a "+
				"stale read",
			read.kind,
			read.client,
			read.key,
			read.start,
			result,
			written,
		)
	}

	return fmt.Errorf(
		"the consistent %s of %s %s at %v has %s, but a consistent read of %s that ended before it started is at the "+
			"revision %d: a read went back in time",
		read.kind,
		read.client,
		read.key,
		read.start,
		result,
		floorOf,
		floor,
	)
}

// placedRead is a consistent read with its place, for the reads that start later.
type placedRead struct {
	// end is the end of the read.
	end time.Duration

	// revision is the place of the read.
	revision int64

	// client is the client of the read.
	client string
}

// placedReads is a heap of placed reads by their end.
type placedReads []placedRead

// Len implements heap.Interface.
func (p placedReads) Len() int { return len(p) }

// Less implements heap.Interface: the read that ends first comes first.
func (p placedReads) Less(i, j int) bool { return p[i].end < p[j].end }

// Swap implements heap.Interface.
func (p placedReads) Swap(i, j int) { p[i], p[j] = p[j], p[i] }

// Push implements heap.Interface.
func (p *placedReads) Push(item any) {
	if read, ok := item.(placedRead); ok {
		*p = append(*p, read)
	}
}

// Pop implements heap.Interface.
func (p *placedReads) Pop() any {
	old := *p
	last := old[len(old)-1]
	*p = old[:len(old)-1]

	return last
}

// noEnd is a revision after each revision of a run.
const noEnd = int64(1) << 62

// place returns the smallest revision from lower at which the result of a read is the state, if one exists.
func place(read *op, versions []commit, lower int64) (int64, bool) {
	if read.kind == opList {
		return read.revision, read.revision >= lower
	}

	for _, span := range spans(read, versions) {
		if at := max(span[0], lower); at < span[1] {
			return at, true
		}
	}

	return 0, false
}

// spans returns the ranges of the revisions at which the key of a read has its result: pairs of a first and an end.
func spans(read *op, versions []commit) [][2]int64 {
	switch {
	case read.kind == opCreate:
		return presentSpans(versions)
	case read.kind.isWrite():
		return spans(&op{kind: opGet}, versions)
	}

	var spans [][2]int64

	if !read.found {
		first := noEnd
		if len(versions) > 0 {
			first = versions[0].revision
		}

		spans = append(spans, [2]int64{0, first})
	}

	for i, c := range versions {
		next := noEnd
		if i+1 < len(versions) {
			next = versions[i+1].revision
		}

		foundVersion := c.kind != watch.Deleted && c.revision == read.item.revision && c.token == read.item.token

		switch {
		case !read.found && c.kind == watch.Deleted:
			spans = append(spans, [2]int64{c.revision, next})
		case read.found && foundVersion:
			spans = append(spans, [2]int64{c.revision, next})
		}
	}

	return spans
}

// presentSpans returns the ranges of the revisions at which the key has an object, in order.
func presentSpans(versions []commit) [][2]int64 {
	var spans [][2]int64

	for i, c := range versions {
		if c.kind == watch.Deleted {
			continue
		}

		next := noEnd
		if i+1 < len(versions) {
			next = versions[i+1].revision
		}

		spans = append(spans, [2]int64{c.revision, next})
	}

	return spans
}

// diff describes the difference of two states, with at most five keys.
func diff(want, got map[string]itemState) string {
	var parts []string

	for _, key := range slices.Sorted(maps.Keys(want)) {
		if gotState, ok := got[key]; !ok || gotState != want[key] {
			parts = append(parts, fmt.Sprintf("%s: want %v, got %v", key, want[key], got[key]))
		}
	}

	for _, key := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[key]; !ok {
			parts = append(parts, fmt.Sprintf("%s: want none, got %v", key, got[key]))
		}
	}

	if len(parts) > 5 {
		parts = append(parts[:5], fmt.Sprintf("%d more", len(parts)-5))
	}

	return fmt.Sprint(parts)
}

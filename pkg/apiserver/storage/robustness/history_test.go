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

// The history of a run, and its checks. Each value that a client writes has a token, so a check finds the write of
// each commit. An update also has the token of the version that it replaced (prev). A delete has the last value, thus
// its token. The reference watch gives the commits in the order of their revisions.

// maxErrors is the largest number of errors that one check reports.
const maxErrors = 20

// commit is one write that the database committed: an event of the reference watch, at its revision.
type commit struct {
	revision int64
	kind     watch.EventType
	key      string

	// token is the token of the value of the write. For a delete, it is the token of the last value.
	token string

	// prev is the token of the version that an update replaced. It is empty for a create and a delete.
	prev string
}

// itemState is the version of a key in a read: the mod revision and the token of its value.
type itemState struct {
	revision int64
	token    string
}

// opKind is the kind of an operation of a client.
type opKind int

// The kinds of operations.
const (
	opCreate opKind = iota
	opUpdate
	opDelete
	opGet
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

// outcome is the result of an operation: done, refused with no write, or unknown, as after a timeout. A read that
// failed is refused.
type outcome int

// The outcomes of an operation.
const (
	outcomeDone outcome = iota
	outcomeRefused
	outcomeUnknown
)

// readMode is the guarantee of a read.
type readMode int

// The modes of a read. A consistent read is at the current revision, and it must be linearizable. A cached read is
// at any revision of the run, such as a read of the watch cache with the resourceVersion 0. An exact read is a list at
// the revision of the request.
const (
	readConsistent readMode = iota
	readCached
	readExact
)

// String returns the name of the mode.
func (m readMode) String() string {
	return [...]string{"consistent", "cached", "exact"}[m]
}

// op is one operation of a client, with its times from the start of the run.
type op struct {
	client     string
	kind       opKind
	key        string
	start, end time.Duration
	outcome    outcome

	// token is the token of the value of a create or an update.
	token string

	// revision is the revision of a write that is done, or the revision of a list.
	revision int64

	// prev is the token of the version that a done update or a done delete replaced. An update returns the token of
	// that version in its object, and a delete returns that version.
	prev string

	// mode is the guarantee of a read, and requested is the revision that an exact read asks for.
	mode      readMode
	requested int64

	// items is the result of a list: the version of each key, and keys are its keys in the order of the list. found
	// and item are the result of a get.
	items map[string]itemState
	keys  []string
	found bool
	item  itemState

	// path names the read for the report, such as "store get".
	path string

	// err is the error of an operation that failed, for the report.
	err string
}

// session is a part of a watch: the events from the revision start, until the watch ended or the run ended. A watch
// that resumes after an error starts a new session at its last revision. relisted tells that the client listed
// again before the session, so the session does not continue the session before it.
type session struct {
	start    int64
	events   []commit
	relisted bool
}

// history is the record of a run.
type history struct {
	// start is the revision before the run, and initial is the state then.
	start   int64
	initial map[string]itemState

	// commits are the writes of the database in the order of their revisions.
	commits []commit

	// ops are the operations of the clients.
	ops []op

	// watches are the sessions of each watch, by the name of the watch. resumable names the watches that must never
	// list again: a watch of the store resumes at its last revision.
	watches   map[string][]session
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
		byKey[key] = append(byKey[key], commit{revision: item.revision, kind: watch.Added, key: key, token: item.token})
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
			c := h.commits[next]
			if c.kind == watch.Deleted {
				delete(state, c.key)
			} else {
				state[c.key] = itemState{revision: c.revision, token: c.token}
			}
		}

		states[revision] = maps.Clone(state)
	}

	return states
}

// checkDense checks that the revisions of the commits are dense, in order, from start+1. It reports each gap and each
// revision out of order once.
func (h *history) checkDense() []error {
	var errs []error

	previous := h.start

	for _, c := range h.commits {
		if c.revision != previous+1 {
			errs = append(errs, fmt.Errorf("the commit after the revision %d has the revision %d: the revisions are "+
				"not dense", previous, c.revision))
		}

		previous = c.revision
	}

	return errs
}

// checkVersions checks the compare-and-swap of each commit: a create of a key with no object, an update of the version
// before it, and a delete with the last value of the key. Thus no update is lost.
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
				errs = append(errs, fmt.Errorf("the revision %d creates %s, which has the version %d", c.revision, key,
					before.revision))
			case c.kind == watch.Modified && (before == nil || before.token != c.prev):
				errs = append(errs, fmt.Errorf("the revision %d updates %s from the token %q, which is not the "+
					"version before it: a lost update", c.revision, key, c.prev))
			case c.kind == watch.Deleted && (before == nil || before.token != c.token):
				errs = append(errs, fmt.Errorf("the revision %d deletes %s with the token %q, which is not its last "+
					"value", c.revision, key, c.token))
			}
		}
	}

	return errs
}

// checkWrites checks the writes of the clients against the commits:
//   - a done write has the commit of its revision, with its key, kind and token, and the version that it replaced;
//   - no two done writes have one revision, also two deletes with no token;
//   - a refused write has no commit, and a write with an unknown outcome has at most one;
//   - each commit is the write of a client: a create or an update with its token, or a delete;
//   - the commits are in the real-time order of the writes: a write that ended before another started has an earlier
//     revision. A write with an unknown outcome can commit after it ended: it has only the lower bound.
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
		o := &h.ops[i]
		if !o.kind.isWrite() {
			continue
		}

		if o.token != "" {
			written[o.token] = true
		}

		if other, ok := claimed[o.revision]; ok && o.outcome == outcomeDone {
			errs = append(errs, fmt.Errorf("the %s of %s by %s and the %s of %s by %s are both done at the revision "+
				"%d, which is one commit", other.kind, other.key, other.client, o.kind, o.key, o.client, o.revision))
		} else if o.outcome == outcomeDone {
			claimed[o.revision] = o
		}

		errs = append(errs, checkWrite(o, byToken, byRevision)...)
	}

	for _, token := range slices.Sorted(maps.Keys(byToken)) {
		if !written[token] {
			errs = append(errs, fmt.Errorf("the revision %d writes the token %q, which no client wrote",
				byToken[token][0].revision, token))
		}
	}

	_, deleteErrs := h.deleteWriters()
	errs = append(errs, deleteErrs...)
	errs = append(errs, h.checkRealTime(byToken)...)

	return errs
}

// checkWrite checks one write against the commits.
func checkWrite(o *op, byToken map[string][]commit, byRevision map[int64]commit) []error {
	var commits []commit
	if o.token != "" {
		commits = byToken[o.token]
	}

	switch {
	case len(commits) > 1:
		return []error{fmt.Errorf("the %s of %s with the token %q has %d commits", o.kind, o.key, o.token,
			len(commits))}
	case o.outcome == outcomeRefused && len(commits) > 0:
		return []error{fmt.Errorf("the refused %s of %s with the token %q has the commit %d", o.kind, o.key, o.token,
			commits[0].revision)}
	case o.outcome != outcomeDone:
		return nil
	}

	c, ok := byRevision[o.revision]

	switch {
	case !ok:
		return []error{fmt.Errorf("the %s of %s has the revision %d, which has no commit", o.kind, o.key, o.revision)}
	case c.key != o.key || c.kind != kindOf(o.kind):
		return []error{fmt.Errorf("the %s of %s has the revision %d, which is a %s of %s", o.kind, o.key, o.revision,
			c.kind, c.key)}
	case o.token != "" && c.token != o.token:
		return []error{fmt.Errorf("the %s of %s has the revision %d, whose token %q is not %q", o.kind, o.key,
			o.revision, c.token, o.token)}
	case o.kind != opCreate && o.prev != replaced(c):
		return []error{fmt.Errorf("the %s of %s at the revision %d replaced the token %q, but its commit replaced %q",
			o.kind, o.key, o.revision, o.prev, replaced(c))}
	default:
		return nil
	}
}

// replaced returns the token of the version that the commit of an update or a delete replaced.
func replaced(c commit) string {
	if c.kind == watch.Deleted {
		return c.token
	}

	return c.prev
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

// deleteWriters matches each commit of a delete with the delete that did it. It returns the start of that
// delete for each commit, and an error for each commit with no delete. A done delete has the revision of its commit.
// A delete with an unknown outcome can do one commit of its key, after each write that ended before the delete
// started. The commits of a key take, in order, the free unknown delete with the earliest start. An earlier start can
// do each commit of a later start, so the match finds a delete when one exists.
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
			errs = append(errs, fmt.Errorf("the revision %d deletes %s, but no delete of a client can do it: no "+
				"delete with an unknown outcome is free, or each one started after a write of a later revision ended",
				c.revision, c.key))

			continue
		}

		starts[c.revision], unknown[c.key] = free[0], free[1:]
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
			errs = append(errs, fmt.Errorf("the %s of %s at %v has the revision %d, but a write that ended before it "+
				"started has the revision %d", o.kind, o.key, o.start, revision, before))
		}
	}

	return errs
}

// writeTimes are the writes that are done, by the time of their end, with the largest revision up to each one.
type writeTimes struct {
	ends []time.Duration
	max  []int64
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

	t := writeTimes{ends: make([]time.Duration, len(done)), max: make([]int64, len(done))}

	var largest int64

	for i, o := range done {
		largest = max(largest, o.revision)
		t.ends[i], t.max[i] = o.end, largest
	}

	return t
}

// maxBefore returns the largest revision of the writes that ended before at, or 0.
func (t writeTimes) maxBefore(at time.Duration) int64 {
	i := sort.Search(len(t.ends), func(i int) bool { return t.ends[i] >= at })
	if i == 0 {
		return 0
	}

	return t.max[i-1]
}

// commitStarts are the starts of the writes of the commits, in the order of the revisions. latest[i] is the latest
// start of the writes of the commits up to revisions[i], and writer[i] is the revision of that write.
type commitStarts struct {
	revisions []int64
	latest    []time.Duration
	writer    []int64
}

// commitStarts returns the starts of the writes of the commits. The start of a commit of a create or an update is the
// start of the write with its token. The start of a commit of a delete is the start of its delete: see deleteWriters.
func (h *history) commitStarts() commitStarts {
	byToken := map[string]time.Duration{}

	for _, o := range h.ops {
		if o.kind == opCreate || o.kind == opUpdate {
			byToken[o.token] = o.start
		}
	}

	deletes, _ := h.deleteWriters()

	s := commitStarts{}
	latest, writer := time.Duration(-1), int64(0)

	for _, c := range h.commits {
		at := byToken[c.token]
		if c.kind == watch.Deleted {
			at = deletes[c.revision]
		}

		if at > latest {
			latest, writer = at, c.revision
		}

		s.revisions = append(s.revisions, c.revision)
		s.latest = append(s.latest, latest)
		s.writer = append(s.writer, writer)
	}

	return s
}

// latestUpTo returns the latest start of the writes of the commits up to revision, and the revision of that write. It
// returns -1 for no commit.
func (s commitStarts) latestUpTo(revision int64) (time.Duration, int64) {
	i := sort.Search(len(s.revisions), func(i int) bool { return s.revisions[i] > revision })
	if i == 0 {
		return -1, 0
	}

	return s.latest[i-1], s.writer[i-1]
}

// checkWatches checks each session of each watch: the events after its start, each revision once, in order, as the
// commits are. A watch that resumes starts its next session at its last revision, unless it listed again. A watch
// that skips commits when it lists again is exact only within each session, so a resumable watch must never list
// again. The last session of each watch has the last commit.
func (h *history) checkWatches() []error {
	var errs []error

	byRevision := map[int64]commit{}
	for _, c := range h.commits {
		byRevision[c.revision] = c
	}

	for _, name := range slices.Sorted(maps.Keys(h.watches)) {
		sessions := h.watches[name]

		if n := len(sessions); n == 0 || sessions[n-1].last() != h.last() {
			errs = append(errs, fmt.Errorf("the watch %s does not end at the last commit %d", name, h.last()))
		}

		for i, s := range sessions {
			if i > 0 && s.relisted && h.resumable[name] {
				errs = append(errs, fmt.Errorf("the watch %s listed again at the revision %d: it skips %d commits, "+
					"but it must resume at its last revision", name, s.start, s.start-sessions[i-1].last()))
			}

			if i > 0 && !s.relisted {
				if last := sessions[i-1].last(); s.start != last {
					errs = append(errs, fmt.Errorf("the watch %s resumes at %d after the revision %d", name, s.start,
						last))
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
	if n := len(s.events); n > 0 {
		return s.events[n-1].revision
	}

	return s.start
}

// checkSession checks the events of one session: each revision after its start, once, in order, as the commits are.
func checkSession(name string, s session, byRevision map[int64]commit) []error {
	var errs []error

	for j, e := range s.events {
		want := s.start + 1 + int64(j)

		c, ok := byRevision[e.revision]

		switch {
		case e.revision != want:
			return append(errs, fmt.Errorf("the watch %s sends the revision %d where %d must be", name, e.revision,
				want))
		case !ok:
			errs = append(errs, fmt.Errorf("the watch %s sends the revision %d, which has no commit", name,
				e.revision))
		case c.kind != e.kind || c.key != e.key || c.token != e.token:
			errs = append(errs, fmt.Errorf("the watch %s sends %s %s %q at %d, where the commit is %s %s %q",
				name, e.kind, e.key, e.token, e.revision, c.kind, c.key, c.token))
		}
	}

	return errs
}

// checkReads checks the result of each read that is done, then the order of the consistent reads and of the refused
// writes. A list has each key once, in the order of the keys, and equals the fold of the commits up to its revision.
// An exact list has the revision of its request. A get has a version of its key, or no object, at a revision of the
// run. A refused create reports an object, and a refused update or delete no object: the check places it as a
// consistent read.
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
		o := &h.ops[i]
		if o.kind.isWrite() && o.outcome == outcomeRefused {
			consistent = append(consistent, o)

			continue
		}

		if o.outcome != outcomeDone || o.kind.isWrite() {
			continue
		}

		var err error

		switch {
		case o.kind == opList && !sorted(o.keys):
			err = fmt.Errorf("the %s list of %s at the revision %d has a key twice, or keys out of order: %v",
				o.mode, o.client, o.revision, o.keys)
		case o.kind == opGet:
			if _, ok := place(o, versions[o.key], h.start); !ok {
				err = fmt.Errorf("the %s get of %s %s has the version %v (found %t), which the key never has in the "+
					"run", o.mode, o.client, o.key, o.item, o.found)
			}
		case o.revision < h.start:
			err = fmt.Errorf("the %s list of %s has the revision %d, before the run", o.mode, o.client, o.revision)
		case o.mode == readExact && o.revision != o.requested:
			err = fmt.Errorf("the exact list of %s at %d has the revision %d", o.client, o.requested, o.revision)
		case !maps.Equal(states[o.revision], o.items):
			err = fmt.Errorf("the %s list of %s at the revision %d is not the fold of the commits up to it: %s",
				o.mode, o.client, o.revision, diff(states[o.revision], o.items))
		}

		switch {
		case err != nil:
			errs = append(errs, err)
		case o.mode == readConsistent:
			consistent = append(consistent, o)
		}
	}

	return append(errs, h.checkConsistentReads(consistent, versions)...)
}

// checkConsistentReads checks that the consistent reads are linearizable. The revisions order the writes, so the
// check places each read at a revision between two commits. That revision is:
//   - a revision of the result of the read;
//   - at least the revision of each write that ended before the read started;
//   - at least the place of each consistent read that ended before the read started;
//   - before the revision of each write that started after the read ended.
//
// The check takes the reads in the order of their starts, and places each one at the smallest such revision. A
// smaller place never stops a later read, so the check finds a place for each read when the reads have places.
func (h *history) checkConsistentReads(reads []*op, versions map[string][]commit) []error {
	var errs []error

	done := doneWrites(h.ops)
	starts := h.commitStarts()

	sort.SliceStable(reads, func(i, j int) bool { return reads[i].start < reads[j].start })

	ended := &placedReads{}
	floor, floorOf := h.start, ""

	for _, r := range reads {
		for ended.Len() > 0 && (*ended)[0].end < r.start {
			if p, ok := heap.Pop(ended).(placedRead); ok && p.revision > floor {
				floor, floorOf = p.revision, p.client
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
			errs = append(errs, fmt.Errorf("the refused %s of %s by %s from %v to %v (%s) has its state first at the "+
				"revision %d, after the write of the revision %d, which started at %v, after the refusal ended",
				r.kind, r.key, r.client, r.start, r.end, r.err, revision, writer, started))

			continue
		case started >= r.end:
			errs = append(errs, fmt.Errorf("the consistent %s of %s %s from %v to %v is at the revision %d: it has "+
				"the write of the revision %d, which started at %v, after the read ended", r.kind, r.client, r.key,
				r.start, r.end, revision, writer, started))

			continue
		}

		heap.Push(ended, placedRead{end: r.end, revision: revision, client: r.client})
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

// refusedWrite returns the error of a refused write with no place: its key does not have the state that the refusal
// reports at a revision that its time allows.
func refusedWrite(r *op, lower int64) error {
	state := "no object"
	if r.kind == opCreate {
		state = "an object"
	}

	return fmt.Errorf("the refused %s of %s by %s from %v to %v (%s) reports %s, but the key has %s at no revision "+
		"from %d that its time allows", r.kind, r.key, r.client, r.start, r.end, r.err, state, state, lower)
}

// staleRead returns the error of a consistent read with no place: its result is older than a write or a read before
// it.
func staleRead(r *op, written, floor int64, floorOf string) error {
	result := fmt.Sprintf("the revision %d", r.revision)
	if r.kind == opGet {
		result = fmt.Sprintf("the version %v (found %t)", r.item, r.found)
	}

	if written >= floor {
		return fmt.Errorf("the consistent %s of %s %s at %v has %s, but a write that ended before it started has the "+
			"revision %d: a stale read", r.kind, r.client, r.key, r.start, result, written)
	}

	return fmt.Errorf("the consistent %s of %s %s at %v has %s, but a consistent read of %s that ended before it "+
		"started is at the revision %d: a read went back in time", r.kind, r.client, r.key, r.start, result, floorOf,
		floor)
}

// placedRead is a consistent read with its place, for the reads that start later.
type placedRead struct {
	end      time.Duration
	revision int64
	client   string
}

// placedReads is a heap of placed reads by their end.
type placedReads []placedRead

func (p placedReads) Len() int           { return len(p) }
func (p placedReads) Less(i, j int) bool { return p[i].end < p[j].end }
func (p placedReads) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }

// Push implements heap.Interface.
func (p *placedReads) Push(x any) {
	if r, ok := x.(placedRead); ok {
		*p = append(*p, r)
	}
}

// Pop implements heap.Interface.
func (p *placedReads) Pop() any {
	old := *p
	r := old[len(old)-1]
	*p = old[:len(old)-1]

	return r
}

// noEnd is a revision after each revision of a run.
const noEnd = int64(1) << 62

// place returns the smallest revision at or after lower at which the result of a read is the state, and reports
// whether one exists. A list has its own revision. A get has the revisions of its result: see spans.
func place(r *op, versions []commit, lower int64) (int64, bool) {
	if r.kind == opList {
		return r.revision, r.revision >= lower
	}

	for _, span := range spans(r, versions) {
		if at := max(span[0], lower); at < span[1] {
			return at, true
		}
	}

	return 0, false
}

// spans returns the revisions at which the key of a get has the result of the get, in order. Each pair has a first
// revision and the revision after the last one. A get that found an object has the revisions of that version of the
// key: from its commit to the next commit of the key. A get with no object has the revisions before the first version,
// and from each delete to the next commit of the key. A refused create has the revisions of each version, and a
// refused update or delete the revisions with no object.
func spans(r *op, versions []commit) [][2]int64 {
	switch {
	case r.kind == opCreate:
		return presentSpans(versions)
	case r.kind.isWrite():
		return spans(&op{kind: opGet}, versions)
	}

	var spans [][2]int64

	if !r.found {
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

		switch {
		case !r.found && c.kind == watch.Deleted:
			spans = append(spans, [2]int64{c.revision, next})
		case r.found && c.kind != watch.Deleted && c.revision == r.item.revision && c.token == r.item.token:
			spans = append(spans, [2]int64{c.revision, next})
		}
	}

	return spans
}

// presentSpans returns the revisions at which the key has an object, in order: from each version to the next commit of
// the key.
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
		if g, ok := got[key]; !ok || g != want[key] {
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

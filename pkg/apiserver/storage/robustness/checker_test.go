package robustness

import (
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/watch"
)

// The specs of the checks of a history. They need no MongoDB, so they run in make test. Each spec changes one fact of
// a correct history, and the checks must find it.

// The keys of the histories of the specs.
const (
	keyA = "/pods/ns/a"
	keyB = "/pods/ns/b"
)

// ms returns a time of a history in milliseconds.
func ms(n int) time.Duration {
	return time.Duration(n) * time.Millisecond
}

// The indexes of the operations of validHistory.
const (
	updateA = iota
	createB
	refusedCreateA
	deleteA
	unknownUpdateB
	consistentList
	absentGetA
	cachedList
	exactList
	consistentGetB
)

// validHistory returns a correct history. Two writers update a, create b, delete a and update b. A create of a is
// refused, and the outcome of the update of b is unknown. Two readers list and get, and two watches record the
// commits: the watch of the cache lists again once.
func validHistory() *history {
	commits := []commit{
		{revision: 11, kind: watch.Modified, key: keyA, token: "a1", prev: "a0"},
		{revision: 12, kind: watch.Added, key: keyB, token: "b1"},
		{revision: 13, kind: watch.Deleted, key: keyA, token: "a1"},
		{revision: 14, kind: watch.Modified, key: keyB, token: "b2", prev: "b1"},
	}

	return &history{
		start:   10,
		initial: map[string]itemState{keyA: {revision: 10, token: "a0"}},
		commits: slices.Clone(commits),
		ops: []op{
			updateA: {client: "w1", kind: opUpdate, key: keyA, start: ms(1000), end: ms(2000), token: "a1",
				revision: 11},
			createB: {client: "w2", kind: opCreate, key: keyB, start: ms(1500), end: ms(2500), token: "b1",
				revision: 12},
			refusedCreateA: {client: "w3", kind: opCreate, key: keyA, start: ms(2100), end: ms(2200), token: "a9",
				outcome: outcomeRefused},
			deleteA: {client: "w1", kind: opDelete, key: keyA, start: ms(3000), end: ms(4000), revision: 13},
			unknownUpdateB: {client: "w2", kind: opUpdate, key: keyB, start: ms(3500), end: ms(5000), token: "b2",
				outcome: outcomeUnknown},
			consistentList: {client: "r1", kind: opList, start: ms(2600), end: ms(2700), revision: 12,
				items: map[string]itemState{keyA: {revision: 11, token: "a1"}, keyB: {revision: 12, token: "b1"}},
				keys:  []string{keyA, keyB}},
			absentGetA: {client: "r1", kind: opGet, key: keyA, start: ms(4500), end: ms(4600)},
			cachedList: {client: "r2", kind: opList, mode: readCached, start: ms(500), end: ms(600), revision: 10,
				items: map[string]itemState{keyA: {revision: 10, token: "a0"}}, keys: []string{keyA}},
			exactList: {client: "r2", kind: opList, mode: readExact, start: ms(3000), end: ms(3100), requested: 11,
				revision: 11, items: map[string]itemState{keyA: {revision: 11, token: "a1"}}, keys: []string{keyA}},
			consistentGetB: {client: "r2", kind: opGet, key: keyB, start: ms(5500), end: ms(5600), found: true,
				item: itemState{revision: 14, token: "b2"}},
		},
		watches: map[string][]session{
			"store": {
				{start: 10, events: slices.Clone(commits[0:2])},
				{start: 12, events: slices.Clone(commits[2:4])},
			},
			"cache": {
				{start: 10, events: slices.Clone(commits[0:1])},
				{start: 13, relisted: true, events: slices.Clone(commits[3:4])},
			},
		},
		resumable: map[string]bool{"store": true},
	}
}

var _ = Describe("The checks of a history", func() {
	It("find no error in a correct history", func() {
		Expect(validHistory().check()).To(BeEmpty())
	})

	DescribeTable("find each error of a history",
		func(change func(h *history), want string) {
			h := validHistory()
			change(h)

			Expect(h.check()).To(ContainElement(MatchError(ContainSubstring(want))))
		},
		Entry("a gap in the revisions", func(h *history) {
			h.commits = slices.Delete(h.commits, 1, 2)
		}, "the revisions are not dense"),
		Entry("a watch that sends a revision twice", func(h *history) {
			h.watches["store"][0].events = append(h.watches["store"][0].events, h.commits[1])
		}, "the watch store sends the revision 12 where 13 must be"),
		Entry("a watch that sends the revisions out of order", func(h *history) {
			events := h.watches["store"][0].events
			events[0], events[1] = events[1], events[0]
		}, "the watch store sends the revision 12 where 11 must be"),
		Entry("a watch that skips a revision", func(h *history) {
			h.watches["store"][1].events = h.watches["store"][1].events[1:]
		}, "the watch store sends the revision 14 where 13 must be"),
		Entry("a watch that resumes after its last revision", func(h *history) {
			h.watches["store"][1] = session{start: 13, events: h.watches["store"][1].events[1:]}
		}, "the watch store resumes at 13 after the revision 12"),
		Entry("a watch that ends before the last commit", func(h *history) {
			h.watches["cache"][1].events = nil
		}, "the watch cache does not end at the last commit 14"),
		Entry("a watch that sends another value", func(h *history) {
			h.watches["cache"][1].events[0].token = "b3"
		}, `the watch cache sends MODIFIED /pods/ns/b "b3" at 14`),
		Entry("a lost update", func(h *history) {
			h.commits[3].prev = "b0"
		}, "a lost update"),
		Entry("a delete with an older value", func(h *history) {
			h.commits[2].token = "a0"
		}, "which is not its last value"),
		Entry("a create of a key with an object", func(h *history) {
			h.commits[1] = commit{revision: 12, kind: watch.Added, key: keyA, token: "b1"}
		}, "the revision 12 creates /pods/ns/a, which has the version 11"),
		Entry("a commit that no client wrote", func(h *history) {
			h.commits[3].token = "x1"
		}, `writes the token "x1", which no client wrote`),
		Entry("a write with two commits", func(h *history) {
			h.commits[3].token = "b1"
		}, `with the token "b1" has 2 commits`),
		Entry("two deletes that are done at the revision of one delete", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opDelete, key: keyA, start: ms(3100), end: ms(3900),
				revision: 13})
		}, "the delete of /pods/ns/a by w1 and the delete of /pods/ns/a by w4 are both done at the revision 13"),
		Entry("a refused write with a commit", func(h *history) {
			h.ops[unknownUpdateB].outcome = outcomeRefused
		}, `the refused update of /pods/ns/b with the token "b2" has the commit 14`),
		Entry("a write that is done at the revision of another write", func(h *history) {
			h.ops[updateA].revision = 12
		}, "the update of /pods/ns/a has the revision 12, which is a ADDED of /pods/ns/b"),
		Entry("a delete that no client did", func(h *history) {
			h.ops[deleteA].outcome = outcomeRefused
		}, "the revision 13 deletes /pods/ns/a, but no delete of a client can do it"),
		Entry("writes out of their real-time order", func(h *history) {
			h.ops[createB].start, h.ops[createB].end = ms(100), ms(900)
		}, "but a write that ended before it started has the revision 12"),
		Entry("a list that is not the fold of the commits", func(h *history) {
			delete(h.ops[consistentList].items, keyB)
		}, "is not the fold of the commits up to it"),
		Entry("an exact list at another revision", func(h *history) {
			h.ops[exactList].revision = 12
		}, "the exact list of r2 at 11 has the revision 12"),
		Entry("a list before the run", func(h *history) {
			h.ops[cachedList].revision = 9
		}, "the cached list of r2 has the revision 9, before the run"),
		Entry("a get of a version that the key never has", func(h *history) {
			h.ops[consistentGetB].item.token = "b9"
		}, "which the key never has in the run"),
		Entry("a stale consistent get", func(h *history) {
			h.ops[absentGetA].found, h.ops[absentGetA].item = true, itemState{revision: 11, token: "a1"}
		}, "a stale read"),
		Entry("a consistent read that goes back in time", func(h *history) {
			// The delete has an unknown outcome, so only the get of r1 tells that a has no object.
			h.ops[deleteA].outcome = outcomeUnknown
			h.ops = append(h.ops, op{client: "r3", kind: opGet, key: keyA, start: ms(4700), end: ms(4800),
				found: true, item: itemState{revision: 11, token: "a1"}})
		}, "a read went back in time"),
		Entry("a consistent read of a write that started after the read ended", func(h *history) {
			h.ops[consistentList].start, h.ops[consistentList].end = ms(1200), ms(1400)
		}, "which started at 1.5s, after the read ended"),
		Entry("a refused update of a key that has an object at each revision of its time", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opUpdate, key: keyB, start: ms(5200), end: ms(5300),
				token: "b9", outcome: outcomeRefused, err: "key not found"})
		}, `the refused update of /pods/ns/b by w4 from 5.2s to 5.3s (key not found) reports no object`),
		Entry("a refused delete of a key that has an object at each revision of its time", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opDelete, key: keyB, start: ms(5200), end: ms(5300),
				outcome: outcomeRefused, err: "key not found"})
		}, `the refused delete of /pods/ns/b by w4 from 5.2s to 5.3s (key not found) reports no object`),
		Entry("a refused create of a key that has no object at each revision of its time", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opCreate, key: keyA, start: ms(4500), end: ms(4600),
				token: "a8", outcome: outcomeRefused, err: "key exists"})
		}, `the refused create of /pods/ns/a by w4 from 4.5s to 4.6s (key exists) reports an object`),
		Entry("a list with a key twice", func(h *history) {
			h.ops[consistentList].keys = []string{keyA, keyB, keyB}
		}, "the consistent list of r1 at the revision 12 has a key twice, or keys out of order"),
		Entry("a list with its keys out of order", func(h *history) {
			h.ops[consistentList].keys = []string{keyB, keyA}
		}, "the consistent list of r1 at the revision 12 has a key twice, or keys out of order"),
		Entry("a watch of the store that lists again", func(h *history) {
			h.watches["store"][1] = session{start: 13, relisted: true, events: h.watches["store"][1].events[1:]}
		}, "the watch store listed again at the revision 13: it skips 1 commits"),
	)

	// The counterexample of the panel: two deletes with an unknown outcome. Revision 11 can only be the first, because
	// the second started after the create of revision 12 ended. So revision 13 is the second, which started after
	// the get ended, and the get cannot see it.
	It("find a read of a delete with an unknown outcome that started after the read ended", func() {
		h := &history{
			start:   10,
			initial: map[string]itemState{keyA: {revision: 10, token: "a0"}},
			commits: []commit{
				{revision: 11, kind: watch.Deleted, key: keyA, token: "a0"},
				{revision: 12, kind: watch.Added, key: keyA, token: "a1"},
				{revision: 13, kind: watch.Deleted, key: keyA, token: "a1"},
			},
			ops: []op{
				{client: "w1", kind: opDelete, key: keyA, start: ms(1), end: ms(5000), outcome: outcomeUnknown},
				{client: "w2", kind: opCreate, key: keyA, start: ms(60), end: ms(70), token: "a1", revision: 12},
				{client: "w3", kind: opDelete, key: keyA, start: ms(100), end: ms(5000), outcome: outcomeUnknown},
				{client: "r1", kind: opGet, key: keyA, start: ms(80), end: ms(90)},
			},
			watches: map[string][]session{},
		}

		Expect(h.check()).To(ContainElement(MatchError(ContainSubstring(
			"is at the revision 13: it has the write of the revision 13, which started at 100ms, after the read " +
				"ended"))))
	})

	It("find a delete with an unknown outcome that started after a write of a later revision ended", func() {
		h := validHistory()
		h.ops[deleteA].outcome = outcomeUnknown
		h.ops[unknownUpdateB].outcome, h.ops[unknownUpdateB].revision = outcomeDone, 14

		// The delete started after the write of revision 12 ended, so it can do revision 13.
		Expect(h.check()).To(BeEmpty())

		// A delete that started after the update of revision 14 ended cannot do revision 13.
		h.ops[deleteA].start = ms(5100)
		Expect(h.check()).To(ContainElement(MatchError(ContainSubstring(
			"the revision 13 deletes /pods/ns/a, but no delete of a client can do it"))))
	})
})

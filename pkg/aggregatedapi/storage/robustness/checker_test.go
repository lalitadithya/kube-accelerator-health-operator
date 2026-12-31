package robustness

import (
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/watch"
)

// The keys of the histories of the specs.
const (
	// keyA is the key of the Pod ns/a.
	keyA = "/pods/ns/a"

	// keyB is the key of the Pod ns/b.
	keyB = "/pods/ns/b"
)

// ms returns a time of a history in milliseconds.
func ms(milliseconds int) time.Duration {
	return time.Duration(milliseconds) * time.Millisecond
}

// The indexes of the operations of validHistory.
const (
	// updateA is the update of a by w1, done at the revision 11.
	updateA = iota

	// createB is the create of b by w2, done at the revision 12.
	createB

	// refusedCreateA is the create of a by w3, which the storage refuses.
	refusedCreateA

	// deleteA is the delete of a by w1, done at the revision 13.
	deleteA

	// unknownUpdateB is the update of b by w2, with an unknown outcome.
	unknownUpdateB

	// consistentList is the consistent list of r1 at the revision 12.
	consistentList

	// absentGetA is the consistent get of a by r1, which finds no object.
	absentGetA

	// cachedList is the cached list of r2 at the revision 10.
	cachedList

	// exactList is the exact list of r2 at the revision 11.
	exactList

	// consistentGetB is the consistent get of b by r2, which finds the version of the revision 14.
	consistentGetB
)

// validHistory returns a correct history of two keys, with each outcome, each mode of a read, and two watches.
func validHistory() *history {
	commits := []commit{
		{
			revision: 11,
			kind:     watch.Modified,
			key:      keyA,
			token:    "a1",
			prev:     "a0",
		},
		{
			revision: 12,
			kind:     watch.Added,
			key:      keyB,
			token:    "b1",
		},
		{
			revision: 13,
			kind:     watch.Deleted,
			key:      keyA,
			token:    "a1",
		},
		{
			revision: 14,
			kind:     watch.Modified,
			key:      keyB,
			token:    "b2",
			prev:     "b1",
		},
	}

	return &history{
		start:   10,
		initial: map[string]itemState{keyA: {revision: 10, token: "a0"}},
		commits: slices.Clone(commits),
		ops: []op{
			updateA: {
				client:   "w1",
				kind:     opUpdate,
				key:      keyA,
				start:    ms(1000),
				end:      ms(2000),
				token:    "a1",
				revision: 11,
				prev:     "a0",
			},
			createB: {
				client:   "w2",
				kind:     opCreate,
				key:      keyB,
				start:    ms(1500),
				end:      ms(2500),
				token:    "b1",
				revision: 12,
			},
			refusedCreateA: {
				client:  "w3",
				kind:    opCreate,
				key:     keyA,
				start:   ms(2100),
				end:     ms(2200),
				token:   "a9",
				outcome: outcomeRefused,
			},
			deleteA: {
				client:   "w1",
				kind:     opDelete,
				key:      keyA,
				start:    ms(3000),
				end:      ms(4000),
				revision: 13,
				prev:     "a1",
			},
			unknownUpdateB: {
				client:  "w2",
				kind:    opUpdate,
				key:     keyB,
				start:   ms(3500),
				end:     ms(5000),
				token:   "b2",
				outcome: outcomeUnknown,
			},
			consistentList: {
				client:   "r1",
				kind:     opList,
				start:    ms(2600),
				end:      ms(2700),
				revision: 12,
				items:    map[string]itemState{keyA: {revision: 11, token: "a1"}, keyB: {revision: 12, token: "b1"}},
				keys:     []string{keyA, keyB},
			},
			absentGetA: {
				client: "r1",
				kind:   opGet,
				key:    keyA,
				start:  ms(4500),
				end:    ms(4600),
			},
			cachedList: {
				client:   "r2",
				kind:     opList,
				mode:     readCached,
				start:    ms(500),
				end:      ms(600),
				revision: 10,
				items:    map[string]itemState{keyA: {revision: 10, token: "a0"}},
				keys:     []string{keyA},
			},
			exactList: {
				client:    "r2",
				kind:      opList,
				mode:      readExact,
				start:     ms(3000),
				end:       ms(3100),
				requested: 11,
				revision:  11,
				items:     map[string]itemState{keyA: {revision: 11, token: "a1"}},
				keys:      []string{keyA},
			},
			consistentGetB: {
				client: "r2",
				kind:   opGet,
				key:    keyB,
				start:  ms(5500),
				end:    ms(5600),
				found:  true,
				item:   itemState{revision: 14, token: "b2"},
			},
		},
		watches: map[string][]session{
			"store": {
				{start: 10, events: slices.Clone(commits[0:2])},
				{start: 12, events: slices.Clone(commits[2:4])},
			},
			"cache": {
				{start: 10, events: slices.Clone(commits[0:1])},
				{
					start:    13,
					relisted: true,
					events:   slices.Clone(commits[3:4]),
				},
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
		func(change func(*history), want string) {
			runHistory := validHistory()
			change(runHistory)

			Expect(runHistory.check()).To(ContainElement(MatchError(ContainSubstring(want))))
		},
		Entry(
			"a gap in the revisions",
			func(runHistory *history) {
				runHistory.commits = slices.Delete(runHistory.commits, 1, 2)
			},
			"the revisions are not dense",
		),
		Entry(
			"a watch that skips a revision",
			func(runHistory *history) {
				runHistory.watches["store"][1].events = runHistory.watches["store"][1].events[1:]
			},
			"the watch store sends the revision 14 where 13 must be",
		),
		Entry(
			"a watch that resumes after its last revision",
			func(runHistory *history) {
				runHistory.watches["store"][1] = session{start: 13, events: runHistory.watches["store"][1].events[1:]}
			},
			"the watch store resumes at 13 after the revision 12",
		),
		Entry(
			"a watch that ends before the last commit",
			func(runHistory *history) {
				runHistory.watches["cache"][1].events = nil
			},
			"the watch cache does not end at the last commit 14",
		),
		Entry(
			"a watch that sends another value",
			func(runHistory *history) {
				runHistory.watches["cache"][1].events[0].token = "b3"
			},
			`the watch cache sends MODIFIED /pods/ns/b "b3" at 14`,
		),
		Entry(
			"a lost update",
			func(runHistory *history) {
				runHistory.commits[3].prev = "b0"
			},
			"a lost update",
		),
		Entry(
			"a delete with an older value",
			func(runHistory *history) {
				runHistory.commits[2].token = "a0"
			},
			"which is not its last value",
		),
		Entry(
			"a create of a key with an object",
			func(runHistory *history) {
				runHistory.commits[1] = commit{
					revision: 12,
					kind:     watch.Added,
					key:      keyA,
					token:    "b1",
				}
			},
			"the revision 12 creates /pods/ns/a, which has the version 11",
		),
		Entry(
			"a commit that no client wrote",
			func(runHistory *history) {
				runHistory.commits[3].token = "x1"
			},
			`writes the token "x1", which no client wrote`,
		),
		Entry(
			"a write with two commits",
			func(runHistory *history) {
				runHistory.commits[3].token = "b1"
			},
			`with the token "b1" has 2 commits`,
		),
		Entry(
			"two deletes that are done at the revision of one delete",
			func(runHistory *history) {
				runHistory.ops = append(runHistory.ops, op{
					client:   "w4",
					kind:     opDelete,
					key:      keyA,
					start:    ms(3100),
					end:      ms(3900),
					revision: 13,
					prev:     "a1",
				})
			},
			"the delete of /pods/ns/a by w1 and the delete of /pods/ns/a by w4 are both done at the revision 13",
		),
		Entry(
			"a refused write with a commit",
			func(runHistory *history) {
				runHistory.ops[unknownUpdateB].outcome = outcomeRefused
			},
			`the refused update of /pods/ns/b with the token "b2" has the commit 14`,
		),
		Entry(
			"a write that is done at the revision of another write",
			func(runHistory *history) {
				runHistory.ops[updateA].revision = 12
			},
			"the update of /pods/ns/a has the revision 12, which is a ADDED of /pods/ns/b",
		),
		Entry(
			"a delete that no client did",
			func(runHistory *history) {
				runHistory.ops[deleteA].outcome = outcomeRefused
			},
			"the revision 13 deletes /pods/ns/a, but no delete of a client can do it",
		),
		Entry(
			"writes out of their real-time order",
			func(runHistory *history) {
				runHistory.ops[createB].start = ms(100)
				runHistory.ops[createB].end = ms(900)
			},
			"but a write that ended before it started has the revision 12",
		),
		Entry(
			"a list that is not the fold of the commits",
			func(runHistory *history) {
				delete(runHistory.ops[consistentList].items, keyB)
			},
			"is not the fold of the commits up to it",
		),
		Entry(
			"an exact list at another revision",
			func(runHistory *history) {
				runHistory.ops[exactList].revision = 12
			},
			"the exact list of r2 at 11 has the revision 12",
		),
		Entry(
			"a list before the run",
			func(runHistory *history) {
				runHistory.ops[cachedList].revision = 9
			},
			"the cached list of r2 has the revision 9, before the run",
		),
		Entry(
			"a get of a version that the key never has",
			func(runHistory *history) {
				runHistory.ops[consistentGetB].item.token = "b9"
			},
			"which the key never has in the run",
		),
		Entry(
			"a stale consistent get",
			func(runHistory *history) {
				runHistory.ops[absentGetA].found = true
				runHistory.ops[absentGetA].item = itemState{revision: 11, token: "a1"}
			},
			"a stale read",
		),
		Entry(
			"a consistent read that goes back in time, after a delete with an unknown outcome",
			func(runHistory *history) {
				runHistory.ops[deleteA].outcome = outcomeUnknown
				runHistory.ops = append(runHistory.ops, op{
					client: "r3",
					kind:   opGet,
					key:    keyA,
					start:  ms(4700),
					end:    ms(4800),
					found:  true,
					item:   itemState{revision: 11, token: "a1"},
				})
			},
			"a read went back in time",
		),
		Entry(
			"a consistent read of a write that started after the read ended",
			func(runHistory *history) {
				runHistory.ops[consistentList].start = ms(1200)
				runHistory.ops[consistentList].end = ms(1400)
			},
			"which started at 1.5s, after the read ended",
		),
		Entry(
			"a refused update of a key that has an object at each revision of its time",
			func(runHistory *history) {
				runHistory.ops = append(runHistory.ops, op{
					client:  "w4",
					kind:    opUpdate,
					key:     keyB,
					start:   ms(5200),
					end:     ms(5300),
					token:   "b9",
					outcome: outcomeRefused,
					err:     "key not found",
				})
			},
			`the refused update of /pods/ns/b by w4 from 5.2s to 5.3s (key not found) reports no object`,
		),
		Entry(
			"a refused create of a key that has no object at each revision of its time",
			func(runHistory *history) {
				runHistory.ops = append(runHistory.ops, op{
					client:  "w4",
					kind:    opCreate,
					key:     keyA,
					start:   ms(4500),
					end:     ms(4600),
					token:   "a8",
					outcome: outcomeRefused,
					err:     "key exists",
				})
			},
			`the refused create of /pods/ns/a by w4 from 4.5s to 4.6s (key exists) reports an object`,
		),
		Entry(
			"a list with a key twice",
			func(runHistory *history) {
				runHistory.ops[consistentList].keys = []string{keyA, keyB, keyB}
			},
			"the consistent list of r1 at the revision 12 has a key twice, or keys out of order",
		),
		Entry(
			"a watch of the store that lists again",
			func(runHistory *history) {
				runHistory.watches["store"][1] = session{
					start:    13,
					relisted: true,
					events:   runHistory.watches["store"][1].events[1:],
				}
			},
			"the watch store listed again at the revision 13: it skips 1 commits",
		),
		Entry(
			"a done update that replaced another version than its commit",
			func(runHistory *history) {
				runHistory.ops[updateA].prev = "a9"
			},
			`the update of /pods/ns/a at the revision 11 replaced the token "a9", but its commit replaced "a0"`,
		),
		Entry(
			"a done delete that returns another version than its commit",
			func(runHistory *history) {
				runHistory.ops[deleteA].prev = "a0"
			},
			`the delete of /pods/ns/a at the revision 13 replaced the token "a0", but its commit replaced "a1"`,
		),
	)

	It("find a delete with an unknown outcome that started after a write of a later revision ended", func() {
		runHistory := validHistory()
		runHistory.ops[deleteA].outcome = outcomeUnknown
		runHistory.ops[unknownUpdateB].outcome = outcomeDone
		runHistory.ops[unknownUpdateB].revision = 14
		runHistory.ops[unknownUpdateB].prev = "b1"

		Expect(runHistory.check()).To(BeEmpty())

		runHistory.ops[deleteA].start = ms(5100)
		Expect(runHistory.check()).To(ContainElement(MatchError(ContainSubstring(
			"the revision 13 deletes /pods/ns/a, but no delete of a client can do it",
		))))
	})
})

// The counterexamples of the panel have no linearization, and an earlier witness passed them.
var _ = DescribeTable("The checks of a history reject the counterexamples of the panel",
	func(runHistory *history, want string) {
		Expect(runHistory.check()).To(ContainElement(MatchError(ContainSubstring(want))))
	},
	Entry(
		"R4: a consistent get that sees a delete whose only possible writer started after the get ended",
		&history{
			start:   10,
			initial: map[string]itemState{keyA: {revision: 10, token: "a0"}},
			commits: []commit{
				{
					revision: 11,
					kind:     watch.Deleted,
					key:      keyA,
					token:    "a0",
				},
				{
					revision: 12,
					kind:     watch.Added,
					key:      keyA,
					token:    "a1",
				},
				{
					revision: 13,
					kind:     watch.Deleted,
					key:      keyA,
					token:    "a1",
				},
			},
			ops: []op{
				{
					client:  "w1",
					kind:    opDelete,
					key:     keyA,
					start:   ms(1),
					end:     ms(5000),
					outcome: outcomeUnknown,
				},
				{
					client:   "w2",
					kind:     opCreate,
					key:      keyA,
					start:    ms(60),
					end:      ms(70),
					token:    "a1",
					revision: 12,
				},
				{
					client:  "w3",
					kind:    opDelete,
					key:     keyA,
					start:   ms(100),
					end:     ms(5000),
					outcome: outcomeUnknown,
				},
				{
					client: "r1",
					kind:   opGet,
					key:    keyA,
					start:  ms(80),
					end:    ms(90),
				},
			},
			watches: map[string][]session{},
		},
		"is at the revision 13: it has the write of the revision 13, which started at 100ms, after the read ended",
	),
)

// The histories of round 3 of the panel are correct, and the witness must accept them.
var _ = Describe("The checks of a history, on the histories of round 3 of the panel", func() {
	It("accept an update with an unknown outcome that committed, then a done update of the same client", func() {
		runHistory := validHistory()
		unknownCommit := commit{
			revision: 15,
			kind:     watch.Modified,
			key:      keyB,
			token:    "b3",
			prev:     "b2",
		}
		doneCommit := commit{
			revision: 16,
			kind:     watch.Modified,
			key:      keyB,
			token:    "b4",
			prev:     "b3",
		}
		runHistory.commits = append(runHistory.commits, unknownCommit, doneCommit)
		runHistory.ops = append(
			runHistory.ops,
			op{
				client:  "w2",
				kind:    opUpdate,
				key:     keyB,
				start:   ms(5700),
				end:     ms(9000),
				token:   "b3",
				outcome: outcomeUnknown,
			},
			op{
				client:   "w2",
				kind:     opUpdate,
				key:      keyB,
				start:    ms(9100),
				end:      ms(9200),
				token:    "b4",
				revision: 16,
				prev:     "b3",
			},
		)
		runHistory.watches["store"][1].events = append(runHistory.watches["store"][1].events, unknownCommit, doneCommit)
		runHistory.watches["cache"][1].events = append(runHistory.watches["cache"][1].events, unknownCommit, doneCommit)

		Expect(runHistory.check()).To(BeEmpty())
	})
})

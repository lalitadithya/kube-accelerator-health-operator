package robustness

import (
	"os"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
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
				revision: 11, prev: "a0"},
			createB: {client: "w2", kind: opCreate, key: keyB, start: ms(1500), end: ms(2500), token: "b1",
				revision: 12},
			refusedCreateA: {client: "w3", kind: opCreate, key: keyA, start: ms(2100), end: ms(2200), token: "a9",
				outcome: outcomeRefused},
			deleteA: {client: "w1", kind: opDelete, key: keyA, start: ms(3000), end: ms(4000), revision: 13,
				prev: "a1"},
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
	It("find no error in a correct history, with the witness and with porcupine", func() {
		h := validHistory()

		Expect(h.check()).To(BeEmpty())
		Expect(h.checkLinearizable(time.Minute).err()).NotTo(HaveOccurred())
	})

	// Each entry gives the error of the witness, and the result of porcupine. Porcupine checks only the operations of
	// one key. Thus it finds no error in a list, a watch or a commit, and no error of the order of two keys.
	DescribeTable("find each error of a history",
		func(change func(h *history), want string, linearizable porcupine.CheckResult) {
			h := validHistory()
			change(h)

			Expect(h.check()).To(ContainElement(MatchError(ContainSubstring(want))))
			Expect(h.checkLinearizable(time.Minute).result).To(Equal(linearizable))
		},
		Entry("a gap in the revisions", func(h *history) {
			h.commits = slices.Delete(h.commits, 1, 2)
		}, "the revisions are not dense", porcupine.Ok),
		Entry("a watch that sends a revision twice", func(h *history) {
			h.watches["store"][0].events = append(h.watches["store"][0].events, h.commits[1])
		}, "the watch store sends the revision 12 where 13 must be", porcupine.Ok),
		Entry("a watch that sends the revisions out of order", func(h *history) {
			events := h.watches["store"][0].events
			events[0], events[1] = events[1], events[0]
		}, "the watch store sends the revision 12 where 11 must be", porcupine.Ok),
		Entry("a watch that skips a revision", func(h *history) {
			h.watches["store"][1].events = h.watches["store"][1].events[1:]
		}, "the watch store sends the revision 14 where 13 must be", porcupine.Ok),
		Entry("a watch that resumes after its last revision", func(h *history) {
			h.watches["store"][1] = session{start: 13, events: h.watches["store"][1].events[1:]}
		}, "the watch store resumes at 13 after the revision 12", porcupine.Ok),
		Entry("a watch that ends before the last commit", func(h *history) {
			h.watches["cache"][1].events = nil
		}, "the watch cache does not end at the last commit 14", porcupine.Ok),
		Entry("a watch that sends another value", func(h *history) {
			h.watches["cache"][1].events[0].token = "b3"
		}, `the watch cache sends MODIFIED /pods/ns/b "b3" at 14`, porcupine.Ok),
		Entry("a lost update", func(h *history) {
			h.commits[3].prev = "b0"
		}, "a lost update", porcupine.Ok),
		Entry("a delete with an older value", func(h *history) {
			h.commits[2].token = "a0"
		}, "which is not its last value", porcupine.Ok),
		Entry("a create of a key with an object", func(h *history) {
			h.commits[1] = commit{revision: 12, kind: watch.Added, key: keyA, token: "b1"}
		}, "the revision 12 creates /pods/ns/a, which has the version 11", porcupine.Ok),
		Entry("a commit that no client wrote", func(h *history) {
			h.commits[3].token = "x1"
		}, `writes the token "x1", which no client wrote`, porcupine.Ok),
		Entry("a write with two commits", func(h *history) {
			h.commits[3].token = "b1"
		}, `with the token "b1" has 2 commits`, porcupine.Ok),
		Entry("two deletes that are done at the revision of one delete", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opDelete, key: keyA, start: ms(3100), end: ms(3900),
				revision: 13, prev: "a1"})
		}, "the delete of /pods/ns/a by w1 and the delete of /pods/ns/a by w4 are both done at the revision 13",
			porcupine.Illegal),
		Entry("a refused write with a commit", func(h *history) {
			h.ops[unknownUpdateB].outcome = outcomeRefused
		}, `the refused update of /pods/ns/b with the token "b2" has the commit 14`, porcupine.Illegal),
		Entry("a write that is done at the revision of another write", func(h *history) {
			h.ops[updateA].revision = 12
		}, "the update of /pods/ns/a has the revision 12, which is a ADDED of /pods/ns/b", porcupine.Ok),
		Entry("a delete that no client did", func(h *history) {
			h.ops[deleteA].outcome = outcomeRefused
		}, "the revision 13 deletes /pods/ns/a, but no delete of a client can do it", porcupine.Illegal),
		Entry("writes out of their real-time order", func(h *history) {
			h.ops[createB].start, h.ops[createB].end = ms(100), ms(900)
		}, "but a write that ended before it started has the revision 12", porcupine.Ok),
		Entry("a list that is not the fold of the commits", func(h *history) {
			delete(h.ops[consistentList].items, keyB)
		}, "is not the fold of the commits up to it", porcupine.Ok),
		Entry("an exact list at another revision", func(h *history) {
			h.ops[exactList].revision = 12
		}, "the exact list of r2 at 11 has the revision 12", porcupine.Ok),
		Entry("a list before the run", func(h *history) {
			h.ops[cachedList].revision = 9
		}, "the cached list of r2 has the revision 9, before the run", porcupine.Ok),
		Entry("a get of a version that the key never has", func(h *history) {
			h.ops[consistentGetB].item.token = "b9"
		}, "which the key never has in the run", porcupine.Illegal),
		Entry("a stale consistent get", func(h *history) {
			h.ops[absentGetA].found, h.ops[absentGetA].item = true, itemState{revision: 11, token: "a1"}
		}, "a stale read", porcupine.Illegal),
		Entry("a consistent read that goes back in time", func(h *history) {
			// The delete has an unknown outcome, so only the get of r1 tells that a has no object.
			h.ops[deleteA].outcome = outcomeUnknown
			h.ops = append(h.ops, op{client: "r3", kind: opGet, key: keyA, start: ms(4700), end: ms(4800),
				found: true, item: itemState{revision: 11, token: "a1"}})
		}, "a read went back in time", porcupine.Illegal),
		Entry("a consistent read of a write that started after the read ended", func(h *history) {
			h.ops[consistentList].start, h.ops[consistentList].end = ms(1200), ms(1400)
		}, "which started at 1.5s, after the read ended", porcupine.Ok),
		Entry("a refused update of a key that has an object at each revision of its time", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opUpdate, key: keyB, start: ms(5200), end: ms(5300),
				token: "b9", outcome: outcomeRefused, err: "key not found"})
		}, `the refused update of /pods/ns/b by w4 from 5.2s to 5.3s (key not found) reports no object`,
			porcupine.Illegal),
		Entry("a refused delete of a key that has an object at each revision of its time", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opDelete, key: keyB, start: ms(5200), end: ms(5300),
				outcome: outcomeRefused, err: "key not found"})
		}, `the refused delete of /pods/ns/b by w4 from 5.2s to 5.3s (key not found) reports no object`,
			porcupine.Illegal),
		Entry("a refused create of a key that has no object at each revision of its time", func(h *history) {
			h.ops = append(h.ops, op{client: "w4", kind: opCreate, key: keyA, start: ms(4500), end: ms(4600),
				token: "a8", outcome: outcomeRefused, err: "key exists"})
		}, `the refused create of /pods/ns/a by w4 from 4.5s to 4.6s (key exists) reports an object`,
			porcupine.Illegal),
		Entry("a list with a key twice", func(h *history) {
			h.ops[consistentList].keys = []string{keyA, keyB, keyB}
		}, "the consistent list of r1 at the revision 12 has a key twice, or keys out of order", porcupine.Ok),
		Entry("a list with its keys out of order", func(h *history) {
			h.ops[consistentList].keys = []string{keyB, keyA}
		}, "the consistent list of r1 at the revision 12 has a key twice, or keys out of order", porcupine.Ok),
		Entry("a watch of the store that lists again", func(h *history) {
			h.watches["store"][1] = session{start: 13, relisted: true, events: h.watches["store"][1].events[1:]}
		}, "the watch store listed again at the revision 13: it skips 1 commits", porcupine.Ok),
		Entry("a done update that replaced another version than its commit", func(h *history) {
			h.ops[updateA].prev = "a9"
		}, `the update of /pods/ns/a at the revision 11 replaced the token "a9", but its commit replaced "a0"`,
			porcupine.Illegal),
		Entry("a done delete that returns another version than its commit", func(h *history) {
			h.ops[deleteA].prev = "a0"
		}, `the delete of /pods/ns/a at the revision 13 replaced the token "a0", but its commit replaced "a1"`,
			porcupine.Illegal),
	)

	It("find a delete with an unknown outcome that started after a write of a later revision ended", func() {
		h := validHistory()
		h.ops[deleteA].outcome = outcomeUnknown
		h.ops[unknownUpdateB].outcome, h.ops[unknownUpdateB].revision = outcomeDone, 14
		h.ops[unknownUpdateB].prev = "b1"

		// The delete started after the write of revision 12 ended, so it can do revision 13.
		Expect(h.check()).To(BeEmpty())
		Expect(h.checkLinearizable(time.Minute).err()).NotTo(HaveOccurred())

		// A delete that started after the update of revision 14 ended cannot do revision 13. Then a has an object at
		// the get of r1, which finds none.
		h.ops[deleteA].start = ms(5100)
		Expect(h.check()).To(ContainElement(MatchError(ContainSubstring(
			"the revision 13 deletes /pods/ns/a, but no delete of a client can do it"))))
		Expect(h.checkLinearizable(time.Minute).result).To(Equal(porcupine.Illegal))
	})

	It("name the keys with no linearization, and write the visualization of porcupine", func() {
		h := validHistory()
		h.ops[absentGetA].found, h.ops[absentGetA].item = true, itemState{revision: 11, token: "a1"}

		l := h.checkLinearizable(time.Minute)
		Expect(l.illegal).To(Equal([]string{keyA}))
		Expect(l.err()).To(MatchError("porcupine finds no linearization of the operations of the keys /pods/ns/a"))

		path, err := l.visualize(GinkgoT().TempDir())
		Expect(err).NotTo(HaveOccurred())
		Expect(os.ReadFile(path)).To(ContainSubstring("<html"))
	})
})

// The counterexamples of the panel (notes/frontdoor/phase2/review): histories with no linearization that the witness
// accepted before the fixes of rounds 2 and 3. The witness and porcupine must reject each one. Porcupine finds no
// linearization of one key, so it needs no commit of the reference watch.
var _ = DescribeTable("The checks of a history reject the counterexamples of the panel, with the witness and with "+
	"porcupine",
	func(h *history, want string) {
		Expect(h.check()).To(ContainElement(MatchError(ContainSubstring(want))))
		Expect(h.checkLinearizable(time.Minute).result).To(Equal(porcupine.Illegal))
	},
	// Round 1, R1: b has an object at each revision of the time of the update, which finds none.
	Entry("R1: a refused update of a key that has an object in each slot of its time", func() *history {
		h := validHistory()
		h.ops = append(h.ops, op{client: "w4", kind: opUpdate, key: keyB, start: ms(5200), end: ms(5300),
			token: "b9", outcome: outcomeRefused, err: "key not found"})

		return h
	}(), "the refused update of /pods/ns/b by w4 from 5.2s to 5.3s (key not found) reports no object"),
	// Round 1, R1: a has no object at each revision of the time of the create, which finds one.
	Entry("R1: a refused create of a key that has no object in each slot of its time", func() *history {
		h := validHistory()
		h.ops = append(h.ops, op{client: "w4", kind: opCreate, key: keyA, start: ms(4500), end: ms(4600),
			token: "a8", outcome: outcomeRefused, err: "key exists"})

		return h
	}(), "the refused create of /pods/ns/a by w4 from 4.5s to 4.6s (key exists) reports an object"),
	// Round 1, R4: two deletes with an unknown outcome. Revision 11 can only be the first, because the second started
	// after the create of revision 12 ended. So revision 13 is the second, which started after the get ended, and the
	// get cannot see it.
	Entry("R4: a consistent get that sees a delete whose only possible writer started after the get ended", &history{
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
	}, "is at the revision 13: it has the write of the revision 13, which started at 100ms, after the read ended"),
	// Round 2, R2-1: two deletes overlap in time, and both are done at the one delete commit.
	Entry("R2-1: two done deletes that overlap in time and claim one delete commit", func() *history {
		h := validHistory()
		h.ops = append(h.ops, op{client: "w4", kind: opDelete, key: keyA, start: ms(3100), end: ms(3900),
			revision: 13, prev: "a1"})

		return h
	}(), "the delete of /pods/ns/a by w1 and the delete of /pods/ns/a by w4 are both done at the revision 13"),
)

// The histories of round 3 of the panel. Each one has the same result with the witness as with porcupine on the
// operations of one key.
var _ = Describe("The checks of a history, on the histories of round 3 of the panel", func() {
	It("accept an update with an unknown outcome that committed, then a done update of the same client", func() {
		h := validHistory()
		c15 := commit{revision: 15, kind: watch.Modified, key: keyB, token: "b3", prev: "b2"}
		c16 := commit{revision: 16, kind: watch.Modified, key: keyB, token: "b4", prev: "b3"}
		h.commits = append(h.commits, c15, c16)
		h.ops = append(h.ops,
			op{client: "w2", kind: opUpdate, key: keyB, start: ms(5700), end: ms(9000), token: "b3",
				outcome: outcomeUnknown},
			op{client: "w2", kind: opUpdate, key: keyB, start: ms(9100), end: ms(9200), token: "b4", revision: 16,
				prev: "b3"})
		h.watches["store"][1].events = append(h.watches["store"][1].events, c15, c16)
		h.watches["cache"][1].events = append(h.watches["cache"][1].events, c15, c16)

		Expect(h.check()).To(BeEmpty())
		Expect(h.checkLinearizable(time.Minute).err()).NotTo(HaveOccurred())
	})

	// Each key alone has a linearization, so porcupine finds no error: the order of the revisions of two keys is a
	// rule of the witness only.
	It("reject two done creates of two keys at one revision with the witness only", func() {
		h := validHistory()
		h.ops = append(h.ops, op{client: "w5", kind: opCreate, key: "/pods/ns/c", start: ms(1600), end: ms(2400),
			token: "c1", revision: 12})

		Expect(h.check()).To(ContainElement(MatchError(ContainSubstring("are both done at the revision 12"))))
		Expect(h.checkLinearizable(time.Minute).err()).NotTo(HaveOccurred())
	})
})

package robustness

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The agreement of the revision witness and porcupine on random histories. A generator runs a model store: each
// operation takes effect at one time in its interval, in the order of these times, and the commits are the writes
// that took effect. Both checks must pass each such history. Then a random change of each history goes to both checks.
// The witness passes only a history with a linearization, and then porcupine finds one for each key. Thus a change
// that porcupine rejects and the witness passes is a disagreement.

const (
	// randomHistories is the number of the histories of the generator in one spec.
	randomHistories = 3000

	// randomOperations, randomClients and randomKeys are the size of a history of the generator. Few keys and
	// clients give many conflicts.
	randomOperations = 24
	randomClients    = 3
)

// randomKeys are the keys of the histories of the generator.
var randomKeys = []string{keyA, keyB}

// generator makes random histories of a model store.
type generator struct {
	rng    *rand.Rand
	tokens int
}

// token returns a new token.
func (g *generator) token() string {
	g.tokens++

	return fmt.Sprintf("t%d", g.tokens)
}

// duration returns a random time of at most n milliseconds.
func (g *generator) duration(n int) time.Duration {
	return time.Duration(g.rng.IntN(n*1000)) * time.Microsecond
}

// history returns a random history with a linearization. An operation of a client starts after the end of its
// operation before. A write with an unknown outcome takes effect or not, and its end can come before its effect.
func (g *generator) history() *history {
	h := &history{start: 10, initial: map[string]itemState{}, watches: map[string][]session{}}
	state := map[string]itemState{}

	for i, key := range randomKeys {
		if g.rng.IntN(2) == 0 {
			h.initial[key] = itemState{revision: int64(9 + i), token: g.token()}
			state[key] = h.initial[key]
		}
	}

	revision, at := h.start, time.Duration(0)
	free := make([]time.Duration, randomClients)

	for range randomOperations {
		at += g.duration(10) + time.Microsecond

		client := g.rng.IntN(randomClients)
		if free[client] >= at {
			continue
		}

		o := op{client: fmt.Sprintf("c%d", client), key: randomKeys[g.rng.IntN(len(randomKeys))],
			kind: opKind(g.rng.IntN(int(opList))), start: max(free[client]+time.Microsecond, at-g.duration(10))}
		o.end = at + g.duration(10)

		current, present := state[o.key]

		switch {
		case o.kind == opGet:
			o.found, o.item = present, current
		case o.kind == opCreate && present, o.kind != opCreate && !present:
			o.outcome = outcomeRefused
		default:
			if o.kind != opDelete {
				o.token = g.token()
			}

			// A write with an unknown outcome can start long before its effect, and end before it.
			if g.rng.IntN(5) == 0 {
				o.outcome = outcomeUnknown
				o.start = max(free[client]+time.Microsecond, at-g.duration(50))
				o.end = o.start + g.duration(20)
			}

			if o.outcome == outcomeDone || g.rng.IntN(2) == 0 {
				revision++
				h.commits = append(h.commits, g.commit(o, revision, current, state))

				if o.outcome == outcomeDone {
					o.revision = revision
					if o.kind != opCreate {
						o.prev = current.token
					}
				}
			}
		}

		free[client] = o.end
		h.ops = append(h.ops, o)
	}

	return h
}

// commit returns the commit of a write at revision, and writes it into the state. current is the version before it.
func (g *generator) commit(o op, revision int64, current itemState, state map[string]itemState) commit {
	c := commit{revision: revision, kind: kindOf(o.kind), key: o.key, token: o.token}

	switch o.kind {
	case opDelete:
		c.token = current.token

		delete(state, o.key)
	case opUpdate:
		c.prev = current.token

		state[o.key] = itemState{revision: revision, token: o.token}
	default:
		state[o.key] = itemState{revision: revision, token: o.token}
	}

	return c
}

// change returns a copy of the history with one random change of what a client saw. The commits do not change.
func (g *generator) change(h *history) (*history, string) {
	changed := *h
	changed.ops = slices.Clone(h.ops)

	if len(changed.ops) == 0 {
		return &changed, "no operation"
	}

	i := g.rng.IntN(len(changed.ops))
	o := &changed.ops[i]

	switch g.rng.IntN(5) {
	case 0:
		o.start, o.end = max(0, o.start-g.duration(20)), max(0, o.end-g.duration(20))
		o.start = min(o.start, o.end)

		return &changed, fmt.Sprintf("op %d earlier", i)
	case 1:
		o.start, o.end = o.start+g.duration(20), o.end+g.duration(20)
		o.end = max(o.start, o.end)

		return &changed, fmt.Sprintf("op %d later", i)
	case 2:
		o.found = !o.found
		o.item = itemState{revision: 11, token: "t1"}

		return &changed, fmt.Sprintf("op %d found %t", i, o.found)
	case 3:
		o.outcome = outcome(g.rng.IntN(3))

		return &changed, fmt.Sprintf("op %d outcome %d", i, o.outcome)
	default:
		o.prev = fmt.Sprintf("t%d", g.rng.IntN(g.tokens+1))

		return &changed, fmt.Sprintf("op %d prev %s", i, o.prev)
	}
}

// describeHistory describes a history of the generator, to repeat a failure.
func describeHistory(h *history) string {
	var b strings.Builder

	fmt.Fprintf(&b, "start %d\n", h.start)

	for _, key := range slices.Sorted(maps.Keys(h.initial)) {
		fmt.Fprintf(&b, "  initial %s: %v\n", key, h.initial[key])
	}

	for _, c := range h.commits {
		fmt.Fprintf(&b, "  commit %d: %s %s %q (prev %q)\n", c.revision, c.kind, c.key, c.token, c.prev)
	}

	for i, o := range h.ops {
		fmt.Fprintf(&b, "  op %d: %s %s %s from %v to %v, outcome %d, token %q, revision %d, prev %q, found %t %v\n", i,
			o.client, o.kind, o.key, o.start, o.end, o.outcome, o.token, o.revision, o.prev, o.found, o.item)
	}

	return b.String()
}

var _ = Describe("The revision witness and porcupine", func() {
	It("pass each random history of a model store, and agree on a random change of each one", func() {
		g := &generator{rng: rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), 33))}
		counts := map[string]int{}

		for range randomHistories {
			h := g.history()
			Expect(h.check()).To(BeEmpty(), describeHistory(h))
			Expect(h.checkLinearizable(time.Minute).err()).NotTo(HaveOccurred(), describeHistory(h))

			changed, change := g.change(h)
			witness := changed.check()
			linearizable := changed.checkLinearizable(time.Minute).result

			Expect(linearizable == porcupine.Illegal && len(witness) == 0).To(BeFalse(),
				"porcupine rejects a history that the witness passes (%s):\n%s", change, describeHistory(changed))

			switch {
			case len(witness) > 0 && linearizable == porcupine.Illegal:
				counts["both reject"]++
			case len(witness) > 0:
				counts["only the witness rejects"]++
			default:
				counts["both pass"]++
			}
		}

		AddReportEntry("random changes", counts)
		Expect(counts["both reject"]).To(BeNumerically(">", 0))
	})
})

package robustness

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	// randomHistories is the number of the histories of the generator in one spec.
	randomHistories = 3000

	// randomOperations is the number of the operations of a history of the generator.
	randomOperations = 24

	// randomClients is the number of the clients of a history of the generator: few clients give many conflicts.
	randomClients = 3
)

// randomKeys are the keys of the histories of the generator: few keys give many conflicts.
var randomKeys = []string{keyA, keyB}

// generator makes random histories of a model store.
type generator struct {
	// rng gives the random numbers of the histories.
	rng *rand.Rand

	// tokens counts the tokens of the writes.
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

// history returns a random history with a linearization: a write with an unknown outcome can end before its effect.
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

var _ = Describe("The checks of a history, on random histories of a model store", func() {
	It("find no error in each history", func() {
		g := &generator{rng: rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), 33))}

		for range randomHistories {
			h := g.history()
			Expect(h.check()).To(BeEmpty(), describeHistory(h))
		}
	})
})

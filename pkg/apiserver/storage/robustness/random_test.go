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

// duration returns a random time of at most maxMilliseconds milliseconds.
func (g *generator) duration(maxMilliseconds int) time.Duration {
	return time.Duration(g.rng.IntN(maxMilliseconds*1000)) * time.Microsecond
}

// history returns a random history with a linearization: a write with an unknown outcome can end before its effect.
func (g *generator) history() *history {
	runHistory := &history{
		start:   10,
		initial: map[string]itemState{},
		watches: map[string][]session{},
	}
	state := map[string]itemState{}

	for i, key := range randomKeys {
		if g.rng.IntN(2) == 0 {
			runHistory.initial[key] = itemState{revision: int64(9 + i), token: g.token()}
			state[key] = runHistory.initial[key]
		}
	}

	revision := runHistory.start
	free := make([]time.Duration, randomClients)

	var at time.Duration

	for range randomOperations {
		at += g.duration(10) + time.Microsecond

		client := g.rng.IntN(randomClients)
		if free[client] >= at {
			continue
		}

		operation := op{
			client: fmt.Sprintf("c%d", client),
			key:    randomKeys[g.rng.IntN(len(randomKeys))],
			kind:   opKind(g.rng.IntN(int(opList))),
			start:  max(free[client]+time.Microsecond, at-g.duration(10)),
		}
		operation.end = at + g.duration(10)

		current, present := state[operation.key]

		switch {
		case operation.kind == opGet:
			operation.found = present
			operation.item = current
		case operation.kind == opCreate && present, operation.kind != opCreate && !present:
			operation.outcome = outcomeRefused
		default:
			if operation.kind != opDelete {
				operation.token = g.token()
			}

			if g.rng.IntN(5) == 0 {
				operation.outcome = outcomeUnknown
				operation.start = max(free[client]+time.Microsecond, at-g.duration(50))
				operation.end = operation.start + g.duration(20)
			}

			if operation.outcome == outcomeDone || g.rng.IntN(2) == 0 {
				revision++
				runHistory.commits = append(runHistory.commits, g.commit(operation, revision, current, state))

				if operation.outcome == outcomeDone {
					operation.revision = revision
					if operation.kind != opCreate {
						operation.prev = current.token
					}
				}
			}
		}

		free[client] = operation.end
		runHistory.ops = append(runHistory.ops, operation)
	}

	return runHistory
}

// commit returns the commit of a write at revision, and writes it into the state. current is the version before it.
func (g *generator) commit(write op, revision int64, current itemState, state map[string]itemState) commit {
	committed := commit{
		revision: revision,
		kind:     kindOf(write.kind),
		key:      write.key,
		token:    write.token,
	}

	switch write.kind {
	case opDelete:
		committed.token = current.token

		delete(state, write.key)
	case opUpdate:
		committed.prev = current.token

		state[write.key] = itemState{revision: revision, token: write.token}
	default:
		state[write.key] = itemState{revision: revision, token: write.token}
	}

	return committed
}

// describeHistory describes a history of the generator, to repeat a failure.
func describeHistory(runHistory *history) string {
	var description strings.Builder

	fmt.Fprintf(&description, "start %d\n", runHistory.start)

	for _, key := range slices.Sorted(maps.Keys(runHistory.initial)) {
		fmt.Fprintf(&description, "  initial %s: %v\n", key, runHistory.initial[key])
	}

	for _, c := range runHistory.commits {
		fmt.Fprintf(&description, "  commit %d: %s %s %q (prev %q)\n", c.revision, c.kind, c.key, c.token, c.prev)
	}

	for _, o := range runHistory.ops {
		fmt.Fprintf(
			&description,
			"  op: %s %s %s from %v to %v, outcome %d, token %q, revision %d, prev %q, found %t %v\n",
			o.client,
			o.kind,
			o.key,
			o.start,
			o.end,
			o.outcome,
			o.token,
			o.revision,
			o.prev,
			o.found,
			o.item,
		)
	}

	return description.String()
}

var _ = Describe("The checks of a history, on random histories of a model store", func() {
	It("find no error in each history", func() {
		historyGenerator := &generator{rng: rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), 33))}

		for range randomHistories {
			runHistory := historyGenerator.history()
			Expect(runHistory.check()).To(BeEmpty(), describeHistory(runHistory))
		}
	})
})

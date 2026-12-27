# The porcupine check of the robustness run

The robustness run checks the history of each run with the revision witness (`history_test.go`). The witness checks
the commits, the watches, the lists, the consistent reads, and the real-time order of the operations.

The porcupine check is not in the suite, so that the module does not depend on porcupine. The check looks for a
linearization of the writes and the consistent gets of each key. It is a second check of these operations, with a model
that does not share code with the witness:

- When porcupine finds no linearization, the run fails. When the witness finds no error, the error tells that the two
  checks disagree.
- At a failure, porcupine writes the file `history.html` into a new temporary folder, and the error gives its path. The
  file shows the partial linearizations of each key in a browser.
- The report of the run gets the entry "porcupine": the result, the number of keys and operations, and the time.
- A spec makes one random change to each random history of `random_test.go`. When porcupine finds no linearization of
  a changed history, the witness must also find an error.

## How to run the check

Do these steps in the root of the repository. Docker must run: the robustness run starts three containers of MongoDB,
one container of PostgreSQL and one container of Valkey.

1. Add porcupine to go.mod and go.sum:

   ```sh
   go get github.com/anishathalye/porcupine@v1.3.1
   ```

2. Save the Go code of the next section as `pkg/apiserver/storage/robustness/porcupine_test.go`. Its `init` function
   adds the check to `extraChecks` (`suite_test.go`). The robustness run calls each check of `extraChecks` after the
   witness.
3. Run the robustness run. The file also adds two specs that need no database: one checks the model on two histories,
   and one compares the two checks on random histories. Porcupine keeps each write with an unknown outcome open until
   the end of the history. Thus a history with many of them can use all the memory of the machine. Run the check with
   a memory limit and no swap:

   ```sh
   systemd-run --user --scope -p MemoryMax=10G -p MemorySwapMax=0 make robustness
   ```

4. Delete the file, and remove porcupine from go.mod and go.sum:

   ```sh
   rm pkg/apiserver/storage/robustness/porcupine_test.go
   go mod tidy
   ```

   `git checkout go.mod go.sum` also removes porcupine, but it also removes each other change of the two files.

Commit e1c7724 is the last commit that runs the check in the suite. In that commit, `checker_test.go` also gives the
porcupine result of each history of its table.

## The file porcupine_test.go

```go
package robustness

import (
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// porcupineTimeout is the longest time of one check of porcupine. A check that does not end in it fails.
const porcupineTimeout = 5 * time.Minute

// beforeRun is the time of the creates of the initial state: before each operation of the run.
const beforeRun = -1

// init adds the porcupine check to the checks of each robustness run.
func init() {
	extraChecks = append(extraChecks, checkPorcupine)
}

// checkPorcupine checks the history with porcupine, reports the result, and returns the error of a failed check.
func checkPorcupine(h *history) error {
	l := h.checkLinearizable(porcupineTimeout)

	AddReportEntry("porcupine", l.String())
	GinkgoWriter.Println("porcupine:", l)

	err := l.err()
	if err == nil {
		return nil
	}

	if len(h.check()) == 0 {
		err = fmt.Errorf("the witness and porcupine disagree: the witness finds no error, but %w", err)
	}

	return fmt.Errorf("%w: %s", err, visualize(l))
}

var _ = Describe("The porcupine check", Label("robustness"), func() {
	It("passes a correct history, and finds no linearization of a stale consistent get", func() {
		h := validHistory()
		Expect(h.checkLinearizable(time.Minute).err()).NotTo(HaveOccurred())

		h.ops[absentGetA].found, h.ops[absentGetA].item = true, itemState{revision: 11, token: "a1"}
		Expect(h.checkLinearizable(time.Minute).result).To(Equal(porcupine.Illegal))
	})
})

var _ = Describe("Porcupine, on random histories of a model store", Label("robustness"), func() {
	It("passes each history, and rejects a random change of a history only when the witness rejects it too", func() {
		g := &generator{rng: rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), 33))}
		counts := map[string]int{}

		for range randomHistories {
			h := g.history()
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
		o.outcome = outcome(g.rng.IntN(4))

		return &changed, fmt.Sprintf("op %d outcome %d", i, o.outcome)
	default:
		o.prev = fmt.Sprintf("t%d", g.rng.IntN(g.tokens+1))

		return &changed, fmt.Sprintf("op %d prev %s", i, o.prev)
	}
}

// keyInput is an operation of one key for porcupine.
type keyInput struct {
	// kind is the kind of the operation.
	kind opKind

	// key is the key of the operation.
	key string

	// token is the token of the value of a create or an update.
	token string
}

// keyOutput is the result of an operation of one key.
type keyOutput struct {
	// outcome is the outcome of the operation.
	outcome outcome

	// revision is the revision of a write that is done, or the mod revision of the object of a get.
	revision int64

	// found tells that a get has an object.
	found bool

	// token is the token of the object of a get.
	token string

	// prev is the token of the version that a done update or a done delete replaced.
	prev string
}

// keyState is the state of one key in the model.
type keyState struct {
	// present tells that the key has an object.
	present bool

	// token is the token of the object.
	token string

	// revision is the mod revision of the version, or 0 for a version of a write with an unknown outcome.
	revision int64

	// floor is the largest known revision of a write of the key: each later write of the key has a larger revision.
	floor int64
}

// keyModel is the model of one key: a done write needs its compare, and a refused write changes nothing.
// etcd: tests/robustness/model/deterministic.go: EtcdState.stepTxn
// porcupine: porcupine_test.go: kvModel
var keyModel = porcupine.Model{
	Partition: partitionByKey,
	Init:      func() any { return keyState{} },
	Step: func(state, input, output any) (bool, any) {
		s, in, out := state.(keyState), input.(keyInput), output.(keyOutput)

		if in.kind == opGet {
			return stepGet(s, out)
		}

		return stepWrite(s, in, out)
	},
	Hash: func(state any) uint64 {
		s := state.(keyState)

		h := fnv.New64a()
		_, _ = fmt.Fprintf(h, "%t/%s/%d/%d", s.present, s.token, s.revision, s.floor)

		return h.Sum64()
	},
	DescribeOperation: describeKeyOperation,
	DescribeState: func(state any) string {
		s := state.(keyState)
		if !s.present {
			return fmt.Sprintf("no object (floor %d)", s.floor)
		}

		return fmt.Sprintf("%s at %d (floor %d)", s.token, s.revision, s.floor)
	},
}

// stepGet returns whether a get can give its result in the state s, and the state with the revision that it found.
func stepGet(s keyState, out keyOutput) (bool, keyState) {
	switch {
	case out.found != s.present:
		return false, s
	case !out.found:
		return true, s
	case out.token != s.token:
		return false, s
	case s.revision != 0:
		return out.revision == s.revision, s
	case out.revision <= s.floor:
		return false, s
	}

	s.revision, s.floor = out.revision, out.revision

	return true, s
}

// stepWrite returns whether a write can have its outcome in the state s, and the state after it.
func stepWrite(s keyState, in keyInput, out keyOutput) (bool, keyState) {
	comparePasses := s.present != (in.kind == opCreate)

	switch out.outcome {
	case outcomeRefused:
		return !comparePasses, s
	case outcomeUnknown:
		if !comparePasses {
			return true, s
		}

		return true, written(s, in, 0)
	}

	if !comparePasses || out.revision <= s.floor || (in.kind != opCreate && out.prev != s.token) {
		return false, s
	}

	return true, written(s, in, out.revision)
}

// written returns the state after a write at revision, or at an unknown revision for 0.
func written(s keyState, in keyInput, revision int64) keyState {
	next := keyState{floor: max(s.floor, revision)}
	if in.kind != opDelete {
		next.present, next.token, next.revision = true, in.token, revision
	}

	return next
}

// partitionByKey returns the operations of each key, in the order of the keys.
// porcupine: porcupine_test.go: kvModel
func partitionByKey(history []porcupine.Operation) [][]porcupine.Operation {
	byKey := map[string][]porcupine.Operation{}

	for _, o := range history {
		key := o.Input.(keyInput).key
		byKey[key] = append(byKey[key], o)
	}

	partitions := make([][]porcupine.Operation, 0, len(byKey))
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		partitions = append(partitions, byKey[key])
	}

	return partitions
}

// describeKeyOperation describes an operation for the visualization of porcupine.
func describeKeyOperation(input, output any) string {
	in, out := input.(keyInput), output.(keyOutput)

	call := fmt.Sprintf("%s(%s)", in.kind, in.token)
	if in.kind == opGet {
		call = "get"
	}

	switch {
	case out.outcome == outcomeRefused:
		return call + " -> refused"
	case out.outcome == outcomeUnknown:
		return call + " -> unknown"
	case in.kind == opGet && !out.found:
		return call + " -> no object"
	case in.kind == opGet:
		return fmt.Sprintf("%s -> %s at %d", call, out.token, out.revision)
	case in.kind == opCreate:
		return fmt.Sprintf("%s -> done at %d", call, out.revision)
	default:
		return fmt.Sprintf("%s -> done at %d, replaced %s", call, out.revision, out.prev)
	}
}

// porcupineOperations returns each sent write and each done consistent get, after a create of each initial version.
// etcd: tests/robustness/validate/validate.go: prepareAndCategorizeOperations
// etcd: tests/robustness/model/history.go: AppendableHistory.appendFailed
func (h *history) porcupineOperations() []porcupine.Operation {
	ids, next := map[string]int{}, 1
	operations := make([]porcupine.Operation, 0, len(h.ops)+len(h.initial))

	for _, key := range slices.Sorted(maps.Keys(h.initial)) {
		item := h.initial[key]
		operations = append(operations, porcupine.Operation{Input: keyInput{kind: opCreate, key: key, token: item.token},
			Call: beforeRun, Output: keyOutput{revision: item.revision}, Return: beforeRun})
	}

	for _, o := range h.ops {
		isSentWrite := o.kind.isWrite() && o.outcome != outcomeUnsent
		isGet := o.kind == opGet && o.mode == readConsistent && o.outcome == outcomeDone

		if !isSentWrite && !isGet {
			continue
		}

		id, ok := ids[o.client]
		if !ok {
			id, ids[o.client], next = next, next, next+1
		}

		out := keyOutput{outcome: o.outcome, revision: o.revision, prev: o.prev}
		if isGet {
			out = keyOutput{found: o.found, token: o.item.token, revision: o.item.revision}
		}

		end := int64(o.end)
		if o.outcome == outcomeUnknown {
			end, ids[o.client], next = math.MaxInt64, next, next+1
		}

		operations = append(operations, porcupine.Operation{ClientId: id,
			Input: keyInput{kind: o.kind, key: o.key, token: o.token}, Call: int64(o.start), Output: out, Return: end})
	}

	return operations
}

// linearization is the result of the check of porcupine.
type linearization struct {
	// result is the result of porcupine.
	result porcupine.CheckResult

	// keys and operations count what porcupine checked. unknown counts the writes with an unknown outcome.
	keys, operations, unknown int

	// duration is the time of the check.
	duration time.Duration

	// illegal names the keys whose longest partial linearization does not have all their operations.
	illegal []string

	// info has the partial linearizations of each key, for the visualization.
	info porcupine.LinearizationInfo
}

// checkLinearizable checks the operations of the history with porcupine, and again for the visualization at a failure.
func (h *history) checkLinearizable(timeout time.Duration) linearization {
	operations := h.porcupineOperations()
	partitions := partitionByKey(operations)

	l := linearization{keys: len(partitions), operations: len(operations)}

	for _, o := range operations {
		if o.Output.(keyOutput).outcome == outcomeUnknown {
			l.unknown++
		}
	}

	start := time.Now()
	l.result = porcupine.CheckOperationsTimeout(keyModel, operations, timeout)
	l.duration = time.Since(start)

	if l.result == porcupine.Ok {
		return l
	}

	result, info := porcupine.CheckOperationsVerbose(keyModel, operations, timeout)
	if result != porcupine.Illegal {
		return l
	}

	l.info = info

	for i, partials := range info.PartialLinearizations() {
		longest := 0
		for _, partial := range partials {
			longest = max(longest, len(partial))
		}

		if longest < len(partitions[i]) {
			l.illegal = append(l.illegal, partitions[i][0].Input.(keyInput).key)
		}
	}

	return l
}

// err returns the error of a check that did not pass, or nil.
func (l linearization) err() error {
	switch l.result {
	case porcupine.Ok:
		return nil
	case porcupine.Unknown:
		return fmt.Errorf("porcupine did not end its check of %d operations in %v", l.operations, porcupineTimeout)
	case porcupine.Illegal:
		return fmt.Errorf("porcupine finds no linearization of the operations of the keys %s",
			strings.Join(l.illegal, ", "))
	default:
		return errors.New("porcupine gave the result " + string(l.result))
	}
}

// String describes the check for the report of a run.
func (l linearization) String() string {
	return fmt.Sprintf("%s, %d keys, %d operations (%d with an unknown outcome) in %v", l.result, l.keys,
		l.operations, l.unknown, l.duration.Round(time.Millisecond))
}

// visualize writes the visualization of porcupine into a new temporary folder, which stays, and tells where it is.
// etcd: tests/robustness/validate/result.go: LinearizationResult.Visualize
func visualize(l linearization) string {
	dir, err := os.MkdirTemp("", "robustness-porcupine-")
	if err != nil {
		return fmt.Sprintf("no visualization: %v", err)
	}

	path := filepath.Join(dir, "history.html")
	if err := porcupine.VisualizePath(keyModel, l.info, path); err != nil {
		return fmt.Sprintf("no visualization: %v", err)
	}

	return "see the visualization " + path
}
```

package robustness

import (
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
)

// The second check of linearizability: porcupine, with a model of the operations of one key, as the robustness tests
// of etcd do. The operations are a create, an update that replaces the version that it reads, a delete, and a
// consistent get, with each outcome. Porcupine checks each key alone, and needs only what the clients saw. The revision
// witness of history_test.go checks the same operations against the commits of the reference watch. It also checks
// the lists, the watches and the order of the revisions of all keys. The two checks must agree on the operations of
// one key.

// porcupineTimeout is the longest time of one check of porcupine. A check that does not end in it fails, as in etcd.
const porcupineTimeout = 5 * time.Minute

// beforeRun is the time of the creates of the initial state: before each operation of the run.
const beforeRun = -1

// keyInput is an operation of one key for porcupine. token is the token of the value of a create or an update.
type keyInput struct {
	kind  opKind
	key   string
	token string
}

// keyOutput is the result of an operation of one key.
type keyOutput struct {
	outcome outcome

	// revision is the revision of a write that is done, or the mod revision of the object of a get.
	revision int64

	// found tells that a get has an object, and token is the token of that object.
	found bool
	token string

	// prev is the token of the version that a done update or a done delete replaced.
	prev string
}

// keyState is the state of one key in the model.
type keyState struct {
	present bool
	token   string

	// revision is the mod revision of the version, or 0 when the model does not know it: a write with an unknown
	// outcome made the version.
	revision int64

	// floor is the largest revision of a write of the key that the model knows. The revisions follow the order of the
	// writes, so each later write of the key has a larger revision.
	floor int64
}

// keyModel is the model of one key. A done write needs its compare: a create needs no object, and an update or a
// delete needs the version that it replaced. A refused write reports a state, and changes nothing. A write with an
// unknown outcome takes effect at some time after its start, or never: porcupine gives it no end, so it can come after
// each other operation of the key. A get gives the state.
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

// stepGet returns whether a get can give its result in the state s, and the state after it. A get of a version that a
// write with an unknown outcome made gives the revision of that write: the state keeps it.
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
	// The compare of a create needs no object. The compare of an update or a delete needs an object.
	compare := s.present != (in.kind == opCreate)

	switch out.outcome {
	case outcomeRefused:
		// AlreadyExists or NotFound: the state that the compare saw.
		return !compare, s
	case outcomeUnknown:
		if !compare {
			return true, s
		}

		return true, written(s, in, 0)
	}

	if !compare || out.revision <= s.floor || (in.kind != opCreate && out.prev != s.token) {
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

// porcupineOperations returns the operations of the history that porcupine checks: each write, with its outcome, and
// each consistent get that is done. A read that failed has no effect, and the other reads are not linearizable by
// design or read more than one key. The initial version of each key is a create before the run. A write with an
// unknown outcome has no end, so the next operations of its client get another ID: the IDs of porcupine name
// sequential clients for the visualization.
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
		isGet := o.kind == opGet && o.mode == readConsistent && o.outcome == outcomeDone
		if !o.kind.isWrite() && !isGet {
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
	result porcupine.CheckResult

	// keys and operations count what porcupine checked. unknown counts the writes with an unknown outcome.
	keys, operations, unknown int

	duration time.Duration

	// illegal names the keys whose operations have no linearization. info has the partial linearizations of each
	// key, for the visualization.
	illegal []string
	info    porcupine.LinearizationInfo
}

// checkLinearizable checks the single-key operations of the history with porcupine. When the operations of a key have
// no linearization, a second check gives the partial linearizations for the visualization.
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

	// The longest partial linearization of a key with a linearization has all the operations of the key.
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

// visualize writes the visualization of porcupine into the folder dir, and returns the path of the file. The file
// shows the partial linearizations of each key.
// etcd: tests/robustness/validate/result.go: LinearizationResult.Visualize
func (l linearization) visualize(dir string) (string, error) {
	path := filepath.Join(dir, "history.html")

	return path, porcupine.VisualizePath(keyModel, l.info, path)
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

// String describes the check for the summary of a run.
func (l linearization) String() string {
	return fmt.Sprintf("%s, %d keys, %d operations (%d with an unknown outcome) in %v", l.result, l.keys,
		l.operations, l.unknown, l.duration.Round(time.Millisecond))
}

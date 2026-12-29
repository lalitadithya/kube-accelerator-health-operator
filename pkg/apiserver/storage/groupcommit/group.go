package groupcommit

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// Write is one write of a group.
type Write struct {
	// Key is the key of the write.
	Key string

	// Value is the new value, or nil for a delete.
	Value []byte

	// Expected is the mod revision of the entry that the write replaces, or 0 for a create.
	Expected int64

	// Replaced is the stored entry that an update or a delete replaces, or nil for a create. Check sets it.
	Replaced *mvcc.Entry

	// ctx ends when the caller of the write stops to wait, at the latest at the timeout of the write.
	ctx context.Context

	// queued is the time at which the write entered the queue.
	queued time.Time

	// answer gets the result of the write, once.
	answer chan result

	// answered tells that the write got its result.
	answered bool
}

// result is the revision of a write, or its error.
type result struct {
	// revision is the revision of the write.
	revision int64

	// err is the error of the write.
	err error
}

// reply gives the write its result.
func (w *Write) reply(revision int64, err error) {
	w.answer <- result{
		revision: revision,
		err:      err,
	}

	w.answered = true
}

// Group is the writes of one transaction, in queue order.
type Group struct {
	// writes are the writes of the group.
	writes []*Write

	// passed are the writes that passed the last Check.
	passed []*Write

	// refused are the writes that a stored entry refused in the last Check.
	refused []*Write

	// held are the writes that an earlier write of the group refused in the last Check.
	held []*Write

	// deadline is the earliest deadline of the writes.
	deadline time.Time
}

// add adds a write to the group.
func (g *Group) add(write *Write) {
	g.writes = append(g.writes, write)

	deadline, _ := write.ctx.Deadline()
	if g.deadline.IsZero() || deadline.Before(g.deadline) {
		g.deadline = deadline
	}
}

// Keys returns the keys of the writes of the group with no result, each key once, in order.
func (g *Group) Keys() []string {
	keys := make([]string, 0, len(g.writes))

	for _, write := range g.writes {
		if !write.answered {
			keys = append(keys, write.Key)
		}
	}

	slices.Sort(keys)

	return slices.Compact(keys)
}

// HasDelete reports whether a write of the group with no result deletes its key.
func (g *Group) HasDelete() bool {
	for _, write := range g.writes {
		deletes := !write.answered && write.Value == nil
		if deletes {
			return true
		}
	}

	return false
}

// Check checks the writes with no result in queue order, against stored and the earlier writes, and returns the passed.
func (g *Group) Check(stored map[string]*mvcc.Entry) []*Write {
	entries := make(map[string]*mvcc.Entry, len(stored))
	maps.Copy(entries, stored)

	changed := map[string]bool{}

	g.passed = nil
	g.refused = nil
	g.held = nil

	for _, write := range g.writes {
		if write.answered {
			continue
		}

		entry := entries[write.Key]

		switch {
		case passes(write, entry, changed[write.Key]):
			write.Replaced = entry
			entries[write.Key] = entryAfter(write)
			changed[write.Key] = true
			g.passed = append(g.passed, write)
		case changed[write.Key]:
			g.held = append(g.held, write)
		default:
			g.refused = append(g.refused, write)
		}
	}

	return g.passed
}

// AnswerRefusals gives mvcc.ErrConflict now to the writes that stored refused: only for committed entries under a lock.
func (g *Group) AnswerRefusals() {
	for _, write := range g.refused {
		write.reply(0, mvcc.ErrConflict)
	}

	g.refused = nil
}

// passes reports whether the write passes against entry, which an earlier write of the group set when fromGroup.
func passes(write *Write, entry *mvcc.Entry, fromGroup bool) bool {
	if write.Expected == 0 {
		return entry == nil
	}

	return entry != nil && !fromGroup && entry.ModRevision == write.Expected
}

// entryAfter returns the entry of the key after the write: no entry for a delete, else its value with no revision.
func entryAfter(write *Write) *mvcc.Entry {
	if write.Value == nil {
		return nil
	}

	return &mvcc.Entry{Key: write.Key, Value: write.Value}
}

// commit gives the results after the commit: the revisions from first to the passed writes, and conflicts to the rest.
func (g *Group) commit(first int64) {
	revision := first

	for _, write := range g.passed {
		write.reply(revision, nil)

		revision++
	}

	for _, write := range slices.Concat(g.refused, g.held) {
		write.reply(0, mvcc.ErrConflict)
	}
}

// fail gives the error of the group to each write with no result.
func (g *Group) fail(err error) {
	for _, write := range g.writes {
		if !write.answered {
			write.reply(0, fmt.Errorf("failed to write %s: %w", write.Key, err))
		}
	}
}

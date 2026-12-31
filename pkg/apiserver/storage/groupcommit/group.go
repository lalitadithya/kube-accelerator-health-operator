package groupcommit

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// errKeyChanged is the answer to a write whose key changed after the read of its expected revision.
var errKeyChanged = fmt.Errorf("the key changed after the read: %w", sharederrors.ErrConflict)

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

// AnswerRefusals gives ErrConflict now to the writes that stored refused: only for committed entries under a lock.
func (g *Group) AnswerRefusals() {
	for _, write := range g.refused {
		write.reply(0, errKeyChanged)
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
		write.reply(0, errKeyChanged)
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

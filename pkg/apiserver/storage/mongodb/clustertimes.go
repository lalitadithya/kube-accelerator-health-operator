package mongodb

import (
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// clusterTimes keeps in memory the cluster times of the last keptTimes revisions of each source.
type clusterTimes struct {
	// mu guards sources and next.
	mu sync.Mutex

	// sources holds a ring of revisions and their times for each source.
	sources [timeSources][keptTimes]revisionTime

	// next is the next place in the ring of each source.
	next [timeSources]int
}

// add records the cluster time of a revision from a source.
func (c *clusterTimes) add(source int, revision int64, at bson.Timestamp) {
	if at.IsZero() {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.sources[source][c.next[source]] = revisionTime{revision: revision, time: at}
	c.next[source] = (c.next[source] + 1) % keptTimes
}

// at returns the newest known time at or before the commit of revision: a change stream from it has each later event.
func (c *clusterTimes) at(revision int64) (bson.Timestamp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var newest revisionTime

	for i := range c.sources {
		for _, known := range c.sources[i] {
			atOrBefore := known.revision > 0 && known.revision <= revision
			notOlder := known.revision >= newest.revision

			if atOrBefore && notOlder {
				newest = known
			}
		}
	}

	return newest.time, newest.revision > 0
}

// exact returns the time of an event or a list of revision: the state of exactly revision, or of the end of its group.
func (c *clusterTimes) exact(revision int64) (bson.Timestamp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, source := range []int{eventTimes, listTimes} {
		for _, known := range c.sources[source] {
			if known.revision == revision {
				return known.time, true
			}
		}
	}

	return bson.Timestamp{}, false
}

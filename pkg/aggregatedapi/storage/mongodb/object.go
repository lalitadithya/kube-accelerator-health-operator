package mongodb

import (
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// object is the document of the current entry of a key in <resource>_objects, or of the tombstone of a delete.
type object struct {
	// Key is the ID of the document: the key of the entry in hex.
	Key string `bson:"_id"`

	// Value is the value of the entry.
	Value []byte `bson:"value"`

	// Rev is the mod revision of the entry.
	Rev int64 `bson:"rev"`

	// Deleted marks the tombstone of a delete: the last value, at the revision of the delete.
	Deleted bool `bson:"deleted,omitempty"`
}

// entry returns the entry of an object.
func (o *object) entry() (*mvcc.Entry, error) {
	key, err := decodeKey(o.Key)
	if err != nil {
		return nil, fmt.Errorf("failed to read the key of the entry: %w", err)
	}

	entry := &mvcc.Entry{
		Key:         key,
		Value:       nonNil(o.Value),
		ModRevision: o.Rev,
	}

	return entry, nil
}

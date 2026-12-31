package mongodbtest

import (
	"go.mongodb.org/mongo-driver/v2/bson"
)

// currentOp is an operation or an idle cursor of $currentOp.
type currentOp struct {
	// Namespace is the namespace of the cursor: <database>.<collection>.
	Namespace string `bson:"ns"`

	// Cursor is the cursor of the operation.
	Cursor struct {
		// ID is the ID of the cursor.
		ID int64 `bson:"cursorId"`

		// Command is the command that opened the cursor.
		Command struct {
			// Pipeline is the pipeline of the command: $changeStream first for a change stream.
			Pipeline []bson.Raw `bson:"pipeline"`
		} `bson:"originatingCommand"`
	} `bson:"cursor"`
}

// changeStream reports whether the cursor of the operation is the cursor of a change stream.
func (op currentOp) changeStream() bool {
	if len(op.Cursor.Command.Pipeline) == 0 {
		return false
	}

	_, err := op.Cursor.Command.Pipeline[0].LookupErr("$changeStream")

	return err == nil
}

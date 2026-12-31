package evaluator

// DrainAction is the next step of a drain.
// NVSentinel: node-drainer/pkg/evaluator/types.go: DrainAction
type DrainAction int

// The steps of a drain.
// NVSentinel: node-drainer/pkg/evaluator/types.go: ActionWait
const (
	// ActionWait waits for a change of the pods.
	ActionWait DrainAction = iota
	// ActionEvictImmediate evicts the pods of the mode Evict.
	ActionEvictImmediate
	// ActionEvictWithTimeout deletes the pods of the mode DeleteAfterTimeout after their timeout.
	ActionEvictWithTimeout
	// ActionCheckCompletion waits until the pods of the mode WaitForCompletion end.
	ActionCheckCompletion
	// ActionUpdateStatus records the end of the drain: no selected pod stays.
	ActionUpdateStatus
)

// String returns the name of the action, for the logs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: DrainAction.String
func (a DrainAction) String() string {
	if name, ok := drainActionNames[a]; ok {
		return name
	}

	return "Unknown"
}

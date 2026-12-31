package events

// The limits of the Events of the recorder of one controller, in Events a second.
const (
	// warningLimit is the most `Warning` Events a second.
	warningLimit = 5
	// normalLimit is the most `Normal` Events a second.
	normalLimit = 5
)

// maxMessage is the most bytes of the message of an Event: the limit of the note of an events.k8s.io/v1 Event.
const maxMessage = 1024

// eventAction is the action of each Event, which the interface of the recorder needs and the core/v1 recorder drops.
const eventAction = "Reconcile"

// conditionState is the type and the reason of a condition.
type conditionState struct {
	// conditionType is the type of the condition.
	conditionType string
	// reason is the reason of the condition.
	reason string
}

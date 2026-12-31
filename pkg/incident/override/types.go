package override

// The fields that a rule changes, in the metric overridesApplied.
const (
	// fieldStatus is the status of an incident.
	fieldStatus = "status"
	// fieldRecoveryLadder is the recovery ladder of an incident.
	fieldRecoveryLadder = "recoveryLadder"
)

// The limits of the rules, from the markers of the API.
const (
	// maxRules is the most rules of a file.
	maxRules = 16
	// maxNameLength is the longest name of a rule.
	maxNameLength = 63
	// maxWhenLength is the longest when expression of a rule.
	maxWhenLength = 4096
)

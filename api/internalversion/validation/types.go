package validation

// The limits of a report.
const (
	// MaxNameLength is the limit of the node, the entity ID, the entity name and a test name: a DNS subdomain.
	MaxNameLength = 253

	// MaxAgentLength is the limit of the agent: namespace/name of the service account of its token.
	MaxAgentLength = 128

	// MaxTokenLength is the limit of the component kind, the action of a step and the key of a measurement.
	MaxTokenLength = 64

	// MaxLabelLength is the limit of the label of a group of entities.
	MaxLabelLength = 381

	// MaxReasonLength is the limit of the reason of an incident, in PascalCase.
	MaxReasonLength = 32

	// MaxReportImpacts is the maximum number of entities of a report.
	MaxReportImpacts = 64

	// MaxSteps is the maximum number of steps of a recovery ladder.
	MaxSteps = 16

	// MaxTests is the maximum number of validation tests: the limit of the tests of a ValidationRequest.
	MaxTests = 16

	// MaxMeasurements is the maximum number of measurements: the limit of the parameters of a RemediationRequest.
	MaxMeasurements = 32

	// MaxMeasurementBytes is the maximum size of the JSON of one measurement.
	MaxMeasurementBytes = 1024
)

package celrule

import (
	"math"
)

// The cost limit and the interrupt checks of the evaluation of each program.
const (
	// PerCallLimit is the highest cost of one evaluation: an evaluation that costs more stops with an error.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/apis/cel/config.go: PerCallLimit
	PerCallLimit = 1000000

	// CheckFrequency is the number of iterations of a comprehension between two checks of the end of the context.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/apis/cel/config.go: CheckFrequency
	CheckFrequency = 100
)

// The CEL variables of the rules.
// NVSentinel: commons/pkg/celrule/celrule.go: EventVar
const (
	// IncidentVar is the CEL variable that an Incident rule reads.
	IncidentVar = "incident"
	// NodeVar is the CEL variable that a Node rule reads.
	NodeVar = "node"
	// PodVar is the CEL variable that a Pod rule reads.
	PodVar = "pod"
	// StatusVar is the CEL variable that the passIf expression of a ValidationTest reads: the status of a test runner.
	StatusVar = "status"
	// ReportVar is the CEL variable that an override rule reads: one incident of a call, as its IncidentReport has it.
	ReportVar = "report"
)

// unboundedSize is the size limit of a list or a map of a view: none.
const unboundedSize = math.MaxInt

// ResourceSlicesVar is the CEL variable of the ResourceSlices of the node, which a criterion and a NewNode rule read.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSlicesVariable
const ResourceSlicesVar = "resourceSlices"

// managedFieldsSegment is the path segment of the managed fields in the metadata of a Node, which no cache keeps.
const managedFieldsSegment = "managedFields"

// managedFieldsField is the Node field of the managed fields, as a rule names it.
const managedFieldsField = "node.metadata.managedFields"

// binding is what a variable of an exists call holds.
type binding int

const (
	// unbound is a name that no exists call binds.
	unbound binding = iota
	// boundImpact is the variable of incident.impact.exists: one impact of the entry.
	boundImpact
)

// ResourceSliceWatch is what expressions read of the ResourceSlices: whether they read them, and of which drivers.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceWatch
type ResourceSliceWatch struct {
	// Enabled is true when an expression reads the variable resourceSlices.
	Enabled bool
	// Drivers are the drivers of the only ResourceSlices that the expressions read, sorted, or nil for every driver.
	Drivers []string
}

// The keys of the views: the views, their types and the scope analysis of a rule use them.
const (
	// reasonKey is the reason of an impact or of a report.
	reasonKey = "reason"
	// agentKey is the agent of an impact or of a report.
	agentKey = "agent"
	// scopeKey is the scope of a recovery step or of an impact of a report.
	scopeKey = "scope"
	// typeKey is the type of an entry.
	typeKey = "type"
	// selectorKey is the selector of an entry.
	selectorKey = "selector"
	// impactKey is the list of the impacts of an entry.
	impactKey = "impact"
	// entityKey is the entity of an impact.
	entityKey = "entity"
	// recoveryLadderKey is the recovery ladder of an impact or of a report.
	recoveryLadderKey = "recoveryLadder"
	// validationTestsKey is the list of the tests of an impact or of a report.
	validationTestsKey = "validationTests"
)

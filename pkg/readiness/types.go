package readiness

import (
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// The limits of the criteria, from the markers of the API.
const (
	// maxCriteria is the most criteria of a file.
	maxCriteria = 16
	// maxNameLength is the longest name of a criterion.
	maxNameLength = 63
	// maxExpressionLength is the longest expression of a criterion.
	maxExpressionLength = 4096
)

// RecheckPeriod is the time of the fallback reconcile of a node that waits for the criteria, such as one on now().
const RecheckPeriod = 30 * time.Second

// Criterion is a readiness criterion, compiled.
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: CriteriaSpec
type Criterion struct {
	// Name is the name of the criterion.
	Name string
	// Expression is the CEL expression of the criterion.
	Expression string
	// Uncached is the Node field outside the cache that the criterion reads, or empty.
	Uncached string
	// rule is the compiled expression.
	rule *celrule.NodeRule
}

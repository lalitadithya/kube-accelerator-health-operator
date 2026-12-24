package celrule

import (
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"k8s.io/apimachinery/pkg/api/resource"
)

// ResourceSlicesVar is the CEL variable of the ResourceSlices of the node, which a criterion and a NewNode rule read.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSlicesVariable
const ResourceSlicesVar = "resourceSlices"

// CriteriaOptions returns the CEL options of the readiness criteria: resourceSlices, quantity(), now(), and more.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: buildCELEnvironment
func CriteriaOptions() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Variable(ResourceSlicesVar, cel.ListType(cel.DynType)),
		cel.CrossTypeNumericComparisons(true),
		cel.Function(
			"quantity",
			cel.Overload("quantity_string", []*cel.Type{cel.StringType}, cel.DoubleType, cel.UnaryBinding(quantityToDouble)),
		),
		cel.Function(
			"now",
			cel.Overload(
				"now_",
				nil,
				cel.TimestampType,
				cel.FunctionBinding(func(_ ...ref.Val) ref.Val {
					return types.Timestamp{Time: time.Now()}
				}),
			),
		),
	}
}

// quantityToDouble returns the value of a Kubernetes quantity in a string as a double, or the error of CEL.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: quantityToDouble
func quantityToDouble(val ref.Val) ref.Val {
	text, ok := val.Value().(string)
	if !ok {
		return types.NewErr("quantity: expected string, got %T", val.Value())
	}

	quantity, err := resource.ParseQuantity(text)
	if err != nil {
		return types.NewErr("quantity: parse %q: %v", text, err)
	}

	return types.Double(quantity.AsApproximateFloat64())
}

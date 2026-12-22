package celfields

import (
	"testing"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/ext"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestCELFields runs the specs of the package. They test pure functions, so the suite starts no API server.
func TestCELFields(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "CEL Fields Suite")
}

// The variables of the specs, as the kubernetes-object-monitor of NVSentinel and the Node rules bind them.
const (
	// testResourceVar is the object variable of the kubernetes-object-monitor.
	testResourceVar = "resource"
	// testLookupFunc is the lookup function of the kubernetes-object-monitor.
	testLookupFunc = "lookup"
	// testNodeVar is the variable of a Node rule.
	testNodeVar = "node"
)

// newTestEnv returns an environment with both object variables, the lookup() function and the string extensions.
func newTestEnv() *cel.Env {
	env, err := cel.NewEnv(
		cel.Variable(testResourceVar, cel.DynType),
		cel.Variable(testNodeVar, cel.DynType),
		cel.Variable("now", cel.TimestampType),
		cel.Function(testLookupFunc,
			cel.Overload("lookup_string_string_string_string",
				[]*cel.Type{cel.StringType, cel.StringType, cel.StringType, cel.StringType},
				cel.DynType,
			),
		),
		ext.Strings(),
	)
	Expect(err).NotTo(HaveOccurred())

	return env
}

// compile parses and checks expression, and fails the spec when it does not build.
func compile(env *cel.Env, expression string) *cel.Ast {
	compiled, issues := env.Compile(expression)
	Expect(issues.Err()).NotTo(HaveOccurred())

	return compiled
}

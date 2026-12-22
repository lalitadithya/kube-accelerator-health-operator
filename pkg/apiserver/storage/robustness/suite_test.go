package robustness

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// TestRobustness runs the robustness tests of the storage layer, and the specs of the checks of a history.
func TestRobustness(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Storage Robustness Suite")
}

// The example types of k8s.io/apiserver, as in the conformance tests.
var (
	// scheme holds the example types.
	scheme = runtime.NewScheme()

	// codec encodes the example types in the version v1.
	codec = serializer.NewCodecFactory(scheme).LegacyCodec(examplev1.SchemeGroupVersion)
)

// init adds the example types to the scheme.
func init() {
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
}

// extraChecks are checks of the history of a robustness run, which the run calls after the witness. A file of the folder
// adds one in its init function, as the porcupine check of README.md does.
var extraChecks []func(h *history) error

// The watch cache serves the consistent reads and the streamed lists, as in the apiserver.
var _ = BeforeSuite(func() {
	DeferCleanup(mvcc.UseStoreFeatures())
})

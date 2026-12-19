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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
)

// TestRobustness runs the robustness tests of the storage layer on a MongoDB replica set of three containers. It also
// runs the specs of the checks of a history. The robustness tests have the Ginkgo label robustness: "make
// robustness" runs them, and "make test" leaves them out. The specs of the checks need no MongoDB.
func TestRobustness(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Storage Robustness Suite")
}

// The example types of k8s.io/apiserver, as in the conformance tests.
var (
	scheme = runtime.NewScheme()
	codec  = serializer.NewCodecFactory(scheme).LegacyCodec(examplev1.SchemeGroupVersion)
)

func init() {
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
}

// The watch cache serves the consistent reads and the streamed lists, as in the apiserver.
var _ = BeforeSuite(func() {
	DeferCleanup(conformance.UseStoreFeatures())
})

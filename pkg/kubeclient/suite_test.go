package kubeclient

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestKubeClient runs the specs of the package on the API server of envtest.
func TestKubeClient(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Kube Client Suite")
}

// env is the API server of the specs.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// nameCounter gives each object of the specs its own number.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// createNode creates a node with labels and annotations for the spec, and returns the node that the API server serves.
func createNode(ctx context.Context, labels, annotations map[string]string) *corev1.Node {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:        uniqueName("node"),
		Labels:      labels,
		Annotations: annotations,
	}}

	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})

	return node
}

// liveNode reads the node from the API server.
func liveNode(ctx context.Context, name string) *corev1.Node {
	node, err := env.Clientset.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	Expect(err).NotTo(HaveOccurred())

	return node
}

// writeNode changes the node with a merge patch, as another writer does, and returns the stored node.
func writeNode(ctx context.Context, name, patch string) *corev1.Node {
	node, err := env.Clientset.CoreV1().Nodes().Patch(ctx, name, types.MergePatchType, []byte(patch),
		metav1.PatchOptions{})
	Expect(err).NotTo(HaveOccurred())

	return node
}

// recordedRequest is one request of a clientset to the API server: its verb, its query, and its body.
type recordedRequest struct {
	// verb is the HTTP method of the request, in lowercase.
	verb string
	// query is the query string of the URL of the request.
	query string
	// body is the body of the request.
	body string
}

// requestRecorder records the requests of a clientset to the API server, and changes no request and no response.
type requestRecorder struct {
	// next sends the requests to the API server.
	next http.RoundTripper

	// mu guards requests and beforeGet.
	mu sync.Mutex
	// requests are the recorded requests since the last reset.
	requests []recordedRequest
	// beforeGet, when set, runs before the recorder sends a read, as another caller of the patcher.
	beforeGet func()
}

// RoundTrip records the request, and sends it to next.
func (r *requestRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	request := recordedRequest{verb: strings.ToLower(req.Method), query: req.URL.RawQuery}

	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			return nil, err
		}

		content, err := io.ReadAll(body)
		if err != nil {
			return nil, err
		}

		request.body = string(content)
	}

	r.mu.Lock()
	r.requests = append(r.requests, request)
	beforeGet := r.beforeGet
	r.mu.Unlock()

	if request.verb == "get" && beforeGet != nil {
		beforeGet()
	}

	return r.next.RoundTrip(req)
}

// verbs returns the verbs of the requests since the last reset.
func (r *requestRecorder) verbs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	verbs := make([]string, 0, len(r.requests))
	for _, request := range r.requests {
		verbs = append(verbs, request.verb)
	}

	return verbs
}

// patches returns the bodies of the patches since the last reset.
func (r *requestRecorder) patches() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var patches []string

	for _, request := range r.requests {
		if request.verb == "patch" {
			patches = append(patches, request.body)
		}
	}

	return patches
}

// queries returns the queries of the patches since the last reset.
func (r *requestRecorder) queries() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var queries []string

	for _, request := range r.requests {
		if request.verb == "patch" {
			queries = append(queries, request.query)
		}
	}

	return queries
}

// reset drops the recorded requests.
func (r *requestRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.requests = nil
}

// recordedNodes returns the nodes of a clientset of the API server whose requests the recorder records.
func recordedNodes() (typedcorev1.NodeInterface, *requestRecorder) {
	recorder := &requestRecorder{}

	config := rest.CopyConfig(env.Config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		recorder.next = next

		return recorder
	})

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	return clientset.CoreV1().Nodes(), recorder
}

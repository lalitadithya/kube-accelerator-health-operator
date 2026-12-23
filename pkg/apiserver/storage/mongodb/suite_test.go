package mongodb

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/mongo"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// clientTimeout is the timeout of the clients of the specs, as the default of --mongodb-timeout.
const clientTimeout = 10 * time.Second

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually, also with a context, which has no default timeout.
	eventuallyTimeout = 30 * time.Second
	// pollingInterval is the time between two tries of an Eventually, as the default of Gomega.
	pollingInterval = 10 * time.Millisecond
)

var (
	// suite is the *testing.T of the suite: each conformance spec of k8s.io/apiserver runs as a subtest of it.
	suite *testing.T

	// server is the replica set of the suite.
	server *mongodbtest.Server

	// client is the client of the drivers of the specs.
	client *mongo.Client
)

// TestMongoDB runs the specs of the MongoDB driver, with no API server.
func TestMongoDB(t *testing.T) {
	suite = t

	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server MongoDB Storage Suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)

	var err error

	server, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	if server.Container() != "" {
		AddReportEntry("MongoDB container", server.Container())
	}

	client = connect(ctx)
})

// connect returns a new client of the server of the suite, and disconnects it at the end of the spec or the suite.
func connect(ctx context.Context) *mongo.Client {
	GinkgoHelper()

	c, err := Connect(ctx, server.URI, clientTimeout)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(Disconnect(c)).To(Succeed()) })

	return c
}

// openDriver opens the driver of the resource pods in a new database, and closes it at the end of the test.
func openDriver(t conformance.T) mvcc.Driver {
	t.Helper()

	d, err := Open(context.Background(), client, server.NewDatabase(), "pods")
	if err != nil {
		t.Fatalf("failed to open the driver: %v", err)
	}

	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Fatalf("failed to close the driver: %v", err)
		}
	})

	return d
}

var _ = Describe("The MongoDB driver", func() {
	conformance.Describe(conformance.Options{
		Suite:     func() *testing.T { return suite },
		NewDriver: openDriver,
	})
})

var _ = Describe("The MongoDB driver under the watch cache of the apiserver", func() {
	conformance.Describe(conformance.Options{
		Suite:     func() *testing.T { return suite },
		Name:      "cacher-apiserver",
		NewDriver: openDriver,
		Cacher:    true,
	})
})

// The example types of k8s.io/apiserver, as in the conformance tests.
var (
	// scheme has the example types.
	scheme = runtime.NewScheme()

	// codec encodes the example types in the version v1.
	codec = serializer.NewCodecFactory(scheme).LegacyCodec(examplev1.SchemeGroupVersion)
)

// init adds the example types to scheme.
func init() {
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
}

// newStore returns a store of the example Pods over a new driver of c in database, and closes both when the spec ends.
func newStore(ctx context.Context, c *mongo.Client, database string) (*mvcc.Store, *Driver) {
	GinkgoHelper()

	d, err := Open(ctx, c, database, "pods")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	s, err := mvcc.New(d, mvcc.Config{Codec: codec, ResourcePrefix: "/pods/",
		GroupResource: schema.GroupResource{Resource: "pods"}})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(s.Close)

	return s, d
}

// createPod creates the Pod ns/name in the store, and returns its revision.
func createPod(ctx context.Context, s *mvcc.Store, name string) int64 {
	GinkgoHelper()

	in, out := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}}, &example.Pod{}
	Expect(s.Create(ctx, "/pods/ns/"+name, in, out, 0)).To(Succeed())

	return revisionOf(out.ResourceVersion)
}

// revisionOf returns the revision of a resourceVersion, and fails the spec when it is not a number.
func revisionOf(resourceVersion string) int64 {
	GinkgoHelper()

	var revision int64

	_, err := fmt.Sscan(resourceVersion, &revision)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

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

var (
	// suite is the *testing.T of the suite. The conformance tests of k8s.io/apiserver need a *testing.T, so each spec
	// runs its test as a subtest of it.
	suite *testing.T

	// server is the mongod of the suite, and client is the client of the drivers of the specs.
	server *mongodbtest.Server
	client *mongo.Client
)

// TestMongoDB runs the specs of the MongoDB driver. They use the replica set of MONGODB_URI, or a container of MongoDB
// that the suite starts with docker. The suite fails when it has neither. Each spec uses a new database. The specs
// need no API server.
func TestMongoDB(t *testing.T) {
	suite = t

	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server MongoDB Storage Suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)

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

var _ = Describe("The MongoDB driver under the watch cache", func() {
	conformance.Describe(conformance.Options{
		Suite:     func() *testing.T { return suite },
		Name:      "cacher",
		NewDriver: openDriver,
		Cacher:    true,
	})
})

var _ = Describe("The MongoDB driver under the watch cache of the apiserver", func() {
	conformance.Describe(conformance.Options{
		Suite:         func() *testing.T { return suite },
		Name:          "cacher-apiserver",
		NewDriver:     openDriver,
		Cacher:        true,
		StoreFeatures: true,
	})
})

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

// newStore returns a store of the example Pods over a new driver on client, in database. It closes the store and the
// driver at the end of the spec.
func newStore(ctx context.Context, c *mongo.Client, database string) (*mvcc.Store, *Driver) {
	GinkgoHelper()

	d, err := Open(ctx, c, database, "pods")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	s, err := mvcc.New(d, mvcc.Config{Codec: codec, NewFunc: func() runtime.Object { return &example.Pod{} },
		ResourcePrefix: "/pods/", GroupResource: schema.GroupResource{Resource: "pods"}})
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

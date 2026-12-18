package mvcc_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
)

// TestMVCC runs the specs of the policies of the storage layer that the conformance tests of k8s.io/apiserver do not
// pin. They check the refusals of the narrow contract, a watch from a list, and a driver whose watch fails. They also
// check a list at an older revision, and a resourceVersion of an earlier database. The specs that need MongoDB use a
// new database of the replica set of MONGODB_URI, or of a container of the suite. The others use SQLite files.
func TestMVCC(t *testing.T) {
	RegisterFailHandler(Fail)
	SetDefaultEventuallyTimeout(5 * time.Second)
	RunSpecs(t, "API Server MVCC Storage Suite")
}

var (
	// replicaSet is the MongoDB of the suite, and mongoClient is the client of the drivers of the specs.
	replicaSet  *mongodbtest.Server
	mongoClient *mongo.Client
)

var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	replicaSet, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(replicaSet.Stop)

	mongoClient, err = mongodb.Connect(ctx, replicaSet.URI, 10*time.Second)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(mongodb.Disconnect(mongoClient)).To(Succeed()) })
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

// openDriver opens the MongoDB driver of the example Pods in the database, and closes it at the end of the spec. Two
// drivers of one database are two apiservers.
func openDriver(ctx context.Context, database string) *mongodb.Driver {
	GinkgoHelper()

	d, err := mongodb.Open(ctx, mongoClient, database, "pods")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	return d
}

// newStore returns a store of the example Pods in a new database of MongoDB. It closes the store at the end of the
// spec.
func newStore(ctx context.Context) *mvcc.Store {
	GinkgoHelper()

	return newStoreOver(openDriver(ctx, replicaSet.NewDatabase()))
}

// newSQLiteStore returns a store of the example Pods in a new SQLite file. It closes the store and the file at the end
// of the spec.
func newSQLiteStore(ctx context.Context) *mvcc.Store {
	GinkgoHelper()

	d, err := sqlite.Open(ctx, filepath.Join(GinkgoT().TempDir(), "storage.db"))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	return newStoreOver(d)
}

// newStoreOver returns a store of the example Pods over the driver, and closes it at the end of the spec.
func newStoreOver(driver mvcc.Driver) *mvcc.Store {
	GinkgoHelper()

	s, err := mvcc.New(driver, config)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(s.Close)

	return s
}

// config is the configuration of the stores of the example Pods.
var config = mvcc.Config{Codec: codec, NewFunc: func() runtime.Object { return &example.Pod{} },
	ResourcePrefix: "/pods/", GroupResource: schema.GroupResource{Resource: "pods"}}

// create creates the Pods ns/<prefix>-<i> for i in [0, n), and returns the resourceVersion of the last one.
func create(ctx context.Context, s storage.Interface, prefix string, n int) string {
	GinkgoHelper()

	out := &example.Pod{}

	for i := range n {
		pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: fmt.Sprintf("%s-%04d", prefix, i)}}
		Expect(s.Create(ctx, "/pods/ns/"+pod.Name, pod, out, 0)).To(Succeed())
	}

	return out.ResourceVersion
}

// list lists all the Pods of the store, and returns the resourceVersion of the list. A MongoDB driver then knows the
// cluster time of that revision, as after the list of the watch cache.
func list(ctx context.Context, s *mvcc.Store) string {
	GinkgoHelper()

	pods := &example.PodList{}
	Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything}, pods)).
		To(Succeed())

	return pods.ResourceVersion
}

// watchFrom starts a watch of all the Pods of the store from the resourceVersion, and stops it at the end of the spec.
func watchFrom(ctx context.Context, s *mvcc.Store, resourceVersion string) watch.Interface {
	GinkgoHelper()

	w, err := s.Watch(ctx, "/pods/", storage.ListOptions{ResourceVersion: resourceVersion, Recursive: true,
		Predicate: storage.Everything})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(w.Stop)

	return w
}

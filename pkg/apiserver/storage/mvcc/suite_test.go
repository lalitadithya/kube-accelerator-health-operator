package mvcc_test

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
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// TestMVCC runs the specs of the policies of the storage layer that the conformance tests do not pin.
func TestMVCC(t *testing.T) {
	RegisterFailHandler(Fail)
	SetDefaultEventuallyTimeout(5 * time.Second)
	RunSpecs(t, "API Server MVCC Storage Suite")
}

// clientTimeout is the timeout of the client of the drivers of the specs.
const clientTimeout = 10 * time.Second

var (
	// replicaSet is the MongoDB of the suite.
	replicaSet *mongodbtest.Server

	// mongoClient is the client of the drivers of the specs.
	mongoClient *mongo.Client

	// groupOptions are the options of the committers of the drivers of the specs.
	groupOptions = groupcommit.Options{
		MaxWrites: groupcommit.DefaultMaxWrites,
		MaxBytes:  groupcommit.DefaultMaxBytes,
		Timeout:   clientTimeout,
	}
)

var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	replicaSet, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(replicaSet.Stop)

	mongoClient, err = mongodb.Connect(ctx, replicaSet.URI, clientTimeout)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(mongodb.Disconnect(mongoClient)).To(Succeed()) })
})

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

// openDriver opens a MongoDB driver of the example Pods in the database, and closes it at the end of the spec.
func openDriver(ctx context.Context, database string) *mongodb.Driver {
	GinkgoHelper()

	driver, err := mongodb.Open(ctx, mongoClient, database, "pods", groupOptions, nil)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// newStore returns a store of the example Pods in a new database of MongoDB, and closes it at the end of the spec.
func newStore(ctx context.Context) *mvcc.Store {
	GinkgoHelper()

	return newStoreOver(openDriver(ctx, replicaSet.NewDatabase()))
}

// newStoreOver returns a store of the example Pods over the driver, and closes it at the end of the spec.
func newStoreOver(driver mvcc.Driver) *mvcc.Store {
	GinkgoHelper()

	store, err := mvcc.New(driver, config)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(store.Close)

	return store
}

// config is the configuration of the stores of the example Pods.
var config = mvcc.Config{
	Codec:          codec,
	ResourcePrefix: "/pods/",
	GroupResource:  schema.GroupResource{Resource: "pods"},
}

// create creates the Pods ns/<prefix>-<number> for each number below count, and returns the last resourceVersion.
func create(ctx context.Context, store storage.Interface, prefix string, count int) string {
	GinkgoHelper()

	out := &example.Pod{}

	for i := range count {
		pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: fmt.Sprintf("%s-%04d", prefix, i)}}
		Expect(store.Create(ctx, "/pods/ns/"+pod.Name, pod, out, 0)).To(Succeed())
	}

	return out.ResourceVersion
}

// list lists all the Pods of the store, and returns the resourceVersion of the list.
func list(ctx context.Context, store *mvcc.Store) string {
	GinkgoHelper()

	options := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
	pods := &example.PodList{}
	Expect(store.GetList(ctx, "/pods/", options, pods)).To(Succeed())

	return pods.ResourceVersion
}

// watchFrom starts a watch of all the Pods of the store from the resourceVersion, and stops it at the end of the spec.
func watchFrom(ctx context.Context, store *mvcc.Store, resourceVersion string) watch.Interface {
	GinkgoHelper()

	podWatch, err := store.Watch(ctx, "/pods/", storage.ListOptions{
		ResourceVersion: resourceVersion,
		Recursive:       true,
		Predicate:       storage.Everything,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(podWatch.Stop)

	return podWatch
}

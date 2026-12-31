package postgresql

import (
	"context"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/utils/clock"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/postgresql/postgresqltest"
)

// clientTimeout is the timeout of the clients of the specs.
const clientTimeout = 10 * time.Second

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually, also with a context, which has no default timeout.
	eventuallyTimeout = 30 * time.Second

	// pollingInterval is the time between two tries of an Eventually: the default interval of Eventually.
	pollingInterval = 10 * time.Millisecond
)

var (
	// server is the PostgreSQL container of the suite.
	server *postgresqltest.Server

	// client is the client of the drivers of the specs.
	client *Client

	// statements are the SQL of the statements file of the chart, which each client of the specs uses.
	statements *incidentv1alpha1.PostgreSQLStatementsSpec
)

// TestPostgreSQL runs the specs of the PostgreSQL driver, with no API server.
func TestPostgreSQL(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server PostgreSQL Storage Suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)

	statementsFile, err := postgresqltest.StatementsFile()
	Expect(err).NotTo(HaveOccurred())

	statements, err = LoadStatements(statementsFile)
	Expect(err).NotTo(HaveOccurred())

	server, err = postgresqltest.Start(ctx, postgresqltest.Options{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	AddReportEntry("PostgreSQL container", server.Container())

	client = connect(ctx)
})

// connect returns a new client of the server of the suite, and closes it at the end of the spec or the suite.
func connect(ctx context.Context) *Client {
	GinkgoHelper()

	newClient, err := Connect(ctx, server.URI, clientOptions(server.SSLMode, clientTimeout))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(newClient.Close()).To(Succeed()) })

	return newClient
}

// clientOptions returns the options of a client of the specs with the sslmode and the timeout.
func clientOptions(sslMode string, timeout time.Duration) ConnectOptions {
	return withLimits(ConnectOptions{SSLMode: sslMode}, timeout)
}

// groupOptions returns the options of the committers of the drivers of postgresClient: the default caps, and its timeout.
func groupOptions(postgresClient *Client) groupcommit.Options {
	return groupcommit.Options{
		MaxWrites: groupcommit.DefaultMaxWrites,
		MaxBytes:  groupcommit.DefaultMaxBytes,
		Timeout:   postgresClient.timeout,
	}
}

// withLimits returns options with the timeout, the pool defaults of the apiserver, and the statements of the chart.
func withLimits(options ConnectOptions, timeout time.Duration) ConnectOptions {
	options.Timeout = timeout
	options.ConnectTimeout = timeout
	options.MaxOpenConnections = DefaultMaxOpenConnections
	options.MaxIdleConnections = DefaultMaxIdleConnections
	options.ConnectionLifetime = DefaultConnectionLifetime
	options.Statements = statements

	return options
}

// The example types of k8s.io/apiserver, which the specs store as the reports of the history.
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

// newHistory returns a store of the example Pods on a new driver of the history in schemaName, until the spec ends.
func newHistory(ctx context.Context, postgresClient *Client, schemaName string) (*mvcc.Store, *Driver) {
	GinkgoHelper()

	driver := openHistoryIn(ctx, postgresClient, schemaName, clock.RealClock{})

	return newHistoryStore(driver), driver
}

// revisionOf returns the revision of a resourceVersion, and fails the spec when it is not a number.
func revisionOf(resourceVersion string) int64 {
	GinkgoHelper()

	var revision int64

	_, err := fmt.Sscan(resourceVersion, &revision)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// Package `testing` starts the apiserver in process for the tests of the
// apiserver and of its clients, as cmd/kube-apiserver/app/testing starts
// kube-apiserver.
// The apiserver delegates its authentication and its authorization to the API
// server of envtest, with the rights that the chart gives to it. envtest has
// no aggregator, so the clients send their requests to the apiserver directly.
// A test server in the MongoDB mode keeps the Incidents and the reports in a
// new database of the MongoDB of the tests. A test server in the CRD mode
// serves no API group.
package testing

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// The names of the RBAC of the chart, as the tests use them.
const (
	// ServerUser is the user of the apiserver. It sends the TokenReviews and the
	// SubjectAccessReviews.
	ServerUser = "apiserver"
	// ReaderRole is the ClusterRole of the users that read the reports.
	ReaderRole = "apiserver-reader"
	// WriterRole is the ClusterRole of the users that write the reports.
	WriterRole = "apiserver-writer"

	// incidentServiceRole is the ClusterRole of the incident service, and the name of its binding.
	incidentServiceRole = "apiserver-incident-service"
	// clusterRoleKind is the kind of the roles of the bindings.
	clusterRoleKind = "ClusterRole"
)

// The waits of the helpers: the time between two checks, and the longest
// wait.
const (
	pollInterval = 100 * time.Millisecond
	pollTimeout  = 30 * time.Second
)

// AddServerUser adds the user of the apiserver to env, with the rights that the
// chart gives to the service account of the apiserver: system:auth-delegator,
// extension-apiserver-authentication-reader in kube-system, and the rights of
// the incident service (see incidentServiceRules). It also adds the
// ClusterRoles of the readers and of the writers of the chart. It returns the
// kubeconfig file of the user, in dir. Call it once for each env.
//
// The apiserver reads the client CA of the API server when it starts. Thus
// AddServerUser waits until the API server publishes it.
func AddServerUser(ctx context.Context, env *testenv.Environment, dir string) (string, error) {
	if err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(ctx context.Context) (bool,
		error) {
		configMap := &corev1.ConfigMap{}
		err := env.Client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem,
			Name: "extension-apiserver-authentication"}, configMap)

		return err == nil && configMap.Data["client-ca-file"] != "", nil
	}); err != nil {
		return "", fmt.Errorf("the API server did not publish its client CA: %w", err)
	}

	user, err := env.AddUser(ServerUser)
	if err != nil {
		return "", err
	}

	subjects := []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: ServerUser}}
	rules := func(verbs ...string) []rbacv1.PolicyRule {
		return []rbacv1.PolicyRule{{APIGroups: []string{v1alpha1.APIGroupName}, Resources: []string{"incidentreports"},
			Verbs: verbs}}
	}

	for _, object := range []client.Object{
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "apiserver-auth-delegator"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: clusterRoleKind, Name: "system:auth-delegator"},
			Subjects:   subjects,
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "apiserver-auth-reader", Namespace: metav1.NamespaceSystem},
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role",
				Name: "extension-apiserver-authentication-reader"},
			Subjects: subjects,
		},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: ReaderRole}, Rules: rules("get", "list")},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: WriterRole}, Rules: rules("create")},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: incidentServiceRole}, Rules: incidentServiceRules},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: incidentServiceRole},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: clusterRoleKind, Name: incidentServiceRole},
			Subjects:   subjects,
		},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: circuitBreakersRole, Namespace: metav1.NamespaceDefault},
			Rules: circuitBreakersRules},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: circuitBreakersRole, Namespace: metav1.NamespaceDefault},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: circuitBreakersRole},
			Subjects:   subjects,
		},
	} {
		if err := env.Client.Create(ctx, object); err != nil {
			return "", err
		}
	}

	kubeconfig, err := user.KubeConfig()
	if err != nil {
		return "", err
	}

	path := filepath.Join(dir, "apiserver.kubeconfig")

	return path, os.WriteFile(path, kubeconfig, 0o600)
}

// incidentServiceRules are the rules of the ClusterRole of the apiserver in the chart for the incident service in the
// CRD mode with the history on. They give the reads and the writes of the Incidents, and the creates of the
// IncidentReports. They also give the reads of the UIDs of the Nodes before a write, and the list of the
// PipelinePolicies at the start. They have no rule on the group of the apiserver: in the MongoDB mode, the loopback
// client writes there, and the chart has only the rules on the Nodes and the PipelinePolicies.
var incidentServiceRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{verbGet, "create", "update"}},
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidentreports"},
		Verbs: []string{"create"}},
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"pipelinepolicies"},
		Verbs: []string{"list"}},
	{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{verbGet}},
}

// verbGet is the verb of the reads of one object.
const verbGet = "get"

// circuitBreakersRole is the Role of the apiserver in the namespace of the circuit breakers of the test servers: the
// namespace default. Its rules give the informer of the safeguards the ConfigMaps, as the Role of the chart does.
const circuitBreakersRole = "apiserver-circuit-breakers"

var circuitBreakersRules = []rbacv1.PolicyRule{
	{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{verbGet, "list", "watch"}},
}

// TestServer is an apiserver that runs in process.
type TestServer struct {
	// URL is the URL of the apiserver, on 127.0.0.1.
	URL string

	// GRPCAddress is the address of the incident gRPC API, on 127.0.0.1. It
	// serves TLS with the certificate of the secure port. It is empty with no
	// Full in the options.
	GRPCAddress string

	// CA is the self-signed certificate of the apiserver, for both ports. Its
	// clients trust it.
	CA []byte

	stop context.CancelFunc
	done chan error

	// stopped makes Stop run once, and stopErr keeps its result.
	stopped sync.Once
	stopErr error

	// dir is the temporary folder of the files of the apiserver. Stop removes
	// it.
	dir string
}

// Options are the options of a TestServer that are not flags of the command.
type Options struct {
	// Clock gives the creation time of a report, and its age in the table of
	// kubectl. A nil Clock is the real clock.
	Clock clock.PassiveClock

	// MongoDB puts the apiserver in the MongoDB mode, on this replica set. The
	// apiserver keeps the Incidents and the reports in a new database of it,
	// unless --mongodb-database names one: then two test servers can share a
	// database, as two replicas do. With no MongoDB, the apiserver is in the
	// CRD mode, and serves no API group.
	MongoDB *mongodbtest.Server

	// Full runs the whole apiserver, as its command does: also the gRPC server
	// of the incident service. In the CRD mode, the service writes the custom
	// resources with the kubeconfig of the test server. With no Full, the test
	// server runs only the generic API server.
	Full bool

	// CountMetricPollPeriod is the period of the count of the objects for the
	// metric apiserver_storage_objects. Zero is the default of the apiserver.
	CountMetricPollPeriod time.Duration
}

// StartTestServer starts an apiserver on a free port of 127.0.0.1, with the
// options of the command and its flags in customFlags. The apiserver
// authenticates and authorizes its clients with the API server of
// kubeconfig. It makes its self-signed certificate in certDir, or uses the
// certificate there. The gRPC API serves the same certificate on a free port.
// The apiserver runs until Stop, also after ctx ends.
// Kubernetes: cmd/kube-apiserver/app/testing/testserver.go: StartTestServer
func StartTestServer(ctx context.Context, kubeconfig, certDir string, testOptions Options,
	customFlags ...string) (*TestServer, error) {
	opts := options.NewServerRunOptions()
	// The circuit breakers of the test servers are in the namespace default, unless a flag sets another one.
	opts.CircuitBreakerNamespace = metav1.NamespaceDefault

	fs := pflag.NewFlagSet("apiserver", pflag.ContinueOnError)
	for _, f := range opts.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	if err := fs.Parse(customFlags); err != nil {
		return nil, err
	}

	dir, err := os.MkdirTemp("", "apiserver-")
	if err != nil {
		return nil, err
	}

	if err := useFiles(opts, dir, testOptions.MongoDB); err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}

	listeners, err := listen(ctx, testOptions.Full)
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}

	opts.RecommendedOptions.SecureServing.Listener = listeners[0]
	opts.RecommendedOptions.SecureServing.BindAddress = netutils.ParseIPSloppy("127.0.0.1")
	opts.RecommendedOptions.SecureServing.ServerCert.CertDirectory = certDir
	opts.RecommendedOptions.Authentication.RemoteKubeConfigFile = kubeconfig
	opts.RecommendedOptions.Authorization.RemoteKubeConfigFile = kubeconfig
	opts.Kubeconfig = kubeconfig

	testServer := &TestServer{URL: "https://" + listeners[0].Addr().String(), dir: dir}

	if testOptions.Full {
		opts.GRPC.Listener = listeners[1]
		testServer.GRPCAddress = listeners[1].Addr().String()
	}

	server, run, err := newServer(ctx, opts, testOptions)
	if err != nil {
		return nil, errors.Join(err, closeAll(listeners), os.RemoveAll(dir))
	}

	ca, err := os.ReadFile(filepath.Clean(filepath.Join(certDir, "apiserver.crt")))
	if err != nil {
		server.GenericAPIServer.Destroy()

		return nil, errors.Join(err, closeAll(listeners), os.RemoveAll(dir))
	}

	runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan error, 1)

	go func() { done <- run(runCtx) }()

	testServer.CA, testServer.stop, testServer.done = ca, stop, done

	return testServer, nil
}

// listen returns a listener on a free port of 127.0.0.1 for the API, and with full a second one for the gRPC API.
func listen(ctx context.Context, full bool) ([]net.Listener, error) {
	var listenConfig net.ListenConfig

	count := 1
	if full {
		count = 2
	}

	listeners := make([]net.Listener, 0, count)

	for range count {
		listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			return nil, errors.Join(err, closeAll(listeners))
		}

		listeners = append(listeners, listener)
	}

	return listeners, nil
}

// closeAll closes the listeners.
func closeAll(listeners []net.Listener) error {
	var errs []error
	for _, listener := range listeners {
		errs = append(errs, listener.Close())
	}

	return errors.Join(errs...)
}

// useFiles puts the file of the connection string of the replica set in dir.
// The resources are in a new database of the replica set, unless a flag names
// one.
func useFiles(opts *options.ServerRunOptions, dir string, replicaSet *mongodbtest.Server) error {
	if replicaSet == nil {
		return nil
	}

	opts.MongoDBURIFile = filepath.Join(dir, "mongodb-uri")
	if opts.MongoDBDatabase == "" {
		opts.MongoDBDatabase = replicaSet.NewDatabase()
	}

	return os.WriteFile(opts.MongoDBURIFile, []byte(replicaSet.URI), 0o600)
}

// newServer completes and checks the options, and creates the apiserver with the options of the test server. It
// returns the server and the function that runs it. The run closes the storages when it ends. With no Full in
// testOptions, it creates only the aggregated API server: it binds no gRPC listener, and creates no client of the
// cluster.
func newServer(ctx context.Context, opts *options.ServerRunOptions, testOptions Options) (*server.Server,
	func(context.Context) error, error) {
	completed, err := opts.Complete(ctx)
	if err != nil {
		return nil, nil, err
	}

	if errs := completed.Validate(); len(errs) > 0 {
		return nil, nil, utilerrors.NewAggregate(errs)
	}

	if !testOptions.Full {
		return newAPIServer(ctx, completed, testOptions)
	}

	return newFullServer(ctx, completed, testOptions)
}

// newAPIServer creates only the aggregated API server of the apiserver.
func newAPIServer(ctx context.Context, completed options.CompletedOptions, testOptions Options) (*server.Server,
	func(context.Context) error, error) {
	config, err := app.NewAPIServerConfig(ctx, completed)
	if err != nil {
		return nil, nil, err
	}

	if testOptions.Clock != nil {
		config.ExtraConfig.Clock = testOptions.Clock
	}

	config.ExtraConfig.CountMetricPollPeriod = testOptions.CountMetricPollPeriod

	s, err := config.Complete().New()
	if err != nil {
		return nil, nil, err
	}

	return s, s.GenericAPIServer.PrepareRun().RunWithContext, nil
}

// newFullServer creates the whole apiserver, as the command does: the aggregated API server and the gRPC server.
func newFullServer(ctx context.Context, completed options.CompletedOptions, testOptions Options) (*server.Server,
	func(context.Context) error, error) {
	config, err := app.NewConfig(ctx, completed)
	if err != nil {
		return nil, nil, err
	}

	if testOptions.Clock != nil {
		config.APIServer.ExtraConfig.Clock = testOptions.Clock
	}

	config.APIServer.ExtraConfig.CountMetricPollPeriod = testOptions.CountMetricPollPeriod

	s, err := app.CreateServer(config.Complete())
	if err != nil {
		return nil, nil, err
	}

	prepared, err := s.PrepareRun()
	if err != nil {
		s.GenericAPIServer.Destroy()

		return nil, nil, err
	}

	return s, prepared.Run, nil
}

// Stop stops the apiserver, waits up to one minute for its end, and returns the
// error of its run. Then it removes the files of the apiserver. A second Stop
// returns the result of the first.
func (s *TestServer) Stop() error {
	s.stopped.Do(func() {
		s.stop()

		select {
		case err := <-s.done:
			s.stopErr = errors.Join(err, os.RemoveAll(s.dir))
		case <-time.After(time.Minute):
			s.stopErr = errors.New("the apiserver did not stop within one minute")
		}
	})

	return s.stopErr
}

// ClientConfig adds a user of env with its own client certificate, in the
// groups. It returns the client configuration of the apiserver for the user.
func (s *TestServer) ClientConfig(env *testenv.Environment, user string, groups ...string) (*rest.Config, error) {
	authenticated, err := env.AddUser(user, groups...)
	if err != nil {
		return nil, err
	}

	config := rest.CopyConfig(authenticated.Config())
	config.Host = s.URL
	config.CAData = s.CA
	config.CAFile = ""
	config.Timeout = 10 * time.Second

	return config, nil
}

// WriterConfig adds a user of env with a binding to WriterRole, and returns
// its client configuration of the apiserver. The apiserver keeps a refusal for 10
// seconds, so WriterConfig waits until the apiserver lets the user create a
// report. Its dry run writes nothing.
func (s *TestServer) WriterConfig(ctx context.Context, env *testenv.Environment, user string) (*rest.Config,
	error) {
	config, err := s.ClientConfig(env, user)
	if err != nil {
		return nil, err
	}

	if err := env.Client.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: WriterRole + "-" + user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: WriterRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: user}},
	}); err != nil {
		return nil, err
	}

	groupClient, err := groupClient(config)
	if err != nil {
		return nil, err
	}

	report := &v1alpha1.IncidentReport{Spec: v1alpha1.IncidentReportSpec{
		Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ScopeNone}, Agent: "testing",
		Status: v1alpha1.ReportStatusCritical}}

	if err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(ctx context.Context) (bool,
		error) {
		return groupClient.Post().Resource("incidentreports").Param("dryRun", metav1.DryRunAll).Body(report).
			Do(ctx).Error() == nil, nil
	}); err != nil {
		return nil, fmt.Errorf("the apiserver does not let the user %s create a report: %w", user, err)
	}

	return config, nil
}

// AdminConfig adds a user of env in the group system:masters, which the
// apiserver allows with no SubjectAccessReview. It returns the client
// configuration of the apiserver for the user. The apiserver reads the client
// CA of env after its start, so AdminConfig waits until the apiserver accepts
// the user.
func (s *TestServer) AdminConfig(ctx context.Context, env *testenv.Environment, user string) (*rest.Config,
	error) {
	config, err := s.ClientConfig(env, user, "system:masters")
	if err != nil {
		return nil, err
	}

	groupClient, err := groupClient(config)
	if err != nil {
		return nil, err
	}

	if err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(ctx context.Context) (bool,
		error) {
		return groupClient.Get().Resource("incidentreports").Do(ctx).Error() == nil, nil
	}); err != nil {
		return nil, fmt.Errorf("the apiserver does not accept the user %s: %w", user, err)
	}

	return config, nil
}

// groupClient returns a REST client of the API group of the apiserver, with
// the client configuration.
func groupClient(config *rest.Config) (*rest.RESTClient, error) {
	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &v1alpha1.APIGroupVersion
	groupConfig.NegotiatedSerializer = server.Codecs.WithoutConversion()

	return rest.RESTClientFor(groupConfig)
}

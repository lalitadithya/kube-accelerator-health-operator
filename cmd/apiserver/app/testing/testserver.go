package testing

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// The names of the RBAC of the chart, as the tests use them.
const (
	// ServerUser is the user of the apiserver, which sends the TokenReviews and the SubjectAccessReviews.
	ServerUser = "apiserver"
	// ReaderRole is the ClusterRole of the users that read the reports.
	ReaderRole = "apiserver-reader"
	// WriterRole is the ClusterRole of the users that write the reports.
	WriterRole = "apiserver-writer"

	// PreflightConfiguration is the MutatingWebhookConfiguration of the entry of the preflight webhook.
	PreflightConfiguration = "apiserver-preflight"

	// ReporterInfoRole is the Role of the callers that report the INFO incidents of the node of their token.
	ReporterInfoRole = "reporter-incidents-info"
	// ReporterAllRole is the Role of the callers that report the incidents of the node of their token.
	ReporterAllRole = "reporter-incidents-all"
	// AdminAllRole is the Role of the callers that report the incidents of each node.
	AdminAllRole = "admin-incidents-all"

	// incidentServiceRole is the ClusterRole of the incident service, and the name of its binding.
	incidentServiceRole = "apiserver-incident-service"
	// preflightRole is the ClusterRole of the preflight webhook, and the name of its binding.
	preflightRole = "apiserver-preflight"
	// clusterRoleKind is the kind of the roles of the bindings.
	clusterRoleKind = "ClusterRole"
)

// The waits of the helpers.
const (
	// pollInterval is the time between two checks.
	pollInterval = 100 * time.Millisecond
	// pollTimeout is the longest wait.
	pollTimeout = 30 * time.Second
)

// ReleaseNamespace is the namespace of the release of the test servers, with the Roles of the callers.
const ReleaseNamespace = "kube-accelerator-health-operator"

// CallerRoles are the subresources of incidents of the Roles of the callers in the chart, by the name of the Role.
var CallerRoles = map[string]grpcauth.Subresource{
	ReporterInfoRole: grpcauth.SubresourceSelfInfo,
	ReporterAllRole:  grpcauth.SubresourceSelfAll,
	AdminAllRole:     grpcauth.SubresourceAnyAll,
}

// AddServerUser adds the user of the apiserver to env with the roles of the chart, and returns its kubeconfig in dir.
func AddServerUser(ctx context.Context, env *testenv.Environment, dir string) (string, error) {
	clientCAPublished := func(ctx context.Context) (bool, error) {
		configMap := &corev1.ConfigMap{}
		key := client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "extension-apiserver-authentication"}
		err := env.Client.Get(ctx, key, configMap)

		return err == nil && configMap.Data["client-ca-file"] != "", nil
	}

	err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, clientCAPublished)
	if err != nil {
		return "", fmt.Errorf("failed to wait for the client CA of the API server: %w", err)
	}

	for _, role := range []*rbacv1.ClusterRole{
		{ObjectMeta: metav1.ObjectMeta{Name: ReaderRole}, Rules: reportRules(verbGet, verbList, verbWatch)},
		{ObjectMeta: metav1.ObjectMeta{Name: WriterRole}, Rules: reportRules(verbCreate)},
		{ObjectMeta: metav1.ObjectMeta{Name: incidentServiceRole}, Rules: incidentServiceRules},
		{ObjectMeta: metav1.ObjectMeta{Name: preflightRole}, Rules: preflightRules},
	} {
		if err := env.Client.Create(ctx, role); err != nil {
			return "", fmt.Errorf("failed to create the ClusterRole %s: %w", role.Name, err)
		}
	}

	if err := addCallerRoles(ctx, env); err != nil {
		return "", fmt.Errorf("failed to add the Roles of the callers: %w", err)
	}

	return addUser(ctx, env, dir, ServerUser, preflightRole)
}

// reportRules returns the rules of a ClusterRole that allows the verbs on the reports.
func reportRules(verbs ...string) []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{{
		APIGroups: []string{incidentv1alpha1.APIGroupName},
		Resources: []string{"incidentreports"},
		Verbs:     verbs,
	}}
}

// BindRole binds the Role of ReleaseNamespace to the service account, and waits until the API server of env allows it.
func BindRole(
	ctx context.Context,
	env *testenv.Environment,
	namespace string,
	account string,
	role string,
) (*rbacv1.RoleBinding, error) {
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: namespace + "-" + account + "-" + role, Namespace: ReleaseNamespace},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     role,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      account,
			Namespace: namespace,
		}},
	}
	if err := env.Client.Create(ctx, binding); err != nil {
		return nil, fmt.Errorf("failed to create the RoleBinding %s: %w", binding.Name, err)
	}

	review := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User: serviceaccount.MakeUsername(namespace, account),
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace:   ReleaseNamespace,
				Verb:        "report",
				Group:       incidentv1alpha1.GroupVersion.Group,
				Resource:    "incidents",
				Subresource: string(CallerRoles[role]),
			},
		},
	}

	roleAllows := func(ctx context.Context) (bool, error) {
		answer, err := env.Clientset.AuthorizationV1().
			SubjectAccessReviews().
			Create(ctx, review, metav1.CreateOptions{})
		if err != nil {
			return false, fmt.Errorf("failed to create a SubjectAccessReview: %w", err)
		}

		return answer.Status.Allowed, nil
	}

	if err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, roleAllows); err != nil {
		return nil, fmt.Errorf("failed to wait until the Role %s allows %s/%s: %w", role, namespace, account, err)
	}

	return binding, nil
}

// addCallerRoles creates ReleaseNamespace with the Roles of the callers of the incident gRPC API, as the chart does.
func addCallerRoles(ctx context.Context, env *testenv.Environment) error {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ReleaseNamespace}}
	if err := client.IgnoreAlreadyExists(env.Client.Create(ctx, namespace)); err != nil {
		return fmt.Errorf("failed to create the namespace %s: %w", ReleaseNamespace, err)
	}

	for name, subresource := range CallerRoles {
		role := &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ReleaseNamespace},
			Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
				Resources: []string{"incidents/" + string(subresource)},
				Verbs:     []string{"report"},
			}},
		}
		if err := env.Client.Create(ctx, role); err != nil {
			return fmt.Errorf("failed to create the Role %s: %w", name, err)
		}
	}

	return nil
}

// addUser adds userName to env with the ClusterRoles of the apiserver, and returns its kubeconfig in dir.
func addUser(
	ctx context.Context,
	env *testenv.Environment,
	dir string,
	userName string,
	preflightClusterRole string,
) (string, error) {
	user, err := env.AddUser(userName)
	if err != nil {
		return "", fmt.Errorf("failed to add the user %s: %w", userName, err)
	}

	subjects := []rbacv1.Subject{{
		Kind:     rbacv1.UserKind,
		APIGroup: rbacv1.GroupName,
		Name:     userName,
	}}

	for _, binding := range []client.Object{
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: userName + "-auth-delegator"},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     clusterRoleKind,
				Name:     "system:auth-delegator",
			},
			Subjects: subjects,
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      userName + "-auth-reader",
				Namespace: metav1.NamespaceSystem,
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "Role",
				Name:     "extension-apiserver-authentication-reader",
			},
			Subjects: subjects,
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: userName + "-incident-service"},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     clusterRoleKind,
				Name:     incidentServiceRole,
			},
			Subjects: subjects,
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: userName + "-preflight"},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     clusterRoleKind,
				Name:     preflightClusterRole,
			},
			Subjects: subjects,
		},
	} {
		if err := env.Client.Create(ctx, binding); err != nil {
			return "", fmt.Errorf("failed to create the binding %s: %w", binding.GetName(), err)
		}
	}

	kubeconfig, err := user.KubeConfig()
	if err != nil {
		return "", fmt.Errorf("failed to get the kubeconfig of the user %s: %w", userName, err)
	}

	path := filepath.Join(dir, userName+".kubeconfig")
	if err := os.WriteFile(path, kubeconfig, 0o600); err != nil {
		return "", fmt.Errorf("failed to write the kubeconfig of the user %s: %w", userName, err)
	}

	return path, nil
}

// incidentServiceRules are the rules of the ClusterRole of the incident service in the chart, for custom resources.
var incidentServiceRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"incidents"},
		Verbs:     []string{verbGet, verbCreate, verbPatch},
	},
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"incidentreports"},
		Verbs:     []string{verbCreate},
	},
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"pipelinepolicies"},
		Verbs:     []string{verbList},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes"},
		Verbs:     []string{verbList, verbWatch},
	},
	{
		APIGroups: []string{authenticationv1.GroupName},
		Resources: []string{"selfsubjectreviews"},
		Verbs:     []string{verbCreate},
	},
}

// preflightRules are the rules of the ClusterRole of the preflight webhook in the chart.
var preflightRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"lifecyclepolicies"},
		Verbs:     []string{verbList},
	},
	{
		APIGroups:     []string{admissionregistrationv1.GroupName},
		Resources:     []string{"mutatingwebhookconfigurations"},
		ResourceNames: []string{PreflightConfiguration},
		Verbs:         []string{verbPatch},
	},
}

// IncidentRelaySocket is the socket of the incident relay of the checks of a test server, if no flag sets one.
const IncidentRelaySocket = "/var/run/accelerator-health/incident-service.sock"

// The verbs of the rules of the chart.
const (
	// verbGet is the verb of the reads of one object.
	verbGet = "get"
	// verbList is the verb of the reads of a list.
	verbList = "list"
	// verbWatch is the verb of the watches.
	verbWatch = "watch"
	// verbCreate is the verb of the creates.
	verbCreate = "create"
	// verbPatch is the verb of the patches.
	verbPatch = "patch"
)

// TestServer is an apiserver that runs in process.
type TestServer struct {
	// URL is the URL of the apiserver, on 127.0.0.1.
	URL string

	// GRPCAddress is the address of the incident gRPC API on 127.0.0.1, or empty with no Full in the options.
	GRPCAddress string

	// CA is the self-signed certificate of the apiserver for both ports, which its clients trust.
	CA []byte

	// Nodes reads the Node cache of the incident service, or is nil with no Full in the options.
	Nodes client.Reader

	// stop ends the run of the apiserver.
	stop context.CancelFunc
	// done receives the error of the run.
	done chan error

	// stopped makes Stop run once.
	stopped sync.Once
	// stopErr is the result of Stop.
	stopErr error

	// dir is the temporary folder of the files of the apiserver, which Stop removes.
	dir string
}

// Options are the options of a TestServer that are not flags of the command.
type Options struct {
	// Clock gives the creation time of a report and its age in the table of kubectl, or nil for the real clock.
	Clock clock.PassiveClock

	// MongoDB is the replica set of the database, or nil. With no flag of the storages, the resources live in it.
	MongoDB *mongodbtest.Server

	// PostgreSQL is the server of the database, or nil. With no MongoDB and no PostgreSQL, the resources are CRDs.
	PostgreSQL *postgresqltest.Server

	// Full runs the whole apiserver as its command does, with the gRPC server of the incident service.
	Full bool

	// PreflightTemplate returns the entry template of the preflight webhook at url, or is nil for no template.
	PreflightTemplate func(url string) *admissionregistrationv1.MutatingWebhookConfiguration

	// DatabaseProbePeriod is the time between two reads of the database for /readyz, or zero for the default.
	DatabaseProbePeriod time.Duration

	// Reviews counts the SubjectAccessReviews of the authorization of the requests of the API, or is nil.
	Reviews *atomic.Int32
}

// reviewCounter counts the SubjectAccessReviews that its client sends.
type reviewCounter struct {
	// next sends each request.
	next http.RoundTripper

	// reviews counts the creates of a SubjectAccessReview.
	reviews *atomic.Int32
}

// useDatabase puts the Incidents and the IncidentReports in the database of the test when the flags give no storage.
func useDatabase(opts *apiserveroptions.ServerRunOptions, fs *pflag.FlagSet, testOptions Options) {
	databaseOption := testOptions.MongoDB != nil || testOptions.PostgreSQL != nil
	database := databaseOption || fs.Changed("mongodb-uri-file") || fs.Changed("postgresql-uri-file")
	storagesUnset := !fs.Changed("incidents-storage") && !fs.Changed("history-storage")

	if database && storagesUnset {
		opts.IncidentsStorage = apiserveroptions.StorageDatabase
		opts.HistoryStorage = apiserveroptions.StorageDatabase
	}
}

// countReviews makes the client of the authorization of opts count its SubjectAccessReviews in reviews, unless nil.
func countReviews(opts *apiserveroptions.ServerRunOptions, reviews *atomic.Int32) {
	if reviews == nil {
		return
	}

	opts.RecommendedOptions.Authorization.CustomRoundTripperFn = func(next http.RoundTripper) http.RoundTripper {
		return &reviewCounter{
			next:    next,
			reviews: reviews,
		}
	}
}

// RoundTrip counts a create of a SubjectAccessReview, and sends the request.
func (c *reviewCounter) RoundTrip(request *http.Request) (*http.Response, error) {
	createsReview := request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/subjectaccessreviews")
	if createsReview {
		c.reviews.Add(1)
	}

	return c.next.RoundTrip(request)
}

// StartTestServer starts an apiserver on free ports of 127.0.0.1, with the options of the command and customFlags.
// Kubernetes: cmd/kube-apiserver/app/testing/testserver.go: StartTestServer
func StartTestServer(
	ctx context.Context,
	kubeconfig string,
	certDir string,
	testOptions Options,
	customFlags ...string,
) (*TestServer, error) {
	opts := apiserveroptions.NewServerRunOptions()
	opts.IncidentRelaySocket = IncidentRelaySocket
	opts.AuthorizationNamespace = ReleaseNamespace

	fs := pflag.NewFlagSet("apiserver", pflag.ContinueOnError)
	for _, f := range opts.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	if err := fs.Parse(customFlags); err != nil {
		return nil, fmt.Errorf("failed to parse the flags: %w", err)
	}

	useDatabase(opts, fs, testOptions)

	dir, err := os.MkdirTemp("", "apiserver-")
	if err != nil {
		return nil, fmt.Errorf("failed to create the directory of the test server: %w", err)
	}

	listeners, err := listen(ctx, testOptions.Full)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("failed to open the listeners: %w", err), removeDir(dir))
	}

	testServer := &TestServer{URL: "https://" + listeners[0].Addr().String(), dir: dir}

	if err := useFiles(opts, dir, testServer.URL, testOptions); err != nil {
		return nil, errors.Join(
			fmt.Errorf("failed to write the files of the test server: %w", err),
			closeAll(listeners),
			removeDir(dir),
		)
	}

	opts.RecommendedOptions.SecureServing.Listener = listeners[0]
	opts.RecommendedOptions.SecureServing.BindAddress = netutils.ParseIPSloppy("127.0.0.1")
	opts.RecommendedOptions.SecureServing.ServerCert.CertDirectory = certDir
	opts.RecommendedOptions.Authentication.RemoteKubeConfigFile = kubeconfig
	opts.RecommendedOptions.Authorization.RemoteKubeConfigFile = kubeconfig
	opts.Kubeconfig = kubeconfig

	countReviews(opts, testOptions.Reviews)

	if testOptions.Full {
		opts.GRPC.Listener = listeners[1]
		testServer.GRPCAddress = listeners[1].Addr().String()
	}

	apiServer, nodes, run, err := newServer(ctx, opts, testOptions)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("failed to create the test server: %w", err),
			closeAll(listeners),
			removeDir(dir),
		)
	}

	ca, err := os.ReadFile(filepath.Clean(filepath.Join(certDir, "apiserver.crt")))
	if err != nil {
		apiServer.GenericAPIServer.Destroy()

		return nil, errors.Join(
			fmt.Errorf("failed to read the certificate of the apiserver: %w", err),
			closeAll(listeners),
			removeDir(dir),
		)
	}

	runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan error, 1)

	go func() {
		err := run(runCtx)
		if err != nil {
			err = fmt.Errorf("failed to run the apiserver: %w", err)
		}

		done <- err
	}()

	testServer.CA = ca
	testServer.Nodes = nodes
	testServer.stop = stop
	testServer.done = done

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
			return nil, errors.Join(fmt.Errorf("failed to listen on a free port: %w", err), closeAll(listeners))
		}

		listeners = append(listeners, listener)
	}

	return listeners, nil
}

// closeAll closes the listeners.
func closeAll(listeners []net.Listener) error {
	var errs []error

	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close the listener %s: %w", listener.Addr(), err))
		}
	}

	return errors.Join(errs...)
}

// removeDir removes the directory of the files of the test server.
func removeDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return fmt.Errorf("failed to remove the directory %s: %w", dir, err)
	}

	return nil
}

// useFiles writes to dir the entry template of the webhook at url, and the connection string of the database.
func useFiles(opts *apiserveroptions.ServerRunOptions, dir, url string, testOptions Options) error {
	if testOptions.PreflightTemplate != nil {
		if err := writeTemplate(opts, dir, testOptions.PreflightTemplate(url+preflight.Path)); err != nil {
			return fmt.Errorf("failed to write the entry template: %w", err)
		}
	}

	if testOptions.MongoDB != nil {
		if err := useMongoDB(opts, dir, testOptions.MongoDB); err != nil {
			return fmt.Errorf("failed to use MongoDB: %w", err)
		}
	}

	if testOptions.PostgreSQL != nil {
		if err := usePostgreSQL(opts, dir, testOptions.PostgreSQL); err != nil {
			return fmt.Errorf("failed to use PostgreSQL: %w", err)
		}
	}

	return nil
}

// useMongoDB writes the connection string of the replica set to dir, with a new database unless the flags name one.
func useMongoDB(opts *apiserveroptions.ServerRunOptions, dir string, replicaSet *mongodbtest.Server) error {
	opts.MongoDBURIFile = filepath.Join(dir, "mongodb-uri")
	if opts.MongoDBDatabase == "" {
		opts.MongoDBDatabase = replicaSet.NewDatabase()
	}

	if err := os.WriteFile(opts.MongoDBURIFile, []byte(replicaSet.URI), 0o600); err != nil {
		return fmt.Errorf("failed to write the connection string of MongoDB: %w", err)
	}

	return nil
}

// usePostgreSQL writes the connection string to dir, with a new schema, the sslmode of the server and the chart SQL.
func usePostgreSQL(opts *apiserveroptions.ServerRunOptions, dir string, postgreSQL *postgresqltest.Server) error {
	opts.PostgreSQLURIFile = filepath.Join(dir, "postgresql-uri")
	if opts.PostgreSQLSchema == "" {
		opts.PostgreSQLSchema = postgreSQL.NewSchema()
	}

	if opts.PostgreSQLSSLMode == "" {
		opts.PostgreSQLSSLMode = postgreSQL.SSLMode
	}

	if opts.PostgreSQLStatementsFile == "" {
		statementsFile, err := postgresqltest.StatementsFile()
		if err != nil {
			return fmt.Errorf("failed to find the statements of PostgreSQL: %w", err)
		}

		opts.PostgreSQLStatementsFile = statementsFile
	}

	if err := os.WriteFile(opts.PostgreSQLURIFile, []byte(postgreSQL.URI), 0o600); err != nil {
		return fmt.Errorf("failed to write the connection string of PostgreSQL: %w", err)
	}

	return nil
}

// writeTemplate writes template to a file of dir, as the chart mounts it, and gives the file to the apiserver.
func writeTemplate(
	opts *apiserveroptions.ServerRunOptions,
	dir string,
	template *admissionregistrationv1.MutatingWebhookConfiguration,
) error {
	data, err := yaml.Marshal(template)
	if err != nil {
		return fmt.Errorf("failed to encode the entry template: %w", err)
	}

	opts.PreflightWebhookTemplate = filepath.Join(dir, "preflight-webhook.yaml")

	if err := os.WriteFile(opts.PreflightWebhookTemplate, data, 0o600); err != nil {
		return fmt.Errorf("failed to write the entry template: %w", err)
	}

	return nil
}

// newServer completes and checks the options, and returns the apiserver, its Node cache or nil, and its run function.
func newServer(
	ctx context.Context,
	opts *apiserveroptions.ServerRunOptions,
	testOptions Options,
) (*server.Server, client.Reader, func(context.Context) error, error) {
	completed, err := opts.Complete()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to complete the options: %w", err)
	}

	if errs := completed.Validate(); len(errs) > 0 {
		return nil, nil, nil, utilerrors.NewAggregate(errs)
	}

	var (
		apiServer *server.Server
		nodes     client.Reader
		run       func(context.Context) error
	)

	if testOptions.Full {
		apiServer, nodes, run, err = newFullServer(ctx, completed, testOptions)
	} else {
		apiServer, run, err = newAPIServer(ctx, completed, testOptions)
	}

	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create the apiserver: %w", err)
	}

	return apiServer, nodes, run, nil
}

// newAPIServer creates only the aggregated API server of the apiserver.
func newAPIServer(
	ctx context.Context,
	completed apiserveroptions.CompletedOptions,
	testOptions Options,
) (*server.Server, func(context.Context) error, error) {
	config, err := app.NewAPIServerConfig(ctx, completed, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the configuration of the API server: %w", err)
	}

	if testOptions.Clock != nil {
		config.ExtraConfig.Clock = testOptions.Clock
	}

	if testOptions.DatabaseProbePeriod > 0 {
		config.ExtraConfig.DatabaseProbePeriod = testOptions.DatabaseProbePeriod
	}

	apiServer, err := config.Complete().New()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the API server: %w", err)
	}

	return apiServer, apiServer.GenericAPIServer.PrepareRun().RunWithContext, nil
}

// newFullServer creates the whole apiserver, as the command does: the aggregated API server and the gRPC server.
func newFullServer(
	ctx context.Context,
	completed apiserveroptions.CompletedOptions,
	testOptions Options,
) (*server.Server, client.Reader, func(context.Context) error, error) {
	config, err := app.NewConfig(ctx, completed)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create the configuration: %w", err)
	}

	if testOptions.Clock != nil {
		config.APIServer.ExtraConfig.Clock = testOptions.Clock
	}

	if testOptions.DatabaseProbePeriod > 0 {
		config.APIServer.ExtraConfig.DatabaseProbePeriod = testOptions.DatabaseProbePeriod
	}

	apiServer, err := app.CreateServer(ctx, config.Complete())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create the server: %w", err)
	}

	prepared, err := apiServer.PrepareRun()
	if err != nil {
		apiServer.GenericAPIServer.Destroy()

		return nil, nil, nil, fmt.Errorf("failed to prepare the server: %w", err)
	}

	return apiServer, config.Nodes, prepared.Run, nil
}

// Stop stops the apiserver, waits up to one minute, removes its files, and returns the result of the first Stop.
func (s *TestServer) Stop() error {
	s.stopped.Do(func() {
		s.stop()

		select {
		case err := <-s.done:
			s.stopErr = errors.Join(err, removeDir(s.dir))
		case <-time.After(time.Minute):
			s.stopErr = errors.New("the apiserver did not stop within one minute")
		}
	})

	return s.stopErr
}

// ClientConfig adds a user of env in the groups, and returns the client configuration of the apiserver for the user.
func (s *TestServer) ClientConfig(env *testenv.Environment, user string, groups ...string) (*rest.Config, error) {
	authenticated, err := env.AddUser(user, groups...)
	if err != nil {
		return nil, fmt.Errorf("failed to add the user %s: %w", user, err)
	}

	config := rest.CopyConfig(authenticated.Config())
	config.Host = s.URL
	config.CAData = s.CA
	config.CAFile = ""
	config.Timeout = 10 * time.Second

	return config, nil
}

// WriterConfig adds a user of env with WriterRole, and waits until a dry run of the user can create a report.
func (s *TestServer) WriterConfig(ctx context.Context, env *testenv.Environment, user string) (*rest.Config, error) {
	config, err := s.ClientConfig(env, user)
	if err != nil {
		return nil, fmt.Errorf("failed to get the client configuration of the user %s: %w", user, err)
	}

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: WriterRole + "-" + user},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     WriterRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:     rbacv1.UserKind,
			APIGroup: rbacv1.GroupName,
			Name:     user,
		}},
	}
	if err := env.Client.Create(ctx, binding); err != nil {
		return nil, fmt.Errorf("failed to bind the role %s to the user %s: %w", WriterRole, user, err)
	}

	restClient, err := groupClient(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the API group: %w", err)
	}

	report := &incidentv1alpha1.IncidentReport{
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node:   "testing",
			Agent:  "default/testing",
			Reason: "Testing",
			Status: incidentv1alpha1.ReportStatusCritical,
		},
	}

	dryRunCreates := func(ctx context.Context) (bool, error) {
		err := restClient.Post().
			Resource("incidentreports").
			Param("dryRun", metav1.DryRunAll).
			Body(report).
			Do(ctx).
			Error()

		return err == nil, nil
	}

	if err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, dryRunCreates); err != nil {
		return nil, fmt.Errorf("failed to wait until the user %s can create a report: %w", user, err)
	}

	return config, nil
}

// AdminConfig adds a user of env in system:masters, and waits until the apiserver accepts the user.
func (s *TestServer) AdminConfig(ctx context.Context, env *testenv.Environment, user string) (*rest.Config, error) {
	config, err := s.ClientConfig(env, user, "system:masters")
	if err != nil {
		return nil, fmt.Errorf("failed to get the client configuration of the user %s: %w", user, err)
	}

	restClient, err := groupClient(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the API group: %w", err)
	}

	listAccepted := func(ctx context.Context) (bool, error) {
		err := restClient.Get().
			Resource("incidentreports").
			Param("limit", "1").
			Do(ctx).
			Error()

		return err == nil, nil
	}

	if err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, listAccepted); err != nil {
		return nil, fmt.Errorf("failed to wait until the apiserver accepts the user %s: %w", user, err)
	}

	return config, nil
}

// groupClient returns a REST client of the API group of the apiserver, with the client configuration.
func groupClient(config *rest.Config) (*rest.RESTClient, error) {
	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &incidentv1alpha1.APIGroupVersion
	groupConfig.NegotiatedSerializer = server.Codecs.WithoutConversion()

	restClient, err := rest.RESTClientFor(groupConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the REST client: %w", err)
	}

	return restClient, nil
}

// Package `testing` starts the apiserver in process for the tests of the
// apiserver and of its writers, as cmd/kube-apiserver/app/testing starts
// kube-apiserver.
// The apiserver delegates its authentication and its authorization to the API
// server of envtest, with the rights that the chart gives to it. envtest has
// no aggregator, so the clients send their requests to the apiserver directly.
// A test server keeps the reports in a SQLite file in a new temporary folder.
// It keeps the Incidents of --serve-incidents in a new database of the
// MongoDB of the tests.
package testing

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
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
)

// The waits of the helpers: the time between two checks, and the longest
// wait.
const (
	pollInterval = 100 * time.Millisecond
	pollTimeout  = 30 * time.Second
)

// AddServerUser adds the user of the apiserver to env, with the rights that the
// chart gives to the service account of the apiserver: system:auth-delegator,
// and extension-apiserver-authentication-reader in kube-system. It also adds
// the ClusterRoles of the readers and of the writers of the chart. It returns
// the kubeconfig file of the user, in dir. Call it once for each env.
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
		return []rbacv1.PolicyRule{{APIGroups: []string{apiserver.GroupName}, Resources: []string{"incidentreports"},
			Verbs: verbs}}
	}

	for _, object := range []client.Object{
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "apiserver-auth-delegator"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "system:auth-delegator"},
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

// TestServer is an apiserver that runs in process.
type TestServer struct {
	// URL is the URL of the apiserver, on 127.0.0.1.
	URL string

	// CA is the self-signed certificate of the apiserver. Its clients trust it.
	CA []byte

	stop context.CancelFunc
	done chan error

	// dir is the temporary folder of the files of the apiserver. Stop removes
	// it.
	dir string
}

// Options are the options of a TestServer that are not flags of the command.
type Options struct {
	// Clock gives the creation time of a report, and its age in the table of
	// kubectl. A nil Clock is the real clock.
	Clock clock.PassiveClock

	// MongoDB is the replica set of the Incidents of --serve-incidents. The
	// apiserver keeps them in a new database of it. It can be nil without
	// --serve-incidents.
	MongoDB *mongodbtest.Server
}

// StartTestServer starts an apiserver on a free port of 127.0.0.1, with the
// options of the command and its flags in customFlags. The apiserver
// authenticates and authorizes its clients with the API server of
// kubeconfig. It makes its self-signed certificate in certDir, or uses the
// certificate there. With no --sqlite-path in customFlags, the reports are in
// a new SQLite file. The apiserver runs until Stop, also after ctx ends.
// Kubernetes: cmd/kube-apiserver/app/testing/testserver.go: StartTestServer
func StartTestServer(ctx context.Context, kubeconfig, certDir string, testOptions Options,
	customFlags ...string) (*TestServer, error) {
	opts := options.NewServerRunOptions()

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

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}

	opts.RecommendedOptions.SecureServing.Listener = listener
	opts.RecommendedOptions.SecureServing.BindAddress = netutils.ParseIPSloppy("127.0.0.1")
	opts.RecommendedOptions.SecureServing.ServerCert.CertDirectory = certDir
	opts.RecommendedOptions.Authentication.RemoteKubeConfigFile = kubeconfig
	opts.RecommendedOptions.Authorization.RemoteKubeConfigFile = kubeconfig

	server, err := newServer(ctx, opts, testOptions)
	if err != nil {
		return nil, errors.Join(err, listener.Close(), os.RemoveAll(dir))
	}

	ca, err := os.ReadFile(filepath.Clean(filepath.Join(certDir, "apiserver.crt")))
	if err != nil {
		server.Destroy()

		return nil, errors.Join(err, listener.Close(), os.RemoveAll(dir))
	}

	runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan error, 1)

	go func() { done <- server.PrepareRun().RunWithContext(runCtx) }()

	return &TestServer{URL: "https://" + listener.Addr().String(), CA: ca, stop: stop, done: done, dir: dir}, nil
}

// useFiles puts the files of the apiserver in dir. They are the SQLite file
// of the reports when no flag names one, and the connection string of the
// replica set. With a replica set, the Incidents are in a new database of it.
func useFiles(opts *options.ServerRunOptions, dir string, replicaSet *mongodbtest.Server) error {
	if opts.SQLitePath == "" {
		opts.SQLitePath = filepath.Join(dir, "incidentreports.db")
	}

	if replicaSet == nil {
		return nil
	}

	opts.MongoDBURIFile = filepath.Join(dir, "mongodb-uri")
	opts.MongoDBDatabase = replicaSet.NewDatabase()

	return os.WriteFile(opts.MongoDBURIFile, []byte(replicaSet.URI), 0o600)
}

// newServer completes and checks the options, and returns the server of the
// apiserver with the options of the test server.
func newServer(ctx context.Context, opts *options.ServerRunOptions, testOptions Options) (
	*genericapiserver.GenericAPIServer, error) {
	completed, err := opts.Complete(ctx)
	if err != nil {
		return nil, err
	}

	if errs := completed.Validate(); len(errs) > 0 {
		return nil, utilerrors.NewAggregate(errs)
	}

	config, err := app.NewConfig(ctx, completed)
	if err != nil {
		return nil, err
	}

	if testOptions.Clock != nil {
		config.ExtraConfig.Clock = testOptions.Clock
	}

	return config.Complete().New()
}

// Stop stops the apiserver, waits up to one minute for its end, and returns the
// error of its run. Then it removes the files of the apiserver.
func (s *TestServer) Stop() error {
	s.stop()

	select {
	case err := <-s.done:
		return errors.Join(err, os.RemoveAll(s.dir))
	case <-time.After(time.Minute):
		return errors.New("the apiserver did not stop within one minute")
	}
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
		Impact: v1alpha1.Impact{Scope: v1alpha1.ScopeNone}, Agent: "testing", Status: v1alpha1.IncidentStatusCritical}}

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
	groupConfig.GroupVersion = &v1alpha1.SchemeGroupVersion
	groupConfig.NegotiatedSerializer = server.Codecs.WithoutConversion()

	return rest.RESTClientFor(groupConfig)
}

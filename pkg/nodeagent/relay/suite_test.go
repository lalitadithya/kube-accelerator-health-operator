package relay_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestRelay runs the specs of the incident relay against a whole apiserver in process, on envtest.
func TestRelay(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node Agent Incident Relay Suite")
}

var (
	// env is the API server that the apiserver delegates to.
	env *testenv.Environment
	// server is the whole apiserver, with the history on and no rate limits.
	server *apiservertesting.TestServer
	// caFile is the file of the CA of the certificate of server.
	caFile string
)

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	certDir := GinkgoT().TempDir()
	kubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
	Expect(err).NotTo(HaveOccurred())

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "relay-specs"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "node-failures",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: false},
			}},
		},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())

	server, err = apiservertesting.StartTestServer(
		ctx,
		kubeconfig,
		certDir,
		apiservertesting.Options{Full: true},
		"--history-enabled",
		"--grpc-primary-rate-limit-enabled=false",
		"--grpc-secondary-rate-limit-enabled=false",
	)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	caFile = filepath.Join(GinkgoT().TempDir(), "ca.crt")
	Expect(os.WriteFile(caFile, server.CA, 0o600)).To(Succeed())
})

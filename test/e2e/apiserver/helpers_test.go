//go:build e2e

package apiserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

const (
	// apiserverDeployment is the Deployment of the apiserver in the chart.
	apiserverDeployment = "apiserver"

	// runLabel is the label of the reports of a run of the suite. Its value is the run.
	runLabel = framework.TestLabelPrefix + "run"
)

// getOptions are the options of the reads of the specs.
var getOptions = metav1.GetOptions{}

// reportsGroupVersion returns the group and the version of the IncidentReports of the mode.
func reportsGroupVersion() schema.GroupVersion {
	if f.ReportsFromAPIServer {
		return incidentv1alpha1.APIGroupVersion
	}

	return incidentv1alpha1.GroupVersion
}

// incidentsGroup returns the group of the Incidents of the mode.
func incidentsGroup() string {
	if f.IncidentsFromAPIServer {
		return incidentv1alpha1.APIGroupName
	}

	return incidentv1alpha1.GroupVersion.Group
}

// reportsClient writes, reads and watches the IncidentReports of the mode through the kube-apiserver.
type reportsClient struct {
	client.WithWatch

	// group sends the requests of the API group of the reports that need the status code of the reply.
	group *rest.RESTClient
}

// newReportsClient returns a client of the IncidentReports for the user of config, with the scheme of the mode.
func newReportsClient(config *rest.Config) *reportsClient {
	GinkgoHelper()

	scheme := kubeclient.NewScheme(f.ReportsFromAPIServer)

	kubeClient, err := client.NewWithWatch(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	groupVersion := reportsGroupVersion()
	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &groupVersion
	groupConfig.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()

	group, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return &reportsClient{WithWatch: kubeClient, group: group}
}

// firstPage is the limit of a list of the specs: the apiserver refuses a list of the reports with no limit.
const firstPage = 100

// list lists the first page of the IncidentReports with the options.
func (c *reportsClient) list(
	ctx context.Context,
	opts ...client.ListOption,
) (*incidentv1alpha1.IncidentReportList, error) {
	list := &incidentv1alpha1.IncidentReportList{}
	if err := c.List(ctx, list, append([]client.ListOption{client.Limit(firstPage)}, opts...)...); err != nil {
		return nil, fmt.Errorf("failed to list the IncidentReports: %w", err)
	}

	return list, nil
}

// create creates report, with a new UUIDv7 name when it has none, and returns the status code and the report or error.
func (c *reportsClient) create(
	ctx context.Context,
	report *incidentv1alpha1.IncidentReport,
) (int, *incidentv1alpha1.IncidentReport, error) {
	named := report.DeepCopy()
	if named.Name == "" {
		named.Name = uuid.Must(uuid.NewV7()).String()
	}

	result := c.group.Post().
		Resource("incidentreports").
		Body(named).
		Do(ctx)

	var code int
	result.StatusCode(&code)

	created := &incidentv1alpha1.IncidentReport{}
	if err := result.Into(created); err != nil {
		return code, nil, fmt.Errorf("failed to create the IncidentReport %s: %w", named.Name, err)
	}

	return code, created, nil
}

// newReport returns a report of the XID error 79 of two GPUs for the run, with the run in a measurement and in a label.
func newReport(run string) *incidentv1alpha1.IncidentReport {
	return &incidentv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{runLabel: run}},
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node:   "e2e-apiserver-node",
			Agent:  framework.Namespace + "/e2e-apiserver",
			Reason: "GpuXidError",
			Status: incidentv1alpha1.ReportStatusCritical,
			Impacts: []incidentv1alpha1.ReportImpact{
				{
					Scope:         incidentv1alpha1.ScopeDevice,
					ComponentKind: framework.GPU,
					ID:            "gpu-0",
				},
				{
					Scope:         incidentv1alpha1.ScopeDevice,
					ComponentKind: framework.GPU,
					ID:            "gpu-1",
				},
			},
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{
				{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
				{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"},
			},
			Measurements: map[string]runtime.RawExtension{
				"xid": {Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)},
				"run": {
					Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"%s"}`, run),
				},
			},
			ValidationTests: []string{"dcgm-diag"},
		},
	}
}

// bind binds the ClusterRole to the user until the end of the spec.
func bind(ctx context.Context, user, clusterRole string) {
	GinkgoHelper()

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     clusterRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:     rbacv1.UserKind,
			APIGroup: rbacv1.GroupName,
			Name:     user,
		}},
	}
	Expect(client.IgnoreAlreadyExists(f.Client.Create(ctx, binding))).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// impersonated returns the configuration of the framework, with the impersonation of the user.
func impersonated(user string) *rest.Config {
	config := rest.CopyConfig(f.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	return config
}

// reportOfRun returns the first report of the watch with the run in its measurement run. Each event must be ADDED.
func reportOfRun(watcher watch.Interface, run string) *incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	for {
		var event watch.Event
		Eventually(watcher.ResultChan()).
			WithTimeout(framework.Timeout).
			Should(Receive(&event))
		Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)

		report, ok := event.Object.(*incidentv1alpha1.IncidentReport)
		Expect(ok).To(BeTrue(), "the event has a %T", event.Object)

		var measurement struct {
			Value string `json:"value"`
		}

		err := json.Unmarshal(report.Spec.Measurements["run"].Raw, &measurement)
		if err == nil && measurement.Value == run {
			return report
		}
	}
}

// nodeOfCluster returns the name of a Node of the cluster.
func nodeOfCluster(ctx context.Context) string {
	GinkgoHelper()

	nodes, err := f.Clientset.CoreV1().
		Nodes().
		List(ctx, metav1.ListOptions{Limit: 1})
	Expect(err).NotTo(HaveOccurred())
	Expect(nodes.Items).NotTo(BeEmpty(), "the cluster has no Node")

	return nodes.Items[0].Name
}

//go:build e2e

package apiserver

import (
	"context"
	"encoding/json"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

const (
	// apiserverDeployment is the Deployment of the apiserver in the chart.
	apiserverDeployment = "apiserver"

	// apiServiceName is the name of the APIService of the apiserver: its version and its group.
	apiServiceName = "v1alpha1.api.accelerator-health.node.x-k8s.io"

	// tableMediaType is the media type of the table of kubectl get.
	tableMediaType = "application/json;as=Table;g=meta.k8s.io;v=v1"

	// runLabel is the label of the reports of a run of the suite. Its value is the run.
	runLabel = framework.TestLabelPrefix + "run"
)

// getOptions are the options of the reads of the specs.
var getOptions = metav1.GetOptions{}

// apiServiceGVK is the kind of an APIService, which the specs read as unstructured: the scheme lacks its type.
var apiServiceGVK = schema.GroupVersionKind{Group: "apiregistration.k8s.io", Version: "v1", Kind: "APIService"}

// reportsGroupVersion returns the group and the version of the IncidentReports of the mode.
func reportsGroupVersion() schema.GroupVersion {
	if f.IncidentsFromAPIServer {
		return v1alpha1.APIGroupVersion
	}

	return v1alpha1.GroupVersion
}

// reportsPath returns the path of the IncidentReports of the mode.
func reportsPath() string {
	return "/apis/" + reportsGroupVersion().String() + "/incidentreports"
}

// reportsClient writes and reads the IncidentReports of the mode through the kube-apiserver.
type reportsClient struct {
	client.Client

	// group sends the requests of the API group of the reports that need the status code of the reply.
	group *rest.RESTClient
}

// newReportsClient returns a client of the IncidentReports for the user of config, with the scheme of the mode.
func newReportsClient(config *rest.Config) *reportsClient {
	GinkgoHelper()

	scheme := kubeclient.NewScheme(f.IncidentsFromAPIServer)

	c, err := client.New(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	groupVersion := reportsGroupVersion()
	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &groupVersion
	groupConfig.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()

	group, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return &reportsClient{Client: c, group: group}
}

// list lists the IncidentReports with the options.
func (c *reportsClient) list(ctx context.Context, opts ...client.ListOption) (*v1alpha1.IncidentReportList,
	error) {
	list := &v1alpha1.IncidentReportList{}

	return list, c.List(ctx, list, opts...)
}

// create creates report, with a new UUID name when it has none, and returns the status code and the report or error.
func (c *reportsClient) create(ctx context.Context, report *v1alpha1.IncidentReport) (int,
	*v1alpha1.IncidentReport, error) {
	named := report.DeepCopy()
	if named.Name == "" {
		named.Name = string(uuid.NewUUID())
	}

	result := c.group.Post().Resource("incidentreports").Body(named).Do(ctx)

	var code int
	result.StatusCode(&code)

	created := &v1alpha1.IncidentReport{}

	return code, created, result.Into(created)
}

// newReport returns a report of an XID error of two GPUs for the run, with the run in a measurement and in a label.
func newReport(run string, xid int) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{runLabel: run}},
		Spec: v1alpha1.IncidentReportSpec{
			Node:   "e2e-apiserver-node",
			Agent:  "e2e-apiserver",
			Reason: "GpuXidError",
			Status: v1alpha1.ReportStatusCritical,
			Impacts: []v1alpha1.ReportImpact{
				{Scope: v1alpha1.ScopeDevice, ComponentKind: framework.GPU, ID: "gpu-0"},
				{Scope: v1alpha1.ScopeDevice, ComponentKind: framework.GPU, ID: "gpu-1"}},
			RecoveryLadder: []v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
				{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
			Measurements: map[string]runtime.RawExtension{
				"xid": {Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"%d"}`,
					xid)},
				"run": {Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"%s"}`,
					run)},
			},
			ValidationTests: []string{"dcgm-diag"},
		},
	}
}

// apiServiceCondition returns the condition of the type of the APIService of the apiserver, or nil when it has none.
func apiServiceCondition(ctx context.Context, conditionType string) (map[string]any, error) {
	apiService := &unstructured.Unstructured{}
	apiService.SetGroupVersionKind(apiServiceGVK)

	if err := f.Client.Get(ctx, client.ObjectKey{Name: apiServiceName}, apiService); err != nil {
		return nil, err
	}

	conditions, _, err := unstructured.NestedSlice(apiService.Object, "status", "conditions")
	if err != nil {
		return nil, err
	}

	for _, condition := range conditions {
		if fields, ok := condition.(map[string]any); ok && fields["type"] == conditionType {
			return fields, nil
		}
	}

	return nil, nil
}

// getRaw sends a GET of path to the kube-apiserver with the Accept header and the label selector, and returns the body.
func getRaw(ctx context.Context, path, accept, labelSelector string) ([]byte, error) {
	request := f.Clientset.Discovery().RESTClient().Get().AbsPath(path).SetHeader("Accept", accept)
	if labelSelector != "" {
		request = request.Param("labelSelector", labelSelector)
	}

	return request.DoRaw(ctx)
}

// table returns the table of kubectl get for path, through the kube-apiserver, with the label selector.
func table(ctx context.Context, path, labelSelector string) *metav1.Table {
	GinkgoHelper()

	body, err := getRaw(ctx, path, tableMediaType, labelSelector)
	Expect(err).NotTo(HaveOccurred())

	result := &metav1.Table{}
	Expect(json.Unmarshal(body, result)).To(Succeed(), string(body))

	return result
}

// impersonated returns the configuration of the framework, with the impersonation of the user.
func impersonated(user string) *rest.Config {
	config := rest.CopyConfig(f.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	return config
}

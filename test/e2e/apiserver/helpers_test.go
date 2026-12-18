//go:build e2e

package apiserver

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiserverv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

const (
	// apiserverDeployment is the Deployment of the apiserver in the chart.
	apiserverDeployment = "apiserver"

	// apiServiceName is the name of the APIService of the apiserver: its version and its group.
	apiServiceName = "v1alpha1.apiserver.accelerator-health.node.x-k8s.io"

	// groupVersionPath is the API group and the version of the apiserver, as a path of the API.
	groupVersionPath = "/apis/apiserver.accelerator-health.node.x-k8s.io/v1alpha1"

	// tableMediaType is the media type of the table of kubectl get.
	tableMediaType = "application/json;as=Table;g=meta.k8s.io;v=v1"

	// runLabel is the label of the reports of a run of the suite. Its value is the run.
	runLabel = framework.TestLabelPrefix + "run"
)

var getOptions = metav1.GetOptions{}

// apiServiceGVK is the kind of an APIService. The scheme of the framework does not have the types of the aggregator,
// so the specs read the APIService as unstructured.
var apiServiceGVK = schema.GroupVersionKind{Group: "apiregistration.k8s.io", Version: "v1", Kind: "APIService"}

// reportsClient writes and reads the IncidentReports through the kube-apiserver.
type reportsClient struct {
	client.Client

	// group sends the requests of the API group of the apiserver that need the status code of the reply.
	group *rest.RESTClient
}

// newReportsClient returns a client of the IncidentReports for the user of config. Its scheme has the types of the
// apiserver. The scheme of the framework has only the types of Kubernetes and of the CRDs of the pipeline.
func newReportsClient(config *rest.Config) *reportsClient {
	GinkgoHelper()

	scheme := runtime.NewScheme()
	Expect(apiserverv1alpha1.AddToScheme(scheme)).To(Succeed())

	c, err := client.New(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &apiserverv1alpha1.SchemeGroupVersion
	groupConfig.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()

	group, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return &reportsClient{Client: c, group: group}
}

// list lists the IncidentReports with the options.
func (c *reportsClient) list(ctx context.Context, opts ...client.ListOption) (*apiserverv1alpha1.IncidentReportList,
	error) {
	list := &apiserverv1alpha1.IncidentReportList{}

	return list, c.List(ctx, list, opts...)
}

// create creates report, as kubectl create does. It returns the status code of the reply, and the created report or
// the error.
func (c *reportsClient) create(ctx context.Context, report *apiserverv1alpha1.IncidentReport) (int,
	*apiserverv1alpha1.IncidentReport, error) {
	result := c.group.Post().Resource("incidentreports").Body(report).Do(ctx)

	var code int
	result.StatusCode(&code)

	created := &apiserverv1alpha1.IncidentReport{}

	return code, created, result.Into(created)
}

// newReport returns a report of an XID error of a GPU, as a writer sends it. The apiserver keeps its reports while its
// pod runs, so a run of the suite must not send the body of an earlier run. The run is in a measurement, and in a
// label, so that a list can select the reports of the run.
func newReport(run string, xid int) *apiserverv1alpha1.IncidentReport {
	return &apiserverv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{runLabel: run}},
		Spec: apiserverv1alpha1.IncidentReportSpec{
			Impact: apiserverv1alpha1.Impact{Scope: apiserverv1alpha1.ScopeDevice, ComponentKind: "GPU", ID: "gpu-0",
				Node: "e2e-apiserver-node"},
			Agent:  "e2e-apiserver",
			Reason: "GpuXidError",
			Status: apiserverv1alpha1.IncidentStatusCritical,
			RecoveryLadder: []apiserverv1alpha1.RecoveryStep{
				{Scope: apiserverv1alpha1.ScopeDevice, SuggestedAction: "COMPONENT_RESET"},
				{Scope: apiserverv1alpha1.ScopeNode, SuggestedAction: "REBOOT"}},
			Measurements: map[string]runtime.RawExtension{
				"xid": {Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"%d"}`,
					xid)},
				"run": {Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"%s"}`,
					run)},
			},
			StartTime:       &metav1.Time{Time: time.Now().UTC().Truncate(time.Second)},
			ValidationTests: []string{"dcgm-diag"},
		},
	}
}

// nameOf returns the name that the apiserver gives to report: the first characters of the hash of its spec.
func nameOf(report *apiserverv1alpha1.IncidentReport) string {
	GinkgoHelper()

	hash, err := apiserverv1alpha1.Hash(&report.Spec)
	Expect(err).NotTo(HaveOccurred())

	return hash[:apiserverv1alpha1.NameLength]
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

// waitForAvailableAPIService waits until the kube-apiserver reaches the apiserver: the condition Available of its
// APIService is True.
func waitForAvailableAPIService(ctx context.Context) {
	GinkgoHelper()

	Eventually(ctx, func() (map[string]any, error) {
		return apiServiceCondition(ctx, "Available")
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveKeyWithValue("status", "True"))
}

// getRaw sends a GET of path to the kube-apiserver with the Accept header, and returns the body. A label selector that
// is not empty selects the items of a list.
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

// impersonated returns the configuration of the framework, with the impersonation of the user. The kube-apiserver
// adds the group system:authenticated to the user.
func impersonated(user string) *rest.Config {
	config := rest.CopyConfig(f.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	return config
}

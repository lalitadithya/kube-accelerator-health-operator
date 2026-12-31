//go:build e2e

package flows

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The failures, the policy and the circuit breaker of F7.
const (
	// f7Reason is the reason of the failures of F7.
	f7Reason = "F7NodeFailure"
	// f7Policy is the name of the PipelinePolicy of F7.
	f7Policy = "e2e-f7"
	// f7Rule is the rule of F7, whose circuit breaker the flow trips and resets in its ConfigMap circuit-breaker-f7-pool.
	f7Rule = "f7-pool"
	// f7Percentage is the limit of the breaker, in percent of the nodes of its pool.
	f7Percentage = 40
	// f7PoolSize is the size of the pool. Its 40 % is 1 node; with the opted-out node or the cluster, it is 2 or more.
	f7PoolSize = 2
	// f7OptOutLabel with the value "false" takes a node out of the rule of F7.
	f7OptOutLabel = framework.TestLabelPrefix + "managed"
)

// The users that F7 impersonates.
const (
	// f7Viewer has only a binding to the ClusterRole view.
	f7Viewer = "e2e-f7-viewer"
	// f7Reader has only a binding to the reader ClusterRole of the chart.
	f7Reader = "e2e-f7-reader"
	// f7Writer has only a binding to the writer ClusterRole of the chart.
	f7Writer = "e2e-f7-writer"
	// f7Nobody has no binding.
	f7Nobody = "e2e-f7-nobody"
)

// The reads of the IncidentReports of F7.
const (
	// f7UUIDv7Name matches the name that the apiserver gives to a report: a UUIDv7 in lowercase, which sorts by time.
	f7UUIDv7Name = `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`
	// f7ReportSchema is the name of the OpenAPI schema of an IncidentReport, also in the group of the apiserver.
	f7ReportSchema = "io.x-k8s.node.accelerator-health.v1alpha1.IncidentReport"
	// f7FirstPage is the limit of a list of the reports: the apiserver refuses a list of the reports with no limit.
	f7FirstPage = 100
	// f7RunLabel is the label of the reports that F7 creates. Its value is the run of the report.
	f7RunLabel = framework.TestLabelPrefix + "run"
)

// f7Policies returns the PipelinePolicy of F7: a quarantine of its pool with a circuit breaker, and an opt-out label.
func f7Policies() []client.Object {
	match := flowMatch("f7", f7Reason)
	match.All = append(match.All, incidentv1alpha1.Rule{
		Kind: incidentv1alpha1.RuleKindNode,
		Expression: "!('" + f7OptOutLabel + "' in node.metadata.labels && " +
			"node.metadata.labels['" + f7OptOutLabel + "'] == 'false')",
	})

	return []client.Object{&incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: f7Policy},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:       f7Rule,
				Match:      match,
				Quarantine: cordonAndTaint(),
				CircuitBreaker: &incidentv1alpha1.CircuitBreakerPolicy{
					Enabled:                true,
					Window:                 &metav1.Duration{Duration: 10 * time.Minute},
					MaxQuarantinedInWindow: ptr.To(intstr.FromString(fmt.Sprintf("%d%%", f7Percentage))),
				},
			}},
		},
	}}
}

// f7Failure returns the report of the failure of F7 on the node, with the run in the measurement run.
func f7Failure(nodeName, run string) *framework.IncidentBuilder {
	return framework.NewIncident(nodeName).
		WithReason(f7Reason).
		WithMeasurement("run", wrapperspb.String(run))
}

// f7SelectOptedOutNode returns a clean KWOK node with the flow label and the opt-out label, which one write sets.
func f7SelectOptedOutNode(ctx context.Context) string {
	GinkgoHelper()

	nodeName := f.SelectNodes(ctx, framework.KWOK, 1)[0]
	Expect(f.SetNodeLabels(ctx, nodeName, map[string]string{flowLabel: "f7", f7OptOutLabel: "false"})).To(Succeed())

	return nodeName
}

// f7BreakerState returns the state of the breaker of f7Rule in the ConfigMap of the breaker.
// NVSentinel: tests/helpers/fault_quarantine.go: GetCircuitBreakerState
func f7BreakerState(ctx context.Context) (string, error) {
	configMap := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: sharedtypes.ReleaseNamespace, Name: breaker.ConfigMapName(f7Rule)}

	if err := f.Client.Get(ctx, key, configMap); err != nil {
		return "", fmt.Errorf("failed to read the ConfigMap %s: %w", key.Name, err)
	}

	return configMap.Data[breaker.StateKey], nil
}

// f7SetBreakerState writes the state of the breaker of f7Rule to the ConfigMap of the breaker, as an operator does.
func f7SetBreakerState(ctx context.Context, state breaker.State) error {
	key := types.NamespacedName{Namespace: sharedtypes.ReleaseNamespace, Name: breaker.ConfigMapName(f7Rule)}

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		configMap := &corev1.ConfigMap{}
		if err := f.Client.Get(ctx, key, configMap); err != nil {
			return fmt.Errorf("failed to read the ConfigMap: %w", err)
		}

		configMap.Data[breaker.StateKey] = string(state)

		if err := f.Client.Update(ctx, configMap); err != nil {
			return fmt.Errorf("failed to update the ConfigMap: %w", err)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to write the state %s to the ConfigMap %s: %w", state, key.Name, err)
	}

	return nil
}

// f7RestoreBreaker closes a TRIPPED breaker of f7Rule and restarts the controller-manager, so the next flows see none.
func f7RestoreBreaker(ctx context.Context) {
	state, err := f7BreakerState(ctx)
	Expect(err).NotTo(HaveOccurred())

	if state != string(breaker.StateTripped) {
		return
	}

	Expect(f7SetBreakerState(ctx, breaker.StateClosed)).To(Succeed())
	Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())
}

// f7CordonedNodes returns the nodes that have a cordon.
func f7CordonedNodes(ctx context.Context, nodeNames []string) ([]string, error) {
	var cordonedNames []string

	for _, nodeName := range nodeNames {
		node, err := f.GetNode(ctx, nodeName)
		if err != nil {
			return nil, fmt.Errorf("failed to check the cordon of the node %s: %w", nodeName, err)
		}

		if node.Spec.Unschedulable {
			cordonedNames = append(cordonedNames, nodeName)
		}
	}

	return cordonedNames, nil
}

// f7ExpectNotQuarantined checks that the node has no cordon and no taint, and its Incident no condition Quarantined.
func f7ExpectNotQuarantined(ctx context.Context, g Gomega, nodeName string) *incidentv1alpha1.Incident {
	incident, err := f.GetIncident(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())

	quarantined := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
	g.Expect(quarantined).To(BeNil(), "the Incident %s has the condition Quarantined", nodeName)

	node, err := f.GetNode(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(node.Spec.Unschedulable).To(BeFalse(), "the node %s has a cordon", nodeName)
	g.Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", quarantineTaint.Key)))

	return incident
}

// f7RuleIncidents returns the Incidents of the nodes whose status names f7Rule, as the runbook lists them.
func f7RuleIncidents(ctx context.Context, nodeNames []string) ([]string, error) {
	incidents := &incidentv1alpha1.IncidentList{}
	if err := f.Client.List(ctx, incidents); err != nil {
		return nil, fmt.Errorf("failed to list the Incidents: %w", err)
	}

	var ofRule []string

	for _, incident := range incidents.Items {
		status := incident.Status
		quarantineOfRule := status.Quarantine != nil && status.Quarantine.Rule == f7Rule
		drainOfRule := status.Drain != nil && status.Drain.Rule == f7Rule
		logCollectionOfRule := status.LogCollection != nil && status.LogCollection.Rule == f7Rule
		remediationOfRule := status.Remediation != nil && status.Remediation.Rule == f7Rule
		ofNodes := slices.Contains(nodeNames, incident.Name)

		namesRule := quarantineOfRule || drainOfRule || logCollectionOfRule || remediationOfRule
		if namesRule && ofNodes {
			ofRule = append(ofRule, incident.Name)
		}
	}

	return ofRule, nil
}

// f7WaitingIncidents returns the Incidents of the nodes of a new quarantine that waits, as the runbook lists them.
func f7WaitingIncidents(ctx context.Context, nodeNames []string) ([]string, error) {
	incidents := &incidentv1alpha1.IncidentList{}
	if err := f.Client.List(ctx, incidents); err != nil {
		return nil, fmt.Errorf("failed to list the Incidents: %w", err)
	}

	var waiting []string

	for _, incident := range incidents.Items {
		paused := incident.Spec.ResponsePaused
		unresolved := !incidentv1alpha1.IncidentResolved(&incident.Spec)
		hasQuarantined := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined) != nil
		ofNodes := slices.Contains(nodeNames, incident.Name)

		waitsForReset := !paused && unresolved && !hasQuarantined && ofNodes
		if waitsForReset {
			waiting = append(waiting, incident.Name)
		}
	}

	return waiting, nil
}

// f7ReportsOf returns the IncidentReports of the report of the incident.
func f7ReportsOf(ctx context.Context, incident *framework.IncidentBuilder) []incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	reports, err := f.Reports(ctx, incident)
	Expect(err).NotTo(HaveOccurred())

	return reports
}

// f7ReportsGroupVersion returns the group and the version of the IncidentReports of the mode.
func f7ReportsGroupVersion() schema.GroupVersion {
	if f.ReportsFromAPIServer {
		return incidentv1alpha1.APIGroupVersion
	}

	return incidentv1alpha1.GroupVersion
}

// f7IncidentsGroup returns the group of the Incidents of the mode.
func f7IncidentsGroup() string {
	if f.IncidentsFromAPIServer {
		return incidentv1alpha1.APIGroupName
	}

	return incidentv1alpha1.GroupVersion.Group
}

// f7Bind binds the ClusterRole to the user until the end of the flow.
func f7Bind(ctx context.Context, user, clusterRole string) {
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

// f7ReportsClients returns a client and a REST client of the IncidentReports of the mode, as the user.
func f7ReportsClients(user string) (client.WithWatch, *rest.RESTClient) {
	GinkgoHelper()

	config := rest.CopyConfig(f.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	scheme := kubeclient.NewScheme(f.ReportsFromAPIServer)

	kubeClient, err := client.NewWithWatch(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	groupVersion := f7ReportsGroupVersion()
	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &groupVersion
	groupConfig.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()

	restClient, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return kubeClient, restClient
}

// f7ListReports lists the first page of the IncidentReports with the reader.
func f7ListReports(ctx context.Context, reader client.Reader) (*incidentv1alpha1.IncidentReportList, error) {
	list := &incidentv1alpha1.IncidentReportList{}
	if err := reader.List(ctx, list, client.Limit(f7FirstPage)); err != nil {
		return nil, fmt.Errorf("failed to list the IncidentReports: %w", err)
	}

	return list, nil
}

// f7CreateReport creates the report with a new UUIDv7 name through the REST client, and returns the status code.
func f7CreateReport(
	ctx context.Context,
	restClient *rest.RESTClient,
	report *incidentv1alpha1.IncidentReport,
) (int, error) {
	named := report.DeepCopy()
	named.Name = uuid.Must(uuid.NewV7()).String()

	result := restClient.Post().
		Resource("incidentreports").
		Body(named).
		Do(ctx)

	var code int
	result.StatusCode(&code)

	if err := result.Into(&incidentv1alpha1.IncidentReport{}); err != nil {
		return code, fmt.Errorf("failed to create the IncidentReport %s: %w", named.Name, err)
	}

	return code, nil
}

// f7NewReport returns a report of the XID error 79 of two GPUs for the run, with the run in a measurement and a label.
func f7NewReport(run string) *incidentv1alpha1.IncidentReport {
	return &incidentv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{f7RunLabel: run}},
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node:   "e2e-f7-node",
			Agent:  sharedtypes.ReleaseNamespace + "/e2e-f7",
			Reason: "F7GpuXidError",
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
				{Scope: incidentv1alpha1.ScopeDevice, Action: framework.ComponentReset},
				{Scope: incidentv1alpha1.ScopeNode, Action: framework.DefaultAction},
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

// f7ReportOfRun returns the first added report of the watch with the run, past the deletes of the reaper of reports.
func f7ReportOfRun(watcher watch.Interface, run string) *incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	for {
		var event watch.Event

		Eventually(watcher.ResultChan()).
			WithTimeout(framework.Timeout).
			Should(Receive(&event))
		Expect(event.Type).To(BeElementOf(watch.Added, watch.Deleted), "%v", event.Object)

		report, ok := event.Object.(*incidentv1alpha1.IncidentReport)
		Expect(ok).To(BeTrue(), "the event has a %T", event.Object)

		var measurement struct {
			Value string `json:"value"`
		}

		err := json.Unmarshal(report.Spec.Measurements["run"].Raw, &measurement)

		addedOfRun := event.Type == watch.Added && err == nil && measurement.Value == run
		if addedOfRun {
			return report
		}
	}
}

// F7 is the flow of a mass failure: the circuit breaker, its reset, a node that leaves, and the history of the reports.
var _ = Describe("Flow F7: a mass failure", func() {
	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Send unhealthy events to trigger circuit breaker
	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Circuit breaker trips after 40% of GPU nodes cordoned
	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Remaining nodes blocked from cordoning by circuit breaker
	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Send healthy events and validate cordoned nodes are uncordoned
	// NVSentinel: tests/fault_quarantine_test.go: TestDontCordonNodeWithManagedByNVSentinelFalse
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: delete node from cluster
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: verify no RebootNode CR created after timeout
	It("trips the breaker on a pool, resets it, and keeps the history of the reports for its users",
		func(ctx SpecContext) {
			DeferCleanup(f7RestoreBreaker)

			pool := selectFlowNodes(ctx, "f7", framework.KWOK, f7PoolSize)
			optedOut := f7SelectOptedOutNode(ctx)
			nodeNames := append(slices.Clone(pool), optedOut)

			states := map[string]*framework.StateRecorder{}
			for _, nodeName := range pool {
				states[nodeName] = f.RecordStates(ctx, nodeName)
			}

			run := uuid.NewString()
			quarantineLimit := int(math.Ceil(float64(f7PoolSize) * f7Percentage / 100))

			By("the failures of a pool trip its circuit breaker at 40 % of the pool")

			optedOutFailure := f7Failure(optedOut, run)
			failures := []*framework.IncidentBuilder{optedOutFailure}

			for _, nodeName := range pool {
				failures = append(failures, f7Failure(nodeName, run))
			}

			f.Report(ctx, failures...)

			var quarantined []string

			Eventually(ctx, func(g Gomega) {
				var err error

				quarantined, err = f7CordonedNodes(ctx, pool)
				g.Expect(err).NotTo(HaveOccurred())

				overLimit := len(quarantined) > quarantineLimit
				if overLimit {
					StopTrying(fmt.Sprintf("the breaker let %v into quarantine, more than %d", quarantined, quarantineLimit)).
						Now()
				}

				g.Expect(quarantined).To(HaveLen(quarantineLimit))
				g.Expect(f7BreakerState(ctx)).To(Equal(string(breaker.StateTripped)))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			for _, nodeName := range quarantined {
				waitForQuarantine(ctx, nodeName)
			}

			blocked := slices.DeleteFunc(slices.Clone(pool), func(nodeName string) bool {
				return slices.Contains(quarantined, nodeName)
			})
			Expect(blocked).NotTo(BeEmpty())

			By("the queries of the runbook list the Incidents of the rule, and the Incidents that wait for a quarantine")

			Expect(f7RuleIncidents(ctx, nodeNames)).To(ConsistOf(quarantined))
			Expect(f7WaitingIncidents(ctx, nodeNames)).To(ConsistOf(append(slices.Clone(blocked), optedOut)))

			By("the history keeps a report of a failure, kubectl prints it, and a resend adds a report")

			_, err := f.GetIncident(ctx, optedOut)
			Expect(err).NotTo(HaveOccurred())

			f.Report(ctx, optedOutFailure)

			reports := f7ReportsOf(ctx, optedOutFailure)
			Expect(reports).NotTo(BeEmpty())

			created := reports[0]
			Expect(created.Name).To(MatchRegexp(f7UUIDv7Name))
			Expect(created.Annotations).To(BeEmpty())
			Expect(created.Spec.Node).To(Equal(optedOut))
			Expect(created.Spec.Agent).To(Equal(framework.Agent))
			Expect(created.Spec.Impacts).To(Equal([]incidentv1alpha1.ReportImpact{{
				Scope:         incidentv1alpha1.ScopeNode,
				ComponentKind: "node",
				Name:          optedOut,
			}}))
			Expect(created.Spec.Reason).To(Equal(f7Reason))
			Expect(created.Spec.Status).To(Equal(incidentv1alpha1.ReportStatusCritical))
			Expect(created.Spec.RecoveryLadder).To(Equal([]incidentv1alpha1.RecoveryStep{{
				Scope:  incidentv1alpha1.ScopeNode,
				Action: framework.DefaultAction,
			}}))

			runMeasurement := `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"` + run + `"}`
			Expect(string(created.Spec.Measurements["run"].Raw)).To(MatchJSON(runMeasurement))

			printed, err := getTable(ctx, "/apis/"+f7ReportsGroupVersion().String()+"/incidentreports/"+created.Name)
			Expect(err).NotTo(HaveOccurred())

			var columns []string
			for _, column := range printed.ColumnDefinitions {
				columns = append(columns, column.Name)
			}

			wantColumns := []string{"Name", "Node", "Agent", "Reason", "Status", "Age"}
			if f.ReportsFromAPIServer {
				wantColumns = append(wantColumns, "Component", "Action")
			}

			Expect(columns).To(Equal(wantColumns))
			Expect(printed.Rows).To(HaveLen(1))
			Expect(printed.Rows[0].Cells[:5]).To(Equal([]any{
				created.Name,
				optedOut,
				framework.Agent,
				f7Reason,
				"CRITICAL",
			}))

			if f.ReportsFromAPIServer {
				Expect(printed.Rows[0].Cells[6:]).To(Equal([]any{"node/" + optedOut, framework.DefaultAction}))
			}

			f.Report(ctx, optedOutFailure)

			resent := f7ReportsOf(ctx, optedOutFailure)
			Expect(resent).To(HaveLen(len(reports) + 1))

			reportNames := map[string]bool{}

			for _, report := range resent {
				Expect(report.Name).To(MatchRegexp(f7UUIDv7Name))
				reportNames[report.Name] = true
			}

			Expect(reportNames).To(HaveLen(len(resent)))
			Expect(reportNames).To(HaveKey(created.Name))

			By("the RESOLVED of the opted-out node adds a report")

			optedOutEnd := f7Failure(optedOut, run).Resolved()
			f.Report(ctx, optedOutEnd)
			f.Report(ctx, optedOutEnd)

			Expect(f7ReportsOf(ctx, optedOutEnd)).
				To(And(Not(BeEmpty()), HaveEach(HaveField("Spec.Status", incidentv1alpha1.ReportStatusResolved))))
			Expect(f7ReportsOf(ctx, optedOutFailure)).To(HaveLen(len(resent)))

			By("the breaker keeps the blocked node out, and the Incident of the opted-out node stays")

			Consistently(ctx, func(g Gomega) {
				for _, nodeName := range blocked {
					f7ExpectNotQuarantined(ctx, g, nodeName)
				}

				optedOutIncident := f7ExpectNotQuarantined(ctx, g, optedOut)
				g.Expect(incidentv1alpha1.IncidentResolved(&optedOutIncident.Spec)).To(BeTrue(), "the Incident records the end")

				cordonedNames, err := f7CordonedNodes(ctx, pool)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(cordonedNames).To(ConsistOf(quarantined))
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the operator resets the breaker, and the restart quarantines the blocked node")

			Expect(f7SetBreakerState(ctx, breaker.StateClosed)).To(Succeed())
			Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())

			for _, nodeName := range blocked {
				waitForQuarantine(ctx, nodeName)
			}

			Expect(f7BreakerState(ctx)).To(Equal(string(breaker.StateClosed)))

			By("the garbage collector deletes the Incident of a deleted node, and a report for the node fails")

			goneNodeName := quarantined[0]

			goneNode, err := f.GetNode(ctx, goneNodeName)
			Expect(err).NotTo(HaveOccurred())

			goneIncident, err := f.GetIncident(ctx, goneNodeName)
			Expect(err).NotTo(HaveOccurred())

			ownerReference := metav1.OwnerReference{
				APIVersion: "v1",
				Kind:       "Node",
				Name:       goneNodeName,
				UID:        goneNode.UID,
			}
			Expect(goneIncident.OwnerReferences).
				To(ConsistOf(ownerReference), "only the garbage collector deletes the Incident of a deleted Node")

			Expect(f.DeleteNode(ctx, goneNodeName)).To(Succeed())
			Expect(f.WaitForGone(ctx, goneIncident)).To(Succeed())

			err = f.TryReport(ctx, f7Failure(goneNodeName, run))
			Expect(status.Code(err)).To(Equal(codes.Unavailable), "error: %v", err)
			Expect(status.Convert(err).Message()).To(ContainSubstring("the Node does not exist"))

			_, err = f.GetIncident(ctx, goneNodeName)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)

			By("the RESOLVED reports unquarantine the other nodes of the pool")

			remaining := slices.DeleteFunc(slices.Clone(pool), func(nodeName string) bool {
				return nodeName == goneNodeName
			})

			resolvedReports := make([]*framework.IncidentBuilder, 0, len(remaining))
			for _, nodeName := range remaining {
				resolvedReports = append(resolvedReports, f7Failure(nodeName, run).Resolved())
			}

			f.Report(ctx, resolvedReports...)

			for _, nodeName := range remaining {
				waitForUnquarantine(ctx, nodeName, states[nodeName])
			}

			f7ExpectNotQuarantined(ctx, Default, optedOut)

			By("kubectl finds the Incidents and the IncidentReports of the mode, and the schema of a report")

			groupResources, err := restmapper.GetAPIGroupResources(f.Clientset.Discovery())
			if err != nil {
				Expect(groupResources).NotTo(BeEmpty(), "%v", err)
			}

			mapper := restmapper.NewDiscoveryRESTMapper(groupResources)

			for name, group := range map[string]string{
				"incidents":       f7IncidentsGroup(),
				"incidentreports": f7ReportsGroupVersion().Group,
			} {
				resource, err := mapper.ResourceFor(schema.GroupVersionResource{Resource: name})
				Expect(err).NotTo(HaveOccurred())
				Expect(resource.Group).To(Equal(group), name)
			}

			paths, err := f.Clientset.Discovery().
				OpenAPIV3().
				Paths()
			Expect(err).NotTo(HaveOccurred())

			groupPath := "apis/" + f7ReportsGroupVersion().String()
			Expect(paths).To(HaveKey(groupPath))

			body, err := paths[groupPath].Schema("application/json")
			Expect(err).NotTo(HaveOccurred())

			var document struct {
				Components struct {
					Schemas map[string]map[string]any `json:"schemas"`
				} `json:"components"`
			}
			Expect(json.Unmarshal(body, &document)).To(Succeed())
			Expect(document.Components.Schemas).To(HaveKey(f7ReportSchema))

			reportSchema := document.Components.Schemas[f7ReportSchema]
			groupVersionKind := map[string]any{
				"group":   f7ReportsGroupVersion().Group,
				"version": "v1alpha1",
				"kind":    "IncidentReport",
			}
			Expect(reportSchema["x-kubernetes-group-version-kind"]).To(ConsistOf(groupVersionKind))

			By("the chart lets a viewer list the reports and a writer create one, and forbids a user with no binding")

			f7Bind(ctx, f7Viewer, "view")
			f7Bind(ctx, f7Writer, sharedtypes.ReleaseNamespace+"-apiserver-writer")

			viewer, viewerREST := f7ReportsClients(f7Viewer)

			Eventually(ctx, func() error {
				_, err := f7ListReports(ctx, viewer)

				return err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			code, err := f7CreateReport(ctx, viewerREST, f7NewReport(uuid.NewString()))
			Expect(code).To(Equal(http.StatusForbidden))
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)

			_, writerREST := f7ReportsClients(f7Writer)
			writerReport := f7NewReport(uuid.NewString())

			Eventually(ctx, func() (int, error) {
				return f7CreateReport(ctx, writerREST, writerReport)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Equal(http.StatusCreated))

			nobody, _ := f7ReportsClients(f7Nobody)
			_, err = f7ListReports(ctx, nobody)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)

			By("a reader lists the reports, watches them from the list, and reads the report of a later call")

			f7Bind(ctx, f7Reader, sharedtypes.ReleaseNamespace+"-apiserver-reader")
			reader, _ := f7ReportsClients(f7Reader)

			var list *incidentv1alpha1.IncidentReportList

			Eventually(ctx, func() error {
				var err error

				list, err = f7ListReports(ctx, reader)

				return err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			fromList := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: list.ResourceVersion}}
			watcher, err := reader.Watch(ctx, &incidentv1alpha1.IncidentReportList{}, fromList)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(watcher.Stop)

			infoRun := uuid.NewString()
			f.Report(ctx, f7Failure(optedOut, infoRun).Info())

			watched := f7ReportOfRun(watcher, infoRun)
			Expect(watched.Spec).To(And(
				HaveField("Agent", framework.Agent),
				HaveField("Status", incidentv1alpha1.ReportStatusInfo),
			))

			got := &incidentv1alpha1.IncidentReport{}
			Expect(reader.Get(ctx, client.ObjectKeyFromObject(watched), got)).To(Succeed())
			Expect(got.Spec).To(BeComparableTo(watched.Spec))
		})
})

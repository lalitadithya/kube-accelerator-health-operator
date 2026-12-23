package app_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// overrideHeader starts the file of an OverrideConfiguration, before its rules.
const overrideHeader = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: OverrideConfiguration
metadata:
  name: override-rules
spec:
  rules:
`

// overrideRules are the rules of the specs, in order.
const overrideRules = `  - name: raise-preflight
    when: report.reason == 'PreflightFailed' && report.status == 'INFO'
    override:
      status: CRITICAL
      recoveryLadder: [{scope: NODE, action: REBOOT}]
  - name: suppress-xid-109
    when: "'xid' in report.measurements && report.measurements.xid.value == '109'"
    override:
      status: INFO
  - name: restart-on-xid
    when: report.reason == 'SysLogsXIDError'
    override:
      recoveryLadder: [{scope: NODE, action: RESTART_BM}]
  - name: raise-with-no-action
    when: report.reason == 'NoActionRaised'
    override:
      status: CRITICAL
  - name: late-phase
    when: report.reason == 'PhaseError' && report.measurements.phase.value == 'late'
    override:
      status: INFO
`

// overrideFlag writes an OverrideConfiguration with the rules to a new file, and returns the flag of the file.
func overrideFlag(rules string) string {
	GinkgoHelper()

	file := filepath.Join(GinkgoT().TempDir(), "overrides.yaml")
	Expect(os.WriteFile(file, []byte(overrideHeader+rules), 0o600)).To(Succeed())

	return "--override-config=" + file
}

// nodeReports returns the IncidentReports of the node in envtest.
func nodeReports(ctx context.Context, node string) []v1alpha1.IncidentReport {
	GinkgoHelper()

	list := &v1alpha1.IncidentReportList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	return slices.DeleteFunc(list.Items, func(report v1alpha1.IncidentReport) bool { return report.Spec.Node != node })
}

// withXid returns the failure with the reason SysLogsXIDError, and with the XID in the measurement xid.
func withXid(failure *incidentv1.Incident, xid int64) *incidentv1.Incident {
	GinkgoHelper()

	measurement, err := anypb.New(wrapperspb.Int64(xid))
	Expect(err).NotTo(HaveOccurred())

	failure.Reason = "SysLogsXIDError"
	failure.Measurements = map[string]*anypb.Any{"xid": measurement}

	return failure
}

// The override rules of a whole apiserver, and a whole apiserver with no rule.
var _ = Describe("The override rules of the incident service", Ordered, func() {
	var full, noRules *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{}, overrideFlag(overrideRules))
		noRules = startFullServer(ctx, apiservertesting.Options{})
	})

	It("raises the INFO incident of a caller with only reporter-incidents-info to the status and the ladder of the "+
		"rule: the Incident and the history have them, and the report names the rule", func(ctx SpecContext) {
		node := newNode(ctx)
		token, agent := callerToken(ctx, apiservertesting.ReporterInfoRole, node)

		preflight := withReason(nodeFailure(node.Name), "PreflightFailed")
		preflight.Status, preflight.RemediationLadder = incidentv1.IncidentStatus_INFO, nil

		Expect(full.reportAs(ctx, token, "", preflight)).To(Succeed())

		reboot := []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}
		Expect(openImpacts(ctx, node.Name)).To(ConsistOf(And(agentImpact(agent, "PreflightFailed"),
			HaveField("RecoveryLadder", reboot))))
		Expect(nodeReports(ctx, node.Name)).To(ConsistOf(And(
			HaveField("Spec.Status", v1alpha1.ReportStatusCritical), HaveField("Spec.RecoveryLadder", reboot),
			HaveField("Annotations", HaveKeyWithValue(v1alpha1.OverrideRuleAnnotation, "raise-preflight")))))
	})

	It("applies only the first rule that matches an incident: an XID 109 by its measurement is INFO with the ladder "+
		"of the agent, so no Incident, and its report names the first rule", func(ctx SpecContext) {
		node := newNode(ctx)
		xid := withXid(nodeFailure(node.Name), 109)

		Expect(full.report(ctx, node.Name, xid)).To(Succeed())

		expectNoIncident(ctx, node.Name)
		Expect(nodeReports(ctx, node.Name)).To(ConsistOf(And(HaveField("Spec.Status", v1alpha1.ReportStatusInfo),
			HaveField("Spec.RecoveryLadder", convert.RecoveryLadder(xid.GetRemediationLadder())),
			HaveField("Annotations", HaveKeyWithValue(v1alpha1.OverrideRuleAnnotation, "suppress-xid-109")))))
	})

	It("changes nothing in an incident that no rule matches, and its report names no rule", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)

		Expect(full.report(ctx, node.Name, failure)).To(Succeed())

		Expect(openImpacts(ctx, node.Name)).To(ConsistOf(And(agentImpact(reporterAgent, failure.GetReason()),
			HaveField("RecoveryLadder", convert.RecoveryLadder(failure.GetRemediationLadder())))))
		Expect(reportsOf(ctx, env.Client, node.Name, failure)).To(ConsistOf(
			HaveField("Annotations", Not(HaveKey(v1alpha1.OverrideRuleAnnotation)))))
	})

	It("refuses with InvalidArgument a call that a rule makes invalid, as the validation refuses it from an agent: "+
		"a CRITICAL incident with no action", func(ctx SpecContext) {
		node := newNode(ctx)
		info := withReason(nodeFailure(node.Name), "NoActionRaised")
		info.Status, info.RemediationLadder = incidentv1.IncidentStatus_INFO, nil

		err := full.report(ctx, node.Name, info)
		Expect(err).To(haveCode(codes.InvalidArgument))
		Expect(status.Convert(err).Message()).To(And(ContainSubstring("after the override rules"),
			ContainSubstring("a CRITICAL or WARNING incident needs a remediation step with an action")))

		expectNoIncident(ctx, node.Name)
		expectNoReports(ctx, node.Name)
	})

	It("refuses with Unavailable a call with an incident that a rule fails to evaluate, and names the rule",
		func(ctx SpecContext) {
			node := newNode(ctx)

			err := full.report(ctx, node.Name, withReason(nodeFailure(node.Name), "PhaseError"))
			Expect(err).To(haveCode(codes.Unavailable))
			Expect(status.Convert(err).Message()).To(ContainSubstring("failed to evaluate the override rule late-phase"))

			expectNoIncident(ctx, node.Name)
			expectNoReports(ctx, node.Name)
		})

	It("refuses with InvalidArgument the ladder of a new rule for a fault that the Incident has with another ladder, "+
		"as for an agent that sends another ladder", func(ctx SpecContext) {
		node := newNode(ctx)
		xid := withXid(nodeFailure(node.Name), 79)

		Expect(noRules.report(ctx, node.Name, xid)).To(Succeed())

		err := full.report(ctx, node.Name, xid)
		Expect(err).To(haveCode(codes.InvalidArgument))
		Expect(status.Convert(err).Message()).To(ContainSubstring("the recovery ladder of an impact cannot change"))

		Expect(openImpacts(ctx, node.Name)).To(ConsistOf(And(agentImpact(reporterAgent, xid.GetReason()),
			HaveField("RecoveryLadder", convert.RecoveryLadder(xid.GetRemediationLadder())))))
	})
})

// The start of the apiserver, which stops on an override rule that it cannot apply.
var _ = Describe("The start of the apiserver with override rules", func() {
	DescribeTable("fails, with an error that names the rule and the cause",
		func(ctx SpecContext, rules string, message string) {
			server, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir,
				apiservertesting.Options{Full: true}, overrideFlag(rules))
			if err == nil {
				DeferCleanup(server.Stop)
			}

			Expect(err).To(MatchError(And(ContainSubstring("failed to load the override rules"),
				ContainSubstring(message))))
		},
		Entry("a rule that does not compile",
			"  - {name: broken, when: \"report.reason ==\", override: {status: INFO}}\n",
			"failed to compile the rule broken"),
		Entry("a rule whose type is not bool",
			"  - {name: untyped, when: report.dryRun, override: {status: INFO}}\n",
			"failed to compile the rule untyped: failed to compile the when expression: it returns dyn, not a bool"),
		Entry("a field that the API does not have",
			"  - {name: fatal, when: \"true\", override: {isFatal: false}}\n",
			`unknown field "spec.rules[0].override.isFatal"`),
		Entry("a status that a rule cannot set",
			"  - {name: unknown, when: \"true\", override: {status: UNKNOWN}}\n",
			`the rule unknown: the status "UNKNOWN" is not one of [CRITICAL WARNING INFO RESOLVED]`),
		Entry("a step of a node group, which the incident gRPC API refuses",
			"  - {name: rack, when: \"true\", override: {recoveryLadder: [{scope: NODE_GROUP, action: REBOOT}]}}\n",
			`the rule rack: the step "REBOOT" of the recoveryLadder has the scope "NODE_GROUP", not one of `+
				`[DEVICE NODE]`),
		Entry("an override with no field",
			"  - {name: empty, when: \"true\", override: {}}\n",
			"the rule empty: the override sets no field"),
	)
})

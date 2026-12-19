package pipelinepolicy

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// The expressions of the rules of the specs.
const (
	anyFailure   = "true"
	nodeFailed   = "incident.type == 'NodeFailed'"
	deviceFailed = "incident.type == 'DeviceFailed'"
	// failsToEvaluate reads an impact that the failures of the specs do not have.
	failsToEvaluate = "incident.impact[3].selector.kind == 'GPU'"
)

var _ = Describe("Load", func() {
	It("reads the rules of all the PipelinePolicies, in the order of the policy names and of the rules",
		func(ctx context.Context) {
			b := createPolicy(ctx, uniqueName("b"), withRemediation(rule("first", 0, anyFailure), true),
				withRemediation(rule("second", 0, anyFailure), true))
			a := createPolicy(ctx, uniqueName("a"), withRemediation(rule("only", 0, anyFailure), true))

			rules := Rules(load(ctx), Remediation)

			Expect(names(rules)).To(Equal([]string{
				v1alpha1.RuleSetName(a, "only"), v1alpha1.RuleSetName(b, "first"), v1alpha1.RuleSetName(b, "second"),
			}))
			Expect(rules[0].Order).To(Equal(int32(0)))
			Expect(rules[1].Order).To(Equal(int32(1)))
			Expect(rules[2].Order).To(Equal(int32(2)))
		})

	It("orders the rules by priority first, and keeps the place of each rule in the configuration",
		func(ctx context.Context) {
			a := createPolicy(ctx, uniqueName("a"), withRemediation(rule("low", 1, anyFailure), true))
			b := createPolicy(ctx, uniqueName("b"), withRemediation(rule("high", 10, anyFailure), true))

			rules := Rules(load(ctx), Remediation)

			Expect(names(rules)).To(Equal([]string{v1alpha1.RuleSetName(b, "high"), v1alpha1.RuleSetName(a, "low")}))
			Expect(rules[0].Priority).To(Equal(int32(10)))
			Expect(rules[0].Order).To(Equal(int32(1)))
			Expect(rules[1].Order).To(Equal(int32(0)))
		})

	// Each stage loads the rules of all the stages. A rule that does not compile stops each stage, also a stage that
	// the rule has no section of.
	It("fails when a rule does not compile, and names the policy and the rule", func(ctx context.Context) {
		policy := createPolicy(ctx, uniqueName("gpu"), withRemediation(rule("ok", 0, anyFailure), true),
			withQuarantine(rule("broken", 0, "incident.type =="), true))

		_, err := Load(ctx, env.Client)

		Expect(err).To(MatchError(ruleset.ErrRuleExpression))
		Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy, "broken"))))
		Expect(err).NotTo(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy, "ok"))))
	})

	It("loads no rule when there is no PipelinePolicy, and then no rule decides", func(ctx context.Context) {
		policies := load(ctx)

		Expect(policies.Items()).To(BeEmpty())
		Expect(Rules(policies, Quarantine)).To(BeEmpty())

		decision, err := Decide(policies, Quarantine, []*v1alpha1.IncidentEntry{failure(
			v1alpha1.IncidentTypeNodeFailed)}, gpuNode(nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Section).To(BeNil())
		Expect(decision.Name).To(BeEmpty())
	})

	It("keeps the PipelinePolicies in the order of their names, for the circuit breakers", func(ctx context.Context) {
		b := createPolicy(ctx, uniqueName("b"), withRemediation(rule("r", 0, anyFailure), true))
		a := createPolicy(ctx, uniqueName("a"), withRemediation(rule("r", 0, anyFailure), true))

		items := load(ctx).Items()

		Expect(items).To(HaveLen(2))
		Expect(items[0].Name).To(Equal(a))
		Expect(items[1].Name).To(Equal(b))
	})
})

var _ = Describe("Decide", func() {
	nodeFailure := []*v1alpha1.IncidentEntry{failure(v1alpha1.IncidentTypeNodeFailed)}

	DescribeTable("takes the rule with the highest priority that matches and that has the section of the stage",
		func(ctx context.Context, rules []v1alpha1.PipelineRule, want string) {
			policy := createPolicy(ctx, uniqueName("gpu"), rules...)

			decision, err := Decide(load(ctx), Drain, nodeFailure, gpuNode(nil))

			Expect(err).NotTo(HaveOccurred())
			Expect(decision.Name).To(Equal(v1alpha1.RuleSetName(policy, want)))
			Expect(decision.Section).NotTo(BeNil())
		},
		Entry("a higher priority wins over an earlier rule", []v1alpha1.PipelineRule{
			withDrain(rule("low", 1, anyFailure), true), withDrain(rule("high", 10, anyFailure), true),
		}, "high"),
		Entry("for equal priorities, the first rule of the policy wins", []v1alpha1.PipelineRule{
			withDrain(rule("first", 5, anyFailure), true), withDrain(rule("second", 5, anyFailure), true),
		}, "first"),
		Entry("a rule that does not match lets the next rule decide", []v1alpha1.PipelineRule{
			withDrain(rule("devices", 10, deviceFailed), true), withDrain(rule("nodes", 1, nodeFailed), true),
		}, "nodes"),
		Entry("a rule with no section of the stage lets the next rule decide", []v1alpha1.PipelineRule{
			withQuarantine(rule("quarantine-only", 10, anyFailure), true), withDrain(rule("drain", 1, anyFailure), true),
		}, "drain"),
	)

	It("for equal priorities, takes the rule of the first policy name", func(ctx context.Context) {
		createPolicy(ctx, uniqueName("b"), withDrain(rule("r", 5, anyFailure), true))
		a := createPolicy(ctx, uniqueName("a"), withDrain(rule("r", 5, anyFailure), true))

		decision, err := Decide(load(ctx), Drain, nodeFailure, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal(v1alpha1.RuleSetName(a, "r")))
	})

	// The stage reads the field: a section with `enabled: false` turns the stage off.
	It("returns the section of the rule that decides, also with enabled false", func(ctx context.Context) {
		policy := createPolicy(ctx, uniqueName("gpu"), withDrain(rule("hold", 10, nodeFailed), false),
			withDrain(rule("drain", 1, anyFailure), true))

		decision, err := Decide(load(ctx), Drain, nodeFailure, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal(v1alpha1.RuleSetName(policy, "hold")))
		Expect(decision.Section).To(Equal(&v1alpha1.DrainSection{Enabled: false}))
	})

	It("returns no rule when no rule with the section of the stage matches", func(ctx context.Context) {
		createPolicy(ctx, uniqueName("gpu"), withDrain(rule("devices", 0, deviceFailed), true),
			withRemediation(rule("nodes", 0, nodeFailed), true))

		decision, err := Decide(load(ctx), Drain, nodeFailure, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Section).To(BeNil())
		Expect(decision.Name).To(BeEmpty())
		Expect(decision.Failure).To(BeNil())
	})

	It("returns no rule for no failure, also for a rule that reads only the Node", func(ctx context.Context) {
		r := withDrain(rule("pool", 0, anyFailure), true)
		r.Match = v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: "true"}}}
		createPolicy(ctx, uniqueName("gpu"), r)

		decision, err := Decide(load(ctx), Drain, nil, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Section).To(BeNil())
	})

	It("matches one of the failures, and gives the first failure that the rule matches", func(ctx context.Context) {
		createPolicy(ctx, uniqueName("gpu"), withRemediation(rule("nodes", 10, nodeFailed), true),
			withRemediation(rule("any", 1, anyFailure), true))
		device, first, second := failure(v1alpha1.IncidentTypeDeviceFailed),
			failure(v1alpha1.IncidentTypeNodeFailed), failure(v1alpha1.IncidentTypeNodeFailed)

		decision, err := Decide(load(ctx), Remediation, []*v1alpha1.IncidentEntry{device, first, second},
			gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(HaveSuffix("/nodes"))
		Expect(decision.Failure).To(BeIdenticalTo(first))
	})

	DescribeTable("reads the Node in a Node rule",
		func(ctx context.Context, labels map[string]string, matched bool) {
			r := withQuarantine(rule("pool", 0, anyFailure), true)
			r.Match.All = append(r.Match.All, v1alpha1.Rule{Kind: v1alpha1.RuleKindNode,
				Expression: "'example.com/pool' in node.metadata.labels"})
			createPolicy(ctx, uniqueName("gpu"), r)

			decision, err := Decide(load(ctx), Quarantine, nodeFailure, gpuNode(labels))

			Expect(err).NotTo(HaveOccurred())
			Expect(decision.Section != nil).To(Equal(matched))
		},
		Entry("a node with the label", map[string]string{"example.com/pool": "training"}, true),
		Entry("a node without the label", map[string]string{}, false),
	)

	// The rule that fails could have won. The drain and the remediation then return the error, and the quarantine and
	// the revalidation use the next rule, as their NVSentinel ports do.
	It("goes on after a rule that fails to evaluate, and names that rule in the error", func(ctx context.Context) {
		policy := createPolicy(ctx, uniqueName("gpu"), withQuarantine(rule("broken", 10, failsToEvaluate), true),
			withQuarantine(rule("next", 1, anyFailure), true))

		decision, err := Decide(load(ctx), Quarantine, nodeFailure, gpuNode(nil))

		Expect(decision.Name).To(Equal(v1alpha1.RuleSetName(policy, "next")))

		var evalErr *ruleset.EvaluationError
		Expect(errors.As(err, &evalErr)).To(BeTrue(), "want *ruleset.EvaluationError, got %v", err)
		Expect(evalErr.RuleSet).To(Equal(v1alpha1.RuleSetName(policy, "broken")))
	})

	It("does not evaluate a rule with no section of the stage, so that rule cannot fail", func(ctx context.Context) {
		policy := createPolicy(ctx, uniqueName("gpu"), withQuarantine(rule("broken", 10, failsToEvaluate), true),
			withDrain(rule("drain", 1, anyFailure), true))

		decision, err := Decide(load(ctx), Drain, nodeFailure, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal(v1alpha1.RuleSetName(policy, "drain")))
	})

	// The four controllers make the same call, with their own Stage. Each one gets the rule that decides its stage.
	It("gives each stage the rule with the highest priority that has its section", func(ctx context.Context) {
		policy := createPolicy(ctx, uniqueName("gpu"),
			withQuarantine(rule("quarantine-only", 40, anyFailure), true),
			withDrain(rule("drain-only", 30, anyFailure), true),
			withRemediation(rule("remediation-only", 20, anyFailure), false),
			withRevalidation(rule("revalidation-only", 10, anyFailure), "dcgm-diag-test"),
			withRevalidation(withRemediation(withDrain(withQuarantine(rule("every-section", 0, anyFailure), true),
				true), true)))
		policies := load(ctx)
		node := gpuNode(nil)

		quarantine, err := Decide(policies, Quarantine, nodeFailure, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(quarantine.Name).To(Equal(v1alpha1.RuleSetName(policy, "quarantine-only")))
		Expect(quarantine.Section.Cordon).NotTo(BeNil())

		drain, err := Decide(policies, Drain, nodeFailure, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(drain.Name).To(Equal(v1alpha1.RuleSetName(policy, "drain-only")))
		Expect(drain.Section.Policies).To(HaveLen(1))

		remediation, err := Decide(policies, Remediation, nodeFailure, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(remediation.Name).To(Equal(v1alpha1.RuleSetName(policy, "remediation-only")))
		Expect(remediation.Section.Enabled).To(BeFalse())

		revalidation, err := Decide(policies, Revalidation, nodeFailure, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(revalidation.Name).To(Equal(v1alpha1.RuleSetName(policy, "revalidation-only")))
		Expect(revalidation.Section.Tests).To(Equal([]v1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}}))
	})

	It("gives the four stages one rule when the rule with the highest priority has the four sections",
		func(ctx context.Context) {
			policy := createPolicy(ctx, uniqueName("gpu"),
				withRevalidation(withRemediation(withDrain(withQuarantine(rule("every-section", 10, anyFailure), true),
					true), true), "dcgm-diag-test"),
				withQuarantine(rule("quarantine-only", 1, anyFailure), false))
			policies := load(ctx)
			want := v1alpha1.RuleSetName(policy, "every-section")

			quarantine, _ := Decide(policies, Quarantine, nodeFailure, gpuNode(nil))
			drain, _ := Decide(policies, Drain, nodeFailure, gpuNode(nil))
			remediation, _ := Decide(policies, Remediation, nodeFailure, gpuNode(nil))
			revalidation, _ := Decide(policies, Revalidation, nodeFailure, gpuNode(nil))

			Expect([]string{quarantine.Name, drain.Name, remediation.Name, revalidation.Name}).To(Equal(
				[]string{want, want, want, want}))
		})
})

var _ = Describe("Rules", func() {
	It("returns the rules with the section of the stage, in the order of evaluation", func(ctx context.Context) {
		policy := createPolicy(ctx, uniqueName("gpu"), withDrain(rule("low", 1, anyFailure), false),
			withQuarantine(rule("quarantine-only", 5, anyFailure), true), withDrain(rule("high", 10, anyFailure), true))

		rules := Rules(load(ctx), Drain)

		Expect(names(rules)).To(Equal([]string{v1alpha1.RuleSetName(policy, "high"),
			v1alpha1.RuleSetName(policy, "low")}))
		Expect(rules[0].Section.Enabled).To(BeTrue())
		Expect(rules[1].Section.Enabled).To(BeFalse())
	})
})

var _ = Describe("Precedes", func() {
	DescribeTable("reports whether a rule comes before another rule in the order of evaluation",
		func(ctx context.Context, a, b string, want bool) {
			policy := createPolicy(ctx, uniqueName("gpu"), withRevalidation(rule("low", 1, anyFailure)),
				withRevalidation(rule("high", 10, anyFailure)))
			name := func(rule string) string { return v1alpha1.RuleSetName(policy, rule) }

			Expect(load(ctx).Precedes(name(a), name(b))).To(Equal(want))
		},
		Entry("a rule with a higher priority comes first", "high", "low", true),
		Entry("a rule with a lower priority comes after", "low", "high", false),
		Entry("a rule does not come before itself", "high", "high", false),
		Entry("a rule that the policies do not have comes after every rule", "gone", "low", false),
		Entry("every rule comes before a rule that the policies do not have", "low", "gone", true),
	)
})

// The incident service has no Node: a Node condition counts as a match. A rule that fails to evaluate is not a match:
// the error names it, and the incident service writes nothing.
var _ = Describe("MatchingPolicies", func() {
	It("returns the policies with a rule of any stage that can select the failure, in the order of their names",
		func(ctx context.Context) {
			pool := withQuarantine(rule("pool", 0, deviceFailed), true)
			pool.Match.All = append(pool.Match.All, v1alpha1.Rule{Kind: v1alpha1.RuleKindNode,
				Expression: "'example.com/pool' in node.metadata.labels"})

			second := createPolicy(ctx, uniqueName("b-nodes"), withRemediation(rule("nodes", 0, nodeFailed), false))
			first := createPolicy(ctx, uniqueName("a-pools"), pool)
			broken := createPolicy(ctx, uniqueName("c-broken"), withRevalidation(rule("broken", 0, failsToEvaluate)))
			policies := load(ctx)

			matched, err := MatchingPolicies(policies, failure(v1alpha1.IncidentTypeNodeFailed))
			Expect(matched).To(Equal([]string{second}))

			var evalErr *ruleset.EvaluationError
			Expect(errors.As(err, &evalErr)).To(BeTrue(), "want *ruleset.EvaluationError, got %v", err)
			Expect(evalErr.RuleSet).To(Equal(v1alpha1.RuleSetName(broken, "broken")))

			matched, _ = MatchingPolicies(policies, failure(v1alpha1.IncidentTypeDeviceFailed))
			Expect(matched).To(Equal([]string{first}))

			matched, err = MatchingPolicies(policies, failure(v1alpha1.IncidentTypeNodeDegraded))
			Expect(matched).To(BeEmpty())
			Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(broken, "broken"))))
		})

	It("returns no policy when there is no PipelinePolicy", func(ctx context.Context) {
		matched, err := MatchingPolicies(load(ctx), failure(v1alpha1.IncidentTypeNodeFailed))

		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeEmpty())
	})
})

// The incident service keeps each incident of a failure type that a rule with a count of the impacts can select. The
// rule reads only the type and the status: the impacts and the message are not known.
var _ = Describe("AggregatePolicies", func() {
	It("returns the policies with a rule that can need more than one incident and can match a failure of the type",
		func(ctx context.Context) {
			count := createPolicy(ctx, uniqueName("a-count"),
				withQuarantine(rule("count", 0, "incident.type == 'DeviceFailed' && size(incident.impact) >= 2"), true))
			createPolicy(ctx, uniqueName("b-reason"),
				withQuarantine(rule("reason", 0, "incident.impact.exists(i, 'GpuXidError' in i.reasons)"), true))
			createPolicy(ctx, uniqueName("c-type"), withQuarantine(rule("type", 0, deviceFailed), true))
			broken := createPolicy(ctx, uniqueName("d-broken"), withRevalidation(rule("broken", 0,
				"incident.missing == 'x'")))
			policies := load(ctx)

			aggregate, err := AggregatePolicies(policies, v1alpha1.IncidentTypeDeviceFailed)
			Expect(aggregate).To(Equal([]string{count}))

			var evalErr *ruleset.EvaluationError
			Expect(errors.As(err, &evalErr)).To(BeTrue(), "want *ruleset.EvaluationError, got %v", err)
			Expect(evalErr.RuleSet).To(Equal(v1alpha1.RuleSetName(broken, "broken")))

			aggregate, err = AggregatePolicies(policies, v1alpha1.IncidentTypeNodeFailed)
			Expect(aggregate).To(BeEmpty())
			Expect(err).To(HaveOccurred())
		})
})

var _ = Describe("OpenFailures", func() {
	It("returns the entries with the status True, in the order of the Incident", func() {
		incident := &v1alpha1.Incident{Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{
			{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue},
			{Type: v1alpha1.IncidentTypeNodeDegraded, Status: metav1.ConditionFalse},
			{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionUnknown},
			{Type: v1alpha1.IncidentTypeDeviceDegraded, Status: metav1.ConditionTrue},
		}}}

		failures := OpenFailures(incident)

		Expect(failures).To(HaveLen(2))
		Expect(failures[0]).To(BeIdenticalTo(&incident.Spec.Incidents[0]))
		Expect(failures[1]).To(BeIdenticalTo(&incident.Spec.Incidents[3]))
	})
})

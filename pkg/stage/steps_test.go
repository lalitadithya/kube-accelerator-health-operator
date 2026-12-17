package stage

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
)

// The specs of the step contract: the order of the steps, and what ends a pass.

// errStep is the error of a step that fails in a spec.
var errStep = errors.New("the step failed")

// recordingSteps is a controller of the specs. It records the steps that Run calls, and returns what the spec sets.
type recordingSteps struct {
	calls []string

	proceed       bool
	changed       bool
	persistEnds   bool
	execution     Execution[string]
	failingStep   string
	executedWith  string
	persistedWith string
}

func (s *recordingSteps) step(name string) error {
	s.calls = append(s.calls, name)

	if s.failingStep == name {
		return errStep
	}

	return nil
}

func (s *recordingSteps) CheckPreconditions(context.Context, *v1alpha1.Incident) (bool, error) {
	return s.proceed, s.step("preconditions")
}

func (s *recordingSteps) Decide(context.Context, *v1alpha1.Incident) (string, bool, error) {
	return "decision", s.changed, s.step("decide")
}

func (s *recordingSteps) PersistDecision(context.Context, *v1alpha1.Incident, string) (bool, error) {
	return s.persistEnds, s.step("persist decision")
}

func (s *recordingSteps) Execute(_ context.Context, _ *v1alpha1.Incident, decision string) (Execution[string],
	error) {
	s.executedWith = decision

	return s.execution, s.step("execute")
}

func (s *recordingSteps) PersistCondition(_ context.Context, _ *v1alpha1.Incident, record string) error {
	s.persistedWith = record

	return s.step("persist condition")
}

// run runs one pass of the steps on an Incident.
func (s *recordingSteps) run(ctx context.Context) (reconcile.Result, error) {
	return Run(ctx, Controller[*v1alpha1.Incident, string, string](s), &v1alpha1.Incident{})
}

var _ = Describe("The five steps of a pass", func() {
	It("ends the pass in step 1 when the preconditions do not hold, so a cancellation of step 1 runs no other step",
		func(ctx SpecContext) {
			s := &recordingSteps{proceed: false, changed: true}

			result, err := s.run(ctx)

			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(reconcile.Result{}))
			Expect(s.calls).To(Equal([]string{"preconditions"}))
		})

	It("skips step 3 for a decision that did not change, and acts on the earlier decision", func(ctx SpecContext) {
		s := &recordingSteps{proceed: true, changed: false, execution: Changed("record")}

		_, err := s.run(ctx)

		Expect(err).NotTo(HaveOccurred())
		Expect(s.calls).To(Equal([]string{"preconditions", "decide", "execute", "persist condition"}))
		Expect(s.executedWith).To(Equal("decision"))
		Expect(s.persistedWith).To(Equal("record"))
	})

	It("ends the pass after step 3 writes a changed decision: the next pass acts on it", func(ctx SpecContext) {
		s := &recordingSteps{proceed: true, changed: true, persistEnds: true, execution: Changed("record")}

		result, err := s.run(ctx)

		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))
		Expect(s.calls).To(Equal([]string{"preconditions", "decide", "persist decision"}))
	})

	It("goes on to step 4 when step 3 writes nothing for a fast response", func(ctx SpecContext) {
		s := &recordingSteps{proceed: true, changed: true, persistEnds: false, execution: Changed("record")}

		_, err := s.run(ctx)

		Expect(err).NotTo(HaveOccurred())
		Expect(s.calls).To(Equal([]string{"preconditions", "decide", "persist decision", "execute",
			"persist condition"}))
	})

	It("skips step 5 when the execution changes nothing, and returns the deadline of step 4", func(ctx SpecContext) {
		s := &recordingSteps{proceed: true, execution: Execution[string]{RequeueAfter: time.Minute}}

		result, err := s.run(ctx)

		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{RequeueAfter: time.Minute}))
		Expect(s.calls).To(Equal([]string{"preconditions", "decide", "execute"}))
	})

	DescribeTable("returns the error of a step at once, and runs no later step: the rate limiter runs the pass again",
		func(ctx SpecContext, failing string, calls []string) {
			s := &recordingSteps{proceed: true, changed: true, persistEnds: false, execution: Changed("record"),
				failingStep: failing}

			result, err := s.run(ctx)

			Expect(err).To(MatchError(errStep))
			Expect(result).To(Equal(reconcile.Result{}))
			Expect(s.calls).To(Equal(calls))
		},
		Entry("step 1", "preconditions", []string{"preconditions"}),
		Entry("step 2", "decide", []string{"preconditions", "decide"}),
		Entry("step 3", "persist decision", []string{"preconditions", "decide", "persist decision"}),
		Entry("step 4", "execute", []string{"preconditions", "decide", "persist decision", "execute"}),
		Entry("step 5", "persist condition", []string{"preconditions", "decide", "persist decision", "execute",
			"persist condition"}),
	)

	It("runs no step for an object that is gone", func(ctx SpecContext) {
		s := &recordingSteps{proceed: true}

		result, err := Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: "gone"}},
			func(context.Context, string) (*v1alpha1.Incident, error) { return nil, nil },
			Controller[*v1alpha1.Incident, string, string](s))

		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))
		Expect(s.calls).To(BeEmpty())
	})
})

var _ = Describe("The record of a stage", func() {
	recorded := &v1alpha1.DrainStatus{RuleSet: "drain/all"}
	conditions := []metav1.Condition{{Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse,
		Reason: v1alpha1.ReasonInProgress, Message: "Draining the node", ObservedGeneration: 1}}

	DescribeTable("changes the status only when its section, or the status, the reason or the message of its "+
		"condition differ",
		func(r Record[v1alpha1.DrainStatus], changes bool) {
			Expect(r.ChangesFrom(recorded, conditions)).To(Equal(changes))
		},
		Entry("the same section and condition, at another generation", Record[v1alpha1.DrainStatus]{
			Section: &v1alpha1.DrainStatus{RuleSet: "drain/all"}, Condition: metav1.Condition{
				Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress,
				Message: "Draining the node", ObservedGeneration: 2}}, false),
		Entry("another section", Record[v1alpha1.DrainStatus]{
			Section: &v1alpha1.DrainStatus{RuleSet: "drain/other"}, Condition: conditions[0]}, true),
		Entry("another reason", Record[v1alpha1.DrainStatus]{Section: recorded, Condition: metav1.Condition{
			Type: v1alpha1.ConditionDrained, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded,
			Message: "Draining the node"}}, true),
		Entry("another message", Record[v1alpha1.DrainStatus]{Section: recorded, Condition: metav1.Condition{
			Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress,
			Message: "Draining the pods of GPU 0"}}, true),
		Entry("a condition with no type, and the same section", Record[v1alpha1.DrainStatus]{Section: recorded},
			false),
	)
})

// drainRecord is the record of the stage of the specs that run in a manager.
type drainRecord = Record[v1alpha1.DrainStatus]

// twoPassStage is a stage of the specs. Its first pass decides and records InProgress, and its next pass records
// Succeeded. Only the watch of the store queues the next pass.
type twoPassStage struct {
	store  datastore.IncidentStore
	passes atomic.Int32
}

func (s *twoPassStage) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	s.passes.Add(1)

	return Reconcile(ctx, req, s.store.Get, Controller[*v1alpha1.Incident, drainRecord, drainRecord](s))
}

func (s *twoPassStage) CheckPreconditions(context.Context, *v1alpha1.Incident) (bool, error) {
	return true, nil
}

func (s *twoPassStage) Decide(_ context.Context, incident *v1alpha1.Incident) (drainRecord, bool, error) {
	if condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained); condition != nil {
		return drainRecord{Section: incident.Status.Drain, Condition: *condition}, false, nil
	}

	return drainRecord{Section: &v1alpha1.DrainStatus{RuleSet: "drain/all"}, Condition: v1alpha1.StageCondition(
		incident, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress, "Draining")}, true, nil
}

func (s *twoPassStage) PersistDecision(ctx context.Context, incident *v1alpha1.Incident,
	decision drainRecord) (bool, error) {
	return true, Persist(ctx, incident, decision, s.store.RecordDrain)
}

func (s *twoPassStage) Execute(_ context.Context, incident *v1alpha1.Incident,
	decision drainRecord) (Execution[drainRecord], error) {
	if decision.Condition.Reason != v1alpha1.ReasonInProgress {
		return Execution[drainRecord]{}, nil
	}

	return Changed(drainRecord{Section: decision.Section, Condition: v1alpha1.StageCondition(incident,
		v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, "Drained")}), nil
}

func (s *twoPassStage) PersistCondition(ctx context.Context, incident *v1alpha1.Incident, record drainRecord) error {
	return Persist(ctx, incident, record, s.store.RecordDrain)
}

var _ = Describe("A stage in a manager", func() {
	It("runs its next pass on the event of the write of its decision, with no requeue", func(ctx SpecContext) {
		mgr, err := ctrl.NewManager(env.Config, env.ManagerOptions())
		Expect(err).NotTo(HaveOccurred())

		s := &twoPassStage{store: datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient())}
		Expect(ctrl.NewControllerManagedBy(mgr).Named("two-pass").WatchesRawSource(s.store.Source()).Complete(s)).
			To(Succeed())

		managerCtx, stop := context.WithCancel(context.Background())
		done := make(chan error, 1)

		go func() {
			done <- mgr.Start(managerCtx)
		}()

		DeferCleanup(func() {
			stop()
			Eventually(done).Should(Receive(Not(HaveOccurred())))
		})

		incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: "two-pass"}}
		Expect(env.Client.Create(ctx, incident)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
		})

		Eventually(func(g Gomega) {
			current := &v1alpha1.Incident{}
			g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), current)).To(Succeed())
			g.Expect(meta.FindStatusCondition(current.Status.Conditions, v1alpha1.ConditionDrained)).To(
				HaveField("Reason", v1alpha1.ReasonSucceeded))
		}).Should(Succeed())

		Consistently(s.passes.Load).WithTimeout(time.Second).Should(BeNumerically("<=", 3),
			"a pass for the create, one for the decision, and one for the record of the condition")
	})
})

package stage

import (
	"context"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Controller is the five steps of a pass of a controller on an object of the type T. D is the decision of step 2, and
// R is the record of step 4. Run calls the steps in their order. controller.go of each controller has the five methods
// in this order, and calls the business logic for steps 2 and 4.
type Controller[T client.Object, D, R any] interface {
	// CheckPreconditions is step 1. It reads the status of obj, and reports whether the pass goes on. It is the only
	// step that handles a cancellation or a finalizer. Such a write ends the pass, and its event queues the next pass.
	CheckPreconditions(ctx context.Context, obj T) (bool, error)

	// Decide is step 2. It evaluates the policy, and returns the decision. When the status of obj has a decision, it
	// returns that decision, and changed is false.
	Decide(ctx context.Context, obj T) (decision D, changed bool, err error)

	// PersistDecision is step 3. Run calls it only for a changed decision. It records the decision with server-side
	// apply, and reports true: the write ends the pass, and its event queues the next pass. A controller that needs a
	// fast response reports false with no write, and says why in a comment. The pass then goes on to step 4.
	PersistDecision(ctx context.Context, obj T, decision D) (bool, error)

	// Execute is step 4. It acts on the decision, with one action at most, and returns the change of the status.
	Execute(ctx context.Context, obj T, decision D) (Execution[R], error)

	// PersistCondition is step 5. Run calls it only for a changed record. It records the record with server-side
	// apply.
	PersistCondition(ctx context.Context, obj T, record R) error
}

// Execution is the outcome of step 4.
type Execution[R any] struct {
	// Record is the change of the status that step 5 records.
	Record R
	// Changed is false when the status does not change. Then step 5 writes nothing.
	Changed bool
	// RequeueAfter is the time until a deadline, such as the timeout of an eviction or of a test. The next pass comes
	// then, also when no event comes before. Zero is no deadline: an event queues the next pass.
	RequeueAfter time.Duration
}

// Changed returns the Execution that records record.
func Changed[R any](record R) Execution[R] {
	return Execution[R]{Record: record, Changed: true}
}

// Run runs the five steps of a pass of c on obj. A pass ends after the first write: the event of the write queues the
// next pass. An error ends the pass, and the rate limiter of the controller runs the pass again later. No step waits,
// so a pass takes milliseconds, apart from the API calls of its one action.
func Run[T client.Object, D, R any](ctx context.Context, c Controller[T, D, R], obj T) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	// Step 1: check the preconditions.
	proceed, err := c.CheckPreconditions(ctx, obj)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	// Step 2: make the decision.
	decision, changed, err := c.Decide(ctx, obj)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: persist the decision.
	if changed {
		ended, err := c.PersistDecision(ctx, obj, decision)
		if err != nil || ended {
			logger.V(4).Info("Step 3 ended the pass", "error", err)

			return reconcile.Result{}, err
		}
	}

	// Step 4: execute the decision.
	execution, err := c.Execute(ctx, obj, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: persist the condition.
	if execution.Changed {
		if err := c.PersistCondition(ctx, obj, execution.Record); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: execution.RequeueAfter}, nil
}

// Object is a pointer to an API object, such as *v1alpha1.Incident.
type Object[E any] interface {
	*E
	client.Object
}

// Reconcile reads the object of req with get, and runs the five steps of c on it. get returns nil for an object that
// is gone, and such an object needs no pass.
func Reconcile[E any, T Object[E], D, R any](ctx context.Context, req reconcile.Request,
	get func(context.Context, string) (T, error), c Controller[T, D, R]) (reconcile.Result, error) {
	obj, err := get(ctx, req.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	// The logger of the request already names the object.
	if obj == nil {
		klog.FromContext(ctx).V(4).Info("The object is gone")

		return reconcile.Result{}, nil
	}

	klog.FromContext(ctx).V(4).Info("Running a pass", "generation", obj.GetGeneration())

	return Run(ctx, c, obj)
}

// Record is what a stage records in the status of an Incident: its section, and its condition. A stage records both
// in one server-side apply. A condition with no type leaves out the condition.
type Record[S any] struct {
	Section   *S
	Condition metav1.Condition
}

// ChangesFrom reports whether r differs from section and conditions, the status of an Incident: the section, or the
// status, the reason or the message of the condition. Steps 3 and 5 write no record that changes nothing.
func (r Record[S]) ChangesFrom(section *S, conditions []metav1.Condition) bool {
	if !equality.Semantic.DeepEqual(section, r.Section) {
		return true
	}

	if r.Condition.Type == "" {
		return false
	}

	current := meta.FindStatusCondition(conditions, r.Condition.Type)

	return current == nil || current.Status != r.Condition.Status || current.Reason != r.Condition.Reason ||
		current.Message != r.Condition.Message
}

// Persist records r in the status of incident with record: the record method of the store for the section of the
// stage, such as RecordDrain, a server-side apply of the field manager of the stage. Steps 3 and 5 of the stages of
// an Incident call it.
func Persist[S any](ctx context.Context, incident *v1alpha1.Incident, r Record[S],
	record func(context.Context, *v1alpha1.Incident, *S, metav1.Condition) error) error {
	if err := record(ctx, incident, r.Section, r.Condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Recorded the stage", "node", incident.Name, "condition", r.Condition.Type,
		"status", r.Condition.Status, "reason", r.Condition.Reason, "message", r.Condition.Message)

	return nil
}

// DeviceNames names the devices of a partial drain for a message, such as "GPU gpu-0, GPU gpu-1".
func DeviceNames(devices []v1alpha1.EntitySelector) string {
	names := make([]string, 0, len(devices))
	for _, device := range devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return strings.Join(names, ", ")
}

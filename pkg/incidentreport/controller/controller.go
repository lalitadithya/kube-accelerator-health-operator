package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Reconciler deletes each IncidentReport at the age maxAge.
type Reconciler struct {
	// client reads the metadata of the IncidentReports from the cache, and deletes them.
	client client.Client
	// clock gives the age of a report.
	clock clock.PassiveClock
	// kind is the group, the version and the kind of the IncidentReports in the scheme of client.
	kind schema.GroupVersionKind
}

// NewReconciler returns a Reconciler with the client and the clock, and the group of the reports in its scheme.
func NewReconciler(kubeClient client.Client, passiveClock clock.PassiveClock) (*Reconciler, error) {
	kind, err := apiutil.GVKForObject(&incidentv1alpha1.IncidentReport{}, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of the IncidentReports: %w", err)
	}

	return &Reconciler{
		client: kubeClient,
		clock:  passiveClock,
		kind:   kind,
	}, nil
}

// SetupWithManager registers the controller with mgr: it watches the metadata of the IncidentReports.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := events.Wrap(
		eventReason,
		r.newReport(),
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.IncidentReportController),
		r,
	)
	traced := stage.TracedBy(sharedtypes.IncidentReportController, nil, withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.IncidentReportController).
		For(&incidentv1alpha1.IncidentReport{}, builder.OnlyMetadata).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile deletes the IncidentReport of req at the age maxAge, and requeues a younger one at that age.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	report := r.newReport()
	if err := r.client.Get(ctx, req.NamespacedName, report); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the IncidentReport: %w", err))
	}

	if wait := report.CreationTimestamp.Add(maxAge).Sub(r.clock.Now()); wait > 0 {
		return reconcile.Result{RequeueAfter: wait}, nil
	}

	uid := report.UID

	if err := r.client.Delete(ctx, report, client.Preconditions{UID: &uid}); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			klog.FromContext(ctx).V(4).Info("Did not delete the IncidentReport: it went or changed after the read",
				"incidentReport", req.Name)

			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, fmt.Errorf("failed to delete the IncidentReport %s: %w", req.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Deleted the IncidentReport", "incidentReport", req.Name, "uid", uid)

	return reconcile.Result{}, nil
}

// newReport returns an empty object of the metadata of an IncidentReport.
func (r *Reconciler) newReport() *metav1.PartialObjectMetadata {
	report := &metav1.PartialObjectMetadata{}
	report.SetGroupVersionKind(r.kind)

	return report
}

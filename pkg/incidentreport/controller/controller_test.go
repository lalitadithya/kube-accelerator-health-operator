package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "incidentreport-controller"

// createReport creates an IncidentReport, deletes it after the spec, and returns it.
func createReport(ctx context.Context) *incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	report := &incidentv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: "report-" + utilrand.String(8)},
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node:   "node-a",
			Agent:  "monitors/gpu-monitor",
			Reason: "GpuXidError",
			Status: incidentv1alpha1.ReportStatusCritical,
		},
	}
	Expect(env.Client.Create(ctx, report)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, report))).To(Succeed())
	})

	return report
}

// gone reports whether the API server has no IncidentReport with the name of report.
func gone(ctx context.Context, report *incidentv1alpha1.IncidentReport) bool {
	err := env.Client.Get(ctx, client.ObjectKeyFromObject(report), &incidentv1alpha1.IncidentReport{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return false
}

// newManager returns a manager with the RBAC of the chart: its cache lists the reports, and the controller deletes.
func newManager() *testenv.ControllerManager {
	GinkgoHelper()

	mgr, err := env.NewManager(env.ManagerOptions(), serviceAccount)
	Expect(err).NotTo(HaveOccurred())

	return mgr
}

// runManager runs mgr until the end of the spec, and waits until its cache runs.
func runManager(ctx context.Context, mgr *testenv.ControllerManager) {
	GinkgoHelper()

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})

	Expect(mgr.GetCache().WaitForCacheSync(ctx)).To(BeTrue())
}

var _ = Describe("The reaper of the IncidentReports", func() {
	It("deletes a report one hour after its creation, and requeues a younger report at that age", func(ctx SpecContext) {
		report := createReport(ctx)
		created := report.CreationTimestamp.Time
		request := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(report)}

		mgr := newManager()
		runManager(ctx, mgr)

		young, err := NewReconciler(mgr.GetClient(), testingclock.NewFakePassiveClock(created.Add(20*time.Minute)))
		Expect(err).NotTo(HaveOccurred())
		Expect(young.Reconcile(ctx, request)).To(Equal(reconcile.Result{RequeueAfter: 40 * time.Minute}))
		Expect(gone(ctx, report)).To(BeFalse())

		old, err := NewReconciler(mgr.GetClient(), testingclock.NewFakePassiveClock(created.Add(maxAge)))
		Expect(err).NotTo(HaveOccurred())
		Expect(old.Reconcile(ctx, request)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, report)).To(BeTrue())

		Expect(old.Reconcile(ctx, request)).To(Equal(reconcile.Result{}), "a gone report needs nothing")
	})

	It("deletes the reports with the rules of the chart: the cache of the manager lists them, and the controller "+
		"deletes them with its own account",
		func(ctx SpecContext) {
			report := createReport(ctx)

			mgr := newManager()

			later := testingclock.NewFakePassiveClock(time.Now().Add(2 * maxAge))
			reconciler, err := NewReconciler(mgr.GetClient(), later)
			Expect(err).NotTo(HaveOccurred())
			Expect(reconciler.SetupWithManager(mgr)).To(Succeed())
			runManager(ctx, mgr)

			Eventually(func() bool { return gone(ctx, report) }).Should(BeTrue())
		})
})

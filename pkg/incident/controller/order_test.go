package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The order of the cases of a pass", func() {
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	DescribeTable("deletes the Incident that a TTL rule matches in the first pass, with no write of the finalizer or "+
		"of a condition first",
		func(ctx SpecContext, prepare func(ctx context.Context, name string) *testingclock.FakePassiveClock) {
			name := uniqueName("order")
			clk := prepare(ctx, name)
			var counted writes

			Expect(pass(ctx, newReconciler(countWrites(cached, &counted), clk), name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
			Expect(counted.nodes.Load() + counted.finalizers.Load()).To(BeZero())
		},
		Entry("the failures are resolved, and the quarantine stage lifted its quarantine",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				createIncident(ctx, name, createNode(ctx, name).UID, resolved(nodeFailure(name)))
				recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

				return clockAt(ctx, name, 0)
			}),
		Entry("the open Incident had no activity for the TTL",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				createIncident(ctx, name, createNode(ctx, name).UID, nodeFailure(name))

				return clockAt(ctx, name, testTTL)
			}),
	)
})

var _ = Describe("The watch of the Nodes", func() {
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a heartbeat
	It("queues no pass for a heartbeat of the kubelet, which no pass can change", func(ctx SpecContext) {
		name := uniqueName("watched")
		createIncident(ctx, name, "uid-1", nodeFailure(name))
		synced(ctx, informers, name)
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(q.ShutDown)
		ready := corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
			LastHeartbeatTime: metav1.NewTime(start)}
		failed := corev1.NodeCondition{Type: "NodeFailed", Status: corev1.ConditionTrue, Reason: ReasonFailureOpen,
			Message: "Node " + name + ": DeviceFellOffBus", LastHeartbeatTime: metav1.NewTime(start)}
		beat := ready
		beat.LastHeartbeatTime = metav1.NewTime(start.Add(time.Minute))

		newReconciler(cached, newClock()).queueChangedNode(ctx, event.UpdateEvent{
			ObjectOld: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{ready, failed}}},
			ObjectNew: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{beat, failed}}},
		}, q)

		Expect(q.Len()).To(BeZero())
	})
})

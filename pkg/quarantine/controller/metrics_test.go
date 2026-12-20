package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
)

var _ = Describe("The metrics of the changes of the Nodes", func() {
	It("count the cordon, the taints and the labels that a patch applies or removes, and the parts of a repair",
		func() {
			taint := v1.Taint{Key: "spec.example.com/quarantined", Value: "true", Effect: v1.TaintEffectNoSchedule}
			label := "spec.example.com/quarantined"
			plain := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
			quarantinedNode := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{
				label: "true"}}, Spec: v1.NodeSpec{Unschedulable: true, Taints: []v1.Taint{taint}}}

			counters := func() []float64 {
				return []float64{testutil.ToFloat64(cordonsApplied), testutil.ToFloat64(cordonsRemoved),
					testutil.ToFloat64(taintsApplied.WithLabelValues(taint.Key, string(taint.Effect))),
					testutil.ToFloat64(taintsRemoved.WithLabelValues(taint.Key, string(taint.Effect))),
					testutil.ToFloat64(labelsApplied.WithLabelValues(label)),
					testutil.ToFloat64(labelsRemoved.WithLabelValues(label)),
					testutil.ToFloat64(repairs.WithLabelValues("taint")),
					testutil.ToFloat64(repairs.WithLabelValues("cordon"))}
			}
			before := counters()

			countNodeChanges(plain, quarantinedNode)
			countNodeChanges(quarantinedNode, plain)
			countRepairs(nodequarantine.Apply(context.Background(), plain.DeepCopy(), &v1alpha1.QuarantinePlan{
				Operation: v1alpha1.QuarantineOperationQuarantine, Cordon: &v1alpha1.Cordon{},
				Taints: []v1alpha1.QuarantineTaint{{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}}}))

			after := counters()
			for i := range before {
				Expect(after[i]).To(Equal(before[i]+1), "counter %d", i)
			}
		})
})

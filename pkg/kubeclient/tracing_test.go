package kubeclient

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// A remediation plugin continues the trace of the pass that created its RemediationRequest. The specs use a ConfigMap
// that another ConfigMap controls, as a request that its Incident controls.
var _ = Describe("The trace context of the objects that ApplyControlled creates", func() {
	It("is the context of the pass for a new object, and stays for an adopted object", func(ctx SpecContext) {
		exporter := tracetest.NewInMemoryExporter()
		tracer := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)).Tracer("spec")

		owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("owner"),
			Namespace: metav1.NamespaceDefault}}
		Expect(env.Client.Create(ctx, owner)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(env.Client.Delete(ctx, owner)).To(Succeed()) })

		request := func() *corev1.ConfigMap {
			obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: owner.Name + "-request",
				Namespace: metav1.NamespaceDefault}, Data: map[string]string{"action": "reboot"}}
			Expect(controllerutil.SetControllerReference(owner, obj, env.Scheme)).To(Succeed())

			return obj
		}

		passCtx, pass := tracer.Start(ctx, "remediation.reconcile")
		created, err := ApplyControlled(passCtx, env.Client, env.Client, owner, request(), "spec")
		pass.End()

		Expect(err).NotTo(HaveOccurred())
		Expect(created).To(BeTrue())

		stored := &corev1.ConfigMap{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: owner.Name + "-request",
			Namespace: metav1.NamespaceDefault}, stored)).To(Succeed())
		Expect(tracing.SpanContextOf(stored).SpanID()).To(Equal(pass.SpanContext().SpanID()))
		Expect(tracing.SpanContextOf(stored).TraceID()).To(Equal(pass.SpanContext().TraceID()))
		Expect(exporter.GetSpans()[0].Events).To(ConsistOf(And(HaveField("Name", "object.created"),
			HaveField("Attributes", ContainElement(attribute.String("k8s.object.name", stored.Name))))))

		// A later pass adopts the object: no write, so the object keeps the context of the pass that created it.
		laterCtx, later := tracer.Start(ctx, "remediation.reconcile")
		adopted := request()
		created, err = ApplyControlled(laterCtx, env.Client, env.Client, owner, adopted, "spec")
		later.End()

		Expect(err).NotTo(HaveOccurred())
		Expect(created).To(BeFalse())
		Expect(adopted.ResourceVersion).To(Equal(stored.ResourceVersion))
		Expect(tracing.SpanContextOf(adopted).SpanID()).To(Equal(pass.SpanContext().SpanID()))
	})

	It("is not there with no span", func(ctx SpecContext) {
		owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("owner"),
			Namespace: metav1.NamespaceDefault}}
		Expect(env.Client.Create(ctx, owner)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(env.Client.Delete(ctx, owner)).To(Succeed()) })

		obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: owner.Name + "-request",
			Namespace: metav1.NamespaceDefault}}
		Expect(controllerutil.SetControllerReference(owner, obj, env.Scheme)).To(Succeed())

		_, err := ApplyControlled(ctx, env.Client, env.Client, owner, obj, "spec")
		Expect(err).NotTo(HaveOccurred())
		Expect(obj.Annotations).NotTo(HaveKey(tracing.Annotation))
	})
})

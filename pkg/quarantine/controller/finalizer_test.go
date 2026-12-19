package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The finalizer of the stage", func() {
	It("is added and removed with an apply, which keeps the finalizers of others", func(ctx context.Context) {
		s := startStage(ctx)
		name := uniqueName("finalizers")
		incident := createIncident(ctx, name)
		incident.Finalizers = []string{"example.com/other"}
		Expect(env.Client.Update(ctx, incident)).To(Succeed())

		Expect(s.applyFinalizer(ctx, incident, true)).To(Succeed())
		Expect(getIncident(ctx, name).Finalizers).To(ConsistOf("example.com/other", v1alpha1.QuarantineFinalizer))

		// The read of the pass can be older than the write of another writer: the apply needs no resourceVersion.
		Expect(s.applyFinalizer(ctx, incident, false)).To(Succeed())
		Expect(getIncident(ctx, name).Finalizers).To(ConsistOf("example.com/other"))
	})

	It("is removed when another field manager added it, as an earlier version did", func(ctx context.Context) {
		s := startStage(ctx)
		name := uniqueName("finalizer-patched")
		incident := createIncident(ctx, name)
		incident.Finalizers = []string{"example.com/other", v1alpha1.QuarantineFinalizer}
		Expect(env.Client.Update(ctx, incident)).To(Succeed())

		Expect(s.applyFinalizer(ctx, incident, false)).To(Succeed())
		Expect(getIncident(ctx, name).Finalizers).To(ConsistOf("example.com/other"))
	})

	It("never creates an Incident at its removal from an Incident that is gone", func(ctx context.Context) {
		s := startStage(ctx)
		incident := createIncident(ctx, uniqueName("finalizer-gone"))
		Expect(env.Client.Delete(ctx, incident)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), &v1alpha1.Incident{}))
		}).Should(BeTrue())
		s.syncInformers(ctx)

		Expect(s.applyFinalizer(ctx, incident, false)).To(Succeed())
		Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident),
			&v1alpha1.Incident{}))).To(BeTrue())
	})
})

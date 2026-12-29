package kubeclient

import (
	"context"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// requestName returns the name of the request of owner: the ConfigMap that ApplyControlled creates for it.
func requestName(owner *corev1.ConfigMap) string {
	return owner.Name + "-request"
}

// requestOf returns the request of owner, which owner controls.
func requestOf(owner *corev1.ConfigMap) *corev1.ConfigMap {
	GinkgoHelper()

	request := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: requestName(owner), Namespace: metav1.NamespaceDefault},
		Data:       map[string]string{"action": "reboot"},
	}
	Expect(controllerutil.SetControllerReference(owner, request, env.Scheme)).To(Succeed())

	return request
}

// createOwner creates a ConfigMap that controls a request, and deletes both at the end of the spec.
func createOwner(ctx context.Context) *corev1.ConfigMap {
	GinkgoHelper()

	owner := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("owner"), Namespace: metav1.NamespaceDefault},
	}
	Expect(env.Client.Create(ctx, owner)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		request := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: requestName(owner), Namespace: metav1.NamespaceDefault},
		}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, owner))).To(Succeed())
	})

	return owner
}

// createHolder creates a ConfigMap with no controller and with the name of the request of owner.
func createHolder(ctx context.Context, owner *corev1.ConfigMap) *corev1.ConfigMap {
	GinkgoHelper()

	holder := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: requestName(owner), Namespace: metav1.NamespaceDefault},
		Data:       map[string]string{"action": "replace"},
	}
	Expect(env.Client.Create(ctx, holder)).To(Succeed())

	return holder
}

// wrappedCreates returns a client of the API server that counts its creates, and runs each create through wrap.
func wrappedCreates(wrap func(create func() error) error) (client.WithWatch, *atomic.Int32) {
	creates := &atomic.Int32{}

	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Create: func(ctx context.Context, wrapped client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creates.Add(1)

			create := func() error { return wrapped.Create(ctx, obj, opts...) }
			if wrap == nil {
				return create()
			}

			return wrap(create)
		},
	}), creates
}

// blindReader returns a cache that never has a ConfigMap of the specs, as a cache that lags.
func blindReader(ctx context.Context) client.Reader {
	GinkgoHelper()

	blind, err := ctrlcache.New(env.Config, ctrlcache.Options{
		Scheme: env.Scheme,
		ByObject: map[client.Object]ctrlcache.ByObject{
			&corev1.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"example.com/never": "set"})},
		},
	})
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(blind.Start(cacheCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})

	Expect(blind.WaitForCacheSync(ctx)).To(BeTrue())

	return blind
}

// forbiddenReader returns a reader of a user with no permission: the API server refuses each of its reads.
func forbiddenReader() client.Reader {
	GinkgoHelper()

	config := rest.CopyConfig(env.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: "nobody"}

	reader, err := client.New(config, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	return reader
}

// storedRequest reads the request of owner from the API server.
func storedRequest(ctx context.Context, owner *corev1.ConfigMap) *corev1.ConfigMap {
	GinkgoHelper()

	key := client.ObjectKey{Name: requestName(owner), Namespace: metav1.NamespaceDefault}
	stored := &corev1.ConfigMap{}
	Expect(env.Client.Get(ctx, key, stored)).To(Succeed())

	return stored
}

// The specs use a ConfigMap that another ConfigMap controls, as a request that its Incident controls.
var _ = Describe("ApplyControlled", func() {
	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_UnverifiedCollision/deleted between create and read, created on retry
	It("reads again and creates the object when the object that held the name goes between the create and the read",
		func(ctx SpecContext) {
			owner := createOwner(ctx)
			holder := createHolder(ctx, owner)

			kubeClient, creates := wrappedCreates(func(create func() error) error {
				err := create()
				if apierrors.IsAlreadyExists(err) {
					Expect(env.Client.Delete(ctx, holder)).To(Succeed())
				}

				return err
			})

			request := requestOf(owner)
			created, err := ApplyControlled(ctx, kubeClient, blindReader(ctx), owner, request, "spec")
			Expect(err).NotTo(HaveOccurred())
			Expect(created).To(BeTrue())
			Expect(creates.Load()).To(BeEquivalentTo(2))
			Expect(metav1.IsControlledBy(storedRequest(ctx, owner), owner)).To(BeTrue())
			Expect(request.UID).NotTo(Equal(holder.UID))
		})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_UnverifiedCollision/deleted again before the second read
	It("is ErrUnverified for an object that exists at each create and is gone at each read, and leaves it as it is",
		func(ctx SpecContext) {
			owner := createOwner(ctx)
			holder := createHolder(ctx, owner)
			kubeClient, creates := wrappedCreates(nil)

			created, err := ApplyControlled(ctx, kubeClient, blindReader(ctx), owner, requestOf(owner), "spec")
			Expect(created).To(BeFalse())
			Expect(err).To(MatchError(ErrUnverified))
			Expect(creates.Load()).To(BeEquivalentTo(2), "the call creates once more after the second read")

			stored := storedRequest(ctx, owner)
			Expect(stored.ResourceVersion).To(Equal(holder.ResourceVersion))
			Expect(stored.OwnerReferences).To(BeEmpty())
		})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRs/CR of an earlier version cannot be read
	It("is ErrUnverified when the read fails, and creates nothing", func(ctx SpecContext) {
		owner := createOwner(ctx)
		kubeClient, creates := wrappedCreates(nil)

		created, err := ApplyControlled(ctx, kubeClient, forbiddenReader(), owner, requestOf(owner), "spec")
		Expect(created).To(BeFalse())
		Expect(err).To(MatchError(ErrUnverified))
		Expect(creates.Load()).To(BeZero())
	})
})

package kubeclient

import (
	"context"
	"errors"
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

	obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: requestName(owner),
		Namespace: metav1.NamespaceDefault}, Data: map[string]string{"action": "reboot"}}
	Expect(controllerutil.SetControllerReference(owner, obj, env.Scheme)).To(Succeed())

	return obj
}

// createOwner creates a ConfigMap that controls a request, and deletes both at the end of the spec.
func createOwner(ctx context.Context) *corev1.ConfigMap {
	GinkgoHelper()

	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("owner"),
		Namespace: metav1.NamespaceDefault}}
	Expect(env.Client.Create(ctx, owner)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		request := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: requestName(owner),
			Namespace: metav1.NamespaceDefault}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, owner))).To(Succeed())
	})

	return owner
}

// createHolder creates the ConfigMap with the name of the request of owner, which controller controls if it is set.
func createHolder(ctx context.Context, owner *corev1.ConfigMap, controller *metav1.OwnerReference) *corev1.ConfigMap {
	GinkgoHelper()

	holder := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: requestName(owner),
		Namespace: metav1.NamespaceDefault}, Data: map[string]string{"action": "replace"}}
	if controller != nil {
		holder.OwnerReferences = []metav1.OwnerReference{*controller}
	}

	Expect(env.Client.Create(ctx, holder)).To(Succeed())

	return holder
}

// wrappedCreates returns a client of the API server that counts its creates, and runs each create through wrap.
func wrappedCreates(wrap func(create func() error) error) (client.WithWatch, *atomic.Int32) {
	creates := &atomic.Int32{}

	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creates.Add(1)

			create := func() error { return c.Create(ctx, obj, opts...) }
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

	blind, err := ctrlcache.New(env.Config, ctrlcache.Options{Scheme: env.Scheme,
		ByObject: map[client.Object]ctrlcache.ByObject{
			&corev1.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"example.com/never": "set"})},
		}})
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

	c, err := client.New(config, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// storedRequest reads the request of owner from the API server.
func storedRequest(ctx context.Context, owner *corev1.ConfigMap) *corev1.ConfigMap {
	GinkgoHelper()

	stored := &corev1.ConfigMap{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: requestName(owner), Namespace: metav1.NamespaceDefault},
		stored)).To(Succeed())

	return stored
}

// The specs use a ConfigMap that another ConfigMap controls, as a request that its Incident controls.
var _ = Describe("ApplyControlled", func() {
	It("creates the object with a create of the field owner, and reads the created object into it",
		func(ctx SpecContext) {
			owner := createOwner(ctx)
			c, creates := wrappedCreates(nil)

			obj := requestOf(owner)
			created, err := ApplyControlled(ctx, c, env.Client, owner, obj, "spec")
			Expect(err).NotTo(HaveOccurred())
			Expect(created).To(BeTrue())
			Expect(creates.Load()).To(BeEquivalentTo(1))

			stored := storedRequest(ctx, owner)
			Expect(stored.Data).To(Equal(map[string]string{"action": "reboot"}))
			Expect(metav1.IsControlledBy(stored, owner)).To(BeTrue())
			Expect(stored.ManagedFields).To(ConsistOf(And(HaveField("Manager", "spec"),
				HaveField("Operation", metav1.ManagedFieldsOperationUpdate))), "a create, and not an apply")
			Expect([]any{obj.UID, obj.ResourceVersion}).To(Equal([]any{stored.UID, stored.ResourceVersion}))
		})

	It("adopts the object of the owner that another pass creates between the read and the create, and creates "+
		"nothing", func(ctx SpecContext) {
		owner := createOwner(ctx)

		var other *corev1.ConfigMap

		c, creates := wrappedCreates(func(create func() error) error {
			if other == nil {
				other = requestOf(owner)
				Expect(env.Client.Create(ctx, other)).To(Succeed())
			}

			return create()
		})

		obj := requestOf(owner)
		created, err := ApplyControlled(ctx, c, env.Client, owner, obj, "spec")
		Expect(err).NotTo(HaveOccurred())
		Expect(created).To(BeFalse())
		Expect(creates.Load()).To(BeEquivalentTo(1))
		Expect([]any{obj.UID, obj.ResourceVersion}).To(Equal([]any{other.UID, other.ResourceVersion}))
	})

	DescribeTable("does not take the name of an object that another object controls, and leaves the object as it is",
		func(ctx SpecContext, controllerOf func(owner *corev1.ConfigMap) *metav1.OwnerReference, otherOwner bool) {
			owner := createOwner(ctx)
			holder := createHolder(ctx, owner, controllerOf(owner))
			c, creates := wrappedCreates(nil)

			created, err := ApplyControlled(ctx, c, env.Client, owner, requestOf(owner), "spec")
			Expect(created).To(BeFalse())
			Expect(creates.Load()).To(BeZero())
			Expect(IsCollision(err)).To(BeTrue())
			Expect(err).To(MatchError(ErrOwnerMismatch))

			if otherOwner {
				Expect(err).To(MatchError(ErrOtherOwner))
			} else {
				Expect(err).NotTo(MatchError(ErrOtherOwner))
			}

			Expect(storedRequest(ctx, owner).ResourceVersion).To(Equal(holder.ResourceVersion))
		},
		Entry("no controller", func(*corev1.ConfigMap) *metav1.OwnerReference { return nil }, false),
		Entry("a controller of another kind, with the name of the owner",
			func(owner *corev1.ConfigMap) *metav1.OwnerReference {
				return &metav1.OwnerReference{APIVersion: "v1", Kind: "Secret", Name: owner.Name, UID: "secret-uid",
					Controller: new(true)}
			}, false),
		Entry("another object of the kind of the owner, with another name: another owner",
			func(owner *corev1.ConfigMap) *metav1.OwnerReference {
				return &metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: owner.Name + "-other",
					UID: "other-uid", Controller: new(true)}
			}, true),
		Entry("an earlier object of the kind of the owner, with the name of the owner and another UID",
			func(owner *corev1.ConfigMap) *metav1.OwnerReference {
				return &metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: owner.Name,
					UID: "earlier-uid", Controller: new(true)}
			}, false),
	)

	It("reads again and creates the object when the object that held the name goes between the create and the read",
		func(ctx SpecContext) {
			owner := createOwner(ctx)
			holder := createHolder(ctx, owner, nil)

			c, creates := wrappedCreates(func(create func() error) error {
				err := create()
				if apierrors.IsAlreadyExists(err) {
					Expect(env.Client.Delete(ctx, holder)).To(Succeed())
				}

				return err
			})

			obj := requestOf(owner)
			created, err := ApplyControlled(ctx, c, blindReader(ctx), owner, obj, "spec")
			Expect(err).NotTo(HaveOccurred())
			Expect(created).To(BeTrue())
			Expect(creates.Load()).To(BeEquivalentTo(2))
			Expect(metav1.IsControlledBy(storedRequest(ctx, owner), owner)).To(BeTrue())
			Expect(obj.UID).NotTo(Equal(holder.UID))
		})

	It("is ErrUnverified for an object that exists at each create and is gone at each read, and leaves it as it is",
		func(ctx SpecContext) {
			owner := createOwner(ctx)
			holder := createHolder(ctx, owner, nil)
			c, creates := wrappedCreates(nil)

			created, err := ApplyControlled(ctx, c, blindReader(ctx), owner, requestOf(owner), "spec")
			Expect(created).To(BeFalse())
			Expect(err).To(MatchError(ErrUnverified))
			Expect(IsCollision(err)).To(BeTrue())
			Expect(creates.Load()).To(BeEquivalentTo(2), "the call creates once more after the second read")

			stored := storedRequest(ctx, owner)
			Expect(stored.ResourceVersion).To(Equal(holder.ResourceVersion))
			Expect(stored.OwnerReferences).To(BeEmpty())
		})

	It("is ErrUnverified when the read fails, and creates nothing", func(ctx SpecContext) {
		owner := createOwner(ctx)
		c, creates := wrappedCreates(nil)

		created, err := ApplyControlled(ctx, c, forbiddenReader(), owner, requestOf(owner), "spec")
		Expect(created).To(BeFalse())
		Expect(err).To(MatchError(ErrUnverified))
		Expect(IsCollision(err)).To(BeTrue())
		Expect(creates.Load()).To(BeZero())
	})

	It("returns another error of the create as it is, and not as a collision", func(ctx SpecContext) {
		owner := createOwner(ctx)
		obj := requestOf(owner)
		obj.Data = map[string]string{"not a key": "reboot"}

		created, err := ApplyControlled(ctx, env.Client, env.Client, owner, obj, "spec")
		Expect(created).To(BeFalse())
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
		Expect(IsCollision(err)).To(BeFalse())
	})
})

var _ = Describe("OwnerError", func() {
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "incident", UID: "incident-uid"}}
	controlled := func(kind, name string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "request",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: kind, Name: name,
				UID: "controller-uid", Controller: new(true)}}}}
	}

	DescribeTable("is ErrOwnerMismatch, and also ErrOtherOwner for another owner of the kind of the owner",
		func(obj *corev1.ConfigMap, otherOwner bool, message string) {
			err := OwnerError(obj, owner)
			Expect(err).To(MatchError(ErrOwnerMismatch))
			Expect(errors.Is(err, ErrOtherOwner)).To(Equal(otherOwner))
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("an object with no controller", &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "request"}}, false,
			"ConfigMap request is not controlled by ConfigMap incident"),
		Entry("a controller of another kind", controlled("Secret", "incident"), false,
			"ConfigMap request is not controlled by ConfigMap incident"),
		Entry("another object of the kind of the owner", controlled("ConfigMap", "other-incident"), true,
			"ConfigMap request is controlled by ConfigMap other-incident"),
		Entry("an earlier object with the name of the owner", controlled("ConfigMap", "incident"), false,
			"ConfigMap request is not controlled by ConfigMap incident"),
	)
})

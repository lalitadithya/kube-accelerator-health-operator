package mapper

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// testPeriod is the period of the mappers of the specs.
const testPeriod = 250 * time.Millisecond

// gpuDriver is the DRA driver of the GPUs of the specs.
const gpuDriver = "gpu.nvidia.com"

var (
	// patchPods is the rule of the chart that lets the node-agent write the device annotation.
	patchPods = rbacv1.PolicyRule{
		APIGroups: []string{""},
		Resources: []string{"pods"},
		Verbs:     []string{"patch"},
	}

	// getPods is the rule of the chart that lets the node-agent read a pod that the kubelet does not find.
	getPods = rbacv1.PolicyRule{
		APIGroups: []string{""},
		Resources: []string{"pods"},
		Verbs:     []string{"get"},
	}

	// listResourceSlices is the rule of the chart that lets the node-agent read the values of the DRA devices.
	listResourceSlices = rbacv1.PolicyRule{
		APIGroups: []string{resourcev1.GroupName},
		Resources: []string{"resourceslices"},
		Verbs:     []string{"list"},
	}

	// names makes the names of the specs unique.
	names atomic.Int64
)

// uniqueName returns prefix with a number that no other name of the suite has.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, names.Add(1))
}

// gpuKinds returns a GPU kind with three device-plugin resources and the DRA driver.
// NVSentinel: data-models/pkg/model/modeltest/partial_remediation.go: GPUEntityTypes
func gpuKinds() incidentv1alpha1.DeviceKinds {
	return incidentv1alpha1.DeviceKinds{
		"gpu": {
			Devices: []incidentv1alpha1.DeviceSource{
				{ResourceNames: []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"}, ReplicaSeparator: "::"},
				{
					Driver:               gpuDriver,
					DeviceClasses:        []string{gpuDriver},
					EntityValueAttribute: "uuid",
				},
			},
		},
	}
}

// plugin returns the device-plugin devices of the resource with the IDs.
func plugin(resourceName string, ids ...string) []deviceInfo {
	infos := make([]deviceInfo, 0, len(ids))
	for _, id := range ids {
		infos = append(infos, deviceInfo{resourceName: resourceName, id: id})
	}

	return infos
}

// dra returns the DRA devices of the driver with the names, in the pool of the node.
func dra(driver, nodeName string, names ...string) []deviceInfo {
	infos := make([]deviceInfo, 0, len(names))
	for _, name := range names {
		infos = append(infos, deviceInfo{
			resourceName: nodeName,
			id:           name,
			driverName:   driver,
		})
	}

	return infos
}

// createNamespace creates a namespace for the spec, and returns its name.
func createNamespace(ctx context.Context) string {
	GinkgoHelper()

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("ns")}}
	Expect(env.Client.Create(ctx, namespace)).To(Succeed())

	return namespace.Name
}

// createPod creates the pod on the node, with the annotations.
func createPod(ctx context.Context, namespace, nodeName, name string, annotations map[string]string) *corev1.Pod {
	GinkgoHelper()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			NodeName:   nodeName,
			Containers: []corev1.Container{{Name: "workload", Image: "test.invalid/workload"}},
		},
	}
	Expect(env.Client.Create(ctx, pod)).To(Succeed())

	return pod
}

// annotationsOf returns the annotations of the pod in envtest.
func annotationsOf(ctx context.Context, namespace, name string) (map[string]string, error) {
	pod, err := env.Clientset.CoreV1().
		Pods(namespace).
		Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to get pod %s/%s: %w", namespace, name, err)
	}

	return pod.Annotations, nil
}

// resourceVersionOf returns the resourceVersion of the pod in envtest.
func resourceVersionOf(ctx context.Context, namespace, name string) (string, error) {
	pod, err := env.Clientset.CoreV1().
		Pods(namespace).
		Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get pod %s/%s: %w", namespace, name, err)
	}

	return pod.ResourceVersion, nil
}

// haveDevices matches the annotations with the device annotation of the JSON devices.
func haveDevices(devicesJSON string) OmegaMatcher {
	return HaveKeyWithValue(devices.PodDeviceAnnotationName, MatchJSON(`{"devices":`+devicesJSON+`}`))
}

// createResourceSlice creates a ResourceSlice of the driver on the node, with the devices and their attributes.
func createResourceSlice(
	ctx context.Context,
	nodeName string,
	driver string,
	generation int64,
	attributes map[string]map[resourcev1.QualifiedName]resourcev1.DeviceAttribute,
) {
	GinkgoHelper()

	slice := &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("slice")},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   driver,
			NodeName: ptr.To(nodeName),
			Pool: resourcev1.ResourcePool{
				Name:               nodeName,
				Generation:         generation,
				ResourceSliceCount: 1,
			},
		},
	}

	for name, deviceAttributes := range attributes {
		slice.Spec.Devices = append(slice.Spec.Devices, resourcev1.Device{Name: name, Attributes: deviceAttributes})
	}

	Expect(env.Client.Create(ctx, slice)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(env.Client.Delete(ctx, slice)).To(Succeed())
	})
}

// uuids returns the attributes of the devices of the names, each with its uuid.
func uuids(uuidByName map[string]string) map[string]map[resourcev1.QualifiedName]resourcev1.DeviceAttribute {
	attributes := map[string]map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{}
	for name, uuid := range uuidByName {
		attributes[name] = map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"uuid": {StringValue: ptr.To(uuid)}}
	}

	return attributes
}

// newUser adds a user with the rules, and returns its name and its configuration.
func newUser(ctx context.Context, rules ...rbacv1.PolicyRule) (string, *rest.Config) {
	GinkgoHelper()

	name := uniqueName("user")

	user, err := env.AddUser(name)
	Expect(err).NotTo(HaveOccurred())

	grant(ctx, name, rules...)

	return name, user.Config()
}

// grant gives the rules to the user, with a ClusterRole and a ClusterRoleBinding.
func grant(ctx context.Context, user string, rules ...rbacv1.PolicyRule) {
	GinkgoHelper()

	name := uniqueName(user)
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Rules:      rules,
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     name,
		},
		Subjects: []rbacv1.Subject{{
			APIGroup: rbacv1.GroupName,
			Kind:     rbacv1.UserKind,
			Name:     user,
		}},
	}

	Expect(env.Client.Create(ctx, role)).To(Succeed())
	Expect(env.Client.Create(ctx, binding)).To(Succeed())
}

// startMapper runs the controller of kinds on the node of kubelet as the user of config, and returns its source.
func startMapper(
	kinds incidentv1alpha1.DeviceKinds,
	kubelet *testKubelet,
	config *rest.Config,
	period time.Duration,
) *Source {
	GinkgoHelper()

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	podDeviceMapper, err := NewPodDeviceMapper(kinds, clientset, kubelet.nodeName, kubelet.socket)
	Expect(err).NotTo(HaveOccurred())

	source := NewSource(kubelet.server.URL, kubelet.tokenFile, period)

	options := env.ManagerOptions()
	options.BaseContext = func() context.Context {
		return klog.NewContext(context.Background(), GinkgoLogr)
	}

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(podDeviceMapper.SetupWithManager(mgr, source)).To(Succeed())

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

	return source
}

// ready returns the result of the readiness check of the source.
func ready(source *Source) func() error {
	return func() error {
		return source.checkReady(nil)
	}
}

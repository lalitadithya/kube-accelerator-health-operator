# The development environment: Tilt builds the images with their Dockerfiles,
# and deploys the chart in deploy/, the health check client in test/, and the
# example DRA driver of Kubernetes to the kind cluster of .ctlptl.yaml. Start it
# with "make dev-env".

load('ext://helm_resource', 'helm_resource')

# Deploy only to the cluster of .ctlptl.yaml, whatever context is current.
cluster = 'kind-accelerator-health'
if k8s_context() != cluster:
    fail('The current Kubernetes context is %s, not %s. Run "make cluster-create" to create %s and switch to it.'
         % (k8s_context(), cluster, cluster))

namespace = 'kube-accelerator-health-operator'

k8s_yaml(blob('''
apiVersion: v1
kind: Namespace
metadata:
  name: %s
''' % namespace))

k8s_resource(new_name='namespace', objects=['%s:namespace' % namespace])

# The example DRA driver of Kubernetes (kubernetes-sigs/dra-example-driver). Its
# kubelet plugin publishes simulated GPUs on each worker node, in ResourceSlices
# of the driver gpu.example.com, and the chart creates the DeviceClass
# gpu.example.com that the pods of the example workload request.
helm_resource(
    'dra-example-driver',
    chart='oci://registry.k8s.io/dra-example-driver/charts/dra-example-driver',
    namespace='dra-example-driver',
    flags=[
        '--create-namespace',
        '--version=0.5.0',  # pin: an unpinned chart floats to new releases
    ],
)

# The image of a release, with the router, the quarantine controller, the
# drainer, the remediation controller and the lifecycle controller, built with
# the Dockerfile at the root of the repository. Tilt pushes it to the registry
# of the cluster, and sets it as the image of the chart. They run on the
# control plane node.
docker_build(
    'kube-accelerator-health-operator',
    '.',
    only=['Dockerfile', 'go.mod', 'go.sum', 'apis', 'cmd', 'pkg', 'proto'],
)

# The pod device mapper records the devices of the example DRA driver: the
# value of the attribute uuid of each device. Helm replaces the list of devices
# of the chart, which holds the NVIDIA GPUs, with this one.
mapper_devices = 'podDeviceMapper.partialRemediationEntityTypes.GPU_UUID.devices[0].'

k8s_yaml(helm(
    'deploy/kube-accelerator-health-operator',
    name='kube-accelerator-health-operator',
    namespace=namespace,
    set=[
        '%s.%s' % (component, value)
        for component in ['router', 'quarantine', 'drainer', 'remediation', 'lifecycle']
        for value in [
            'nodeSelector.node-role\\.kubernetes\\.io/control-plane=',
            'tolerations[0].key=node-role.kubernetes.io/control-plane',
            'tolerations[0].operator=Exists',
            'tolerations[0].effect=NoSchedule',
        ]
    ] + [
        mapper_devices + 'driver=gpu.example.com',
        mapper_devices + 'deviceClasses[0]=gpu.example.com',
        mapper_devices + 'entityValueAttribute=uuid',
    ],
))

# The CRDs of the chart: the Incident, the policies of the quarantine, the
# drain and the remediation stages, the DrainRequest of the drain plugins, the
# RemediationRequest of the remediation plugins, the ValidationTest and the
# ValidationRequest of the validation stage, and the LifecyclePolicy.
k8s_resource(
    new_name='crds',
    objects=[
        '%s.accelerator-health.node.x-k8s.io:customresourcedefinition' % plural
        for plural in ['incidents', 'quarantinepolicies', 'drainpolicies', 'drainrequests', 'remediationpolicies',
                       'remediationrequests', 'validationtests', 'validationrequests', 'lifecyclepolicies']
    ],
)

# The incident gRPC API of the router is forwarded to localhost:50051. The RBAC
# of the router is deployed with it.
k8s_resource(
    'router',
    port_forwards='50051:50051',
    objects=[
        'router:serviceaccount',
        '%s-router:clusterrole' % namespace,
        '%s-router:clusterrolebinding' % namespace,
    ],
    resource_deps=['namespace', 'crds'],
)

# The quarantine controller reconciles the Incidents. Its RBAC is deployed with
# it.
k8s_resource(
    'quarantine',
    objects=[
        'quarantine:serviceaccount',
        '%s-quarantine:clusterrole' % namespace,
        '%s-quarantine:clusterrolebinding' % namespace,
        'quarantine:role',
        'quarantine:rolebinding',
    ],
    resource_deps=['namespace', 'crds'],
)

# The drainer reconciles the Incidents. Its RBAC is deployed with it.
k8s_resource(
    'drainer',
    objects=[
        'drainer:serviceaccount',
        '%s-drainer:clusterrole' % namespace,
        '%s-drainer:clusterrolebinding' % namespace,
        'drainer:role',
        'drainer:rolebinding',
    ],
    resource_deps=['namespace', 'crds'],
)

# The remediation controller reconciles the Incidents. Its RBAC is deployed
# with it.
k8s_resource(
    'remediation',
    objects=[
        'remediation:serviceaccount',
        '%s-remediation:clusterrole' % namespace,
        '%s-remediation:clusterrolebinding' % namespace,
        'remediation:role',
        'remediation:rolebinding',
    ],
    resource_deps=['namespace', 'crds'],
)

# The lifecycle controller runs the tests of the ValidationRequests, reconciles
# the new Nodes and the pods of the gangs, and serves the preflight webhook. Its
# RBAC is deployed with it: also the aggregated ClusterRole of the custom
# resources of the test runners, and its RoleBinding in the namespace.
k8s_resource(
    'lifecycle',
    objects=[
        'lifecycle:serviceaccount',
        '%s-lifecycle:clusterrole' % namespace,
        '%s-lifecycle:clusterrolebinding' % namespace,
        'lifecycle:role',
        'lifecycle:rolebinding',
        '%s-lifecycle-test-runners:clusterrole' % namespace,
        'lifecycle-test-runners:rolebinding',
    ],
    resource_deps=['namespace', 'crds'],
)

# The pod device mapper of NVSentinel: a DaemonSet on the worker nodes that
# writes the devices of each pod to its dgxc.nvidia.com/devices annotation. Its
# RBAC and its configuration are deployed with it.
k8s_resource(
    'pod-device-mapper',
    objects=[
        'pod-device-mapper:serviceaccount',
        '%s-pod-device-mapper:clusterrole' % namespace,
        '%s-pod-device-mapper:clusterrolebinding' % namespace,
        'pod-device-mapper:configmap',
    ],
    resource_deps=['namespace', 'dra-example-driver'],
)

# The health check client: a DaemonSet on the worker nodes that reports the
# health-check-client/incident annotation of its node to the router.
docker_build(
    'health-check-client',
    '.',
    dockerfile='test/health-check-client/Dockerfile',
    only=['go.mod', 'go.sum', 'pkg/incident', 'test/health-check-client'],
)

k8s_yaml('test/health-check-client/daemonset.yaml')

k8s_resource(
    'health-check-client',
    objects=[
        'health-check-client:serviceaccount',
        'health-check-client:clusterrole',
        'health-check-client:clusterrolebinding',
    ],
    resource_deps=['router'],
)

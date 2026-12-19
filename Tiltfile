# The development environment. Tilt builds the images with their Dockerfiles.
# It deploys the chart in deploy/, the health check client in test/, and the
# example DRA driver of Kubernetes to the kind cluster of .ctlptl.yaml. Start
# it with "make dev-env".

load('ext://helm_resource', 'helm_resource')

# Tilt deploys only to the cluster of .ctlptl.yaml, whatever the current
# context is.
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
# of the driver gpu.example.com. Its chart creates the DeviceClass
# gpu.example.com, which the pods of the example workloads request.
helm_resource(
    'dra-example-driver',
    chart='oci://registry.k8s.io/dra-example-driver/charts/dra-example-driver',
    namespace='dra-example-driver',
    flags=[
        '--create-namespace',
        '--version=0.5.0',  # The pin keeps the chart on one release.
    ],
)

# build_value returns the value of the environment variable name when it is
# set. Else it returns the output of the git command. A source tree with no
# .git, such as a git archive, needs the variable. When neither gives a value,
# Tilt stops with an error: an image gets no default version or commit.
def build_value(name, command):
    value = os.getenv(name, '')
    if value:
        return value
    value = str(local(command + ' 2>/dev/null || true', quiet=True)).strip()
    if not value:
        fail('Set the environment variable %s, or start Tilt in a git repository with a commit: "%s" gave no value.'
             % (name, command))
    return value

# The image of a release has the apiserver and the controller-manager, which
# runs each controller. Tilt builds it with the Dockerfile at the root of the
# repository. Tilt pushes the image to the registry of the cluster, and sets it
# as the image of the chart. The build arguments give the version, the git
# commit and the build date to the start line of each log. The environment
# variables VERSION and GIT_COMMIT set the version and the commit, else git
# gives them (see build_value).
docker_build(
    'kube-accelerator-health-operator',
    '.',
    only=['Dockerfile', 'go.mod', 'go.sum', 'api', 'cmd', 'pkg', 'proto'],
    build_args={
        'VERSION': build_value('VERSION', 'git describe --tags --always --dirty'),
        'GIT_COMMIT': build_value('GIT_COMMIT', 'git rev-parse HEAD'),
        'BUILD_DATE': str(local('date -u +%Y-%m-%dT%H:%M:%SZ', quiet=True)).strip(),
    },
)

# INCIDENTS_STORAGE selects where the Incidents and the IncidentReports live:
# crd (custom resources of the kube-apiserver, the default) or mongodb (in a
# MongoDB, through two replicas of the apiserver). The mode mongodb has no CRD
# of them. The end-to-end tests read the same variable.
incidents_storage = os.getenv('INCIDENTS_STORAGE', 'crd')
if incidents_storage not in ['crd', 'mongodb']:
    fail('INCIDENTS_STORAGE must be crd or mongodb, not %s' % incidents_storage)

# The history is off in the chart, and on in the development environment, so
# that the demo shows it.
chart_values = ['apiserver.history.enabled=true']

# The apiserver serves one certificate on each port: the API, the preflight
# webhook and the incident gRPC API. test/tls/secrets.sh makes a CA and the
# certificate once, and prints their Secret. It also writes the values of the
# chart with the name of the Secret and the CA bundle.
k8s_yaml(local('test/tls/secrets.sh', quiet=True, echo_off=True))
chart_values_files = ['test/tls/.secrets/values.yaml']

# The end-to-end tests report for the KWOK nodes and the worker nodes as a
# service account that the chart allowlists. The apiserver takes a privileged
# account only with the token of a scheduled pod. Thus the tests use a token
# that is bound to the pause pod e2e-incident-reporter of the account. The pod
# runs on the control plane node, which no test quarantines or drains.
e2e = os.getenv('E2E', '') == '1'
e2e_reporter = 'e2e-incident-reporter'
if e2e:
    # The tests also turn off the rate limits of the apiserver, so that the
    # functional tests are not throttled. The specs of the limits run in the
    # unit tests. A mismatch of the watch cache and MongoDB stops the
    # apiserver, so that the tests fail.
    chart_values += [
        'apiserver.grpc.privilegedServiceAccounts={%s:%s}' % (namespace, e2e_reporter),
        'apiserver.grpc.primaryRateLimit.enabled=false',
        'apiserver.grpc.secondaryRateLimit.enabled=false',
        'apiserver.panicOnCacheInconsistency=true',
    ]

    # The tests read the trace of a report in Jaeger. Each Report call starts
    # a trace, and the apiserver and the controllers send their spans to
    # Jaeger.
    chart_values += [
        'tracing.enabled=true',
        'tracing.endpoint=jaeger.%s.svc:4317' % namespace,
        'tracing.samplingRatePerMillion=1000000',
    ]
    k8s_yaml('test/e2e/framework/jaeger/jaeger.yaml')
    k8s_resource('jaeger', resource_deps=['namespace'])
    k8s_yaml(blob('''
apiVersion: v1
kind: ServiceAccount
metadata:
  name: %s
  namespace: %s
---
apiVersion: v1
kind: Pod
metadata:
  name: %s
  namespace: %s
spec:
  serviceAccountName: %s
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 1
  nodeSelector:
    node-role.kubernetes.io/control-plane: ""
  tolerations:
    - key: node-role.kubernetes.io/control-plane
      operator: Exists
      effect: NoSchedule
  containers:
    - name: pause
      image: registry.k8s.io/pause:3.10
''' % (e2e_reporter, namespace, e2e_reporter, namespace, e2e_reporter)))
    k8s_resource(
        e2e_reporter,
        objects=['%s:serviceaccount' % e2e_reporter],
        resource_deps=['namespace'],
    )

# In the mode mongodb, the controllers that read and write the Incidents use the
# Incidents of the apiserver, so they start after the apiserver.
incidents_deps = ['apiserver'] if incidents_storage == 'mongodb' else []

# In the mode mongodb, two replicas of the apiserver serve the Incidents and the
# reports from MongoDB. Tilt deploys the MongoDB of test/mongodb, a replica set
# of one member. The apiserver reads the connection string in the Secret
# mongodb-uri, and starts after the Job that initiates the replica set.
if incidents_storage == 'mongodb':
    chart_values += [
        'apiserver.replicas=2',
        'apiserver.mongodb.enabled=true',
        'apiserver.mongodb.uriSecret.name=mongodb-uri',
    ]
    k8s_yaml(local('test/mongodb/secrets.sh', quiet=True, echo_off=True))
    k8s_yaml('test/mongodb/mongodb.yaml')
    k8s_resource(
        'mongodb',
        objects=['mongodb-auth:secret', 'mongodb-keyfile:secret', 'mongodb-uri:secret'],
        resource_deps=['namespace'],
    )
    k8s_resource('mongodb-init', resource_deps=['mongodb'])

# The chart with its default values. They are the values of the development
# environment. The controllers run on the control plane node, and the pod
# device mapper records the GPUs of the example DRA driver. The values of
# INCIDENTS_STORAGE change only the replicas and the mode of the apiserver.
k8s_yaml(helm(
    'deploy/kube-accelerator-health-operator',
    name='kube-accelerator-health-operator',
    namespace=namespace,
    values=chart_values_files,
    set=chart_values,
))

# One Tilt resource for all the CRDs of the chart. The resources that use the
# CRDs depend on it. The chart has the CRDs of the Incidents and of the
# IncidentReports only in the mode crd, with the history on as above.
crd_plurals = ['pipelinepolicies', 'drainrequests', 'remediationrequests', 'validationtests', 'validationrequests',
               'lifecyclepolicies']
if incidents_storage == 'crd':
    crd_plurals += ['incidents', 'incidentreports']

k8s_resource(
    new_name='crds',
    objects=['%s.accelerator-health.node.x-k8s.io:customresourcedefinition' % plural for plural in crd_plurals],
)

# Each object of the chart must be in a Tilt resource that depends on the
# namespace and the CRDs. Otherwise Tilt puts the object in a resource of its
# own, with no dependency, and the apply can fail before the namespace exists.
# The RBAC of the metrics: the reviews of the scrapes of the controllers, and
# the ClusterRole of the readers of /metrics.
k8s_resource(
    new_name='metrics',
    objects=[
        '%s-metrics-auth:clusterrole' % namespace,
        '%s-metrics-auth:clusterrolebinding' % namespace,
        '%s-metrics-reader:clusterrole' % namespace,
    ],
    resource_deps=['namespace'],
)

# The quarantine controller, with its RBAC.
k8s_resource(
    'quarantine',
    objects=[
        'quarantine:serviceaccount',
        '%s-quarantine:clusterrole' % namespace,
        '%s-quarantine:clusterrolebinding' % namespace,
        'quarantine:role',
        'quarantine:rolebinding',
    ],
    resource_deps=['namespace', 'crds'] + incidents_deps,
)

# The drainer, with its RBAC. The drainer mounts the device kinds from the
# ConfigMap of the pod device mapper, so it starts after the pod device mapper.
k8s_resource(
    'drainer',
    objects=[
        'drainer:serviceaccount',
        '%s-drainer:clusterrole' % namespace,
        '%s-drainer:clusterrolebinding' % namespace,
        'drainer:role',
        'drainer:rolebinding',
    ],
    resource_deps=['namespace', 'crds', 'pod-device-mapper'] + incidents_deps,
)

# The remediation controller, with its RBAC.
k8s_resource(
    'remediation',
    objects=[
        'remediation:serviceaccount',
        '%s-remediation:clusterrole' % namespace,
        '%s-remediation:clusterrolebinding' % namespace,
        'remediation:role',
        'remediation:rolebinding',
    ],
    resource_deps=['namespace', 'crds'] + incidents_deps,
)

# The revalidation controller, with its RBAC.
k8s_resource(
    'revalidation',
    objects=[
        'revalidation:serviceaccount',
        '%s-revalidation:clusterrole' % namespace,
        '%s-revalidation:clusterrolebinding' % namespace,
        'revalidation:role',
        'revalidation:rolebinding',
    ],
    resource_deps=['namespace', 'crds'] + incidents_deps,
)

# The lifecycle controller, with its RBAC. The RBAC includes the aggregated
# ClusterRole of the custom resources of the test runners, and its RoleBinding.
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

# The TTL controller, with its RBAC.
k8s_resource(
    'ttl',
    objects=[
        'ttl:serviceaccount',
        '%s-ttl:clusterrole' % namespace,
        '%s-ttl:clusterrolebinding' % namespace,
        'ttl:role',
        'ttl:rolebinding',
    ],
    resource_deps=['namespace', 'crds'] + incidents_deps,
)

# The node condition controller, with its RBAC.
k8s_resource(
    'nodeconditions',
    objects=[
        'nodeconditions:serviceaccount',
        '%s-nodeconditions:clusterrole' % namespace,
        '%s-nodeconditions:clusterrolebinding' % namespace,
        'nodeconditions:role',
        'nodeconditions:rolebinding',
    ],
    resource_deps=['namespace', 'crds'] + incidents_deps,
)

# The apiserver, the front door, with its Service, its RBAC, its certificate
# and its CA bundle, and in the mode mongodb its APIService. One RoleBinding is
# in kube-system, with the authentication configuration of the cluster. Tilt
# groups the Service with the Deployment, and forwards the incident gRPC API of
# one replica to localhost:50051. In the mode mongodb, it waits for the replica
# set of MongoDB. With E2E=1, it has the tracing configuration of the chart.
k8s_resource(
    'apiserver',
    port_forwards='50051:50051',
    objects=[
        'apiserver:serviceaccount',
        '%s-apiserver-auth-delegator:clusterrolebinding' % namespace,
        '%s-apiserver-auth-reader:rolebinding:kube-system' % namespace,
        '%s-apiserver-reader:clusterrole' % namespace,
        '%s-apiserver-writer:clusterrole' % namespace,
        '%s-apiserver-incident-service:clusterrole' % namespace,
        '%s-apiserver-incident-service:clusterrolebinding' % namespace,
        'apiserver-circuit-breakers:role',
        'apiserver-circuit-breakers:rolebinding',
        'apiserver-tls:secret',
        'apiserver-ca:configmap',
    ] + (['v1alpha1.api.accelerator-health.node.x-k8s.io:apiservice'] if incidents_storage == 'mongodb' else []) +
    (['tracing:configmap'] if e2e else []),
    resource_deps=['namespace', 'crds'] + (['mongodb-init'] if incidents_storage == 'mongodb' else []),
)

# The pod device mapper of NVSentinel, with its RBAC and its configuration.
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
# health-check-client/incident annotation of its node to the apiserver. It
# sends the token of its pod, over TLS with the CA bundle of the chart.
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
    resource_deps=['apiserver'],
)

# The end-to-end tests of test/e2e need fake nodes. KWOK simulates the kubelet
# of each fake node. Set E2E=1 to install KWOK and to create the fake nodes, as
# in the development environment of NVSentinel. E2E_KWOK_NODES sets the number
# of fake nodes. The demo does not need them.
if e2e:
    kwok_dir = 'test/e2e/framework/kwok'

    # Helm downloads the KWOK chart from GitHub, which can take more than the
    # default timeout of 30 seconds. NVSentinel sets the same timeout.
    update_settings(k8s_upsert_timeout_secs=600)

    # The fake nodes get an address that no container of kind uses.
    kwok_node_ip = str(local(kwok_dir + '/node-ip.sh', quiet=True)).strip()
    helm_resource(
        'kwok',
        chart='kwok',
        namespace='kube-system',
        flags=[
            '--repo=https://kwok.sigs.k8s.io/charts/',
            '--version=0.3.0',  # The pin keeps the chart on one release.
            '--set=env[0].name=POD_IP',
            '--set=env[0].value=' + kwok_node_ip,
            '--set=env[1].name=HOST_IP',
            '--set=env[1].valueFrom.fieldRef.fieldPath=status.hostIP',
        ],
    )

    # The Stages tell KWOK how the fake nodes and their pods behave.
    k8s_yaml(kwok_dir + '/stages.yaml')
    k8s_resource(
        new_name='kwok-stages',
        objects=[
            '%s:stage' % name
            for name in ['node-heartbeat-with-lease', 'node-initialize', 'pod-complete', 'pod-ready', 'pod-delete']
        ],
        resource_deps=['kwok'],
    )

    kwok_nodes = ['kwok-node-%d' % i for i in range(int(os.getenv('E2E_KWOK_NODES', '10')))]
    kwok_node = str(read_file(kwok_dir + '/node.yaml'))
    for name in kwok_nodes:
        k8s_yaml(blob(kwok_node.replace('NODE_NAME', name)))

    k8s_resource(
        new_name='kwok-nodes',
        objects=['%s:node' % name for name in kwok_nodes],
        resource_deps=['kwok-stages'],
    )

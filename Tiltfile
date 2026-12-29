# The development environment: Tilt deploys the chart, the health check client and the example DRA driver of
# Kubernetes to the kind cluster of .ctlptl.yaml. Start it with "make dev-env".

load('ext://helm_resource', 'helm_resource')

# Tilt deploys only to the cluster of .ctlptl.yaml, whatever the current context is.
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

# The example DRA driver of Kubernetes: it publishes simulated GPUs of the driver gpu.example.com on each worker node.
helm_resource(
    'dra-example-driver',
    chart='oci://registry.k8s.io/dra-example-driver/charts/dra-example-driver',
    namespace='dra-example-driver',
    flags=[
        '--create-namespace',
        '--version=0.5.0',  # The pin keeps the chart on one release.
    ],
)

# build_value returns the environment variable name when it is set, else the output of the git command, else it fails.
def build_value(name, command):
    value = os.getenv(name, '')
    if value:
        return value
    value = str(local(command + ' 2>/dev/null || true', quiet=True)).strip()
    if not value:
        fail('Set the environment variable %s, or start Tilt in a git repository with a commit: "%s" gave no value.'
             % (name, command))
    return value

# The image of the apiserver, the controller-manager and the node-agent, with the version, the commit and the build date of the logs.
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

# INCIDENTS_STORAGE selects the store of the Incidents: crd (the default), mongodb or postgresql. HISTORY_STORAGE
# selects the store of the IncidentReports, by default the same store. The apiserver serves the resources of a
# database. INCIDENTS_STORAGE=crd with HISTORY_STORAGE=mongodb or postgresql is the history mode: the apiserver serves
# only the IncidentReports.
incidents_storage = os.getenv('INCIDENTS_STORAGE', 'crd')
if incidents_storage not in ['crd', 'mongodb', 'postgresql']:
    fail('INCIDENTS_STORAGE must be crd, mongodb or postgresql, not %s' % incidents_storage)
history_storage = os.getenv('HISTORY_STORAGE', incidents_storage)
if history_storage not in ['crd', 'mongodb', 'postgresql']:
    fail('HISTORY_STORAGE must be crd, mongodb or postgresql, not %s' % history_storage)
database_mode = incidents_storage != 'crd'
if database_mode and history_storage != incidents_storage:
    fail('HISTORY_STORAGE must be %s with INCIDENTS_STORAGE=%s: the history of the Incidents of a database is in it'
         % (incidents_storage, incidents_storage))

# The database of the apiserver, or crd for none.
database = history_storage if incidents_storage == 'crd' else incidents_storage

# The history is off in the chart, and on in the development environment, for the demo.
chart_values = [
    'apiserver.incidents.storage=%s' % ('database' if database_mode else 'crd'),
    'apiserver.history.enabled=true',
    'apiserver.history.storage=%s' % ('crd' if history_storage == 'crd' else 'database'),
]

# The ConfigMap validation-tests holds the ValidationTests of the controller-manager and the apiserver, with one test in
# each key. It starts empty: the demo and the end-to-end tests write their tests to it, and then restart both.
k8s_yaml(blob('''
apiVersion: v1
kind: ConfigMap
metadata:
  name: validation-tests
  namespace: %s
''' % namespace))
k8s_resource(new_name='validation-tests', objects=['validation-tests:configmap'], resource_deps=['namespace'])
chart_values += ['validationTests.configMaps={validation-tests}']

# test/tls/secrets.sh makes the CA and the certificate of the apiserver once, and writes their values of the chart.
k8s_yaml(local('test/tls/secrets.sh', quiet=True, echo_off=True))
chart_values_files = ['test/tls/.secrets/values.yaml']

# The end-to-end tests report as the service account e2e-incident-reporter, with the token of its pause pod. Its
# RoleBinding to the Role admin-incidents-all of the chart lets it report for each node.
e2e = os.getenv('E2E', '') == '1'
e2e_reporter = 'e2e-incident-reporter'
if e2e:
    # The tests turn off the rate limits, and stop the apiserver when its watch cache does not agree with the
    # database. A short cool-down of the remediation keeps a test short when an impact stays open after its repair.
    # The new nodes of the tests have a gate taint that no KWOK node of Tilt has, and a batch lasts 5 seconds. A test of a
    # new node starts only when the node has the label of the readiness criterion.
    chart_values += [
        # The tests of the Node conditions and of the state label need both Node writes of the incident controller.
        'controllerManager.incident.nodeConditions=true',
        'controllerManager.incident.nodeStateLabel=true',
        'apiserver.grpc.primaryRateLimit.enabled=false',
        'apiserver.grpc.secondaryRateLimit.enabled=false',
        'apiserver.panicOnCacheInconsistency=true',
        'controllerManager.remediation.coolDown=1m',
        'controllerManager.newNode.gateTaint=e2e.accelerator-health.node.x-k8s.io/new-node:NoSchedule',
        'controllerManager.newNode.batchPeriod=5s',
        'controllerManager.newNode.readinessCriteria[0].name=e2e-ready',
        "controllerManager.newNode.readinessCriteria[0].expression=" +
        "'e2e.accelerator-health.node.x-k8s.io/ready' in node.metadata.labels",
    ]

    # The tests read the traces of the reports in Jaeger.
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
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: %s
  namespace: %s
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: admin-incidents-all
subjects:
  - kind: ServiceAccount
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
''' % (e2e_reporter, namespace, e2e_reporter, namespace, e2e_reporter, namespace, e2e_reporter, namespace,
       e2e_reporter)))
    k8s_resource(
        e2e_reporter,
        objects=['%s:serviceaccount' % e2e_reporter, '%s:rolebinding' % e2e_reporter],
        resource_deps=['namespace'],
    )

# With E2E=1 and the Incidents as custom resources, the webhook of the apiserver checks their writes, as in production.
incident_webhook = e2e and incidents_storage == 'crd'
if incident_webhook:
    chart_values += ['apiserver.incidentWebhook.enabled=true']

# In the database mode, the controller-manager starts after the apiserver, which serves the Incidents.
incidents_deps = ['apiserver'] if database_mode else []

# With the database mongodb, Tilt deploys the MongoDB of test/mongodb: a replica set of one member, with TLS. The
# apiserver connects with a client certificate and the X.509 authentication.
if database == 'mongodb':
    chart_values += [
        'apiserver.mongodb.enabled=true',
        'apiserver.mongodb.uriSecret.name=mongodb-uri',
        'apiserver.mongodb.tlsSecret.name=mongodb-apiserver-tls',
    ]
    k8s_yaml(local('test/mongodb/secrets.sh', quiet=True, echo_off=True))
    k8s_yaml('test/mongodb/mongodb.yaml')
    k8s_resource(
        'mongodb',
        objects=['mongodb-auth:secret', 'mongodb-keyfile:secret', 'mongodb-tls:secret',
                 'mongodb-apiserver-tls:secret', 'mongodb-uri:secret'],
        resource_deps=['namespace'],
    )
    k8s_resource('mongodb-init', resource_deps=['mongodb'])

# With the database postgresql, Tilt deploys the PostgreSQL of test/postgresql: one server, with TLS only. The apiserver
# connects with a client certificate, the sslmode verify-full and the schema accelerator_health: the chart defaults.
if database == 'postgresql':
    chart_values += [
        'apiserver.postgresql.enabled=true',
        'apiserver.postgresql.uriSecret.name=postgresql-uri',
        'apiserver.postgresql.tlsSecret.name=postgresql-apiserver-tls',
    ]
    k8s_yaml(local('test/postgresql/secrets.sh', quiet=True, echo_off=True))
    k8s_yaml('test/postgresql/postgresql.yaml')
    k8s_resource(
        'postgresql',
        objects=['postgresql-auth:secret', 'postgresql-tls:secret', 'postgresql-apiserver-tls:secret',
                 'postgresql-uri:secret', 'postgresql-config:configmap'],
        resource_deps=['namespace'],
    )

# The apiserver with a database starts after its database is ready.
database_deps = {'crd': [], 'mongodb': ['mongodb-init'], 'postgresql': ['postgresql']}[database]

# The chart, with its default values, which are the values of the development environment.
k8s_yaml(helm(
    'deploy/kube-accelerator-health-operator',
    name='kube-accelerator-health-operator',
    namespace=namespace,
    values=chart_values_files,
    set=chart_values,
))

# With E2E=1, the chart also renders its VerticalPodAutoscaler: helm() names the API of the Vertical Pod Autoscaler.
if e2e:
    k8s_yaml(local(['helm', 'template', 'kube-accelerator-health-operator', 'deploy/kube-accelerator-health-operator',
                    '--namespace', namespace, '--api-versions', 'autoscaling.k8s.io/v1/VerticalPodAutoscaler',
                    '--show-only', 'templates/controller-manager/verticalpodautoscaler.yaml'] +
                   ['--values=%s' % f for f in chart_values_files] + ['--set=%s' % v for v in chart_values],
                   quiet=True))

# One Tilt resource for all the CRDs of the chart. The other resources depend on it.
crd_plurals = ['pipelinepolicies', 'drainrequests', 'remediationrequests', 'validationrequests', 'lifecyclepolicies']
if incidents_storage == 'crd':
    crd_plurals += ['incidents']
if history_storage == 'crd':
    crd_plurals += ['incidentreports']

k8s_resource(
    new_name='crds',
    objects=['%s.accelerator-health.node.x-k8s.io:customresourcedefinition' % plural for plural in crd_plurals],
)

# Each object of the chart is in a Tilt resource that depends on the namespace and the CRDs.
# The RBAC of the metrics.
k8s_resource(
    new_name='metrics',
    objects=[
        '%s-metrics-auth:clusterrole' % namespace,
        '%s-metrics-auth:clusterrolebinding' % namespace,
        '%s-metrics-reader:clusterrole' % namespace,
    ],
    resource_deps=['namespace'],
)

# The controller-manager starts after the node-agent and the ConfigMap validation-tests: it mounts both ConfigMaps.
controllers = [
    'quarantine',
    'drainer',
    'logcollector',
    'remediation',
    'validation',
    'newnode',
    'newnodegate',
    'preflight',
    'incident',
]
k8s_resource(
    'controller-manager',
    objects=[
        'controller-manager:serviceaccount',
        '%s-controller-manager:clusterrole' % namespace,
        '%s-controller-manager:clusterrolebinding' % namespace,
        'controller-manager:role',
        'controller-manager:rolebinding',
        'quarantine-controller:role',
        'quarantine-controller:rolebinding',
        'validation-controller:role',
        'validation-controller:rolebinding',
        'logcollector-controller:role',
        'logcollector-controller:rolebinding',
        'log-collector-pod:configmap',
        'log-collector:serviceaccount',
        '%s-validation-test-runners:clusterrole' % namespace,
        'validation-test-runners:rolebinding',
        '%s-preflight-pod-groups:clusterrole' % namespace,
        '%s-preflight-native-pod-groups:clusterrole' % namespace,
        '%s-preflight-pod-groups:clusterrolebinding' % namespace,
        '%s-accelerator-health:prioritylevelconfiguration' % namespace,
        '%s-accelerator-health:flowschema' % namespace,
        '%s-accelerator-health-leader-election:flowschema' % namespace,
    ] + (['readiness-criteria:configmap'] if e2e else []) +
    ['%s-controller:serviceaccount' % name for name in controllers] +
    ['%s-%s-controller:clusterrole' % (namespace, name) for name in controllers] +
    ['%s-%s-controller:clusterrolebinding' % (namespace, name) for name in controllers],
    resource_deps=['namespace', 'crds', 'node-agent', 'validation-tests'] + incidents_deps,
)

# The apiserver and its objects, with the NetworkPolicy of the namespace. Tilt forwards the incident gRPC API of one
# replica to localhost:50051. The apiserver mounts the ConfigMap validation-tests, and writes the entry of the preflight
# webhook at its start.
k8s_resource(
    'apiserver',
    port_forwards='50051:50051',
    objects=[
        'kube-accelerator-health-operator:networkpolicy',
        'apiserver:serviceaccount',
        '%s-apiserver-auth-delegator:clusterrolebinding' % namespace,
        '%s-apiserver-auth-reader:rolebinding:kube-system' % namespace,
        '%s-apiserver-reader:clusterrole' % namespace,
        '%s-apiserver-writer:clusterrole' % namespace,
        '%s-apiserver-incident-service:clusterrole' % namespace,
        '%s-apiserver-incident-service:clusterrolebinding' % namespace,
        '%s-apiserver-preflight:clusterrole' % namespace,
        '%s-apiserver-preflight:clusterrolebinding' % namespace,
        'reporter-incidents-info:role',
        'reporter-incidents-all:role',
        'admin-incidents-all:role',
        '%s-preflight:mutatingwebhookconfiguration' % namespace,
        'preflight-webhook:configmap',
        'apiserver-audit-policy:configmap',
        'apiserver-tls:secret',
        'apiserver-ca:configmap',
        'apiserver:horizontalpodautoscaler',
        'apiserver:poddisruptionbudget',
    ] + (['v1alpha1.api.accelerator-health.node.x-k8s.io:apiservice'] if database != 'crd' else []) +
    (['tracing:configmap'] if e2e else []) +
    (['%s-incidents:validatingwebhookconfiguration' % namespace] if incident_webhook else []) +
    (['apiserver-postgresql-statements:configmap'] if database == 'postgresql' else []),
    resource_deps=['namespace', 'crds', 'validation-tests'] + database_deps,
)

# The node-agent, with its RBAC and the device kinds. It is in the image of the apiserver and the controller-manager.
k8s_resource(
    'node-agent',
    objects=[
        'node-agent:serviceaccount',
        '%s-node-agent:clusterrole' % namespace,
        '%s-node-agent:clusterrolebinding' % namespace,
        'node-agent:rolebinding',
        '%s-node-agent:validatingadmissionpolicy' % namespace,
        '%s-node-agent:validatingadmissionpolicybinding' % namespace,
        'device-kinds:configmap',
    ],
    resource_deps=['namespace', 'dra-example-driver'],
)

# The health check client: it reports the health-check-client/incident annotation of its node to the apiserver.
docker_build(
    'health-check-client',
    '.',
    dockerfile='test/health-check-client/Dockerfile',
    only=['go.mod', 'go.sum', 'pkg/incident/models', 'test/health-check-client'],
)

k8s_yaml('test/health-check-client/daemonset.yaml')

k8s_resource(
    'health-check-client',
    objects=[
        'health-check-client:serviceaccount',
        'health-check-client:clusterrole',
        'health-check-client:clusterrolebinding',
        'health-check-client:rolebinding',
    ],
    resource_deps=['apiserver'],
)

# With E2E=1, KWOK simulates the fake nodes of the end-to-end tests. E2E_KWOK_NODES sets their number.
if e2e:
    kwok_dir = 'test/e2e/framework/kwok'

    # Helm downloads the KWOK chart from GitHub, which can take more than the default timeout of 30 seconds.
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

    # metrics-server gives the CPU use of the apiserver pods to the autoscaler. A backslash escapes a colon.
    k8s_yaml('test/e2e/framework/metrics-server/components.yaml')
    k8s_resource(
        'metrics-server',
        objects=[
            'metrics-server:serviceaccount',
            'metrics-server-auth-reader:rolebinding',
            'system\\:aggregated-metrics-reader:clusterrole',
            'system\\:metrics-server:clusterrole',
            'metrics-server\\:system\\:auth-delegator:clusterrolebinding',
            'system\\:metrics-server:clusterrolebinding',
            'v1beta1.metrics.k8s.io:apiservice',
        ],
    )

    # The Vertical Pod Autoscaler 1.8.1 (recommender only): no updater changes a pod. A backslash escapes a colon.
    vpa_dir = 'test/e2e/framework/vpa'
    for vpa_file in ['vpa-v1-crd-gen.yaml', 'vpa-rbac.yaml', 'recommender-deployment.yaml']:
        k8s_yaml('%s/%s' % (vpa_dir, vpa_file))
    vpa_roles = ['metrics-reader', 'vpa-actor', 'vpa-status-actor', 'vpa-checkpoint-actor', 'evictioner',
                 'vpa-updater-in-place', 'vpa-target-reader', 'vpa-admission-controller', 'vpa-status-reader']
    vpa_bindings = ['vpa-updater-in-place-binding', 'metrics-reader', 'vpa-actor', 'vpa-status-actor',
                    'vpa-checkpoint-actor', 'vpa-target-reader-binding', 'vpa-evictioner-binding',
                    'vpa-admission-controller', 'vpa-status-reader-binding']
    k8s_resource(
        'vpa-recommender',
        objects=[
            'verticalpodautoscalercheckpoints.autoscaling.k8s.io:customresourcedefinition',
            'verticalpodautoscalers.autoscaling.k8s.io:customresourcedefinition',
            'vpa-admission-controller:serviceaccount',
            'vpa-recommender:serviceaccount',
            'vpa-updater:serviceaccount',
            'system\\:leader-locking-vpa-updater:role',
            'system\\:leader-locking-vpa-updater:rolebinding',
            'system\\:leader-locking-vpa-recommender:role',
            'system\\:leader-locking-vpa-recommender:rolebinding',
        ] + ['system\\:%s:clusterrole' % role for role in vpa_roles] +
        ['system\\:%s:clusterrolebinding' % binding for binding in vpa_bindings],
        resource_deps=['metrics-server'],
    )
    k8s_resource(
        new_name='controller-manager-vpa',
        objects=['controller-manager:verticalpodautoscaler'],
        resource_deps=['vpa-recommender', 'controller-manager'],
    )

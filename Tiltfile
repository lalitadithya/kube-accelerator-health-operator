# The development environment: Tilt builds the image with the Dockerfile and
# deploys the chart in deploy/ to the kind cluster of .ctlptl.yaml. Start it
# with "make dev-env".

# Deploy only to the cluster of .ctlptl.yaml, whatever context is current.
cluster = 'kind-accelerator-health'
if k8s_context() != cluster:
    fail('The current Kubernetes context is %s, not %s. Run "make cluster-create" to create %s and switch to it.'
         % (k8s_context(), cluster, cluster))

namespace = 'accelerator-health'

# The image of a release, built with the Dockerfile. Tilt pushes it to the
# registry of the cluster, and sets it as the image of the chart.
docker_build(
    'kube-accelerator-health-operator',
    '.',
    only=['Dockerfile', 'go.mod', 'go.sum', 'cmd', 'pkg', 'proto'],
)

k8s_yaml(blob('''
apiVersion: v1
kind: Namespace
metadata:
  name: %s
''' % namespace))

k8s_yaml(helm(
    'deploy/kube-accelerator-health-operator',
    name='kube-accelerator-health-operator',
    namespace=namespace,
))

k8s_resource(new_name='namespace', objects=['%s:namespace' % namespace])

# The incident gRPC API of the router is forwarded to localhost:50051.
k8s_resource(
    'kube-accelerator-health-operator-router',
    new_name='router',
    port_forwards='50051:50051',
    resource_deps=['namespace'],
)

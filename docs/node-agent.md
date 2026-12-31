# The Node-agent

## Overview

The node-agent runs on each node, as a DaemonSet. It has two parts:

- **The pod device mapper** writes the devices of each pod into the annotation
  `accelerator-health.node.x-k8s.io/devices` of the pod. A partial drain reads this annotation, and moves only the pods
  of a failed device.
- **The incident relay** serves the incident gRPC API on a unix socket of the node. It relays each call of a check of
  the node to the apiserver.

### Why Do You Need This?

- **Partial drains**: when one GPU of a node fails, only the pods of that GPU must move. The annotation tells the drain
  which pods use the GPU.
- **Checks with no credentials**: a preflight check in the pod of a workload has no token for the apiserver. It reports
  to the socket of its node, and the node-agent adds its own token.

## Pod Device Mapper

The annotation lists each device under the way that the pod got it. It gives the ID that the incidents use for the
device. A pod with one GPU of a DRA driver gets this annotation:

```text
accelerator-health.node.x-k8s.io/devices: {"devices":{"gpu.example.com":["gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71"]}}
```

### How It Works

The mapper does these steps on its node:

1. Each 30 seconds, it lists the pods of the node from the endpoint `/pods` of the kubelet.
2. For each pod, it reads the devices of the pod from the PodResources API of the kubelet.
3. It keeps only the devices of the device kinds of the `DeviceConfiguration`, the chart value `nodeAgent.deviceKinds`.
4. For a device plugin, it records the device IDs under the resource name. It removes the replica suffix of a shared
   device.
5. For a DRA driver, it finds the device in the newest `ResourceSlice`s of the node. It records the value of the
   attribute of the device kind, such as `uuid`, under the name of the driver.
6. It patches the annotation of the pod when the annotation differs.

A pod that ended has no device. A pod with a DRA device that has no value yet gets no annotation. A partial annotation
can make a partial drain miss the pod, so the drain waits for the full annotation.

The API server gets no watch of pods from the node-agent: the node-agent reads the pods from the kubelet. A
`ValidatingAdmissionPolicy` of the chart lets the node-agent change only the device annotation. It can change it only
on the pods of its own node.

### Device Kinds

A device kind is the component kind of an incident, such as `gpu`. The `DeviceConfiguration` maps each device kind to
the ways that a pod gets a device of the kind:

```yaml
nodeAgent:
  deviceKinds:
    gpu:
      devices:
      - driver: gpu.example.com
        deviceClasses: ["gpu.example.com"]
        entityValueAttribute: uuid
      - resourceNames: ["example.com/gpu"]
        replicaSeparator: "::"
```

The node-agent and the drainer read the same `DeviceConfiguration`. See
[Node-agent Configuration](configuration/node-agent.md#device-kinds).

## Incident Relay

The relay serves the incident gRPC API on the unix socket `/var/run/accelerator-health/incident-service.sock` of
each node. A check on the node calls it with no token and no TLS:

1. The relay refuses a call whose metadata names another node, with `PERMISSION_DENIED`.
2. With `nodeAgent.incidentRelay.infoOnly` on, it sets the status of each incident to `INFO`.
3. It calls the apiserver over TLS with the token of the node-agent pod, and with no node in the metadata.
4. It returns the reply of the apiserver to the check, also `UNAVAILABLE`. It does not send a call again.

The node and the agent of each relayed incident come from the token of the node-agent. Thus the agent of each impact is
`<namespace>/node-agent`. A call gives the full state of each reason that it names. Thus two checks on a node must
not report the same reason through the relay.

### Let the Pipeline Act on Relayed Incidents

By default, the relay sends each incident as `INFO`, and the chart binds the ServiceAccount `node-agent` to the `Role`
`reporter-incidents-info`. The pipeline does not act on an `INFO` incident. Only the history keeps it, and only when
`apiserver.history.enabled` is on. With the history off, the default, the pipeline keeps no record of the relayed
incidents. To let the pipeline act on the real status of each incident, do both steps:

1. Bind the ServiceAccount `node-agent` to the `Role` `reporter-incidents-all`:

   ```bash
   kubectl -n kube-accelerator-health-operator create rolebinding node-agent-all \
     --role=reporter-incidents-all \
     --serviceaccount=kube-accelerator-health-operator:node-agent
   ```

2. Set the chart value `nodeAgent.incidentRelay.infoOnly` to `false`, and upgrade the release.

### Socket Permissions

The socket file has the mode `0666`, because the checks run with many user IDs. Each pod with a `hostPath` volume of
the folder can report the incidents of its node. Keep `hostPath` volumes for the namespaces that you trust: the Pod
Security level `privileged`.

## Where It Runs

The node-agent runs on each node that `nodeAgent.nodeSelector` selects, with the tolerations of
`nodeAgent.tolerations`. It writes no annotation on a node with no device. It needs the PodResources socket of the
kubelet under `nodeAgent.kubeletRootDir`. It does not start when the socket is not there.

The node-agent serves its metrics over HTTP on the port `2112`, and its health checks on the port `8081`. After a
failed list of the kubelet, its `/readyz` fails until a list succeeds.

## Configuration

See [Node-agent Configuration](configuration/node-agent.md).

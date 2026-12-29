# Runbook: Incident Relay Socket

## Overview

A check on a node reports its incidents on the unix socket `/var/run/accelerator-health/incident-service.sock`. The
relay of the node-agent of the node serves this socket. It sends each call to the apiserver with the token of the
node-agent, and returns the reply of the apiserver. It does not send a call again.

The chart value `nodeAgent.incidentRelay.hostDir` sets the folder of the socket on the host.

## Symptoms

- A check logs `connection refused` or `no such file or directory` for the socket.
- A check gets `UNAVAILABLE` or `PERMISSION_DENIED` from the socket.
- The pipeline does not act on the incidents of a check. With the history on, it keeps them only as reports.

## Procedure

### 1. Find the Node-agent of the Node

```bash
kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=node-agent \
  --field-selector spec.nodeName=<node>
kubectl -n kube-accelerator-health-operator logs <node-agent-pod>
```

With no node-agent on the node, the socket does not exist. Check `nodeAgent.nodeSelector` and
`nodeAgent.tolerations`. The node-agent does not start with no PodResources socket of the kubelet.

### 2. Check the Mount of the Check

The pod of the check needs a `hostPath` volume of the folder of the socket. Mount it at the same path in the
container. The socket has the mode `0666`, so each user ID of the check can call it.

### 3. Read the Reply

The relay returns the code and the message of the apiserver:

| Code | Cause | What to do |
| --- | --- | --- |
| `PERMISSION_DENIED` with `another node` | The metadata of the call names another node. | Remove the metadata key `accelerator-health-node`. |
| `PERMISSION_DENIED` with `may not report` | The ServiceAccount `node-agent` has no `Role` of the chart. | Upgrade the chart again. |
| `UNAVAILABLE` | The apiserver did not answer, or its reviews failed. | See [Incident Service](incident-service.md). |
| `RESOURCE_EXHAUSTED` | A rate limit or the limit of calls in flight refused the call. | See [Incident Service](incident-service.md#rate-limits). |
| `INVALID_ARGUMENT` or `FAILED_PRECONDITION` | The apiserver refused the incident. The same call fails again. | See [Write an Agent](../agents.md#troubleshoot-a-refused-call). |

The log line `gRPC call` of the apiserver also shows each relayed call.

### 4. The Pipeline Does Not Act on Relayed Incidents

By default, the relay sends each incident as `INFO`. To let the pipeline act on them, see
[Let the Pipeline Act on Relayed Incidents](../node-agent.md#let-the-pipeline-act-on-relayed-incidents).

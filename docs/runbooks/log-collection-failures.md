# Runbook: Log Collection Failures

## Overview

The logcollector controller runs one pod on the node of an `Incident` after its drain. The pod collects the logs of
the node. A failed pod never stops the remediation: `LogCollected` becomes `True`, and its message tells why. Use this
page when your log store has no logs of a node.

## Symptoms

- The message of `LogCollected` tells that the pod failed, timed out, or that the API server refused it.
- No logs of the node exist in your log store.
- The gauge `accelerator_health_incident_state` of a node stays at the state `log-collecting` while the pod runs, and
  after an error. The pod has at most 5 minutes.

## Procedure

### 1. Find the Pod of the Incident

```bash
kubectl get incident <node> -o jsonpath='{.status.conditions[?(@.type=="LogCollected")]}'
kubectl -n kube-accelerator-health-operator get pods -l accelerator-health.node.x-k8s.io/log-collector=true -o wide
```

The name of the pod is `log-collector-<incident UID>-<entry type>-<revision>`. The message of the condition names it.

### 2. Read the Pod

```bash
kubectl -n kube-accelerator-health-operator describe pod <pod>
kubectl -n kube-accelerator-health-operator logs <pod>
```

| Message of `LogCollected` | Cause | What to do |
| --- | --- | --- |
| `ended with the phase Failed` | The script of the pod failed. | Read the log of the pod. |
| `timed out after 5m0s` | The pod ran for 5 minutes. | Make the collection shorter, or check that the node answers. |
| `The API server refused the pod` | The pod file is not valid, or a policy of the cluster refuses the pod. | Correct the pod file. Check the Pod Security level of the namespace. |
| `Collecting the logs of the node in the pod <name>: <error>` | The controller cannot create or read the pod. It tries again. | Read the error, and check the kube-apiserver. |

### 3. Check the Pod File

The ConfigMap `log-collector-pod` holds the pod file. The controller-manager reads it only at its start. After a
change, restart the controller-manager:

```bash
kubectl -n kube-accelerator-health-operator get configmap log-collector-pod -o yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
```

A pod that the node cannot run stays `Pending`. A taint of the quarantine with no toleration in the pod is an example.
The pod file needs the tolerations of the taints of your quarantine rules.

### 4. Collect Again

The controller makes one pod for each revision of an entry, and keeps the pod after its end. To collect the logs
again after the end of the stage, run the pod file by hand on the node.

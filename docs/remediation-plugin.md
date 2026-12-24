# Write a Remediation Plugin

## Overview

A remediation plugin does the recovery actions of the pipeline, such as the reboot of a node. The
remediation stage creates a `RemediationRequest` for each action. Your plugin watches the requests, does the action,
and reports its progress in the status of the request.

The core does no vendor-specific action itself. A plugin can call the API of a cloud provider, a BMC, or a tool on
the node.

### Why Do You Need This?

- **Your data center, your repair**: a reboot through a cloud API differs from a reboot through a BMC.
- **One contract**: each plugin reads the same request, and sets the same conditions.
- **Many plugins**: one plugin can reset GPUs, and another plugin can reboot nodes.

## How It Works

```mermaid
sequenceDiagram
    participant R as Remediation stage
    participant RR as RemediationRequest
    participant P as Your plugin
    participant N as Node or device

    R->>RR: create (impactSelector, recoveryAction, parameters)
    RR-->>P: watch event
    P->>RR: status Accepted=True
    P->>N: do the action
    P->>RR: status Succeeded=True or False
    RR-->>R: watch event
    R->>R: CoolOff, then Validate
```

1. The remediation stage creates a `RemediationRequest`, and waits for its end, with no timeout.
2. Your plugin selects the requests of the actions that it supports.
3. It sets `Accepted` to `True`, and starts the action. It sets `Accepted` to `False` to refuse the request.
4. At the end of the action, it sets `Succeeded` to `True` or `False`.
5. The stage then waits for the agents to resolve the failure, and tests the entity.

## The RemediationRequest

A `RemediationRequest` is a cluster-scoped custom resource of the group `accelerator-health.node.x-k8s.io`:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: RemediationRequest
metadata:
  name: 7c89ede6f1e1fb17-reboot
  annotations:
    accelerator-health.node.x-k8s.io/traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
  ownerReferences:
  - apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: Incident
    name: gpu-node-17
    controller: true
spec:
  impactSelector:
    kind: Node
    match: gpu-node-17
  recoveryAction: REBOOT
  parameters:
    force: "false"
```

| Field | Description |
| --- | --- |
| `spec.impactSelector.kind` | `Node` for the node, or the device kind, such as `gpu`. |
| `spec.impactSelector.match` | The name of the node, or the ID of the device. |
| `spec.recoveryAction` | The action of a recovery step of the impacts, such as `REBOOT` or `COMPONENT_RESET`. |
| `spec.parameters` | The parameters of the remediation section of the rule that decided the remediation. |
| `metadata.ownerReferences` | The `Incident` that controls the request. Its name is the name of the node. |
| `metadata.annotations` | The W3C trace context of the pass that created the request, in `accelerator-health.node.x-k8s.io/traceparent`, when the traces are on. |

The spec does not change after the create. For a device, the node is the name of the `Incident` of the owner
reference.

## Report the Progress

The plugin sets two conditions in the status subresource:

| Condition | Status | Description |
| --- | --- | --- |
| `Accepted` | `True` | The plugin accepted the request, and started the action. |
| `Accepted` | `False` | The plugin refused the request. The step fails, and the next recovery step runs. |
| `Succeeded` | `True` | The action ended with success. |
| `Succeeded` | `False` | The action failed. The next recovery step runs. |

The reasons and the messages are yours. The stage shows the message of a failure in the condition `Remediated`. The
stage sets a third condition, `CoolOff`. Do not set it.

For a test by hand, the [README](../README.md) demo sets the conditions with `kubectl patch`:

```bash
kubectl patch remediationrequest 7c89ede6f1e1fb17-reboot --subresource=status --type=merge -p "
status:
  conditions:
  - {type: Accepted, status: 'True', reason: Accepted, message: Rebooting the node, lastTransitionTime: $(date -u +%FT%TZ)}
  - {type: Succeeded, status: 'True', reason: Rebooted, message: The node rebooted, lastTransitionTime: $(date -u +%FT%TZ)}"
```

## Rules of a Plugin

- **Select your actions**: act only on the actions and the kinds that you support. Leave the other requests to the
  other plugins.
- **Be idempotent**: read the conditions of the request before you act. A restart of the plugin must not repeat a
  finished action.
- **Report once**: set `Succeeded` only once, at the end of the action.
- **Do not delete requests**: the `Incident` owns each request. The garbage collector deletes it with the `Incident`.
- **Handle a delete**: a request can go while the action runs, for example after a delete of the `Incident`.
- **Continue the trace**: read the annotation `accelerator-health.node.x-k8s.io/traceparent`, and start your spans
  under it.

A request that no plugin accepts waits with no time limit. The condition `Remediated` then has the message
`Remediate: waiting for the RemediationRequest <name> of <kind> <match>`.

## Recovery Actions

The agents choose the actions, and your plugins decide which actions they support. These are common actions:

| Action | Common use |
| --- | --- |
| `COMPONENT_RESET` | Reset one device, such as a GPU. |
| `REBOOT` | Reboot the node. |
| `RESTART_BM` | Restart a bare-metal node through its BMC. |
| `REPLACE_VM` | Replace the virtual machine of the node. |
| `CONTACT_SUPPORT` | Open a support case. Set `Succeeded` when the case ends. |

The chart orders these actions in `controllerManager.remediation.actionPriority`, for the merge of two ladders.

## RBAC

The service account of the plugin needs these rights:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: reboot-plugin
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["remediationrequests"]
  verbs: ["get", "list", "watch"]
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["remediationrequests/status"]
  verbs: ["get", "patch", "update"]
```

## Example

This controller of controller-runtime reboots the nodes of the `REBOOT` requests. The function `reboot` stands for the
work of your data center:

```go
package main

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// rebootPlugin reboots the node of each REBOOT request.
type rebootPlugin struct {
	client client.Client
}

func (p *rebootPlugin) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}
	if err := p.client.Get(ctx, request.NamespacedName, remediationRequest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	isReboot := remediationRequest.Spec.RecoveryAction == "REBOOT"
	isNode := remediationRequest.Spec.ImpactSelector.Kind == incidentv1alpha1.EntityKindNode
	ended := meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionSucceeded) != nil

	if !isReboot || !isNode || ended {
		return ctrl.Result{}, nil
	}

	patch := client.MergeFrom(remediationRequest.DeepCopy())

	meta.SetStatusCondition(&remediationRequest.Status.Conditions, metav1.Condition{
		Type:    incidentv1alpha1.ConditionAccepted,
		Status:  metav1.ConditionTrue,
		Reason:  "Accepted",
		Message: "Rebooting the node",
	})

	succeeded := metav1.Condition{
		Type:    incidentv1alpha1.ConditionSucceeded,
		Status:  metav1.ConditionTrue,
		Reason:  "Rebooted",
		Message: "The node rebooted",
	}

	if err := reboot(ctx, remediationRequest.Spec.ImpactSelector.Match); err != nil {
		succeeded.Status = metav1.ConditionFalse
		succeeded.Reason = "RebootFailed"
		succeeded.Message = err.Error()
	}

	meta.SetStatusCondition(&remediationRequest.Status.Conditions, succeeded)

	return ctrl.Result{}, p.client.Status().Patch(ctx, remediationRequest, patch)
}

// reboot reboots the node, and waits until it is back.
func reboot(context.Context, string) error {
	return nil
}

func main() {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = incidentv1alpha1.AddToScheme(scheme)

	manager, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{Scheme: scheme})
	if err != nil {
		panic(err)
	}

	err = ctrl.NewControllerManagedBy(manager).
		For(&incidentv1alpha1.RemediationRequest{}).
		Complete(&rebootPlugin{client: manager.GetClient()})
	if err != nil {
		panic(err)
	}

	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		panic(err)
	}
}
```

A real plugin sets `Accepted` first, in its own write, and does a long action out of the pass.

## Related Documentation

- [Remediation](remediation.md) shows how the stage uses the requests.
- [Traces](tracing.md) shows how to continue the trace of a request.

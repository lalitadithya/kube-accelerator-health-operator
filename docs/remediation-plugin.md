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
  name: 7c89ede6f1e1fb17-reboot-1
  annotations:
    accelerator-health.node.x-k8s.io/traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
  ownerReferences:
  - apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: Incident
    name: gpu-node-17
    controller: true
spec:
  incidentRef:
    apiGroup: accelerator-health.node.x-k8s.io
    kind: Incident
    name: gpu-node-17
  impactSelector:
    kind: Node
    match: gpu-node-17
  recoveryAction: REBOOT
  parameters:
    force: "false"
```

| Field | Description |
| --- | --- |
| `spec.incidentRef` | The `Incident` of the request: its API group, the kind `Incident`, and its name, which is the name of the node. |
| `spec.impactSelector.kind` | `Node` for the node, or the device kind, such as `gpu`. |
| `spec.impactSelector.match` | The name of the node, or the ID of the device. |
| `spec.recoveryAction` | The action of a recovery step of the impacts, such as `REBOOT` or `COMPONENT_RESET`. |
| `spec.parameters` | The parameters of the remediation policy of the rule that decided the remediation. |
| `metadata.ownerReferences` | The `Incident` that controls the request. Its name is the name of the node. |
| `metadata.annotations` | The W3C trace context of the reconcile that created the request, in `accelerator-health.node.x-k8s.io/traceparent`, when the traces are on. |

The spec does not change after the create. For a device, the node is the name of the `Incident` of
`spec.incidentRef`. Get that `Incident` to read the failure, such as the reason and the recovery ladder of each impact.
The API group of the reference is the group that serves the Incidents: `accelerator-health.node.x-k8s.io` when the
Incidents are custom resources, and `api.accelerator-health.node.x-k8s.io` when the apiserver keeps them in its
database.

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
kubectl patch remediationrequest 7c89ede6f1e1fb17-reboot-1 --subresource=status --type=merge -p "
status:
  conditions:
  - {type: Accepted, status: 'True', reason: Accepted, message: Rebooting the node, lastTransitionTime: $(date -u +%FT%TZ)}
  - {type: Succeeded, status: 'True', reason: Rebooted, message: The node rebooted, lastTransitionTime: $(date -u +%FT%TZ)}"
```

## Rules of a Plugin

- **Select your actions**: act only on the actions and the kinds that you support. Leave the other requests to the
  other plugins.
- **Be idempotent**: read the conditions of the request before you act. Write `Accepted` before you start the action,
  and key the action with the UID of the request. Then a restart of the plugin finds the action, and does not repeat
  it.
- **Report once**: set `Succeeded` only once, at the end of the action. Set it to `False` only for a confirmed
  failure. After a timeout, leave it unset, and check the same action again.
- **Do not delete requests**: the `Incident` owns each request. The garbage collector deletes it with the `Incident`.
- **Handle a delete**: a request can go while the action runs, for example after a delete of the `Incident`.
- **Continue the trace**: read the annotation `accelerator-health.node.x-k8s.io/traceparent`, and start your spans
  under it.

A request that no plugin accepts waits with no time limit, and `Remediated` stays `InProgress`. For the first request of
a plan, the message of `Remediated` is `Remediate: waiting for the RemediationRequest <name> of <kind> <match>`.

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
- apiGroups: ["accelerator-health.node.x-k8s.io", "api.accelerator-health.node.x-k8s.io"]
  resources: ["incidents"]
  verbs: ["get"]
```

## Example

This controller of controller-runtime reboots the nodes of the `REBOOT` requests through the API of a provider. The
interface `provider` stands for the API of your data center. The provider keys each reboot with the UID of its
request:

1. The plugin writes `Accepted` before it calls the provider, in a write of its own.
2. It looks for the reboot of the UID first. It starts a reboot only when the provider has none. Thus a restart of the
   plugin, or a failed status write, never starts a second reboot.
3. It sets `Succeeded` to `False` only when the provider confirms the failure. After an error or a timeout, it does
   not know the result. Then it leaves `Succeeded` unset, and checks the same reboot again later. A `False` starts the
   next recovery step, such as a replacement of the node, also while the reboot still runs.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkInterval is the wait before the next check of a reboot that runs.
const checkInterval = 30 * time.Second

// errNoReboot means that the provider has no reboot of the key.
var errNoReboot = errors.New("the provider has no reboot of the key")

// reboot is the state of a reboot in the provider.
type reboot struct {
	// done is true after the end of the reboot.
	done bool
	// failed is true when the provider confirms that the reboot failed.
	failed bool
	// message tells the result.
	message string
}

// provider stands for the API of your data center, which keys each reboot with an idempotency key.
type provider interface {
	// findReboot returns the reboot of key, or errNoReboot.
	findReboot(ctx context.Context, key string) (reboot, error)
	// startReboot starts a reboot of node with key.
	startReboot(ctx context.Context, key string, node string) error
}

// rebootPlugin reboots the node of each REBOOT request through the provider.
type rebootPlugin struct {
	client   client.Client
	provider provider
}

func (p *rebootPlugin) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}
	if err := p.client.Get(ctx, request.NamespacedName, remediationRequest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	conditions := remediationRequest.Status.Conditions
	isReboot := remediationRequest.Spec.RecoveryAction == "REBOOT"
	isNode := remediationRequest.Spec.ImpactSelector.Kind == incidentv1alpha1.EntityKindNode
	accepted := meta.IsStatusConditionTrue(conditions, incidentv1alpha1.ConditionAccepted)
	ended := meta.FindStatusCondition(conditions, incidentv1alpha1.ConditionSucceeded) != nil

	if !isReboot || !isNode || ended {
		return ctrl.Result{}, nil
	}

	if !accepted {
		err := p.setCondition(
			ctx,
			remediationRequest,
			incidentv1alpha1.ConditionAccepted,
			metav1.ConditionTrue,
			"Accepted",
			"Rebooting the node",
		)

		return ctrl.Result{}, err
	}

	key := string(remediationRequest.UID)

	state, err := p.provider.findReboot(ctx, key)
	if errors.Is(err, errNoReboot) {
		err = p.provider.startReboot(ctx, key, remediationRequest.Spec.ImpactSelector.Match)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to start the reboot: %w", err)
		}

		return ctrl.Result{RequeueAfter: checkInterval}, nil
	}

	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to find the reboot: %w", err)
	}

	switch {
	case !state.done:
		return ctrl.Result{RequeueAfter: checkInterval}, nil
	case state.failed:
		err = p.setCondition(
			ctx,
			remediationRequest,
			incidentv1alpha1.ConditionSucceeded,
			metav1.ConditionFalse,
			"RebootFailed",
			state.message,
		)
	default:
		err = p.setCondition(
			ctx,
			remediationRequest,
			incidentv1alpha1.ConditionSucceeded,
			metav1.ConditionTrue,
			"Rebooted",
			state.message,
		)
	}

	return ctrl.Result{}, err
}

// setCondition sets the condition conditionType in the status of remediationRequest, with an optimistic lock.
func (p *rebootPlugin) setCondition(
	ctx context.Context,
	remediationRequest *incidentv1alpha1.RemediationRequest,
	conditionType string,
	status metav1.ConditionStatus,
	reason string,
	message string,
) error {
	patch := client.MergeFromWithOptions(remediationRequest.DeepCopy(), client.MergeFromWithOptimisticLock{})

	meta.SetStatusCondition(&remediationRequest.Status.Conditions, metav1.Condition{
		Type:    conditionType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})

	return p.client.Status().Patch(ctx, remediationRequest, patch)
}

// newProvider returns the client of the API of your data center.
func newProvider() provider {
	panic("connect to the API of your data center")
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
		Complete(&rebootPlugin{client: manager.GetClient(), provider: newProvider()})
	if err != nil {
		panic(err)
	}

	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		panic(err)
	}
}
```

The write of `Accepted` starts the next reconcile, which looks for the reboot. A real plugin also handles the delete of
a request while its reboot runs.

## Related Documentation

- [Remediation](remediation.md) shows how the stage uses the requests.
- [Traces](tracing.md) shows how to continue the trace of a request.

# Runbook: CRD Mode

## Overview

In the CRD mode, the `Incident`s and the `IncidentReport`s are custom resources in the etcd of the cluster. The
apiserver writes them through the kube-apiserver, and the controllers read them from the kube-apiserver. Use this page
to operate the pipeline in this mode. The `Incident`s of the history mode are custom resources too, so this page also
applies to them.

## The Writes of the Incidents Fail

The incident service writes each report into the `Incident` of its node with a server-side apply. When the writes
fail, the alert `AcceleratorHealthIncidentWriteFailures` fires. See [Incident Service](incident-service.md).

Check these causes:

1. The kube-apiserver is slow, or it has too much load. Check its API Priority and Fairness.
2. The webhook of the `Incident`s is on, and no apiserver replica is ready. Its failure policy is `Fail`, so each write
   of a spec fails:

   ```bash
   kubectl get validatingwebhookconfiguration kube-accelerator-health-operator-incidents
   kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=apiserver
   ```

3. The CRD of the `Incident`s is gone. Upgrade the chart again, so that it installs the CRD.

## Remove a Stale Failure

An agent resolves its own impacts. When the agent is gone and the failure ended, its impact stays open. The delete of
the `Incident` also drops the open impacts of the other agents, so an uncordon can release a node with another fault.
Thus do these steps:

1. Check each open impact and each open request of the node, as
   [A Failure Stays Open](node-conditions.md#2-a-failure-stays-open) says. Keep the `Incident` and its quarantine until
   each fault is clear and no request runs.
2. Record the quarantine plan, delete the `Incident`, and remove only the marks of the plan, as
   [How to Delete](../cancelling-breakfix.md#how-to-delete) says. Keep a cordon of a maintenance.

## An Incident of a Gone Node

The `Node` owns its `Incident`. When the `Node` is gone, the garbage collector deletes the `Incident`. A new `Node`
with the same name gets a new `Incident` at its next report. The incident controller skips an `Incident` whose node has
another UID.

## After a Restore of etcd

A restore of etcd brings back the `Incident`s of the time of the backup. The pipeline is level triggered:

- The quarantine stage applies the plan of each restored `Incident` again. It quarantines a node whose failure ended
  after the backup, until its agent reports the end again.
- The controllers create the requests of the restored plans again.

After the restore, check the `Incident`s, and delete each one whose failure ended. Ask the agents to report the open
failures again: restart their pods.

## Change the Mode

A change of the mode moves no data. Install the pipeline again in the new mode. The `Incident`s of the old mode are
lost, so the agents must report the open failures again. When the history fills etcd, the history mode moves only the
`IncidentReport`s to a database. See [Storage Modes](../external-datastore.md).

> [!WARNING]
> `helm uninstall` deletes the CRDs of this mode, with all their objects.

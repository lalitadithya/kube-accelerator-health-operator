// Package controller writes the annotation accelerator-health.node.x-k8s.io/devices on each pod of its node. It is a
// controller-runtime controller that watches no API object.
//
// Each period, the Source lists the pods from the kubelet /pods endpoint and queues each as a KubeletPod: name, UID,
// phase, deletion and annotation. The API server gets no pod watch. The source shares only its kubelet client with the
// reconciler.
//
// The PodDeviceMapper gets the pod devices from the PodResources API, and their values from the newest ResourceSlices
// of the node. It patches the annotation when it differs. An ended pod has no device. A pod with a DRA device that has
// no value gets no annotation, so a partial drain waits for it. A reconcile skips a pod that the PodResources API lacks
// when a new kubelet list shows it gone, replaced, ended or deleted.
//
// One worker runs, so the DRA value cache needs no lock. A list stops after two thirds of the period, and a reconcile
// after 20 seconds. A failed list repeats after a backoff from 5 milliseconds up to the period; /readyz fails until a
// list succeeds. A failed reconcile gets the workqueue backoff.
package controller

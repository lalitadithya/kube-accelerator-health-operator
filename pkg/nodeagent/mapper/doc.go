// Package mapper writes the annotation accelerator-health.node.x-k8s.io/devices on each pod of its node. It is a
// controller-runtime controller that watches no API object.
//
// Each period, the Source lists the pods from the /pods endpoint of the kubelet, and queues each as a KubeletPod: its
// name, UID, phase, deletion and annotation. The API server gets no watch of pods. The source shares only its client of
// the kubelet with the reconciler.
//
// The PodDeviceMapper gets the devices of the pod from the PodResources API, and their values from the newest
// ResourceSlices of the node. An ended pod has no device. It patches the annotation when it differs. A pod with a DRA
// device that has no value gets no annotation, so a partial drain waits for it. A pass skips a pod that the
// PodResources API lacks when a new list of the kubelet shows it gone, replaced, ended or deleted.
//
// One worker runs, so the cache of the DRA values needs no lock. A list stops after two thirds of the period, and a
// pass after 20 seconds. After a failed list, the source lists again after a backoff from 5 milliseconds up to the
// period, and /readyz fails until a list succeeds. A failed pass gets the backoff of the workqueue.
package mapper

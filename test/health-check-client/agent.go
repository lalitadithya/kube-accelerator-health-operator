package main

import (
	"context"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// agent reports the incident annotation of a node to the incident gRPC API, from the one goroutine of the informer.
type agent struct {
	// nodeName is the name of the node.
	nodeName string
	// annotation is the key of the annotation that holds the incident.
	annotation string
	// incidents is the client of the incident gRPC API.
	incidents incidentv1.IncidentServiceV1Client

	// reported is the last annotation value that the client reported, or that holds no incident.
	reported string
}

// report reports the incident in the annotation of the node obj, once for each value of the annotation.
func (a *agent) report(ctx context.Context, obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return
	}

	value := node.Annotations[a.annotation]
	if value == "" {
		a.reported = ""
		return
	}

	if value == a.reported {
		return
	}

	incident, err := a.incidentOf(value)
	if err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", a.nodeName, "annotation", a.annotation)
		a.reported = value

		return
	}

	err = a.send(ctx, incident)
	if err != nil {
		refused := slices.Contains(refusedCodes, status.Code(err))
		if refused {
			klog.ErrorS(err, "The apiserver refused the incident, so the client does not send it again", "node", a.nodeName)
			a.reported = value

			return
		}

		klog.ErrorS(err, "Failed to report the incident, retrying at the next resync", "node", a.nodeName)

		return
	}

	a.reported = value

	klog.InfoS("Reported the incident",
		"node", a.nodeName,
		"reason", incident.GetReason(),
		"status", incident.GetStatus(),
		"dryRun", incident.GetDryRun())
}

// check reads the annotation of the node once, reports its incident, and returns the exit code of a preflight check.
func (a *agent) check(ctx context.Context, clientset kubernetes.Interface) int {
	node, err := clientset.CoreV1().
		Nodes().
		Get(ctx, a.nodeName, metav1.GetOptions{})
	if err != nil {
		klog.ErrorS(err, "Failed to read the node", "node", a.nodeName)
		return exitError
	}

	value := node.Annotations[a.annotation]
	if value == "" {
		klog.InfoS("The node has no incident: the check passes", "node", a.nodeName, "annotation", a.annotation)
		return exitPassed
	}

	incident, err := a.incidentOf(value)
	if err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", a.nodeName, "annotation", a.annotation)
		return exitError
	}

	if err := a.send(ctx, incident); err != nil {
		klog.ErrorS(err, "Failed to report the incident", "node", a.nodeName)
		return exitError
	}

	klog.InfoS("Reported the incident: the check fails", "node", a.nodeName, "reason", incident.GetReason())

	return exitFailed
}

// incidentOf returns the incident of an annotation value, with an impact on the node when the value names none.
func (a *agent) incidentOf(value string) (*incidentv1.Incident, error) {
	incident := &incidentv1.Incident{}
	if err := protojson.Unmarshal([]byte(value), incident); err != nil {
		return nil, fmt.Errorf("failed to decode the incident: %w", err)
	}

	if len(incident.GetImpact()) == 0 {
		incident.Impact = []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode,
			Identifier:    &incidentv1.Impact_Name{Name: a.nodeName},
		}}
	}

	return incident, nil
}

// send reports the incident to the incident gRPC API, in one call of at most 10 seconds.
func (a *agent) send(ctx context.Context, incident *incidentv1.Incident) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	call := &incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{incident}}
	if _, err := a.incidents.Report(ctx, call); err != nil {
		return fmt.Errorf("failed to call Report: %w", err)
	}

	return nil
}

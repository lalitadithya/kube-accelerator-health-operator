// Package store holds the IncidentReports that the apiserver serves. The
// apiserver keeps its data in its own store, not in etcd. This version has one
// store: Memory. A later version adds a store on SQLite.
package store

import (
	"context"
	"fmt"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

// tooLargeRetrySeconds is the time after which a client can send a request
// again when its resourceVersion is newer than the revision of the store.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/watch_cache.go: resourceVersionTooHighRetrySeconds
const tooLargeRetrySeconds = 1

// Store holds the IncidentReports. A report does not change after the store
// adds it. The revision of the store counts its writes, as the revision of
// etcd does. The resourceVersion of a report is the revision of its write.
// The store keeps no history: it serves only its current revision.
type Store interface {
	// Create adds the report, and returns it with the resourceVersion of the
	// write. The report has its name, and the annotation
	// v1alpha1.HashAnnotation with the full hash of its spec. When the store
	// has a report with the name, Create writes nothing. The error is
	// AlreadyExists when the stored report has the same full hash: the new
	// report is a heartbeat. The error is Conflict when the full hashes
	// differ: the names collide. With the option dryRun, Create returns the
	// same errors, but it writes nothing.
	Create(ctx context.Context, report *apiserver.IncidentReport, opts *metav1.CreateOptions) (
		*apiserver.IncidentReport, error)

	// Get returns the report with the name. The error is NotFound when the
	// store has no such report. The options give the resourceVersion of the
	// read, as in a get of the Kubernetes API.
	Get(ctx context.Context, name string, opts *metav1.GetOptions) (*apiserver.IncidentReport, error)

	// List returns the reports that the label and the field selectors of the
	// options select, sorted by name. The resourceVersion of the list is the
	// revision of the store. The options give the resourceVersion of the
	// read, as in a list of the Kubernetes API. The store ignores the limit:
	// it returns all the reports in one list, with no continue token.
	List(ctx context.Context, opts *metainternalversion.ListOptions) (*apiserver.IncidentReportList, error)
}

// existsError returns the error of a create of report when the store has the
// report stored with the same name. The same full hash means that report is a
// heartbeat of the stored report: the error is AlreadyExists. Another full
// hash means that the names of two reports collide: the error is Conflict, and
// the store keeps the stored report. The name never gets longer, because then
// the name of a report would depend on the order of the writes.
func existsError(stored, report *apiserver.IncidentReport) error {
	storedHash, hash := stored.Annotations[v1alpha1.HashAnnotation], report.Annotations[v1alpha1.HashAnnotation]
	if storedHash == hash {
		return apierrors.NewAlreadyExists(apiserver.IncidentReportsResource, report.Name)
	}

	return apierrors.NewConflict(apiserver.IncidentReportsResource, report.Name, fmt.Errorf(
		"the name collides with the name of a stored report: the stored report has the hash %s, and this report "+
			"has the hash %s", storedHash, hash))
}

// selects reports whether the label and the field selectors of opts select
// report. A report has one field: metadata.name. The server rejects a field
// selector of another field before the store gets it.
// metrics-server: pkg/api/filter.go: filterNodes
func selects(opts *metainternalversion.ListOptions, report *apiserver.IncidentReport) bool {
	if opts.LabelSelector != nil && !opts.LabelSelector.Matches(labels.Set(report.Labels)) {
		return false
	}

	return opts.FieldSelector == nil || opts.FieldSelector.Matches(generic.ObjectMetaFieldsSet(&report.ObjectMeta, false))
}

// checkResourceVersion checks the resourceVersion of a get or of a list
// against the revision of the store. An empty resourceVersion or 0 reads the
// current revision. Another value must not be newer than the revision. With
// the match Exact, or with a limit and no match, it must be the revision: the
// store keeps no earlier revision.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/interfaces.go: ValidateListOptions
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/watch_cache.go: watchCache.waitUntilFreshAndList
func checkResourceVersion(resourceVersion string, match metav1.ResourceVersionMatch, limit int64,
	revision uint64) error {
	if resourceVersion == "" || resourceVersion == "0" {
		return nil
	}

	requested, err := strconv.ParseUint(resourceVersion, 10, 64)
	if err != nil {
		return apierrors.NewBadRequest(fmt.Sprintf("invalid resource version: %v", err))
	}

	if requested > revision {
		return storage.NewTooLargeResourceVersionError(requested, revision, tooLargeRetrySeconds)
	}

	exact := match == metav1.ResourceVersionMatchExact || match == "" && limit > 0
	if exact && requested < revision {
		return apierrors.NewResourceExpired(fmt.Sprintf("too old resource version: %d (%d)", requested, revision))
	}

	return nil
}

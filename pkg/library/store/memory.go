package store

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/util/dryrun"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library"
)

// Memory is a Store in the memory of one replica of the library. A replica
// loses it when it stops.
type Memory struct {
	lock     sync.RWMutex
	reports  map[string]*library.IncidentReport
	revision uint64
}

var _ Store = &Memory{}

// NewMemory returns a Memory with copies of reports. Each report gets the
// revision of its write as its resourceVersion. The revision of an empty
// store is 1, as in etcd, because a resourceVersion of 0 means any version to
// a client.
func NewMemory(reports ...*library.IncidentReport) *Memory {
	m := &Memory{reports: make(map[string]*library.IncidentReport, len(reports)), revision: 1}

	for _, report := range reports {
		m.revision++

		stored := report.DeepCopy()
		stored.ResourceVersion = strconv.FormatUint(m.revision, 10)
		m.reports[stored.Name] = stored
	}

	return m
}

// Create implements Store. A dry run returns a copy of the report with no
// resourceVersion, as the dry run of the generic registry of k8s.io/apiserver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/dryrun.go: DryRunnableStorage.Create
func (m *Memory) Create(_ context.Context, report *library.IncidentReport, opts *metav1.CreateOptions) (
	*library.IncidentReport, error) {
	m.lock.Lock()
	defer m.lock.Unlock()

	if stored, ok := m.reports[report.Name]; ok {
		return nil, existsError(stored, report)
	}

	created := report.DeepCopy()
	if opts != nil && dryrun.IsDryRun(opts.DryRun) {
		return created, nil
	}

	m.revision++
	created.ResourceVersion = strconv.FormatUint(m.revision, 10)
	m.reports[created.Name] = created

	return created.DeepCopy(), nil
}

// Get implements Store.
func (m *Memory) Get(_ context.Context, name string, opts *metav1.GetOptions) (*library.IncidentReport, error) {
	m.lock.RLock()
	defer m.lock.RUnlock()

	if opts != nil {
		if err := checkResourceVersion(opts.ResourceVersion, "", 0, m.revision); err != nil {
			return nil, err
		}
	}

	report, ok := m.reports[name]
	if !ok {
		return nil, apierrors.NewNotFound(library.IncidentReportsResource, name)
	}

	return report.DeepCopy(), nil
}

// List implements Store.
func (m *Memory) List(_ context.Context, opts *metainternalversion.ListOptions) (*library.IncidentReportList,
	error) {
	m.lock.RLock()
	defer m.lock.RUnlock()

	if opts == nil {
		opts = &metainternalversion.ListOptions{}
	}

	if err := checkResourceVersion(opts.ResourceVersion, opts.ResourceVersionMatch, opts.Limit,
		m.revision); err != nil {
		return nil, err
	}

	list := &library.IncidentReportList{
		ListMeta: metav1.ListMeta{ResourceVersion: strconv.FormatUint(m.revision, 10)},
		Items:    []library.IncidentReport{},
	}

	for _, name := range slices.Sorted(maps.Keys(m.reports)) {
		if report := m.reports[name]; selects(opts, report) {
			list.Items = append(list.Items, *report.DeepCopy())
		}
	}

	return list, nil
}

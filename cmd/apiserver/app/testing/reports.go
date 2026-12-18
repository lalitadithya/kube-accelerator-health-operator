package testing

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// SeedReports writes reports to the SQLite database at path, as the apiserver stores them, but with no check. The
// reports keep their names, UIDs and creation times. The resourceVersion of each report is the revision of its write,
// from 2 in a new database. An apiserver with --sqlite-path=path then serves them.
func SeedReports(ctx context.Context, path string, reports ...*v1alpha1.IncidentReport) error {
	opts := server.RESTOptions(incidentreport.Resource, sqlite.NewDecorator(path))

	storage, destroy, err := opts.Decorator(opts.StorageConfig, "/"+opts.ResourcePrefix, nil,
		func() runtime.Object { return &v1alpha1.IncidentReport{} }, nil, nil, nil, nil)
	if err != nil {
		return err
	}
	defer destroy()

	for _, report := range reports {
		if err := storage.Create(ctx, "/"+opts.ResourcePrefix+"/"+report.Name, report.DeepCopy(), nil,
			0); err != nil {
			return err
		}
	}

	return nil
}

// Reports reads the IncidentReports of an apiserver through its API, for the specs of their writers.
type Reports struct {
	client *rest.RESTClient
}

// Reports returns a reader of the reports of the apiserver, as a user of env in the group system:masters.
func (s *TestServer) Reports(ctx context.Context, env *testenv.Environment, user string) (*Reports, error) {
	config, err := s.AdminConfig(ctx, env, user)
	if err != nil {
		return nil, err
	}

	client, err := groupClient(config)
	if err != nil {
		return nil, err
	}

	return &Reports{client: client}, nil
}

// Get returns the report with the name. The error is NotFound when the apiserver has no such report.
func (r *Reports) Get(ctx context.Context, name string) (*v1alpha1.IncidentReport, error) {
	report := &v1alpha1.IncidentReport{}
	if err := r.client.Get().Resource("incidentreports").Name(name).Do(ctx).Into(report); err != nil {
		return nil, err
	}

	return report, nil
}

// List returns all the reports, with the resourceVersion of the list.
func (r *Reports) List(ctx context.Context) (*v1alpha1.IncidentReportList, error) {
	list := &v1alpha1.IncidentReportList{}
	if err := r.client.Get().Resource("incidentreports").Do(ctx).Into(list); err != nil {
		return nil, err
	}

	return list, nil
}

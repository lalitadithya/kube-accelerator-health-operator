package testing

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/clock"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
)

// seedTimeout is the timeout of the client of SeedReports.
const seedTimeout = 10 * time.Second

// SeedReports writes reports to the database of MongoDB with no check, as the apiserver with the default retention.
func SeedReports(
	ctx context.Context,
	replicaSet *mongodbtest.Server,
	database string,
	reports ...*incidentv1alpha1.IncidentReport,
) (err error) {
	client, err := mongodb.Connect(ctx, replicaSet.URI, seedTimeout)
	if err != nil {
		return fmt.Errorf("failed to connect to MongoDB: %w", err)
	}

	defer func() {
		if disconnectErr := mongodb.Disconnect(client); disconnectErr != nil {
			err = errors.Join(err, fmt.Errorf("failed to disconnect from MongoDB: %w", disconnectErr))
		}
	}()

	groupOptions := groupcommit.Options{
		MaxWrites: groupcommit.DefaultMaxWrites,
		MaxBytes:  groupcommit.DefaultMaxBytes,
		Timeout:   seedTimeout,
	}

	history := mongodb.History{
		Resource:  incidentreport.Resource,
		Retention: apiserveroptions.DefaultHistoryRetention,
		Clock:     clock.RealClock{},
	}

	decorator := mongodb.NewDecorator(client, database, groupOptions, nil, history)
	opts := server.RESTOptions(incidentreport.Resource, decorator)

	storage, destroy, err := opts.Decorator(
		opts.StorageConfig,
		"/"+opts.ResourcePrefix,
		nil,
		func() runtime.Object { return &incidentv1alpha1.IncidentReport{} },
		nil,
		nil,
		nil,
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to create the storage of the reports: %w", err)
	}
	defer destroy()

	for _, report := range reports {
		key := "/" + opts.ResourcePrefix + "/" + report.Name
		if err := storage.Create(ctx, key, report.DeepCopy(), nil, 0); err != nil {
			return fmt.Errorf("failed to create the report %s: %w", report.Name, err)
		}
	}

	return nil
}

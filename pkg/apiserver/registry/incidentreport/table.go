package incidentreport

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

// swaggerMetadataDescriptions are the descriptions of the metadata fields.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/rest/table.go: swaggerMetadataDescriptions
var swaggerMetadataDescriptions = metav1.ObjectMeta{}.SwaggerDoc()

// stringColumn is the type of a column of strings. Each column of the table
// is a string: kubectl prints the age as the server sends it.
const stringColumn = "string"

// columns are the columns of the table that kubectl prints. kubectl get -o
// wide also prints the columns with the priority 1.
var columns = []metav1.TableColumnDefinition{
	{Name: "Name", Type: stringColumn, Format: "name", Description: swaggerMetadataDescriptions["name"]},
	{Name: "Node", Type: stringColumn, Description: "The node of the impacted entity."},
	{Name: "Agent", Type: stringColumn, Description: "The agent that reported the incident."},
	{Name: "Reason", Type: stringColumn, Description: "The reason of the incident."},
	{Name: "Status", Type: stringColumn, Description: "The status of the incident: CRITICAL, WARNING or RESOLVED."},
	{Name: "Age", Type: stringColumn, Description: swaggerMetadataDescriptions["creationTimestamp"]},
	{Name: "Component", Type: stringColumn, Priority: 1, Description: "The kind and the identifier of the entity."},
	{Name: "Action", Type: stringColumn, Priority: 1, Description: "The recovery action that the agent prefers."},
}

// ConvertToTable implements rest.TableConvertor. It converts a report, or a
// list of reports, to the rows of a table. The table keeps the
// resourceVersion and the continue token of a list. With the option
// noHeaders, the table has no columns.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/rest/table.go: defaultTableConvertor.ConvertToTable
// metrics-server: pkg/api/node.go: nodeMetrics.ConvertToTable
func (r *REST) ConvertToTable(_ context.Context, object runtime.Object, tableOptions runtime.Object) (*metav1.Table,
	error) {
	table := &metav1.Table{}

	switch obj := object.(type) {
	case *v1alpha1.IncidentReport:
		table.ResourceVersion = obj.ResourceVersion
		table.Rows = []metav1.TableRow{r.row(obj)}
	case *v1alpha1.IncidentReportList:
		table.ResourceVersion = obj.ResourceVersion
		table.Continue = obj.Continue
		table.RemainingItemCount = obj.RemainingItemCount
		table.Rows = make([]metav1.TableRow, 0, len(obj.Items))

		for i := range obj.Items {
			table.Rows = append(table.Rows, r.row(&obj.Items[i]))
		}
	default:
		return nil, fmt.Errorf("cannot convert %T to a table of IncidentReports", object)
	}

	if opts, ok := tableOptions.(*metav1.TableOptions); !ok || !opts.NoHeaders {
		table.ColumnDefinitions = slices.Clone(columns)
	}

	return table, nil
}

// row returns the row of report, with a cell for each column. The object of
// the row is the report. The server replaces it with the metadata of the
// report, or with the versioned report, as the client asks.
// metrics-server: pkg/api/table.go: addNodeMetricsToTable
func (r *REST) row(report *v1alpha1.IncidentReport) metav1.TableRow {
	spec := &report.Spec

	action := ""
	if len(spec.RecoveryLadder) > 0 {
		action = spec.RecoveryLadder[0].SuggestedAction
	}

	return metav1.TableRow{
		Cells: []any{report.Name, spec.Impact.Node, spec.Agent, spec.Reason, string(spec.Status),
			r.age(report.CreationTimestamp), component(&spec.Impact), action},
		Object: runtime.RawExtension{Object: report},
	}
}

// age returns the time since timestamp, as kubectl prints an age, such as
// 5m. It reads the clock of the storage, so that the specs can set the time.
// Kubernetes: pkg/printers/internalversion/printers.go: translateTimestampSince
func (r *REST) age(timestamp metav1.Time) string {
	if timestamp.IsZero() {
		return "<unknown>"
	}

	return duration.HumanDuration(r.clock.Since(timestamp.Time))
}

// component returns the kind and the identifier of the entity of impact,
// such as GPU/gpu-1a2b. The gRPC API sets at most one identifier.
func component(impact *v1alpha1.Impact) string {
	id := cmp.Or(impact.ID, impact.Name, impact.Label)

	switch {
	case impact.ComponentKind == "":
		return id
	case id == "":
		return impact.ComponentKind
	default:
		return impact.ComponentKind + "/" + id
	}
}

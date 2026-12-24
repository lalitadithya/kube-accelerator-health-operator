package incidentreport

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// swaggerMetadataDescriptions are the descriptions of the metadata fields.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/rest/table.go: swaggerMetadataDescriptions
var swaggerMetadataDescriptions = metav1.ObjectMeta{}.SwaggerDoc()

// stringColumn is the type of each column of the table: kubectl prints the age as the server sends it.
const stringColumn = "string"

// columns are the columns of the table; kubectl get -o wide also prints the columns of priority 1.
var columns = []metav1.TableColumnDefinition{
	{
		Name:        "Name",
		Type:        stringColumn,
		Format:      "name",
		Description: swaggerMetadataDescriptions["name"],
	},
	{
		Name:        "Node",
		Type:        stringColumn,
		Description: "The node of the call.",
	},
	{
		Name:        "Agent",
		Type:        stringColumn,
		Description: "The agent that reported the incident: its service account.",
	},
	{
		Name:        "Reason",
		Type:        stringColumn,
		Description: "The reason of the incident.",
	},
	{
		Name:        "Status",
		Type:        stringColumn,
		Description: "The status of the incident: CRITICAL, WARNING or RESOLVED.",
	},
	{
		Name:        "Age",
		Type:        stringColumn,
		Description: swaggerMetadataDescriptions["creationTimestamp"],
	},
	{
		Name:        "Component",
		Type:        stringColumn,
		Priority:    1,
		Description: "The kind and the identifier of each entity.",
	},
	{
		Name:        "Action",
		Type:        stringColumn,
		Priority:    1,
		Description: "The recovery action that the agent prefers.",
	},
}

// ConvertToTable implements rest.TableConvertor: it converts a report or a list of reports to a table.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/rest/table.go: defaultTableConvertor.ConvertToTable
// metrics-server: pkg/api/node.go: nodeMetrics.ConvertToTable
func (r *REST) ConvertToTable(_ context.Context, object runtime.Object, _ runtime.Object) (*metav1.Table, error) {
	table := &metav1.Table{ColumnDefinitions: slices.Clone(columns)}

	switch obj := object.(type) {
	case *incidentv1alpha1.IncidentReport:
		table.ResourceVersion = obj.ResourceVersion
		table.Rows = []metav1.TableRow{r.row(obj)}
	case *incidentv1alpha1.IncidentReportList:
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

	return table, nil
}

// row returns the row of report, with a cell for each column, and the report as the object.
// metrics-server: pkg/api/table.go: addNodeMetricsToTable
func (r *REST) row(report *incidentv1alpha1.IncidentReport) metav1.TableRow {
	spec := &report.Spec

	action := ""
	if len(spec.RecoveryLadder) > 0 {
		action = spec.RecoveryLadder[0].Action
	}

	components := make([]string, 0, len(spec.Impacts))
	for i := range spec.Impacts {
		components = append(components, component(&spec.Impacts[i]))
	}

	return metav1.TableRow{
		Cells: []any{
			report.Name,
			spec.Node,
			spec.Agent,
			spec.Reason,
			string(spec.Status),
			r.age(report.CreationTimestamp),
			strings.Join(components, ","),
			action,
		},
		Object: runtime.RawExtension{Object: report},
	}
}

// age returns the time since timestamp in a short form, such as 5m, with the clock of the storage.
// Kubernetes: pkg/printers/internalversion/printers.go: translateTimestampSince
func (r *REST) age(timestamp metav1.Time) string {
	return duration.HumanDuration(r.clock.Since(timestamp.Time))
}

// component returns the kind and the identifier of the entity of impact, such as gpu/gpu-1a2b.
func component(impact *incidentv1alpha1.ReportImpact) string {
	id := cmp.Or(impact.ID, impact.Name, impact.Label)
	if id == "" {
		return impact.ComponentKind
	}

	return impact.ComponentKind + "/" + id
}

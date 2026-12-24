package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	authuser "k8s.io/apiserver/pkg/authentication/user"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcaudit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// chartValues is the values file of the chart, with the audit policy of the apiserver.
var chartValues = filepath.Join("..", "..", "..", "deploy", "kube-accelerator-health-operator", "values.yaml")

// chartAuditPolicy writes the rules and then the audit policy of the values of the chart to a file, and returns it.
func chartAuditPolicy(rules ...auditv1.PolicyRule) string {
	GinkgoHelper()

	data, err := os.ReadFile(chartValues)
	Expect(err).NotTo(HaveOccurred())

	var values struct {
		APIServer struct {
			Audit struct {
				Policy auditv1.Policy `json:"policy"`
			} `json:"audit"`
		} `json:"apiserver"`
	}
	Expect(yaml.Unmarshal(data, &values)).To(Succeed())

	policy := values.APIServer.Audit.Policy
	policy.APIVersion = auditv1.SchemeGroupVersion.String()
	policy.Kind = "Policy"
	policy.Rules = append(rules, policy.Rules...)

	data, err = yaml.Marshal(policy)
	Expect(err).NotTo(HaveOccurred())

	file := filepath.Join(GinkgoT().TempDir(), "audit-policy.yaml")
	Expect(os.WriteFile(file, data, 0o600)).To(Succeed())

	return file
}

// auditFlags returns the flags of the audit policy of policyFile and of a new audit log file, and the log file.
func auditFlags(policyFile string) ([]string, string) {
	logFile := filepath.Join(GinkgoT().TempDir(), "audit.log")

	return []string{"--audit-policy-file=" + policyFile, "--audit-log-path=" + logFile}, logFile
}

// auditEvents returns the audit events of the log file: one JSON line for each event.
func auditEvents(logFile string) ([]auditv1.Event, error) {
	data, err := os.ReadFile(logFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the audit log: %w", err)
	}

	var events []auditv1.Event

	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		event := auditv1.Event{}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			return nil, fmt.Errorf("failed to decode the audit event %q: %w", line, err)
		}

		events = append(events, event)
	}

	return events, nil
}

// eventsOf waits until the audit log file has events that match, and returns them.
func eventsOf(ctx context.Context, logFile string, match func(auditv1.Event) bool) []auditv1.Event {
	GinkgoHelper()

	var matched []auditv1.Event

	matchedEvents := func(g Gomega) {
		events, err := auditEvents(logFile)
		g.Expect(err).NotTo(HaveOccurred())

		matched = nil

		for _, event := range events {
			if match(event) {
				matched = append(matched, event)
			}
		}

		g.Expect(matched).NotTo(BeEmpty())
	}

	Eventually(ctx, matchedEvents).
		WithTimeout(eventuallyTimeout).
		WithPolling(pollingInterval).
		Should(Succeed())

	return matched
}

// auditedReport sends the incident in one call with its own user agent, and returns the one audit event of the call.
func auditedReport(
	ctx context.Context,
	full *fullServer,
	logFile string,
	token bearer,
	metadataNode string,
	incident *incidentv1.Incident,
	code codes.Code,
) auditv1.Event {
	GinkgoHelper()

	userAgent := "audit-" + utilrand.String(8)

	caller := *full
	caller.incidents = incidentsClientOf(full.server.GRPCAddress, full.server.CA, grpc.WithUserAgent(userAgent))
	Expect(caller.reportAs(ctx, token, metadataNode, incident)).To(haveCode(code))

	events := eventsOf(ctx, logFile, func(event auditv1.Event) bool {
		return strings.HasPrefix(event.UserAgent, userAgent)
	})
	Expect(events).To(HaveLen(1), "one event for each call")

	return events[0]
}

// usernameOf returns the username of the service account of the agent namespace/name.
func usernameOf(agent string) string {
	return "system:serviceaccount:" + strings.Replace(agent, "/", ":", 1)
}

// incidentRef returns the reference of an audit event to the Incident of the node, in the API group of the CRDs.
func incidentRef(nodeName string) *auditv1.ObjectReference {
	return &auditv1.ObjectReference{
		Resource:   "incidents",
		Name:       nodeName,
		APIGroup:   incidentv1alpha1.GroupVersion.Group,
		APIVersion: incidentv1alpha1.GroupVersion.Version,
	}
}

// The audit of the calls of the incident gRPC API in the CRD mode, with the policy of the chart.
var _ = Describe("The audit of the incident gRPC API", Ordered, ContinueOnFailure, func() {
	var (
		full     *fullServer
		logFile  string
		bodyNode *corev1.Node
	)

	BeforeAll(func(ctx SpecContext) {
		bodyNode = newNode(ctx)

		bodyRule := auditv1.PolicyRule{
			Level: auditv1.LevelRequest,
			Verbs: []string{"report"},
			Resources: []auditv1.GroupResources{{
				Group:         incidentv1alpha1.GroupVersion.Group,
				Resources:     []string{"incidents"},
				ResourceNames: []string{bodyNode.Name},
			}},
		}

		var flags []string

		flags, logFile = auditFlags(chartAuditPolicy(bodyRule))
		full = startFullServer(ctx, apiservertesting.Options{}, flags...)
	})

	It("writes the event of an allowed call at the level Metadata, with no body: the user and the groups, the node, "+
		"the code 200, the agent, the subresource that allows the call, and the decision allow",
		func(ctx SpecContext) {
			node := newNode(ctx)
			token, agent := callerToken(ctx, apiservertesting.ReporterAllRole, node)

			event := auditedReport(ctx, full, logFile, token, "", nodeFailure(node.Name), codes.OK)
			Expect(event).To(And(
				HaveField("Level", auditv1.LevelMetadata),
				HaveField("Stage", auditv1.StageResponseComplete),
				HaveField("Verb", "report"),
				HaveField("RequestURI", incidentv1.IncidentServiceV1_Report_FullMethodName),
				HaveField("AuditID", Not(BeEmpty())),
				HaveField("User.Username", usernameOf(agent)),
				HaveField("User.Groups", ContainElements(
					"system:serviceaccounts",
					"system:serviceaccounts:default",
					authuser.AllAuthenticated,
				)),
				HaveField("SourceIPs", Equal([]string{"127.0.0.1"})),
				HaveField("ObjectRef", Equal(incidentRef(node.Name))),
				HaveField("ResponseStatus.Code", BeEquivalentTo(200)),
				HaveField("Annotations", Equal(map[string]string{
					grpcaudit.AgentAnnotation:       agent,
					grpcaudit.SubresourceAnnotation: "self-all",
					grpcaudit.DecisionAnnotation:    grpcaudit.DecisionAllow,
				})),
				HaveField("RequestObject", BeNil()),
				HaveField("ResponseObject", BeNil()),
			))
			Expect(event.StageTimestamp.Time).NotTo(BeTemporally("<", event.RequestReceivedTimestamp.Time))
		},
	)

	It("writes the event of a call that the authorization refuses: the user, the node of the call, the code 403 "+
		"with the reason PermissionDenied and the message, the agent, and the decision forbid",
		func(ctx SpecContext) {
			own := newNode(ctx)
			other := newNode(ctx)
			token, agent := callerToken(ctx, apiservertesting.ReporterAllRole, own)

			event := auditedReport(ctx, full, logFile, token, other.Name, nodeFailure(other.Name), codes.PermissionDenied)
			Expect(event).To(And(
				HaveField("Level", auditv1.LevelMetadata),
				HaveField("User.Username", usernameOf(agent)),
				HaveField("ObjectRef", Equal(incidentRef(other.Name))),
				HaveField("ResponseStatus.Code", BeEquivalentTo(403)),
				HaveField("ResponseStatus.Status", "Failure"),
				HaveField("ResponseStatus.Reason", BeEquivalentTo("PermissionDenied")),
				HaveField("ResponseStatus.Message", ContainSubstring("may report only for the node %q of its token", own.Name)),
				HaveField("Annotations", Equal(map[string]string{
					grpcaudit.AgentAnnotation:    agent,
					grpcaudit.DecisionAnnotation: grpcaudit.DecisionForbid,
				})),
			))
		},
	)

	It("writes the decision forbid for a CRITICAL call of a caller with only reporter-incidents-info: the "+
		"authorization allows self-info, then the validation refuses the call with the code 403",
		func(ctx SpecContext) {
			node := newNode(ctx)
			token, agent := callerToken(ctx, apiservertesting.ReporterInfoRole, node)

			event := auditedReport(ctx, full, logFile, token, "", nodeFailure(node.Name), codes.PermissionDenied)
			Expect(event).To(And(
				HaveField("ObjectRef", Equal(incidentRef(node.Name))),
				HaveField("ResponseStatus.Code", BeEquivalentTo(403)),
				HaveField("ResponseStatus.Message", ContainSubstring("allows only INFO incidents")),
				HaveField("Annotations", Equal(map[string]string{
					grpcaudit.AgentAnnotation:       agent,
					grpcaudit.SubresourceAnnotation: "self-info",
					grpcaudit.DecisionAnnotation:    grpcaudit.DecisionForbid,
				})),
			))
		},
	)

	It("writes the event of a call with no token: no user, no node, the code 401 with the reason Unauthenticated, "+
		"and no annotation",
		func(ctx SpecContext) {
			node := newNode(ctx)

			event := auditedReport(ctx, full, logFile, "", "", nodeFailure(node.Name), codes.Unauthenticated)
			Expect(event).To(And(
				HaveField("Level", auditv1.LevelMetadata),
				HaveField("Verb", "report"),
				HaveField("User.Username", BeEmpty()),
				HaveField("User.Groups", BeEmpty()),
				HaveField("ObjectRef", Equal(incidentRef(""))),
				HaveField("ResponseStatus.Code", BeEquivalentTo(401)),
				HaveField("ResponseStatus.Reason", BeEquivalentTo("Unauthenticated")),
				HaveField("Annotations", BeEmpty()),
			))
		},
	)

	It("writes the request of a call as JSON at the level Request of a policy rule for the name of its node",
		func(ctx SpecContext) {
			token, _ := callerToken(ctx, apiservertesting.ReporterAllRole, bodyNode)

			event := auditedReport(ctx, full, logFile, token, "", nodeFailure(bodyNode.Name), codes.OK)
			Expect(event.Level).To(Equal(auditv1.LevelRequest))
			Expect(event.RequestObject).NotTo(BeNil())
			Expect(string(event.RequestObject.Raw)).To(ContainSubstring(`"reason":"DeviceFellOffBus"`))
			Expect(event.ResponseObject).To(BeNil())
		},
	)
})

// The audit of the API of the Incidents in the MongoDB mode, with the policy of the chart.
var _ = Describe("The audit of the API of the MongoDB mode", func() {
	It("writes the event of each request of the API at the level of the chart policy: a write with its body, as the "+
		"user that impersonates the apiserver, and a read with its metadata",
		func(ctx SpecContext) {
			flags, logFile := auditFlags(chartAuditPolicy())
			testServer, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{MongoDB: replicaSet},
				flags...,
			)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(testServer.Stop)

			const user = "apiserver-audit-admin"

			config, err := testServer.AdminConfig(ctx, env, user)
			Expect(err).NotTo(HaveOccurred())

			name := "audit-" + utilrand.String(6)
			createIncident(ctx, apiServerClient(config), name)
			Expect(incidentsClient(config).Get(ctx, client.ObjectKey{Name: name}, &incidentv1alpha1.Incident{})).To(Succeed())

			ref := &auditv1.ObjectReference{
				Resource:   "incidents",
				Name:       name,
				APIGroup:   incidentv1alpha1.APIGroupName,
				APIVersion: incidentv1alpha1.APIGroupVersion.Version,
			}

			events := eventsOf(ctx, logFile, func(event auditv1.Event) bool {
				return event.ObjectRef != nil && event.ObjectRef.Name == name && event.Verb == "get"
			})
			Expect(events).To(ConsistOf(And(
				HaveField("Level", auditv1.LevelMetadata),
				HaveField("Stage", auditv1.StageResponseComplete),
				HaveField("User.Username", user),
				HaveField("ObjectRef", Equal(ref)),
				HaveField("ResponseStatus.Code", BeEquivalentTo(200)),
				HaveField("RequestObject", BeNil()),
			)))

			events = eventsOf(ctx, logFile, func(event auditv1.Event) bool {
				return event.ObjectRef != nil && event.ObjectRef.Name == name && event.Verb == "create"
			})
			Expect(events).To(ConsistOf(And(
				HaveField("Level", auditv1.LevelRequest),
				HaveField("Stage", auditv1.StageResponseComplete),
				HaveField("User.Username", user),
				HaveField("ImpersonatedUser.Username", authuser.APIServerUser),
				HaveField("ObjectRef", Equal(ref)),
				HaveField("ResponseStatus.Code", BeEquivalentTo(201)),
				HaveField("RequestObject.Raw", ContainSubstring(`"name":"`+name+`"`)),
			)))
		},
	)
})

// The folder of the audit file of the apiserver, which holds the audit files of each apiserver pod of the node.
var _ = Describe("The audit folder of the apiserver", func() {
	It("loses at the start of the apiserver its audit files that are older than the max age, also the files of "+
		"deleted pods and the compressed files of the rotation, and keeps each other file",
		func(ctx SpecContext) {
			dir := GinkgoT().TempDir()
			oldTime := time.Now().AddDate(0, 0, -31)

			for _, name := range []string{
				"deleted-pod.log",
				"deleted-pod-2026-11-20T10-00-00.000.log",
				"deleted-pod-2026-11-20T10-00-00.000.log.gz",
				"notes.txt",
				"archive.log.gz",
				"running-pod.log",
			} {
				file := filepath.Join(dir, name)
				Expect(os.WriteFile(file, []byte("{}\n"), 0o600)).To(Succeed())

				if name != "running-pod.log" {
					Expect(os.Chtimes(file, oldTime, oldTime)).To(Succeed())
				}
			}

			folder := filepath.Join(dir, "folder.log")
			Expect(os.Mkdir(folder, 0o700)).To(Succeed())
			Expect(os.Chtimes(folder, oldTime, oldTime)).To(Succeed())

			testServer, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{},
				"--audit-policy-file="+chartAuditPolicy(),
				"--audit-log-path="+filepath.Join(dir, "new-pod.log"),
				"--audit-log-maxage=30",
			)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(testServer.Stop)

			files, err := os.ReadDir(dir)
			Expect(err).NotTo(HaveOccurred())

			var names []string
			for _, file := range files {
				names = append(names, file.Name())
			}

			Expect(names).To(ConsistOf(
				"new-pod.lock",
				"new-pod.log",
				"running-pod.log",
				"notes.txt",
				"archive.log.gz",
				"folder.log",
			))
		},
	)
})

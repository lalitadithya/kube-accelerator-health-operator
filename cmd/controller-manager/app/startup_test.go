package app_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// withFlags returns the flags of a start that needs no other input.
func withFlags(flags ...string) func(context.Context) []string {
	return func(context.Context) []string { return flags }
}

// withDeviceKinds writes a DeviceConfiguration with the YAML kinds to a file, and returns the flags of a start with it.
func withDeviceKinds(kinds string) func(context.Context) []string {
	return func(context.Context) []string {
		path := filepath.Join(GinkgoT().TempDir(), "devices.yaml")
		content := "apiVersion: accelerator-health.node.x-k8s.io/v1alpha1\n" +
			"kind: DeviceConfiguration\nspec:\n  kinds: " + kinds + "\n"
		Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

		return []string{"--controllers=incident", "--device-config=" + path}
	}
}

// withReadiness writes a ReadinessConfiguration with the YAML criteria to a file, and returns the flags of a start.
func withReadiness(criteria string) func(context.Context) []string {
	return func(context.Context) []string {
		path := filepath.Join(GinkgoT().TempDir(), "readiness.yaml")
		content := "apiVersion: accelerator-health.node.x-k8s.io/v1alpha1\n" +
			"kind: ReadinessConfiguration\nspec:\n  criteria: " + criteria + "\n"
		Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

		return []string{
			"--controllers=newnode",
			"--readiness-config=" + path,
		}
	}
}

// writePodFile writes a pod file with content, and returns its path.
func writePodFile(content string) string {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "pod.yaml")
	Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

	return path
}

// withLogCollectorPod writes a pod file with content, and returns the flags of a start of the logcollector with it.
func withLogCollectorPod(content string) func(context.Context) []string {
	return func(context.Context) []string {
		return []string{
			"--controllers=quarantine,logcollector",
			"--log-collector-pod-file=" + writePodFile(content),
			"--log-collector-namespace=" + metav1.NamespaceDefault,
		}
	}
}

// jobTestFile is the YAML of the ValidationTest dcgm-diag-test: its verbs add lines to the test and to its pod spec.
const jobTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: dcgm-diag-test
spec:
  %s
  template:
    apiVersion: batch/v1
    kind: Job
    spec:
      template:
        spec:
          %s
          containers:
          - name: test
            image: busybox
  successCondition:
    type: Complete
    status: "True"
  failureCondition:
    type: Failed
    status: "True"
`

// noOutcomeTestFile is the YAML of the ValidationTest dcgm-diag-test, a Job with no condition of its outcome.
const noOutcomeTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: dcgm-diag-test
spec:
  template:
    apiVersion: batch/v1
    kind: Job
    spec:
      template:
        spec:
          containers:
          - name: test
            image: busybox
`

// podTestFile is the YAML of the ValidationTest preflight-check, whose Pod template only a Preflight rule runs.
const podTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: preflight-check
spec:
  template:
    apiVersion: v1
    kind: Pod
    spec:
      containers:
      - name: check
        image: busybox
`

// badLabelTestFile is the YAML of the ValidationTest nccl-all-reduce, whose runner template has a label with spaces.
const badLabelTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: nccl-all-reduce
spec:
  template:
    apiVersion: nvcre.nvidia.com/v1alpha1
    kind: Certification
    metadata:
      labels:
        app.kubernetes.io/name: nccl all reduce
  nodesPath: spec.target.nodeNames
  successCondition:
    type: Succeeded
    status: "True"
  failureCondition:
    type: Failed
    status: "True"
`

// withTests writes each test file to a folder of its own, as a mounted ConfigMap, and returns the flags of a start.
func withTests(files ...string) func(context.Context) []string {
	return func(context.Context) []string {
		var dirs []string

		for _, content := range files {
			dir := GinkgoT().TempDir()
			Expect(os.WriteFile(filepath.Join(dir, "test.yaml"), []byte(content), 0o600)).To(Succeed())
			dirs = append(dirs, dir)
		}

		return []string{"--controllers=incident", "--validation-test-dirs=" + strings.Join(dirs, ",")}
	}
}

// withAbsentTest creates the PipelinePolicy start-absent-test, whose revalidation names a test of no file.
func withAbsentTest(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-absent-test"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "revalidate",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Revalidation: &incidentv1alpha1.RevalidationSection{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}},
				},
			}},
		},
	})

	return []string{"--controllers=incident"}
}

// withSkippedTest creates the PipelinePolicy start-skipped-test, whose revalidation names a test that needs two nodes.
func withSkippedTest(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-skipped-test"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "revalidate",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Revalidation: &incidentv1alpha1.RevalidationSection{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}},
				},
			}},
		},
	})

	pairTest := fmt.Sprintf(
		jobTestFile,
		"supportsBatchingNodes: true\n  minimumNodesPerBatch: 2\n  batchFailurePolicy: Ignore",
		"",
	)

	return withTests(pairTest)(ctx)
}

// withPodRevalidation creates the PipelinePolicy start-pod-revalidation, whose revalidation names a Pod-template test.
func withPodRevalidation(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-pod-revalidation"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "revalidate",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Revalidation: &incidentv1alpha1.RevalidationSection{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: "preflight-check"}},
				},
			}},
		},
	})

	return withTests(podTestFile)(ctx)
}

// withPodLifecycleRules creates the LifecyclePolicy start-pod-lifecycle: a NewNode and a Postflight rule of a Pod test.
func withPodLifecycleRules(ctx context.Context) []string {
	podTest := []incidentv1alpha1.ValidationTestReference{{Name: "preflight-check"}}

	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-pod-lifecycle"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{
				{
					Name:    "new-nodes",
					Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: "true"}},
					},
					Tests: podTest,
				},
				{
					Name:    "failed-jobs",
					Trigger: incidentv1alpha1.LifecycleTriggerPostflight,
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindPod, Expression: "true"}},
					},
					Tests: podTest,
				},
			},
		},
	})

	return withTests(podTestFile)(ctx)
}

// withBrokenPolicy creates the PipelinePolicy start-broken, whose rule broken does not compile, until the spec ends.
func withBrokenPolicy(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-broken"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "broken",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type ==",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: true, Cordon: &incidentv1alpha1.Cordon{}},
			}},
		},
	})

	return []string{"--controllers=incident"}
}

// withDevicePodsPolicy creates the PipelinePolicy start-device-pods, whose drain moves only the pods with a device.
func withDevicePodsPolicy(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-device-pods"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "gpus",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: "true"}},
				},
				Drain: &incidentv1alpha1.DrainSection{
					Enabled: true,
					Policies: []incidentv1alpha1.PodPolicy{{
						Mode:                     incidentv1alpha1.DrainModeEvict,
						OnlyPodRequestingDevices: true,
					}},
				},
			}},
		},
	})

	return []string{"--controllers=quarantine,drainer", "--drain-request-namespace=" + metav1.NamespaceDefault}
}

// withBrokenGang creates the LifecyclePolicy start-broken-gang, whose minCountExpr does not compile, for the spec.
func withBrokenGang(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-broken-gang"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:    "gangs",
				Trigger: incidentv1alpha1.LifecycleTriggerPreflight,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindPod, Expression: "true"}},
				},
				Tests: []incidentv1alpha1.ValidationTestReference{{Name: "nccl-allreduce"}},
				GangDiscovery: &incidentv1alpha1.GangDiscovery{
					Type:           incidentv1alpha1.GangDiscoveryPodGroup,
					Timeout:        metav1.Duration{Duration: 10 * time.Minute},
					Name:           "volcano",
					AnnotationKeys: []string{"scheduling.k8s.io/group-name"},
					PodGroupGVR: &incidentv1alpha1.GroupVersionResource{
						Group:    "scheduling.volcano.sh",
						Version:  "v1beta1",
						Resource: "podgroups",
					},
					MinCountExpr: "podGroup.spec.minMember +",
				},
			}},
		},
	})

	return []string{"--controllers=preflight"}
}

// withNewNodeRule creates the LifecyclePolicy start-new-nodes, whose NewNode rule has groupBy and a test of no file.
func withNewNodeRule(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-new-nodes"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:    "racks",
				Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
				GroupBy: "example.com/rack",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindNode,
						Expression: "quantity(node.metadata.labels['nvidia.com/gpu.count']) > 0",
					}},
				},
				Tests: []incidentv1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}},
			}},
		},
	})

	return []string{"--controllers=newnode"}
}

// withManagedFieldsRule creates the LifecyclePolicy start-managed-fields, whose NewNode rule reads the managed fields.
func withManagedFieldsRule(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-managed-fields"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:    "kubelet-nodes",
				Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindNode,
						Expression: "node.metadata.managedFields.exists(f, f.manager == 'kubelet')",
					}},
				},
				Tests: []incidentv1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}},
			}},
		},
	})

	return []string{
		"--controllers=newnode",
		"--new-node-gate-taint=example.com/new-node:NoSchedule",
	}
}

// The start of the controller-manager, which stops on a flag or an input that it cannot use.
var _ = Describe("The start of the controller-manager", func() {
	DescribeTable("ends with the exit code 1, and the error names the flag or the input that is not valid",
		func(ctx SpecContext, flags func(context.Context) []string, messages []string) {
			args := append(
				[]string{
					"--kubeconfig=" + kubeconfig,
					"--leader-elect=false",
					"--use-service-account-credentials=false",
					"--metrics-bind-address=0",
					"--health-probe-bind-address=0",
				},
				flags(ctx)...,
			)

			session, err := gexec.Start(exec.Command(binary, args...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())

			Eventually(session).
				WithTimeout(time.Minute).
				Should(gexec.Exit(1))

			for _, message := range messages {
				Expect(string(session.Err.Contents())).To(ContainSubstring(message))
			}
		},
		Entry(
			"an unknown controller in --controllers",
			withFlags("--controllers=incident,scheduler"),
			[]string{"--controllers:", "scheduler", "is not a controller"},
		),
		Entry("--controllers that runs no controller", withFlags("--controllers=-incident"), []string{"runs no controller"}),
		Entry(
			"--controllers that runs the drainer, the log collector or the remediation with no quarantine controller",
			withFlags("--controllers=*,-quarantine"),
			[]string{
				"--controllers: the drainer controller needs the quarantine controller",
				"--controllers: the logcollector controller needs the quarantine controller",
				"--controllers: the remediation controller needs the quarantine controller",
			},
		),
		Entry(
			"--incidents-from-apiserver with no route to the apiserver",
			withFlags("--controllers=incident", "--incidents-from-apiserver"),
			[]string{
				"--apiserver-url is required with --incidents-from-apiserver",
				"--apiserver-ca-file is required with --incidents-from-apiserver",
			},
		),
		Entry(
			"an --incident-ttl of less than 1m",
			withFlags("--controllers=incident", "--incident-ttl=59s"),
			[]string{"--incident-ttl must be at least 1m0s, got 59s"},
		),
		Entry(
			"a --drainer-eviction-timeout or a --drainer-not-ready-timeout that is not positive",
			withFlags("--controllers=incident", "--drainer-eviction-timeout=0s", "--drainer-not-ready-timeout=-1m"),
			[]string{
				"--drainer-eviction-timeout must be positive, got 0s",
				"--drainer-not-ready-timeout must be positive, got -1m0s",
			},
		),
		Entry(
			"a negative limit of the Normal Events, and a QPS of a controller under the sum of its Event limits",
			withFlags("--controllers=incident", "--quarantine-normal-event-qps=-1", "--drainer-qps=7"),
			[]string{
				"--quarantine-normal-event-qps must not be negative, got -1",
				"--drainer-qps must be at least the Event limit 10, got 7",
			},
		),
		Entry(
			"an action twice in --remediation-action-priority",
			withFlags("--controllers=remediation", "--remediation-action-priority=REBOOT,COMPONENT_RESET,REBOOT"),
			[]string{"--remediation-action-priority must list each action once, with no empty action"},
		),
		Entry(
			"a device kind of --device-config with letters that are not lowercase",
			withDeviceKinds(`{GPU_UUID: {devices: [{resourceNames: [nvidia.com/gpu]}]}}`),
			[]string{"GPU_UUID", "must have lowercase letters only, such as gpu"},
		),
		Entry(
			"a field of --log-collector-pod-file that a v1 Pod does not have",
			withLogCollectorPod("apiVersion: v1\nkind: Pod\nspec:\n  containerz: []\n"),
			[]string{"failed to load the log collector pod", "strict decoding error: unknown field", "spec.containerz"},
		),
		Entry(
			"a PipelinePolicy whose rule does not compile",
			withBrokenPolicy,
			[]string{
				"failed to compile the PipelinePolicies",
				"start-broken/broken",
				"failed to compile match.all[0].expression: invalid rule expression",
			},
		),
		Entry(
			"a drain rule with onlyPodRequestingDevices, and no device kind in --device-config",
			withDevicePodsPolicy,
			[]string{
				"start-device-pods/gpus",
				"podPolicies[0]: onlyPodRequestingDevices needs at least one device kind, and --device-config has none",
			},
		),
		Entry(
			"two ValidationTests with one name, in two ConfigMaps",
			withTests(fmt.Sprintf(jobTestFile, "", ""), fmt.Sprintf(jobTestFile, "retries: 1", "")),
			[]string{"failed to load the ValidationTests", "both have the ValidationTest dcgm-diag-test"},
		),
		Entry(
			"a field that a ValidationTest does not have",
			withTests(fmt.Sprintf(jobTestFile, "retriez: 1", "")),
			[]string{"failed to decode the ValidationTest file", "strict decoding error: unknown field", "spec.retriez"},
		),
		Entry(
			"a field that the Job of a ValidationTest does not have",
			withTests(fmt.Sprintf(jobTestFile, "", "containerz: []")),
			[]string{
				"failed to validate the ValidationTest dcgm-diag-test",
				"strict decoding error: unknown field",
				"spec.template.spec.containerz",
			},
		),
		Entry(
			"a ValidationTest with a timeout under 1s",
			withTests(fmt.Sprintf(jobTestFile, "timeout: 500ms", "")),
			[]string{"failed to validate the ValidationTest dcgm-diag-test", "spec.timeout", "must be at least 1s"},
		),
		Entry(
			"a ValidationTest with the template of a Job and no successCondition or failureCondition",
			withTests(noOutcomeTestFile),
			[]string{
				"failed to validate the ValidationTest dcgm-diag-test",
				"the template of a Job or a test runner needs successCondition and failureCondition",
			},
		),
		Entry(
			"a ValidationTest with the template of a Pod and a passIf",
			withTests(podTestFile+"  passIf: status.passed\n"),
			[]string{
				"failed to validate the ValidationTest preflight-check",
				"a Pod runs only as a preflight check, with no nodesPath, successCondition, failureCondition or passIf",
			},
		),
		Entry(
			"a label of the template of a ValidationTest that the API server refuses",
			withTests(badLabelTestFile),
			[]string{
				"failed to validate the ValidationTest nccl-all-reduce",
				"test.yaml",
				"spec.template.metadata.labels",
				"nccl all reduce",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest of no file",
			withAbsentTest,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"start-absent-test/revalidate",
				"the ValidationTest dcgm-diag-test, which no test file has",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest that needs two nodes, and that one node skips",
			withSkippedTest,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule start-skipped-test/revalidate names the ValidationTest dcgm-diag-test, which " +
					"needs 2 nodes in a run and skips one node with the batchFailurePolicy Ignore",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest with a Pod template, which only a Preflight rule runs",
			withPodRevalidation,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule start-pod-revalidation/revalidate names the ValidationTest preflight-check, " +
					"whose Pod template runs only in a Preflight rule",
			},
		),
		Entry(
			"a NewNode rule and a Postflight rule that name a ValidationTest with a Pod template",
			withPodLifecycleRules,
			[]string{
				"failed to check the tests of the LifecyclePolicies",
				"the NewNode rule start-pod-lifecycle/new-nodes names the ValidationTest preflight-check, whose Pod " +
					"template runs only in a Preflight rule",
				"the Postflight rule start-pod-lifecycle/failed-jobs names the ValidationTest preflight-check, whose Pod " +
					"template runs only in a Preflight rule",
			},
		),
		Entry(
			"a NewNode rule that names a ValidationTest of no file and groups the nodes, with no gate taint and no batch period",
			withNewNodeRule,
			[]string{
				"failed to set up controller newnode",
				"failed to check the NewNode rules",
				"the NewNode rule start-new-nodes/racks names the ValidationTest dcgm-diag-test, which no test file has",
				"the NewNode rule start-new-nodes/racks needs the gate taint of the new nodes (--new-node-gate-taint)",
				"the NewNode rule start-new-nodes/racks groups the new nodes by the label example.com/rack, and needs a " +
					"batch period (--new-node-batch-period)",
			},
		),
		Entry(
			"a NewNode rule that reads the managed fields, which the cache never keeps",
			withManagedFieldsRule,
			[]string{
				"failed to check the NewNode rules",
				"the NewNode rule start-managed-fields/kubelet-nodes reads node.metadata.managedFields, a field outside the cache",
			},
		),
		Entry(
			"a gate taint with the effect PreferNoSchedule",
			withFlags("--controllers=newnode", "--new-node-gate-taint=example.com/new-node=true:PreferNoSchedule"),
			[]string{
				`invalid argument "example.com/new-node=true:PreferNoSchedule" for "--new-node-gate-taint" flag`,
				"invalid taint effect: PreferNoSchedule",
			},
		),
		Entry(
			"a gate taint with no effect",
			withFlags("--controllers=newnode", "--new-node-gate-taint=example.com/new-node"),
			[]string{
				`invalid argument "example.com/new-node" for "--new-node-gate-taint" flag`,
				"invalid taint spec: example.com/new-node",
			},
		),
		Entry(
			"a batch period over 1h",
			withFlags("--controllers=newnode", "--new-node-batch-period=61m"),
			[]string{"--new-node-batch-period must be from 0s to 1h0m0s, got 1h1m0s"},
		),
		Entry(
			"a field that a readiness criterion does not have",
			withReadiness(`[{name: gpu-allocatable, expresion: "true"}]`),
			[]string{
				"failed to load the readiness criteria",
				"strict decoding error: unknown field",
				"spec.criteria[0].expresion",
			},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/syntax error
		Entry(
			"two readiness criteria with one name, and a readiness criterion that does not compile",
			withReadiness(`[{name: gpu, expression: "true"}, {name: gpu, expression: "true"}, `+
				`{name: broken, expression: "resourceSlices.exists(s,"}]`),
			[]string{
				"failed to load the readiness criteria",
				"two criteria have the name gpu",
				"failed to compile the criterion broken",
			},
		),
		Entry(
			"a gang discovery whose minCountExpr does not compile",
			withBrokenGang,
			[]string{
				"failed to create controller preflight",
				"start-broken-gang/gangs",
				`failed to compile minCountExpr "podGroup.spec.minMember +"`,
			},
		),
	)
})

package app_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// withFlags returns the flags of a start that needs no other input.
func withFlags(flags ...string) func(context.Context) []string {
	return func(context.Context) []string { return flags }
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

// withPodFile returns the flags of a start of the log collection with a pod file of content, which it writes then.
func withPodFile(content string) func(context.Context) []string {
	return func(context.Context) []string {
		return []string{"--controllers=quarantine,logcollector", "--log-collector-pod-file=" + writePodFile(content)}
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

// pluginTestFile is the YAML of the ValidationTest collective-test, which needs a plugin, so the controller cannot run it.
const pluginTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: collective-test
spec:
  plugin: gpu.example.com
`

// batchTestFile is a runner test of a name and a node count in a run, on DrainRequest: a namespaced kind of the suite.
const batchTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: %s
spec:
  supportsBatchingNodes: true
  minimumNodesPerBatch: %d
  nodesPath: spec.nodes
  template:
    apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: DrainRequest
    spec: {}
  successCondition:
    type: Succeeded
    status: "True"
  failureCondition:
    type: Failed
    status: "True"
`

// testDirsFlag writes each test file to a folder of its own, as a mounted ConfigMap, and returns the flag of the folders.
func testDirsFlag(files ...string) string {
	GinkgoHelper()

	var dirs []string

	for _, content := range files {
		dir := GinkgoT().TempDir()
		Expect(os.WriteFile(filepath.Join(dir, "test.yaml"), []byte(content), 0o600)).To(Succeed())
		dirs = append(dirs, dir)
	}

	return "--validation-test-dirs=" + strings.Join(dirs, ",")
}

// withTests writes each test file to a folder of its own, as a mounted ConfigMap, and returns the flags of a start.
func withTests(files ...string) func(context.Context) []string {
	return func(context.Context) []string {
		return []string{"--controllers=incident", testDirsFlag(files...)}
	}
}

// revalidationPolicy creates the PipelinePolicy name, whose rule revalidate names the test, until the spec ends.
func revalidationPolicy(ctx context.Context, name, test string) {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "revalidate",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Revalidation: &incidentv1alpha1.RevalidationPolicy{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: test}},
				},
			}},
		},
	})
}

// withPluginRevalidation creates a PipelinePolicy whose revalidation names a test that the controller cannot run.
func withPluginRevalidation(ctx context.Context) []string {
	revalidationPolicy(ctx, "start-plugin-revalidation", "collective-test")

	return withTests(pluginTestFile)(ctx)
}

// withBatchRevalidation creates a PipelinePolicy whose revalidation names a test that needs two nodes in a run.
func withBatchRevalidation(ctx context.Context) []string {
	revalidationPolicy(ctx, "start-batch-revalidation", "batch-runner")

	return withTests(fmt.Sprintf(batchTestFile, "batch-runner", 2))(ctx)
}

// newNodeRule returns the NewNode rule name for each node, which names the test.
func newNodeRule(name, test string) incidentv1alpha1.LifecycleRule {
	return incidentv1alpha1.LifecycleRule{
		Name:    name,
		Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: "true"}},
		},
		Tests: []incidentv1alpha1.ValidationTestReference{{Name: test}},
	}
}

// withUnrunnableNewNodeTests creates NewNode rules that name a plugin test, and a test of two nodes with no batch.
func withUnrunnableNewNodeTests(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-new-node-tests"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{
				newNodeRule("plugin", "collective-test"),
				newNodeRule("pairs", "batch-runner"),
			},
		},
	})

	return []string{
		"--controllers=newnode",
		"--new-node-gate-taint=example.com/new-node:NoSchedule",
		testDirsFlag(pluginTestFile, fmt.Sprintf(batchTestFile, "batch-runner", 2)),
	}
}

// withLargeBatchTest creates a NewNode rule that names a test of more nodes than a batch holds.
func withLargeBatchTest(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-large-batch"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{newNodeRule("racks", "large-batch-runner")},
		},
	})

	return []string{
		"--controllers=newnode",
		"--new-node-gate-taint=example.com/new-node:NoSchedule",
		"--new-node-batch-period=1m",
		testDirsFlag(fmt.Sprintf(batchTestFile, "large-batch-runner", 101)),
	}
}

// withUncachedFieldAndBadTaint creates a PipelinePolicy with a Node rule that reads the status, and a bad taint key.
func withUncachedFieldAndBadTaint(ctx context.Context) []string {
	cordon := &incidentv1alpha1.QuarantinePolicy{Enabled: true, Cordon: &incidentv1alpha1.Cordon{Enabled: true}}

	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-node-rules"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{
				{
					Name: "capacity",
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{
							Kind:       incidentv1alpha1.RuleKindNode,
							Expression: "node.status.capacity['nvidia.com/gpu'] == '8'",
						}},
					},
					Quarantine: cordon,
				},
				{
					Name: "bad-taint",
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: "true"}},
					},
					Quarantine: &incidentv1alpha1.QuarantinePolicy{
						Enabled: true,
						Taint: &corev1.Taint{
							Key:    "example.com/bad key",
							Value:  "true",
							Effect: corev1.TaintEffectNoSchedule,
						},
					},
				},
			},
		},
	})

	return []string{"--controllers=incident"}
}

// withMisspelledField creates a PipelinePolicy whose Incident rule reads a field that the view of an entry lacks.
func withMisspelledField(ctx context.Context) []string {
	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-misspelled"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "misspelled",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.impact.exists(i, i.reasn == 'GpuXidError')",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantinePolicy{Enabled: true, Cordon: &incidentv1alpha1.Cordon{Enabled: true}},
			}},
		},
	})

	return []string{"--controllers=incident"}
}

// withBadKeys creates a LifecyclePolicy with a groupBy label key and a gang annotation key that the API refuses.
func withBadKeys(ctx context.Context) []string {
	racks := newNodeRule("racks", "dcgm-diag-test")
	racks.GroupBy = "example.com/rack name"

	create(ctx, &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-bad-keys"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{
				racks,
				{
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
						AnnotationKeys: []string{"Bad Key!"},
						PodGroupGVR: &incidentv1alpha1.GroupVersionResource{
							Group:    "scheduling.volcano.sh",
							Version:  "v1beta1",
							Resource: "podgroups",
						},
						MinCountExpr: "podGroup.spec.minMember",
					},
				},
			},
		},
	})

	return []string{"--controllers=incident"}
}

// withoutValidationRequestRight removes the ValidationRequests from the ClusterRole of the manager until the spec ends.
func withoutValidationRequestRight(ctx context.Context) []string {
	key := client.ObjectKey{Name: sharedtypes.ReleaseNamespace + "-controller-manager"}
	role := &rbacv1.ClusterRole{}
	Expect(env.Client.Get(ctx, key, role)).To(Succeed())

	rules := role.DeepCopy().Rules
	for i := range role.Rules {
		role.Rules[i].Resources = slices.DeleteFunc(role.Rules[i].Resources, func(resource string) bool {
			return resource == "validationrequests"
		})
	}

	Expect(env.Client.Update(ctx, role)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		restored := &rbacv1.ClusterRole{}
		Expect(env.Client.Get(ctx, key, restored)).To(Succeed())
		restored.Rules = rules
		Expect(env.Client.Update(ctx, restored)).To(Succeed())
		Eventually(func(g Gomega) bool { return managerMayListValidationRequests(ctx, g) }).Should(BeTrue())
	})
	Eventually(func(g Gomega) bool { return managerMayListValidationRequests(ctx, g) }).Should(BeFalse())

	return []string{"--controllers=incident", "--cache-sync-timeout=3s"}
}

// managerMayListValidationRequests reports whether the ServiceAccount of the manager may list the ValidationRequests.
func managerMayListValidationRequests(ctx context.Context, g Gomega) bool {
	review := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User: serviceaccount.MakeUsername(sharedtypes.ReleaseNamespace, "controller-manager"),
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb:     "list",
				Group:    incidentv1alpha1.GroupVersion.Group,
				Resource: "validationrequests",
			},
		},
	}
	g.Expect(env.Client.Create(ctx, review)).To(Succeed())

	return review.Status.Allowed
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
				Revalidation: &incidentv1alpha1.RevalidationPolicy{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}},
				},
			}},
		},
	})

	return []string{"--controllers=incident"}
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
				Revalidation: &incidentv1alpha1.RevalidationPolicy{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: "preflight-check"}},
				},
			}},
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
				Quarantine: &incidentv1alpha1.QuarantinePolicy{Enabled: true, Cordon: &incidentv1alpha1.Cordon{Enabled: true}},
			}},
		},
	})

	return []string{"--controllers=incident"}
}

// withDuplicateRule creates the PipelinePolicies start-first and start-second, which both have the rule gpus.
func withDuplicateRule(ctx context.Context) []string {
	for _, name := range []string{"start-first", "start-second"} {
		create(ctx, &incidentv1alpha1.PipelinePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: incidentv1alpha1.PipelinePolicySpec{
				Rules: []incidentv1alpha1.PipelineRule{{
					Name: "gpus",
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{
							Kind:       incidentv1alpha1.RuleKindIncident,
							Expression: "true",
						}},
					},
					Quarantine: &incidentv1alpha1.QuarantinePolicy{
						Enabled: true,
						Cordon:  &incidentv1alpha1.Cordon{Enabled: true},
					},
				}},
			},
		})
	}

	return []string{"--controllers=incident"}
}

// withUnusableDrainRules creates the PipelinePolicy start-drain, whose two drain rules the drainer cannot apply.
func withUnusableDrainRules(ctx context.Context) []string {
	everyNode := incidentv1alpha1.Match{
		All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: "true"}},
	}

	create(ctx, &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "start-drain"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{
				{
					Name:  "gpus",
					Match: everyNode,
					Drain: &incidentv1alpha1.DrainPolicy{
						Enabled: true,
						PodPolicies: []incidentv1alpha1.PodPolicy{{
							Mode:                     incidentv1alpha1.DrainModeEvict,
							OnlyPodRequestingDevices: true,
						}},
					},
				},
				{
					Name:  "eviction-requests",
					Match: everyNode,
					Drain: &incidentv1alpha1.DrainPolicy{
						Enabled:     true,
						PodPolicies: []incidentv1alpha1.PodPolicy{{Mode: incidentv1alpha1.DrainModeEvictionRequest}},
					},
				},
			},
		},
	})

	return []string{"--controllers=quarantine,drainer"}
}

// withGang returns the flags of a start with the LifecyclePolicy name, whose gang discovery has minCountExpr.
func withGang(name, minCountExpr string) func(context.Context) []string {
	return func(ctx context.Context) []string {
		create(ctx, &incidentv1alpha1.LifecyclePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: name},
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
						MinCountExpr: minCountExpr,
					},
				}},
			},
		})

		return []string{"--controllers=preflight"}
	}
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
					"--metrics-bind-address=0",
					"--health-probe-bind-address=0",
				},
				chartFlags...,
			)
			args = append(args, flags(ctx)...)

			session, err := gexec.Start(exec.Command(binary, args...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() {
				session.Kill()
				Eventually(session).
					WithTimeout(time.Minute).
					Should(gexec.Exit())
			})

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
		Entry(
			"--controllers=* with each controller that it turns on taken out: * leaves out the incidentreport "+
				"controller, so no controller runs",
			withFlags(
				"--controllers=*,-quarantine,-drainer,-logcollector,-remediation,-validation,-newnode,-newnodegate,"+
					"-preflight,-incident",
			),
			[]string{"runs no controller"},
		),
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
			"--apiserver-url with no --apiserver-ca-file: the Incidents of the apiserver need its CA",
			withFlags("--controllers=incident", "--apiserver-url=https://apiserver.example:443"),
			[]string{"--apiserver-ca-file is required with --apiserver-url"},
		),
		Entry(
			"two PipelinePolicies with a rule of one name",
			withDuplicateRule,
			[]string{
				"failed to check the rule names of the PipelinePolicies",
				"the rule gpus is in the PipelinePolicies start-first and start-second",
			},
		),
		Entry(
			"a PipelinePolicy whose rule does not compile",
			withBrokenPolicy,
			[]string{
				"failed to compile the PipelinePolicies",
				`rule set "broken"`,
				"failed to compile match.all[0].expression: invalid rule expression",
			},
		),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/SecondRuleSetInvalid_NamesThatRuleSet
		Entry(
			"a drain rule with onlyPodRequestingDevices and no device kind in --device-config, and a drain rule with a "+
				"mode that the drainer does not support yet",
			withUnusableDrainRules,
			[]string{
				"failed to compile the drain policy of rule gpus",
				"podPolicies[0]: onlyPodRequestingDevices needs at least one device kind, and --device-config has none",
				"failed to compile the drain policy of rule eviction-requests",
				`mode "EvictionRequest" is not supported yet`,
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
			"a ValidationTest with the template of a Job and no successCondition or failureCondition",
			withTests(noOutcomeTestFile),
			[]string{
				"failed to validate the ValidationTest dcgm-diag-test",
				"the template of a Job or a test runner needs successCondition and failureCondition",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest of no file",
			withAbsentTest,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule revalidate names the ValidationTest dcgm-diag-test",
				"the ValidationTest dcgm-diag-test, which no test file has",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest with a Pod template, which only a Preflight rule runs",
			withPodRevalidation,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule revalidate names the ValidationTest preflight-check, " +
					"whose Pod template runs only in a Preflight rule",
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
			"a readiness criterion that reads the managed fields, which the cache never keeps",
			withReadiness(`[{name: written-by-kubelet, expression: "node.metadata.managedFields.exists(f, f.manager == 'kubelet')"}]`),
			[]string{
				"failed to load the readiness criteria",
				"the readiness criterion written-by-kubelet reads node.metadata.managedFields, a field outside the cache",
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
			withGang("start-broken-gang", "podGroup.spec.minMember +"),
			[]string{
				"failed to create controller preflight",
				"start-broken-gang/gangs",
				`failed to compile minCountExpr "podGroup.spec.minMember +"`,
			},
		),
		Entry(
			"a gang discovery whose minCountExpr returns no number",
			withGang("start-bool-gang", "podGroup.spec.minMember > 0"),
			[]string{
				"failed to create controller preflight",
				"start-bool-gang/gangs",
				"returns bool, not an int or a double",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest that the validation controller cannot run",
			withPluginRevalidation,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule revalidate names the ValidationTest collective-test, which the validation " +
					"controller cannot run: the test needs the plugin gpu.example.com",
			},
		),
		Entry(
			"a revalidation rule that names a ValidationTest of two nodes, and a revalidation has one node",
			withBatchRevalidation,
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule revalidate names the ValidationTest batch-runner, which needs 2 nodes in a run, " +
					"and a revalidation runs on one node",
			},
		),
		Entry(
			"NewNode rules that name a ValidationTest that the controller cannot run, and a test of two nodes with no "+
				"batch period",
			withUnrunnableNewNodeTests,
			[]string{
				"failed to check the NewNode rules",
				"the NewNode rule start-new-node-tests/plugin names the ValidationTest collective-test, which the " +
					"validation controller cannot run: the test needs the plugin gpu.example.com",
				"the NewNode rule start-new-node-tests/pairs names the ValidationTest batch-runner, which needs 2 nodes in " +
					"a run, and with no batch period (--new-node-batch-period) each new node has a run of its own",
			},
		),
		Entry(
			"a NewNode rule that names a ValidationTest of more nodes than a batch has",
			withLargeBatchTest,
			[]string{
				"failed to check the NewNode rules",
				"the NewNode rule start-large-batch/racks names the ValidationTest large-batch-runner, which needs 101 " +
					"nodes in a run, and a batch has at most 100",
			},
		),
		Entry(
			"a Job test with supportsBatchingNodes and no plugin",
			withTests(fmt.Sprintf(jobTestFile, "supportsBatchingNodes: true", "")),
			[]string{
				"failed to load the ValidationTests",
				"spec.supportsBatchingNodes: Forbidden: a Job runs on one node, so only a test with a plugin runs it on " +
					"a batch of nodes",
			},
		),
		Entry(
			"a Node rule of a PipelinePolicy that reads a field outside the cache, and a quarantine taint that a Node "+
				"refuses",
			withUncachedFieldAndBadTaint,
			[]string{
				"failed to check the rules of the PipelinePolicies",
				"the rule capacity reads node.status.capacity, and the cache keeps only the metadata, the spec and the " +
					"condition NewNodeValidated of a Node",
				"the quarantine taint of rule bad-taint has the key",
			},
		),
		Entry(
			"an Incident rule that reads a field that the view of an entry does not have",
			withMisspelledField,
			[]string{
				"failed to compile the PipelinePolicies",
				`rule set "misspelled"`,
				"undefined field 'reasn'",
			},
		),
		Entry(
			"a LifecyclePolicy with a groupBy label key and a gang annotation key that the API server refuses",
			withBadKeys,
			[]string{
				"failed to check the keys of the LifecyclePolicies",
				"the rule start-bad-keys/racks: groupBy: Invalid value",
				"the rule start-bad-keys/gangs: gangDiscovery.annotationKeys: Invalid value",
			},
		),
		Entry(
			"a log collector pod file that the API server finds not valid",
			withPodFile("apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: Collector\n    image: busybox\n"),
			[]string{
				"failed to set up controller logcollector",
				"failed to check the log collector pod: the API server refuses the pod of the pod file",
				"spec.containers[0].name: Invalid value",
			},
		),
		Entry(
			"an informer that does not sync: the manager may not list the ValidationRequests",
			withoutValidationRequestRight,
			[]string{
				"failed to start the controllers",
				"the informers of accelerator-health.node.x-k8s.io/v1alpha1, Kind=ValidationRequest did not sync in 3s",
			},
		),
	)
})

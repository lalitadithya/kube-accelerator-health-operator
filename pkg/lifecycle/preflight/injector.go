package preflight

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// patchOpAdd is the JSON Patch (RFC 6902) "add" operation.
// NVSentinel: preflight/pkg/webhook/injector.go: patchOpAdd
const patchOpAdd = "add"

// hashLength is the number of hexadecimal characters of the hash of a test in the name of a template volume.
const hashLength = 8

// The files of the projected volume of each check.
const (
	// tokenFile is the file of the pod token.
	tokenFile = "token"
	// caFile is the file of the CA bundle, and its key in the CA copy.
	// NVSentinel: preflight/pkg/webhook/injector.go: HealthPublishCAKey
	caFile = "ca.crt"
)

// tokenExpirationSeconds is the lifetime of the pod token of each check, in seconds. The kubelet renews the token.
const tokenExpirationSeconds = 3600

// GangContext is the gang of a pod: the rule that found it, its ID, its ConfigMap, its PodGroup and the checks.
// NVSentinel: preflight/pkg/webhook/injector.go: GangContext
type GangContext struct {
	// Rule is the Preflight rule of the pod, with its gang discovery.
	Rule lifecyclepolicy.Rule
	// GangID is the ID of the gang.
	GangID string
	// ConfigMapName is the name of the gang ConfigMap, which the gang volume mounts.
	ConfigMapName string
	// PodGroup is the name of the PodGroup of the gang.
	PodGroup string
	// CheckNames are the names of the checks of the pod, in order, with commas.
	CheckNames string
}

// PatchOperation is one operation of a JSON Patch (RFC 6902).
// NVSentinel: preflight/pkg/webhook/injector.go: PatchOperation
type PatchOperation struct {
	// Op is the operation, such as add.
	Op string `json:"op"`
	// Path is the JSON pointer of the field of the operation.
	Path string `json:"path"`
	// Value is the value of the operation.
	Value any `json:"value,omitempty"`
}

// InjectInitContainers returns the patch of the checks of the top Preflight rule of pod, or nil, and the gang of pod.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.InjectInitContainers
func (w *Webhook) InjectInitContainers(ctx context.Context, pod *corev1.Pod) ([]PatchOperation, *GangContext, error) {
	logger := klog.FromContext(ctx)

	maxResources, isDevicePod := devicePodResources(pod)
	if !isDevicePod {
		logger.V(4).Info("Pod does not request an extended resource or a resource claim, skipping injection")

		return nil, nil, nil
	}

	rule, matched, err := lifecyclepolicy.Decide(w.policies, v1alpha1.LifecycleTriggerPreflight,
		ruleset.Input{Pod: pod})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find the Preflight rule of the pod: %w", err)
	}

	if !matched {
		logger.V(4).Info("No Preflight rule matches the pod, skipping injection")

		return nil, nil, nil
	}

	gangCtx, err := w.gangContextForPod(ctx, pod, rule)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find the gang of the pod: %w", err)
	}

	selected := w.selectTests(rule)
	initContainers := w.buildInitContainers(pod, maxResources, gangCtx, selected)

	if err := validateCheckNames(pod, initContainers); err != nil {
		return nil, nil, fmt.Errorf("failed to check the names of the checks: %w", err)
	}

	if gangCtx != nil {
		names := make([]string, 0, len(initContainers))
		for _, c := range initContainers {
			names = append(names, c.Name)
		}

		gangCtx.CheckNames = strings.Join(names, ",")
	}

	volumePatches, err := w.injectVolumes(pod, selected, gangCtx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to add the volumes of the checks: %w", err)
	}

	logger.V(2).Info("Adding the checks of the Preflight rule", "rule", rule.Name, "checks", len(initContainers))

	patches := patchInitContainers(pod, initContainers)
	patches = append(patches, volumePatches...)
	patches = append(patches, injectImagePullSecrets(pod, selected)...)
	patches = append(patches, injectRecords(pod, gangCtx)...)

	return patches, gangCtx, nil
}

// gangContextForPod returns the gang of the pod for the gang discovery of rule, or nil, or an error with no PodGroup.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.gangContextForPod
// NVSentinel: preflight/pkg/webhook/injector.go: newGangContext
func (w *Webhook) gangContextForPod(ctx context.Context, pod *corev1.Pod, rule lifecyclepolicy.Rule) (*GangContext,
	error) {
	discoverer, ok := w.gangs[rule.Name]
	if !ok {
		return nil, nil
	}

	podGroup, err := discoverer.PodGroupName(pod)
	if err != nil {
		return nil, fmt.Errorf("the Preflight rule %s has a gang discovery: %w", rule.Name, err)
	}

	gangID := discoverer.GangID(pod.Namespace, podGroup)
	gangCtx := &GangContext{Rule: rule, GangID: gangID, ConfigMapName: gang.ConfigMapName(gangID), PodGroup: podGroup}

	klog.FromContext(ctx).V(2).Info("Pod is part of a gang", "gangID", gangID, "configMap", gangCtx.ConfigMapName)

	return gangCtx, nil
}

// selectTests returns the tests of rule, in the order of the rule.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.selectInitContainers
func (w *Webhook) selectTests(rule lifecyclepolicy.Rule) []*test {
	result := make([]*test, 0, len(rule.Tests))

	for _, reference := range rule.Tests {
		result = append(result, w.tests[reference.Name])
	}

	return result
}

// patchInitContainers builds the JSON Patch operations that add the checks after the init containers of the pod.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.patchInitContainers
func patchInitContainers(pod *corev1.Pod, initContainers []corev1.Container) []PatchOperation {
	if len(pod.Spec.InitContainers) == 0 {
		return []PatchOperation{{
			Op:    patchOpAdd,
			Path:  "/spec/initContainers",
			Value: initContainers,
		}}
	}

	patches := make([]PatchOperation, 0, len(initContainers))

	for _, c := range initContainers {
		patches = append(patches, PatchOperation{
			Op:    patchOpAdd,
			Path:  "/spec/initContainers/-",
			Value: c,
		})
	}

	return patches
}

// devicePodResources returns the largest quantity of each extended resource, and whether the pod has a device.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.gpuPodResources
func devicePodResources(pod *corev1.Pod) (maxResources corev1.ResourceList, isDevicePod bool) {
	maxResources = collectMaxResources(pod)

	return maxResources, len(maxResources) > 0 || len(pod.Spec.ResourceClaims) > 0
}

// collectMaxResources scans the containers of the pod, and returns the largest quantity of each extended resource.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.collectMaxResources
func collectMaxResources(pod *corev1.Pod) corev1.ResourceList {
	maxResources := make(corev1.ResourceList)

	for _, container := range pod.Spec.Containers {
		for _, resources := range []corev1.ResourceList{container.Resources.Limits, container.Resources.Requests} {
			for name, qty := range resources {
				if isExtendedResourceName(name) {
					updateMax(maxResources, name, qty)
				}
			}
		}
	}

	return maxResources
}

// isExtendedResourceName reports whether name is an extended resource: a name with a domain that is not kubernetes.io.
// Kubernetes: pkg/apis/core/v1/helper/helpers.go: IsExtendedResourceName
func isExtendedResourceName(name corev1.ResourceName) bool {
	return strings.Contains(string(name), "/") &&
		!strings.Contains(string(name), corev1.ResourceDefaultNamespacePrefix) &&
		!strings.HasPrefix(string(name), corev1.DefaultResourceRequestsPrefix)
}

// updateMax sets the quantity of name in resources to qty, when qty is larger and not zero.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.updateMax
func updateMax(resources corev1.ResourceList, name corev1.ResourceName, qty resource.Quantity) {
	if qty.IsZero() {
		return
	}

	if current, exists := resources[name]; !exists || qty.Cmp(current) > 0 {
		resources[name] = qty
	}
}

// buildInitContainers returns a check for each container of the Pod templates of the tests, for the pod and its gang.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.buildInitContainers
func (w *Webhook) buildInitContainers(pod *corev1.Pod, maxResources corev1.ResourceList, gangCtx *GangContext,
	tests []*test) []corev1.Container {
	var initContainers []corev1.Container

	for _, t := range tests {
		userEnvVars := collectMatchingEnvVars(pod.Spec.Containers, t.envPatterns)
		userVolumeMounts := collectMatchingVolumeMounts(pod.Spec.Containers, t.volumeMountPatterns)

		for _, tmpl := range t.template.Containers {
			container := tmpl.DeepCopy()

			if container.Resources.Requests == nil {
				container.Resources.Requests = make(corev1.ResourceList)
			}

			if container.Resources.Limits == nil {
				container.Resources.Limits = make(corev1.ResourceList)
			}

			for name, qty := range maxResources {
				container.Resources.Requests[name] = qty
				container.Resources.Limits[name] = qty
			}

			w.injectCommonEnv(container)
			injectReportMount(container)
			injectGangEnv(container, gangCtx)
			injectGangMount(container, gangCtx)
			mergeEnvVars(container, userEnvVars)
			mergeVolumeMounts(container, userVolumeMounts)
			mirrorResourceClaims(container, pod.Spec.ResourceClaims)

			initContainers = append(initContainers, *container)
		}
	}

	return initContainers
}

// mirrorResourceClaims adds each resource claim of the pod to the container, once.
// NVSentinel: preflight/pkg/webhook/injector.go: mirrorResourceClaims
func mirrorResourceClaims(container *corev1.Container, podResourceClaims []corev1.PodResourceClaim) {
	for _, podClaim := range podResourceClaims {
		hasClaim := slices.ContainsFunc(container.Resources.Claims, func(c corev1.ResourceClaim) bool {
			return c.Name == podClaim.Name
		})
		if hasClaim {
			continue
		}

		container.Resources.Claims = append(container.Resources.Claims, corev1.ResourceClaim{
			Name: podClaim.Name,
		})
	}
}

// injectCommonEnv adds the variables of each check: NODE_NAME, the node of the pod, and the incident gRPC API.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectCommonEnv
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectHealthPublishEnv
func (w *Webhook) injectCommonEnv(container *corev1.Container) {
	envVars := []corev1.EnvVar{
		{
			Name: "NODE_NAME",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{
					FieldPath: "spec.nodeName",
				},
			},
		},
		{
			Name:  v1alpha1.PreflightAddressVariable,
			Value: w.options.Address,
		},
	}

	mergeEnvVars(container, envVars)
}

// injectReportMount mounts the projected volume of the token and the CA copy, unless the container mounts it.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectConnectorTokenMount
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectHealthPublishCAMount
func injectReportMount(container *corev1.Container) {
	for _, m := range container.VolumeMounts {
		if m.Name == v1alpha1.PreflightVolumeName {
			return
		}
	}

	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name:      v1alpha1.PreflightVolumeName,
		MountPath: v1alpha1.PreflightVolumePath,
		ReadOnly:  true,
	})
}

// reportVolume returns the projected volume of the checks: a pod token for the incident gRPC API, and the CA copy.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.connectorTokenVolume
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.healthPublishCAVolume
func (w *Webhook) reportVolume() corev1.Volume {
	return corev1.Volume{
		Name: v1alpha1.PreflightVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{
					{
						ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
							Audience:          w.options.Audience,
							ExpirationSeconds: ptr.To[int64](tokenExpirationSeconds),
							Path:              tokenFile,
						},
					},
					{
						ConfigMap: &corev1.ConfigMapProjection{
							LocalObjectReference: corev1.LocalObjectReference{Name: v1alpha1.PreflightCAConfigMap},
							Items:                []corev1.KeyToPath{{Key: caFile, Path: caFile}},
						},
					},
				},
			},
		},
	}
}

// injectGangEnv adds the variables of a gang member: the gang, its ConfigMap, its timeout, the port of rank 0, the pod.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectGangEnv
func injectGangEnv(container *corev1.Container, gangCtx *GangContext) {
	if gangCtx == nil {
		return
	}

	envVars := []corev1.EnvVar{
		{
			Name:  "GANG_ID",
			Value: gangCtx.GangID,
		},
		{
			Name:  "GANG_CONFIG_DIR",
			Value: gang.ConfigMapMountPath,
		},
		{
			Name:  "GANG_TIMEOUT_SECONDS",
			Value: strconv.Itoa(int(gangCtx.Rule.GangDiscovery.Timeout.Seconds())),
		},
		{
			Name:  "MASTER_PORT",
			Value: strconv.Itoa(gang.MasterPort),
		},
		{
			Name: "POD_NAME",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{
					FieldPath: "metadata.name",
				},
			},
		},
		{
			Name: "POD_IP",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{
					FieldPath: "status.podIP",
				},
			},
		},
	}

	mergeEnvVars(container, envVars)
}

// injectGangMount mounts the gang ConfigMap of a gang member read-only at its path, unless the container mounts it.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectGangMounts
func injectGangMount(container *corev1.Container, gangCtx *GangContext) {
	if gangCtx == nil {
		return
	}

	for _, m := range container.VolumeMounts {
		if m.Name == cache.GangConfigVolumeName {
			return
		}
	}

	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name:      cache.GangConfigVolumeName,
		MountPath: gang.ConfigMapMountPath,
		ReadOnly:  true,
	})
}

// validateCheckNames returns an error when a check has the name of a container or an init container of the pod.
func validateCheckNames(pod *corev1.Pod, initContainers []corev1.Container) error {
	names := map[string]bool{}

	for _, container := range slices.Concat(pod.Spec.Containers, pod.Spec.InitContainers) {
		names[container.Name] = true
	}

	for _, check := range initContainers {
		if names[check.Name] {
			return fmt.Errorf("the pod has a container %s, which is the name of a check", check.Name)
		}
	}

	return nil
}

// injectVolumes builds the JSON Patch operations of the volumes of the checks and the gang, or fails for a name clash.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectVolumes
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.ValidateConnectorTokenVolume
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.collectGangVolumes
func (w *Webhook) injectVolumes(pod *corev1.Pod, tests []*test, gangCtx *GangContext) ([]PatchOperation, error) {
	var patches []PatchOperation

	existingVolumes := make(map[string]bool)
	for _, vol := range pod.Spec.Volumes {
		existingVolumes[vol.Name] = true
	}

	if existingVolumes[v1alpha1.PreflightVolumeName] {
		return nil, fmt.Errorf("the pod has a volume %s, which is the name of the volume of the token and the CA "+
			"bundle of the checks", v1alpha1.PreflightVolumeName)
	}

	volumesToAdd := []corev1.Volume{w.reportVolume()}

	for _, t := range tests {
		for _, vol := range t.template.Volumes {
			if existingVolumes[vol.Name] {
				return nil, fmt.Errorf("the pod has a volume %s, which is the name of a volume of the "+
					"ValidationTest %s", vol.Name, t.name)
			}

			volumesToAdd = append(volumesToAdd, vol)
		}
	}

	if gangCtx != nil {
		if existingVolumes[cache.GangConfigVolumeName] {
			return nil, fmt.Errorf("the pod has a volume %s, which is the name of the volume of the gang ConfigMap",
				cache.GangConfigVolumeName)
		}

		volumesToAdd = append(volumesToAdd, corev1.Volume{
			Name: cache.GangConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: gangCtx.ConfigMapName},
				Optional:             ptr.To(true),
			}},
		})
	}

	if len(pod.Spec.Volumes) == 0 {
		patches = append(patches, PatchOperation{
			Op:    patchOpAdd,
			Path:  "/spec/volumes",
			Value: volumesToAdd,
		})
	} else {
		for _, vol := range volumesToAdd {
			patches = append(patches, PatchOperation{
				Op:    patchOpAdd,
				Path:  "/spec/volumes/-",
				Value: vol,
			})
		}
	}

	return patches, nil
}

// injectImagePullSecrets builds the JSON Patch operations that add the template pull secrets that the pod lacks.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectImagePullSecrets
func injectImagePullSecrets(pod *corev1.Pod, tests []*test) []PatchOperation {
	existing := make(map[string]bool, len(pod.Spec.ImagePullSecrets))
	for _, s := range pod.Spec.ImagePullSecrets {
		existing[s.Name] = true
	}

	var toAdd []corev1.LocalObjectReference

	for _, t := range tests {
		for _, s := range t.template.ImagePullSecrets {
			if !existing[s.Name] {
				toAdd = append(toAdd, s)
				existing[s.Name] = true
			}
		}
	}

	if len(toAdd) == 0 {
		return nil
	}

	if len(pod.Spec.ImagePullSecrets) == 0 {
		return []PatchOperation{{
			Op:    patchOpAdd,
			Path:  "/spec/imagePullSecrets",
			Value: toAdd,
		}}
	}

	patches := make([]PatchOperation, 0, len(toAdd))
	for _, s := range toAdd {
		patches = append(patches, PatchOperation{
			Op:    patchOpAdd,
			Path:  "/spec/imagePullSecrets/-",
			Value: s,
		})
	}

	return patches
}

// injectRecords builds the JSON Patch operations that record the rule, the PodGroup and the checks on a gang pod.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectHealthPublisherLabel
func injectRecords(pod *corev1.Pod, gangCtx *GangContext) []PatchOperation {
	if gangCtx == nil {
		return nil
	}

	records := map[string]string{
		v1alpha1.PreflightRuleAnnotation:     gangCtx.Rule.Name,
		v1alpha1.PreflightPodGroupAnnotation: gangCtx.PodGroup,
		v1alpha1.PreflightChecksAnnotation:   gangCtx.CheckNames,
	}

	if len(pod.Annotations) == 0 {
		return []PatchOperation{{
			Op:    patchOpAdd,
			Path:  "/metadata/annotations",
			Value: records,
		}}
	}

	patches := make([]PatchOperation, 0, len(records))
	for _, key := range slices.Sorted(maps.Keys(records)) {
		patches = append(patches, PatchOperation{
			Op:    patchOpAdd,
			Path:  "/metadata/annotations/" + strings.ReplaceAll(key, "/", "~1"),
			Value: records[key],
		})
	}

	return patches
}

// mergeEnvVars adds to the container each variable whose name it does not have, so the variables of the container win.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.mergeEnvVars
func mergeEnvVars(container *corev1.Container, envVars []corev1.EnvVar) {
	existingEnvNames := make(map[string]bool)
	for _, env := range container.Env {
		existingEnvNames[env.Name] = true
	}

	for _, env := range envVars {
		if !existingEnvNames[env.Name] {
			container.Env = append(container.Env, env)
		}
	}
}

// collectMatchingEnvVars returns the variables of the containers whose names match a pattern, the first one of a name.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.collectMatchingEnvVars
func collectMatchingEnvVars(containers []corev1.Container, patterns []string) []corev1.EnvVar {
	if len(patterns) == 0 {
		return nil
	}

	seen := make(map[string]bool)

	var result []corev1.EnvVar

	for _, c := range containers {
		for _, env := range c.Env {
			if seen[env.Name] {
				continue
			}

			if matchesAnyPattern(env.Name, patterns) {
				result = append(result, env)
				seen[env.Name] = true
			}
		}
	}

	return result
}

// collectMatchingVolumeMounts returns the mounts of the containers whose names match a pattern, the first of a name.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.collectMatchingVolumeMounts
func collectMatchingVolumeMounts(containers []corev1.Container, patterns []string) []corev1.VolumeMount {
	if len(patterns) == 0 {
		return nil
	}

	seen := make(map[string]bool)

	var result []corev1.VolumeMount

	for _, c := range containers {
		for _, vm := range c.VolumeMounts {
			if seen[vm.Name] {
				continue
			}

			if matchesAnyPattern(vm.Name, patterns) {
				result = append(result, vm)
				seen[vm.Name] = true
			}
		}
	}

	return result
}

// mergeVolumeMounts adds the volume mounts to the container, but not a mount with a name or a path that it has.
// NVSentinel: preflight/pkg/webhook/injector.go: Injector.mergeVolumeMounts
func mergeVolumeMounts(container *corev1.Container, mounts []corev1.VolumeMount) {
	existingNames := make(map[string]bool)
	existingPaths := make(map[string]bool)

	for _, vm := range container.VolumeMounts {
		existingNames[vm.Name] = true
		existingPaths[vm.MountPath] = true
	}

	for _, vm := range mounts {
		if !existingNames[vm.Name] && !existingPaths[vm.MountPath] {
			container.VolumeMounts = append(container.VolumeMounts, vm)
		}
	}
}

// matchesAnyPattern reports whether name matches one of the glob patterns, which the loader of the tests checked.
// NVSentinel: preflight/pkg/webhook/injector.go: matchesAnyPattern
func matchesAnyPattern(name string, patterns []string) bool {
	for _, pattern := range patterns {
		if matched, _ := filepath.Match(pattern, name); matched {
			return true
		}
	}

	return false
}

// renameVolumes gives each volume of the template of the test testName a name of its own, also in each mount of it.
func renameVolumes(testName string, spec *corev1.PodSpec) {
	names := map[string]string{}

	for i := range spec.Volumes {
		names[spec.Volumes[i].Name] = volumeName(testName, spec.Volumes[i].Name)
		spec.Volumes[i].Name = names[spec.Volumes[i].Name]
	}

	for i := range spec.Containers {
		container := &spec.Containers[i]

		for j := range container.VolumeMounts {
			if name, ok := names[container.VolumeMounts[j].Name]; ok {
				container.VolumeMounts[j].Name = name
			}
		}

		for j := range container.VolumeDevices {
			if name, ok := names[container.VolumeDevices[j].Name]; ok {
				container.VolumeDevices[j].Name = name
			}
		}
	}
}

// volumeName returns the name of a volume of the test testName in a pod: the volume name, and a hash of the test.
func volumeName(testName, volume string) string {
	hash := sha256.Sum256([]byte(testName))
	suffix := "-" + hex.EncodeToString(hash[:])[:hashLength]

	return volume[:min(len(volume), validation.DNS1123LabelMaxLength-len(suffix))] + suffix
}

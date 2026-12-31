package devices

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// kindName is the format of the name of a device kind: lowercase letters only, as the component kind of an incident.
var kindName = regexp.MustCompile(`^[a-z]+$`)

// codecs decode a DeviceConfiguration, and refuse a field that the API does not have.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(incidentv1alpha1.AddConfigurationToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// Load reads and validates the device kinds of the DeviceConfiguration in the YAML file at path, or none for no path.
// NVSentinel: lifecycle-manager/pkg/config/config.go: LoadConfig
// NVSentinel: lifecycle-manager/pkg/config/config.go: loadRaw
// NVSentinel: pod-device-mapper/pkg/config/config.go: LoadPartialRemediationEntityTypes
func Load(path string) (incidentv1alpha1.DeviceKinds, error) {
	if path == "" {
		return incidentv1alpha1.DeviceKinds{}, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the device configuration: %w", err)
	}

	obj, _, err := codecs.UniversalDeserializer().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the device configuration %s: %w", path, err)
	}

	config, ok := obj.(*incidentv1alpha1.DeviceConfiguration)
	if !ok {
		return nil, fmt.Errorf("the device configuration %s is a %T, not a DeviceConfiguration", path, obj)
	}

	if err := validate(config.Spec.Kinds); err != nil {
		return nil, fmt.Errorf("failed to validate the device configuration %s: %w", path, err)
	}

	return config.Spec.Kinds, nil
}

// validate reports every entry that a drain cannot use.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.Validate
func validate(kinds incidentv1alpha1.DeviceKinds) error {
	var errs []error

	for _, name := range kinds.Names() {
		if !kindName.MatchString(name) {
			errs = append(errs, fmt.Errorf("the device kind %q must have lowercase letters only, such as gpu", name))

			continue
		}

		kind := kinds[name]

		if len(kind.Devices) == 0 {
			errs = append(errs, fmt.Errorf("device kind %s has no devices", name))
		}

		for _, device := range kind.Devices {
			if err := validateDevice(device); err != nil {
				errs = append(errs, fmt.Errorf("failed to validate an entry of device kind %s: %w", name, err))
			}
		}

		errs = append(errs, validateDriverAttributes(name, kind)...)
	}

	errs = append(errs, validateUniqueDeviceNames(kinds)...)
	errs = append(errs, validateReplicaSeparators(kinds)...)

	return errors.Join(errs...)
}

// validateUniqueDeviceNames reports a resource name, a driver or a DeviceClass that more than one kind lists.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.validateUniqueDeviceNames
func validateUniqueDeviceNames(kinds incidentv1alpha1.DeviceKinds) []error {
	var errs []error

	nameOwner := map[string]string{}
	deviceClassOwner := map[string]string{}

	for _, name := range kinds.Names() {
		kind := kinds[name]
		errs = append(errs, claimNames(nameOwner, name, kind.AnnotationKeys(), "device name")...)
		errs = append(errs, claimNames(deviceClassOwner, name, kind.DeviceClasses(), "DeviceClass")...)
	}

	return errs
}

// validateReplicaSeparators reports a resource name that two entries list with two replica separators.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.validateReplicaSeparators
func validateReplicaSeparators(kinds incidentv1alpha1.DeviceKinds) []error {
	var errs []error

	separatorByName := map[string]string{}

	for _, device := range kinds.AllDevices().Devices {
		for _, resourceName := range device.ResourceNames {
			separator, ok := separatorByName[resourceName]
			if ok && separator != device.ReplicaSeparator {
				errs = append(errs, fmt.Errorf(
					"resource name %s is listed with replicaSeparator %q and %q",
					resourceName,
					separator,
					device.ReplicaSeparator,
				))

				continue
			}

			separatorByName[resourceName] = device.ReplicaSeparator
		}
	}

	return errs
}

// validateDriverAttributes reports a driver that two entries of the kind list with two entityValueAttribute values.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.validateDriverAttributes
func validateDriverAttributes(name string, kind incidentv1alpha1.DeviceKind) []error {
	var errs []error

	attributeByDriver := map[string]string{}

	for _, device := range kind.Devices {
		if device.Driver == "" || device.EntityValueAttribute == "" {
			continue
		}

		attribute, ok := attributeByDriver[device.Driver]
		if ok && attribute != device.EntityValueAttribute {
			errs = append(errs, fmt.Errorf(
				"device kind %s lists driver %s with entityValueAttribute %s and %s",
				name,
				device.Driver,
				attribute,
				device.EntityValueAttribute,
			))

			continue
		}

		attributeByDriver[device.Driver] = device.EntityValueAttribute
	}

	return errs
}

// claimNames records kind as the owner of each name, and reports a name that another kind owns.
// NVSentinel: data-models/pkg/model/partial_remediation.go: claimNames
func claimNames(owner map[string]string, kind string, names []string, nameType string) []error {
	var errs []error

	for _, name := range names {
		if name == "" {
			continue
		}

		if previous, ok := owner[name]; ok && previous != kind {
			errs = append(errs, fmt.Errorf("%s %s is listed under both %s and %s", nameType, name, previous, kind))

			continue
		}

		owner[name] = kind
	}

	return errs
}

// validateDevice returns an error when the entry is not a complete device-plugin entry or a complete DRA entry.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationDevice.validate
func validateDevice(device incidentv1alpha1.DeviceSource) error {
	isDevicePlugin := len(device.ResourceNames) > 0
	isDRA := device.Driver != "" || len(device.DeviceClasses) > 0 || device.EntityValueAttribute != ""

	switch {
	case isDevicePlugin && isDRA:
		return fmt.Errorf("an entry sets both resourceNames and DRA fields: %w", sharederrors.ErrInvalid)
	case isDevicePlugin:
		return validateNames("resourceNames", device.ResourceNames)
	case isDRA && device.ReplicaSeparator != "":
		return fmt.Errorf("replicaSeparator applies only to an entry with resourceNames: %w", sharederrors.ErrInvalid)
	case isDRA:
		return validateDRA(device)
	default:
		return fmt.Errorf("an entry sets no resourceNames and no DRA field: %w", sharederrors.ErrInvalid)
	}
}

// validateDRA returns an error when the DRA entry lacks a field, or names an empty DeviceClass.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationDevice.validateDRA
func validateDRA(device incidentv1alpha1.DeviceSource) error {
	isComplete := device.Driver != "" && len(device.DeviceClasses) > 0 && device.EntityValueAttribute != ""
	if !isComplete {
		return fmt.Errorf("a DRA entry needs driver, deviceClasses and entityValueAttribute: %w", sharederrors.ErrInvalid)
	}

	return validateNames("deviceClasses", device.DeviceClasses)
}

// validateNames returns an error when names has an empty name.
// NVSentinel: data-models/pkg/model/partial_remediation.go: validateNames
func validateNames(field string, names []string) error {
	if slices.Contains(names, "") {
		return fmt.Errorf("%s has an empty name", field)
	}

	return nil
}

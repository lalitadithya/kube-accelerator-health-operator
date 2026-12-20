package celrule

// NVSentinel: commons/pkg/celrule/roundtrip.go

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

// primitiveKinds are the kinds that structToInterface returns as they are.
// NVSentinel: commons/pkg/celrule/roundtrip.go: primitiveKinds
var primitiveKinds = map[reflect.Kind]bool{
	reflect.Bool:       true,
	reflect.Int:        true,
	reflect.Int8:       true,
	reflect.Int16:      true,
	reflect.Int32:      true,
	reflect.Int64:      true,
	reflect.Uint:       true,
	reflect.Uint8:      true,
	reflect.Uint16:     true,
	reflect.Uint32:     true,
	reflect.Uint64:     true,
	reflect.Uintptr:    true,
	reflect.Float32:    true,
	reflect.Float64:    true,
	reflect.Complex64:  true,
	reflect.Complex128: true,
	reflect.String:     true,
}

// structToInterface converts a Go value to a JSON form with all its fields, and nil for a nil pointer, slice or map.
// NVSentinel: commons/pkg/celrule/roundtrip.go: structToInterface
func structToInterface(v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}

	kind := v.Kind()

	if primitiveKinds[kind] {
		return v.Interface()
	}

	return handleComplexType(v, kind)
}

// handleComplexType converts a value whose kind is not primitive.
// NVSentinel: commons/pkg/celrule/roundtrip.go: handleComplexType
func handleComplexType(v reflect.Value, kind reflect.Kind) any {
	switch kind {
	case reflect.Pointer:
		return handlePointer(v)
	case reflect.Struct:
		return handleStruct(v)
	case reflect.Slice, reflect.Array:
		return handleSliceOrArray(v)
	case reflect.Map:
		return handleMap(v)
	case reflect.Interface:
		return handleInterface(v)
	case reflect.Invalid, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return nil
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128,
		reflect.String:
		return v.Interface()
	default:
		return v.Interface()
	}
}

// handlePointer converts the value of a pointer, or gives nil for a nil pointer.
// NVSentinel: commons/pkg/celrule/roundtrip.go: handlePointer
func handlePointer(v reflect.Value) any {
	if v.IsNil() {
		return nil
	}

	return structToInterface(v.Elem())
}

// handleStruct converts the exported fields with a JSON tag of a struct to a map by JSON name.
// NVSentinel: commons/pkg/celrule/roundtrip.go: handleStruct
func handleStruct(v reflect.Value) any {
	result := make(map[string]any)
	typ := v.Type()

	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue
		}

		jsonTag := field.Tag.Get("json")
		if jsonTag == "" {
			continue
		}

		name := extractJSONFieldName(jsonTag, field.Name)

		fieldVal := structToInterface(v.Field(i))
		result[name] = fieldVal
	}

	return result
}

// extractJSONFieldName returns the name in jsonTag, or fieldName when the tag has no name.
// NVSentinel: commons/pkg/celrule/roundtrip.go: extractJSONFieldName
func extractJSONFieldName(jsonTag, fieldName string) string {
	name := jsonTag
	if idx := strings.Index(name, ","); idx != -1 {
		name = name[:idx]
	}

	if name == "" {
		name = fieldName
	}

	return name
}

// handleSliceOrArray converts a slice or an array to a list, or gives nil for a nil slice.
// NVSentinel: commons/pkg/celrule/roundtrip.go: handleSliceOrArray
func handleSliceOrArray(v reflect.Value) any {
	if v.Kind() == reflect.Slice && v.IsNil() {
		return nil
	}

	sliceResult := make([]any, v.Len())

	for i := 0; i < v.Len(); i++ {
		sliceResult[i] = structToInterface(v.Index(i))
	}

	return sliceResult
}

// handleMap converts a map to a map by the string of each key, or gives nil for a nil map.
// NVSentinel: commons/pkg/celrule/roundtrip.go: handleMap
func handleMap(v reflect.Value) any {
	if v.IsNil() {
		return nil
	}

	mapResult := make(map[string]any)

	for _, key := range v.MapKeys() {
		mapResult[key.String()] = structToInterface(v.MapIndex(key))
	}

	return mapResult
}

// handleInterface converts the value of an interface, or gives nil for a nil interface.
// NVSentinel: commons/pkg/celrule/roundtrip.go: handleInterface
func handleInterface(v reflect.Value) any {
	if v.IsNil() {
		return nil
	}

	return structToInterface(v.Elem())
}

// RoundTrip converts v to a map with each field, also a zero value, under its JSON name, and each number as a float64.
// NVSentinel: commons/pkg/celrule/roundtrip.go: RoundTrip
func RoundTrip(v any) (map[string]any, error) {
	val := reflect.ValueOf(v)
	obj := structToInterface(val)

	b, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal intermediate object: %w", err)
	}

	var j any
	if err := json.Unmarshal(b, &j); err != nil {
		return nil, fmt.Errorf("failed to unmarshal JSON back to map: %w", err)
	}

	m, ok := j.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected JSON object after roundtrip")
	}

	return m, nil
}

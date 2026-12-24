package cache

import (
	"cmp"
	"encoding/json"
	"reflect"
	"slices"
	"unsafe"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// stringField is a string of two bytes or more of an object, at a path of field names.
type stringField struct {
	// path is the field names to the string, such as Spec.Incidents.Impact.Reason, with no index.
	path string
	// value is the string.
	value string
}

// joinPath returns the path of the field name in the field at path.
func joinPath(path, name string) string {
	if path == "" {
		return name
	}

	return path + "." + name
}

// stringFields returns each string of two bytes or more of value, with its path, in the order of the fields and keys.
func stringFields(value reflect.Value, path string) []stringField {
	var fields []stringField

	switch value.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !value.IsNil() {
			fields = stringFields(value.Elem(), path)
		}
	case reflect.Struct:
		for _, field := range reflect.VisibleFields(value.Type()) {
			if len(field.Index) == 1 && field.IsExported() {
				fields = append(fields, stringFields(value.FieldByIndex(field.Index), joinPath(path, field.Name))...)
			}
		}
	case reflect.Slice:
		for _, element := range value.Seq2() {
			fields = append(fields, stringFields(element, path)...)
		}
	case reflect.Map:
		keys := slices.SortedFunc(value.Seq(), func(key, otherKey reflect.Value) int {
			return cmp.Compare(key.String(), otherKey.String())
		})

		for _, key := range keys {
			fields = append(fields, stringFields(key, path+"{key}")...)
			fields = append(fields, stringFields(value.MapIndex(key), path+"{value}")...)
		}
	case reflect.String:
		if value.Len() > 1 {
			fields = []stringField{{path: path, value: value.String()}}
		}
	}

	return fields
}

// decodedTwice returns two copies of obj that share no string, as two decodes of the JSON of obj give them.
func decodedTwice[T any](obj *T) (*T, *T) {
	GinkgoHelper()

	data, err := json.Marshal(obj)
	Expect(err).NotTo(HaveOccurred())

	first, second := new(T), new(T)
	Expect(json.Unmarshal(data, first)).To(Succeed())
	Expect(json.Unmarshal(data, second)).To(Succeed())

	return first, second
}

// expectShared checks that first and second, the cached copies of one object, share each string but those of own.
func expectShared(first, second any, own ...string) {
	GinkgoHelper()

	firstFields := stringFields(reflect.ValueOf(first), "")
	secondFields := stringFields(reflect.ValueOf(second), "")
	Expect(secondFields).To(HaveLen(len(firstFields)))

	var paths []string

	for k, field := range firstFields {
		other := secondFields[k]
		Expect(other.path).To(Equal(field.path))

		shared := unsafe.StringData(other.value) == unsafe.StringData(field.value)
		ownString := slices.Contains(own, field.path)
		Expect(shared).To(Equal(!ownString), "the string %q of %s", field.value, field.path)

		paths = append(paths, field.path)
	}

	Expect(paths).To(ContainElements(own), "each path with strings of their own has a string in the specs")
}

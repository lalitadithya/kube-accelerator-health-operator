package mvcc

import (
	"reflect"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
)

// listing is the state of one GetList.
type listing struct {
	// pred selects the objects of the list.
	pred storage.SelectionPredicate

	// items are the items of the list.
	items reflect.Value

	// newItem returns a new item of the list.
	newItem func() runtime.Object

	// paging tells that the client set a limit.
	paging bool

	// scanLimited tells that the list reads at most maxScanned entries: a list with a selector of an immutable resource.
	scanLimited bool

	// fetched counts the entries that the list read, for the list metrics and maxScanned.
	fetched int

	// evaluated counts the entries of the list that decoded, for the list metrics.
	evaluated int
}

// full reports whether the list has the limit of the client.
func (l *listing) full() bool {
	return l.paging && int64(l.items.Len()) >= l.pred.Limit
}

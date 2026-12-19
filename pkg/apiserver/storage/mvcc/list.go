package mvcc

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	etcd3metrics "k8s.io/apiserver/pkg/storage/etcd3/metrics"
	storagemetrics "k8s.io/apiserver/pkg/storage/metrics"
)

// maxLimit is the largest page that GetList reads from the driver when a selector drops objects. A larger limit of a
// client stays as it is.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: maxLimit
const maxLimit = 10000

// The messages of the error Expired, as etcd3 words them.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go
const (
	listTooOld      = "The resourceVersion for the provided list is too old."
	watchTooOld     = "The resourceVersion for the provided watch is too old."
	continueExpired = "The provided continue parameter is too old " +
		"to display a consistent list result. You can start a new list without " +
		"the continue parameter."
)

// listing is the state of one GetList.
type listing struct {
	// pred selects the objects of the list.
	pred storage.SelectionPredicate

	// items are the items of the list, and newItem returns a new item.
	items   reflect.Value
	newItem func() runtime.Object

	// paging tells that the client set a limit.
	paging bool

	// current tells that the list reads the current revision, with no continue token: the store keeps the versions
	// that it reads. A page of a continue token keeps none. So after a list in pages, only the keys of its first page
	// have a version. A write to another key reads in its transaction, until an event, a get or a write records the
	// key. seen holds the keys that a list of the whole resource read, or nil for another list. Such a list can be a
	// page of a continue token, or read an older revision.
	current bool
	seen    map[string]struct{}

	// fetched counts the entries that the list read from the driver, and evaluated the entries that decoded, for the
	// list metrics of k8s.io/apiserver.
	fetched, evaluated int
}

// GetList implements storage.Interface. It reads the driver in pages at one revision: the current revision, or the
// revision of a continue token or of an exact match. When a selector drops objects, it doubles the page up to
// maxLimit, until the list has the limit of the client. A continue token holds the revision of the first page, so the
// pages of a client read the same revision while no write comes. An older revision that the driver cannot read
// exactly is too old: the client then lists again in full.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	keyPrefix, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
	if err != nil {
		return err
	}

	listPtr, err := meta.GetItemsPtr(listObj)
	if err != nil {
		return err
	}

	v, err := conversion.EnforcePtr(listPtr)
	if err != nil || v.Kind() != reflect.Slice {
		return fmt.Errorf("need ptr to slice: %w", err)
	}

	withRev, continueKey, err := storage.ValidateListOptions(keyPrefix, s.versioner, opts)
	if err != nil {
		return err
	}

	l := s.newListing(keyPrefix, withRev, continueKey, opts)
	l.items, l.newItem = v, newItemFunc(listObj, v)
	request := listRequest(keyPrefix, continueKey, withRev, opts)
	start := request.Start

	// The list metrics of k8s.io/apiserver, as the etcd3 store records them.
	startTime := time.Now()
	defer func() {
		etcd3metrics.RecordListLatency(s.groupResource, false, startTime)
		storagemetrics.RecordStorageListMetrics(s.groupResource, s.backend, "", l.fetched, l.evaluated, v.Len())
	}()

	lastKey, hasMore, count, err := s.readPages(ctx, l, &request, opts.ResourceVersion)
	if err != nil {
		return s.listError(ctx, err, withRev, len(opts.Predicate.Continue) > 0)
	}

	s.pruneVersions(l, request.Revision, start, readEnd(request, lastKey, hasMore))

	continueValue, remainingItemCount, err := storage.PrepareContinueToken(lastKey, keyPrefix, request.Revision, count,
		hasMore, opts)
	if err != nil {
		return err
	}

	if v.IsNil() {
		// A list is never nil, so that its JSON has an empty list.
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}

	return s.versioner.UpdateList(listObj, resourceVersion(request.Revision), continueValue, remainingItemCount)
}

// newListing returns the state of a list with no items. A list with no revision and no continue token reads the
// current revision. A list of each key of the resource also keeps the keys that it reads.
func (s *Store) newListing(keyPrefix string, withRev int64, continueKey string, opts storage.ListOptions) *listing {
	l := &listing{pred: opts.Predicate, paging: opts.Predicate.Limit > 0, current: withRev == 0 && continueKey == ""}

	if opts.Recursive && strings.TrimSuffix(keyPrefix, "/") == strings.TrimSuffix(s.resourcePrefix, "/") {
		l.seen = map[string]struct{}{}
	}

	return l
}

// readEnd returns the end of the keys that a list read: the end of its range, or the key after its last key when the
// range has more keys.
func readEnd(request RangeRequest, lastKey string, hasMore bool) string {
	if hasMore {
		return lastKey + "\x00"
	}

	return request.End
}

// pruneVersions removes the versions of the keys that a list of the whole resource does not have. It does that only
// in the keys from start to end, which the list read (see versions.prune).
func (s *Store) pruneVersions(l *listing, revision int64, start, end string) {
	if l.seen != nil {
		s.versions.prune(revision, l.seen, start, end)
	}
}

// listRequest returns the request of the first page of a list. A recursive list reads the keys with the prefix, and
// a list of one object reads its key. A continue token sets the first key.
func listRequest(keyPrefix, continueKey string, withRev int64, opts storage.ListOptions) RangeRequest {
	request := RangeRequest{Start: keyPrefix, End: prefixEnd(keyPrefix), Revision: withRev,
		Limit: opts.Predicate.Limit, Count: opts.Predicate.Limit > 0 && opts.Predicate.Empty()}

	if !opts.Recursive {
		request.End = keyPrefix + "\x00"
	}

	if continueKey != "" {
		request.Start = continueKey
	}

	return request
}

// readPages reads the pages of a list into its items, until the list has the limit or the range has no more keys. It
// sets the revision of the request to the revision of the first page. It returns the key of the last object that it
// read, and whether the range has more keys. It also returns the count of the keys from the start of the last page.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.pagedChunks
func (s *Store) readPages(ctx context.Context, l *listing, request *RangeRequest, minimum string) (string, bool, int64,
	error) {
	var lastKey string

	for {
		response, pageLastKey, limitReached, err := s.readPage(ctx, l, request, minimum)
		if err != nil {
			return "", false, 0, err
		}

		if pageLastKey != "" {
			lastKey = pageLastKey
		}

		hasMore := response.More || limitReached
		if limitReached || !response.More || (l.paging && int64(l.items.Len()) >= l.pred.Limit) {
			return lastKey, hasMore, response.Count, nil
		}

		// A selector dropped objects: the next page is larger.
		request.Start = response.Entries[len(response.Entries)-1].Key + "\x00"
		if request.Limit < maxLimit {
			request.Limit = min(request.Limit*2, maxLimit)
		}
	}
}

// readPage reads one page into the items of the list, and checks the revision of the first page. It returns the
// response and the key of the last entry that it read. It also tells whether the list reached its limit in the page.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) readPage(ctx context.Context, l *listing, request *RangeRequest, minimum string) (*RangeResponse,
	string, bool, error) {
	response, err := s.driver.Range(ctx, *request)
	if err != nil {
		return nil, "", false, err
	}

	if request.Revision == 0 {
		if err := s.validateMinimumResourceVersion(minimum, resourceVersion(response.Revision)); err != nil {
			return nil, "", false, err
		}

		request.Revision = response.Revision
	}

	if len(response.Entries) == 0 && response.More {
		return nil, "", false, errors.New("no results were found, but the storage indicated more values remaining")
	}

	lastKey, limitReached, err := s.appendEntries(ctx, l, response.Entries)

	return response, lastKey, limitReached, err
}

// appendEntries decodes the entries of a page, and appends the objects that the predicate selects to the items. It
// returns the key of the last entry that it read, and whether the list reached its limit before the end of the page.
// The first entry that does not decode ends the list with a corrupt-object error (see decodeStored).
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.appendChunk
func (s *Store) appendEntries(ctx context.Context, l *listing, entries []Entry) (string, bool, error) {
	var lastKey string

	for i := range entries {
		if l.paging && int64(l.items.Len()) >= l.pred.Limit {
			return lastKey, true, nil
		}

		entry := &entries[i]
		lastKey = entry.Key

		if err := s.appendEntry(ctx, l, entry); err != nil {
			return lastKey, false, err
		}
	}

	return lastKey, false, nil
}

// appendEntry decodes an entry, and appends its object to the items when the predicate selects it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.processListItem
func (s *Store) appendEntry(ctx context.Context, l *listing, entry *Entry) error {
	if ctx.Err() != nil {
		return storage.NewTimeoutError(entry.Key, "request did not complete within requested timeout")
	}

	if l.current {
		s.versions.record(entry.Key, entry.ModRevision, entry.CreateRevision)
	}

	if l.seen != nil {
		l.seen[entry.Key] = struct{}{}
	}

	l.fetched++

	obj, err := s.decoder.DecodeListItem(ctx, entry.Value, resourceVersion(entry.ModRevision), l.newItem)
	if err != nil {
		etcd3metrics.RecordDecodeError(s.groupResource)

		return storage.NewCorruptObjError(entry.Key, err)
	}

	l.evaluated++

	// A selector that cannot read the object does not select it.
	if matched, err := l.pred.Matches(obj); err == nil && matched {
		l.items.Set(reflect.Append(l.items, reflect.ValueOf(obj).Elem()))
	}

	return nil
}

// listError returns the error of a list for an error of the driver. An older revision that the driver cannot read is
// Expired. The error of a continue token has no token for an inconsistent list: the pager of client-go then lists
// again in full.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.listReadError
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go: interpretListError
func (s *Store) listError(ctx context.Context, err error, revision int64, paging bool) error {
	switch {
	case errors.Is(err, ErrFutureRevision):
		current, readErr := s.GetCurrentResourceVersion(ctx)
		if readErr != nil {
			current = 0
		}

		return storage.NewTooLargeResourceVersionError(resourceVersion(revision), current, 0)
	case errors.Is(err, ErrTooOld) && paging:
		return apierrors.NewResourceExpired(continueExpired)
	case errors.Is(err, ErrTooOld):
		return apierrors.NewResourceExpired(listTooOld)
	default:
		return err
	}
}

// newItemFunc returns a function that returns a new item of a list. An unstructured list with a version gives each
// item that version.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: getNewItemFunc
func newItemFunc(listObj runtime.Object, v reflect.Value) func() runtime.Object {
	if unstructuredList, ok := listObj.(*unstructured.UnstructuredList); ok {
		if apiVersion := unstructuredList.GetAPIVersion(); apiVersion != "" {
			return func() runtime.Object {
				return &unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion}}
			}
		}
	}

	elem := v.Type().Elem()

	return func() runtime.Object {
		obj, _ := reflect.New(elem).Interface().(runtime.Object)

		return obj
	}
}

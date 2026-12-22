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
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	etcd3metrics "k8s.io/apiserver/pkg/storage/etcd3/metrics"
	storagemetrics "k8s.io/apiserver/pkg/storage/metrics"
)

// maxLimit is the largest page that GetList reads from the driver when a selector drops objects.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: maxLimit
const maxLimit = 10000

// listStorage is the storage label of the list metrics. MongoDB is the only driver.
const listStorage = "mongodb"

// The messages of the error Expired, as etcd3 words them.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go
const (
	// listTooOld is the message of a list at a revision that is too old.
	listTooOld = "The resourceVersion for the provided list is too old."

	// watchTooOld is the message of a watch from a revision that is too old.
	watchTooOld = "The resourceVersion for the provided watch is too old."

	// continueExpired is the message of a continue token whose revision is too old.
	continueExpired = "The provided continue parameter is too old " +
		"to display a consistent list result. You can start a new list without " +
		"the continue parameter."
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

	// current tells that the list reads the current revision with no continue token, so it records the versions.
	current bool

	// seen holds the keys that a list of the whole resource read, or nil for another list.
	seen map[string]struct{}

	// fetched counts the entries that the list read, and evaluated the entries that decoded, for the list metrics.
	fetched, evaluated int
}

// GetList implements storage.Interface. It reads the driver in pages at one revision.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	keyPrefix, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
	if err != nil {
		return fmt.Errorf("failed to prepare the key: %w", err)
	}

	listPtr, err := meta.GetItemsPtr(listObj)
	if err != nil {
		return fmt.Errorf("failed to get the items of the list: %w", err)
	}

	v, err := conversion.EnforcePtr(listPtr)
	if err != nil {
		return fmt.Errorf("failed to get the pointer of the items: %w", err)
	}

	if v.Kind() != reflect.Slice {
		return fmt.Errorf("the items of the list are a %s, not a slice", v.Kind())
	}

	withRev, continueKey, err := storage.ValidateListOptions(keyPrefix, s.versioner, opts)
	if err != nil {
		return err
	}

	l := s.newListing(keyPrefix, withRev, continueKey, opts)
	l.items, l.newItem = v, newItemFunc(v)
	request := listRequest(keyPrefix, continueKey, withRev, opts)
	start := request.Start

	startTime := time.Now()
	defer func() {
		etcd3metrics.RecordListLatency(s.groupResource, false, startTime)
		storagemetrics.RecordStorageListMetrics(s.groupResource, listStorage, "", l.fetched, l.evaluated, v.Len())
	}()

	lastKey, hasMore, count, err := s.readPages(ctx, l, &request, opts.ResourceVersion)
	if err != nil {
		return s.listError(ctx, err, withRev, len(opts.Predicate.Continue) > 0)
	}

	s.pruneVersions(l, request.Revision, start, readEnd(request, lastKey, hasMore))

	continueValue, remainingItemCount, err := storage.PrepareContinueToken(lastKey, keyPrefix, request.Revision, count,
		hasMore, opts)
	if err != nil {
		return fmt.Errorf("failed to prepare the continue token: %w", err)
	}

	if v.IsNil() {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}

	err = s.versioner.UpdateList(listObj, resourceVersion(request.Revision), continueValue, remainingItemCount)
	if err != nil {
		return fmt.Errorf("failed to set the resourceVersion of the list: %w", err)
	}

	return nil
}

// newListing returns the state of a list with no items.
func (s *Store) newListing(keyPrefix string, withRev int64, continueKey string, opts storage.ListOptions) *listing {
	l := &listing{pred: opts.Predicate, paging: opts.Predicate.Limit > 0, current: withRev == 0 && continueKey == ""}

	if opts.Recursive && strings.TrimSuffix(keyPrefix, "/") == strings.TrimSuffix(s.resourcePrefix, "/") {
		l.seen = map[string]struct{}{}
	}

	return l
}

// readEnd returns the end of the keys that a list read: the end of its range, or the key after its last key.
func readEnd(request RangeRequest, lastKey string, hasMore bool) string {
	if hasMore {
		return lastKey + "\x00"
	}

	return request.End
}

// pruneVersions removes the versions of the keys from start to end that a list of the whole resource does not have.
func (s *Store) pruneVersions(l *listing, revision int64, start, end string) {
	if l.seen != nil {
		s.versions.prune(revision, l.seen, start, end)
	}
}

// listRequest returns the request of the first page of a list: the keys with the prefix, or one key, from continueKey.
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

// readPages reads larger pages until the list has its limit, and returns the last key, More and Count.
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

		request.Start = response.Entries[len(response.Entries)-1].Key + "\x00"
		if request.Limit < maxLimit {
			request.Limit = min(request.Limit*2, maxLimit)
		}
	}
}

// readPage reads one page into the list, and sets the revision of the request at the first page.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) readPage(ctx context.Context, l *listing, request *RangeRequest, minimum string) (*RangeResponse,
	string, bool, error) {
	response, err := s.driver.Range(ctx, *request)
	if err != nil {
		return nil, "", false, fmt.Errorf("failed to read a page of the list: %w", err)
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

// appendEntries appends the selected objects of a page, and returns its last key and whether the list got its limit.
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

	if matched, err := l.pred.Matches(obj); err == nil && matched {
		l.items.Set(reflect.Append(l.items, reflect.ValueOf(obj).Elem()))
	}

	return nil
}

// listError returns the error of a list for an error of the driver, with no continue token for an inconsistent list.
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

// newItemFunc returns a function that returns a new item of the list of items v.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: getNewItemFunc
func newItemFunc(v reflect.Value) func() runtime.Object {
	elem := v.Type().Elem()

	return func() runtime.Object {
		obj, _ := reflect.New(elem).Interface().(runtime.Object)

		return obj
	}
}

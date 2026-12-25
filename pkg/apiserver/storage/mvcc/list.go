package mvcc

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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

// maxFilteredScan is the most entries that one list with a selector of an immutable resource reads.
const maxFilteredScan = 10 * maxLimit

// The messages of the error Expired.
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

	items, err := conversion.EnforcePtr(listPtr)
	if err != nil {
		return fmt.Errorf("failed to get the pointer of the items: %w", err)
	}

	if items.Kind() != reflect.Slice {
		return fmt.Errorf("the items of the list are a %s, not a slice", items.Kind())
	}

	withRev, continueKey, err := storage.ValidateListOptions(keyPrefix, s.versioner, opts)
	if err != nil {
		return err
	}

	list := &listing{
		pred:        opts.Predicate,
		items:       items,
		newItem:     newItemFunc(items),
		paging:      opts.Predicate.Limit > 0,
		scanLimited: s.scanLimited(opts),
	}
	request := s.listRequest(keyPrefix, continueKey, withRev, opts)

	startTime := time.Now()
	defer func() {
		etcd3metrics.RecordListLatency(s.groupResource, false, startTime)
		storagemetrics.RecordStorageListMetrics(s.groupResource, s.storage, "", list.fetched, list.evaluated, items.Len())
	}()

	lastKey, hasMore, count, err := s.readPages(ctx, list, &request, opts.ResourceVersion)
	if err != nil {
		return s.listError(ctx, err, withRev, len(opts.Predicate.Continue) > 0)
	}

	continueValue, remainingItemCount, err := s.continueOf(lastKey, keyPrefix, request.Revision, count, hasMore, opts)
	if err != nil {
		return err
	}

	if items.IsNil() {
		items.Set(reflect.MakeSlice(items.Type(), 0, 0))
	}

	err = s.versioner.UpdateList(listObj, resourceVersion(request.Revision), continueValue, remainingItemCount)
	if err != nil {
		return fmt.Errorf("failed to set the resourceVersion of the list: %w", err)
	}

	return nil
}

// continueOf returns the continue token of a page, and the count of the rest of the list, or none when immutable.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) continueOf(
	lastKey string,
	keyPrefix string,
	revision int64,
	count int64,
	hasMore bool,
	opts storage.ListOptions,
) (string, *int64, error) {
	continueValue, remainingItemCount, err := storage.PrepareContinueToken(
		lastKey,
		keyPrefix,
		revision,
		count,
		hasMore,
		opts,
	)
	if err != nil {
		return "", nil, fmt.Errorf("failed to prepare the continue token: %w", err)
	}

	if s.immutable {
		return continueValue, nil, nil
	}

	return continueValue, remainingItemCount, nil
}

// listRequest returns the request of the first page of a list: the keys with the prefix, or one key, from continueKey.
func (s *Store) listRequest(keyPrefix, continueKey string, withRev int64, opts storage.ListOptions) RangeRequest {
	request := RangeRequest{
		Start:    keyPrefix,
		End:      prefixEnd(keyPrefix),
		Revision: withRev,
		Limit:    opts.Predicate.Limit,
		Count:    opts.Predicate.Limit > 0 && opts.Predicate.Empty() && !s.immutable,
	}

	if !opts.Recursive {
		request.End = keyPrefix + "\x00"
	}

	if continueKey != "" {
		request.Start = continueKey
	}

	scanLimitedWithNoLimit := s.scanLimited(opts) && opts.Predicate.Limit <= 0
	if scanLimitedWithNoLimit {
		request.Limit = int64(min(maxLimit, s.maxScanned))
	}

	return request
}

// readPages reads larger pages up to the limit of the list or maxScanned entries: the last key, More and Count.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.pagedChunks
func (s *Store) readPages(
	ctx context.Context,
	list *listing,
	request *RangeRequest,
	minimum string,
) (string, bool, int64, error) {
	var lastKey string

	for {
		response, pageLastKey, limitReached, err := s.readPage(ctx, list, request, minimum)
		if err != nil {
			return "", false, 0, err
		}

		if pageLastKey != "" {
			lastKey = pageLastKey
		}

		hasMore := response.More || limitReached

		if limitReached || !response.More || list.full() {
			return lastKey, hasMore, response.Count, nil
		}

		if list.scanLimited && list.fetched >= s.maxScanned {
			return s.endScan(list, lastKey, response.Count)
		}

		request.Start = response.Entries[len(response.Entries)-1].Key + "\x00"
		request.Limit = s.nextLimit(list, request.Limit)
	}
}

// scanLimited reports whether a list reads at most maxScanned entries: a list with a selector of an immutable resource.
func (s *Store) scanLimited(opts storage.ListOptions) bool {
	return s.immutable && !opts.Predicate.Empty()
}

// endScan ends a list with a selector that read maxScanned entries: its page, or BadRequest for a list with no limit.
func (s *Store) endScan(list *listing, lastKey string, count int64) (string, bool, int64, error) {
	if !list.paging {
		message := fmt.Sprintf("a list with a selector and no limit reads at most %d objects", s.maxScanned)

		return "", false, 0, apierrors.NewBadRequest(message)
	}

	return lastKey, true, count, nil
}

// nextLimit returns the limit of the next page: twice limit up to maxLimit, and within maxScanned for a limited scan.
func (s *Store) nextLimit(list *listing, limit int64) int64 {
	next := limit
	if limit < maxLimit {
		next = min(limit*2, maxLimit)
	}

	if list.scanLimited {
		next = min(next, int64(s.maxScanned-list.fetched))
	}

	return next
}

// readPage reads one page into the list, and sets the revision of the request at the first page.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) readPage(
	ctx context.Context,
	list *listing,
	request *RangeRequest,
	minimum string,
) (*RangeResponse, string, bool, error) {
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

	lastKey, limitReached, err := s.appendEntries(ctx, list, response.Entries)

	return response, lastKey, limitReached, err
}

// appendEntries appends the selected objects of a page, and returns its last key and whether the list got its limit.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.appendChunk
func (s *Store) appendEntries(ctx context.Context, list *listing, entries []Entry) (string, bool, error) {
	var lastKey string

	for i := range entries {
		if list.full() {
			return lastKey, true, nil
		}

		entry := &entries[i]
		lastKey = entry.Key

		if err := s.appendEntry(ctx, list, entry); err != nil {
			return lastKey, false, err
		}
	}

	return lastKey, false, nil
}

// appendEntry decodes an entry, and appends its object to the items when the predicate selects it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.processListItem
func (s *Store) appendEntry(ctx context.Context, list *listing, entry *Entry) error {
	if ctx.Err() != nil {
		return storage.NewTimeoutError(entry.Key, "request did not complete within requested timeout")
	}

	list.fetched++

	obj, err := s.decoder.DecodeListItem(ctx, entry.Value, resourceVersion(entry.ModRevision), list.newItem)
	if err != nil {
		etcd3metrics.RecordDecodeError(s.groupResource)

		return storage.NewCorruptObjError(entry.Key, err)
	}

	list.evaluated++

	if matched, err := list.pred.Matches(obj); err == nil && matched {
		list.items.Set(reflect.Append(list.items, reflect.ValueOf(obj).Elem()))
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

// newItemFunc returns a function that returns a new item of the list of items.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: getNewItemFunc
func newItemFunc(items reflect.Value) func() runtime.Object {
	elem := items.Type().Elem()

	return func() runtime.Object {
		obj, _ := reflect.New(elem).Interface().(runtime.Object)

		return obj
	}
}

// Package mvcc is a storage.Interface of k8s.io/apiserver over a Driver, behind the watch cache. The cache serves the
// clients, so the store keeps only the part of the contract of etcd3 that the cache needs. That part is the
// resourceVersion rules, the writes with preconditions and the lists with pages. It also has one watch from a revision
// for the cache.
//
// A driver stores the entries and a counter of revisions, and sends its writes to a watch. The store keeps no history,
// and it refuses a TTL, a value transformer and an unsafe delete.
package mvcc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3"
	etcd3metrics "k8s.io/apiserver/pkg/storage/etcd3/metrics"
	"k8s.io/klog/v2"
)

// errTTL is the error of a write with a TTL. No resource of the apiserver sets a TTL, so the store has none. Without
// this error, an object with a TTL would never expire.
var errTTL = errors.New("the storage does not support a TTL")

// Config is the configuration of a Store for one resource. A generic registry gives it to its storage decorator.
type Config struct {
	// Codec encodes the objects for the driver.
	Codec runtime.Codec

	// NewFunc returns an empty object of the resource.
	NewFunc func() runtime.Object

	// ResourcePrefix is the start of each key of the resource, such as /incidents.
	ResourcePrefix string

	// GroupResource names the resource in the logs and in the errors.
	GroupResource schema.GroupResource
}

// Store is a storage.Interface over a Driver for one resource. It owns the semantics that the watch cache needs. It
// also owns one goroutine for each watch. Close stops them.
type Store struct {
	driver         Driver
	codec          runtime.Codec
	versioner      storage.Versioner
	decoder        etcd3.Decoder
	newFunc        func() runtime.Object
	resourcePrefix string
	groupResource  schema.GroupResource
	// backend names the backend of the driver in the list metrics, such as mongodb.
	backend string

	// versions gives the create revisions of the suggestions of the watch cache to the writes of the driver.
	versions versions

	// ctx ends at Close, and ends the goroutines of the store.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// closeMu guards closed: after Close, the store starts no goroutine.
	closeMu sync.Mutex
	closed  bool
}

var _ storage.Interface = &Store{}

// New returns a Store of the resource of config over the driver. The store does not own the driver: the caller closes
// it after Close.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: New
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go: newETCD3Storage
func New(driver Driver, config Config) (*Store, error) {
	if config.ResourcePrefix == "" || config.ResourcePrefix == "/" || config.ResourcePrefix[0] != '/' {
		return nil, fmt.Errorf("the resource prefix %q must start with / and name a resource", config.ResourcePrefix)
	}

	versioner := storage.APIObjectVersioner{}

	s := &Store{
		driver:         driver,
		codec:          config.Codec,
		versioner:      versioner,
		decoder:        etcd3.NewDefaultDecoder(config.Codec, versioner),
		newFunc:        config.NewFunc,
		resourcePrefix: config.ResourcePrefix,
		groupResource:  config.GroupResource,
		backend:        backendOf(driver),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())

	return s, nil
}

// Close stops the goroutines of the store, and ends its watches. It does not close the driver.
func (s *Store) Close() {
	s.closeMu.Lock()
	s.closed = true
	s.closeMu.Unlock()

	s.cancel()
	s.wg.Wait()
}

// spawn runs fn in a goroutine of the store, and reports whether it does: a closed store runs no new goroutine.
func (s *Store) spawn(fn func()) bool {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	if s.closed {
		return false
	}

	s.wg.Go(fn)

	return true
}

// objState is the state of an object for an update or a delete. rev is 0 when the key has no object. created is the
// create revision of the entry, or 0 when the store does not know it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: objState
type objState struct {
	obj     runtime.Object
	meta    *storage.ResponseMeta
	rev     int64
	created int64
	data    []byte
}

// previous returns what the state tells the driver of the entry that a write replaces.
func (st *objState) previous() Previous {
	return Previous{CreateRevision: st.created, Value: st.data}
}

// Versioner implements storage.Interface.
func (s *Store) Versioner() storage.Versioner {
	return s.versioner
}

// Create implements storage.Interface. A create with a ttl fails: the store has no TTL.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Create
func (s *Store) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	if ttl > 0 {
		return storage.NewInternalError(errTTL)
	}

	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	if version, err := s.versioner.ObjectResourceVersion(obj); err == nil && version != 0 {
		return storage.ErrResourceVersionSetOnCreate
	}

	if err := s.versioner.PrepareObjectForStorage(obj); err != nil {
		return fmt.Errorf("PrepareObjectForStorage failed: %w", err)
	}

	data, err := runtime.Encode(s.codec, obj)
	if err != nil {
		return err
	}

	revision, err := s.driver.Write(ctx, preparedKey, data, 0, Previous{})
	if errors.Is(err, ErrConflict) {
		return storage.NewKeyExistsError(preparedKey, 0)
	}

	if err != nil {
		return err
	}

	s.versions.record(preparedKey, revision, revision)

	if out == nil {
		return nil
	}

	return s.decoder.Decode(data, out, revision)
}

// Delete implements storage.Interface. A delete with ExpectTransformOrDecodeError never deletes: the store has no
// unsafe delete of a corrupt object. A stored object that does not decode gives a corrupt-object error (see
// decodeStored), and stays.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Delete
func (s *Store) Delete(ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc, cachedExistingObject runtime.Object, opts storage.DeleteOptions) error {
	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	v, err := conversion.EnforcePtr(out)
	if err != nil {
		return fmt.Errorf("unable to convert output object to pointer: %w", err)
	}

	if opts.ExpectTransformOrDecodeError {
		return s.refuseUnsafeDelete(ctx, preparedKey, v)
	}

	// A suggestion with no resourceVersion matches no stored object. So the store reads the object, as etcd3 does
	// after its compare of the mod revision 0 fails.
	if cachedExistingObject != nil {
		if rv, err := s.versioner.ObjectResourceVersion(cachedExistingObject); err == nil && rv == 0 {
			cachedExistingObject = nil
		}
	}

	a, err := s.newAttempt(ctx, preparedKey, v, false, cachedExistingObject)
	if err != nil {
		return err
	}

	return s.conditionalDelete(ctx, preparedKey, out, a, preconditions, validateDeletion)
}

// refuseUnsafeDelete answers an unsafe delete of a corrupt object, which the store does not have. It reads the current
// object in the driver, also when the caller gives a suggestion. A key with no object gives NotFound, and an object
// that decodes is InvalidObj, with the words of etcd3. An object that does not decode gives noUnsafeDelete. It calls
// no validation, so a dry run gets the same answer.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getState
func (s *Store) refuseUnsafeDelete(ctx context.Context, key string, v reflect.Value) error {
	_, err := s.currentState(ctx, key, v, false)()

	switch {
	case storage.IsCorruptObject(err):
		return noUnsafeDelete(s.groupResource, key, s.driver.Locate(key), err)
	case err != nil:
		return err
	}

	return storage.NewInvalidObjError(key,
		"unsafe deletion is not allowed because the object is decodable from storage")
}

// noUnsafeDelete returns the answer to an unsafe delete of the corrupt object of key: MethodNotAllowed (405), with the
// fix. place is the document of the key in the database (see Driver.Locate). The registry and the API send the error
// as it is, so it must not be wrapped. The corrupt-object error of a get asks for an unsafe delete, so a 500 again
// would send the operator back to the same request.
func noUnsafeDelete(resource schema.GroupResource, key, place string, err error) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure,
		Code:   http.StatusMethodNotAllowed,
		Reason: metav1.StatusReasonMethodNotAllowed,
		Message: fmt.Sprintf("this storage of %s has no unsafe delete of a corrupt object: repair or remove the "+
			"document of the key %q (%s), then delete again (%v)", resource.String(), key, place, errors.Unwrap(err)),
		Details: &metav1.StatusDetails{Group: resource.Group, Kind: resource.Resource},
	}}
}

// conditionalDelete checks the object of the attempt, and deletes it when no other write changed it since the read.
// Else it reads the object again and checks it again.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.conditionalDelete
func (s *Store) conditionalDelete(ctx context.Context, key string, out runtime.Object, a *attempt,
	preconditions *storage.Preconditions, validateDeletion storage.ValidateObjectFunc) error {
	for {
		if err := a.check(func(obj runtime.Object) error {
			if preconditions != nil {
				if err := preconditions.Check(key, obj); err != nil {
					return err
				}
			}

			return validateDeletion(ctx, obj)
		}); err != nil {
			if errors.Is(err, errRetry) {
				continue
			}

			return err
		}

		revision, err := s.driver.Write(ctx, key, nil, a.state.rev, a.state.previous())
		if errors.Is(err, ErrConflict) {
			klog.V(4).Infof("deletion of %s failed because of a conflict, going to retry", key)

			if err := a.reread(); err != nil {
				return err
			}

			continue
		}

		if err != nil {
			return err
		}

		s.versions.forget(key, revision)

		return s.decoder.Decode(a.state.data, out, revision)
	}
}

// GuaranteedUpdate implements storage.Interface. It calls tryUpdate, and writes the result when no other write changed
// the object since the read. Else it reads the object again and calls tryUpdate again. A result with the bytes of the
// stored object writes nothing. A TTL of tryUpdate is an internal error. A stored object that does not decode gives a
// corrupt-object error (see decodeStored), with no call of tryUpdate.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) GuaranteedUpdate(ctx context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, cachedExistingObject runtime.Object) error {
	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	v, err := conversion.EnforcePtr(destination)
	if err != nil {
		return fmt.Errorf("unable to convert output object to pointer: %w", err)
	}

	a, err := s.newAttempt(ctx, preparedKey, v, ignoreNotFound, cachedExistingObject)
	if err != nil {
		return err
	}

	for {
		revision, data, err := s.updateOnce(ctx, preparedKey, a, preconditions, tryUpdate)

		switch {
		case errors.Is(err, errRetry):
			continue
		case err != nil:
			return err
		case data == nil:
			// The result has the bytes of the stored object.
			return s.decoder.Decode(a.state.data, destination, a.state.rev)
		default:
			return s.decoder.Decode(data, destination, revision)
		}
	}
}

// updateOnce is one try of GuaranteedUpdate. It returns the revision of the write and the encoded result, or no result
// when the stored object has the same bytes. The error is errRetry after a read of the current object.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) updateOnce(ctx context.Context, key string, a *attempt, preconditions *storage.Preconditions,
	tryUpdate storage.UpdateFunc) (int64, []byte, error) {
	data, err := s.update(key, a, preconditions, tryUpdate)
	if err != nil || data == nil {
		return 0, nil, err
	}

	revision, err := s.driver.Write(ctx, key, data, a.state.rev, a.state.previous())
	if errors.Is(err, ErrConflict) {
		klog.V(4).Infof("GuaranteedUpdate of %s failed because of a conflict, going to retry", key)

		if err := a.reread(); err != nil {
			return 0, nil, err
		}

		return 0, nil, errRetry
	}

	if err != nil {
		return 0, nil, err
	}

	// An update keeps the create revision of the entry. A create has the revision of the write.
	created := a.state.created
	if a.state.rev == 0 {
		created = revision
	}

	s.versions.record(key, revision, created)

	return revision, data, nil
}

// update checks the preconditions of an update, and calls tryUpdate. It returns the encoded result, or no result when
// the stored object has the same bytes. The error is errRetry after a read of the current object.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) update(key string, a *attempt, preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc) (
	[]byte, error) {
	if err := a.check(func(obj runtime.Object) error { return preconditions.Check(key, obj) }); err != nil {
		return nil, err
	}

	var updated runtime.Object

	if err := a.check(func(runtime.Object) error {
		var err error

		updated, err = s.updateState(a.state, tryUpdate)

		return err
	}); err != nil {
		return nil, err
	}

	data, err := runtime.Encode(s.codec, updated)
	if err != nil {
		return nil, err
	}

	if !bytes.Equal(data, a.state.data) {
		return data, nil
	}

	// A suggestion can be old: only the current object in the driver can skip the write.
	if !a.current {
		if err := a.reread(); err != nil {
			return nil, err
		}

		if !bytes.Equal(data, a.state.data) {
			return nil, errRetry
		}
	}

	return nil, nil
}

// errRetry tells an update or a delete to try again with the object that it read.
var errRetry = errors.New("retry with the current object")

// newAttempt returns the attempt of an update or a delete. It starts with the suggestion of the caller, or with the
// current object in the driver.
func (s *Store) newAttempt(ctx context.Context, key string, v reflect.Value, ignoreNotFound bool,
	cachedExistingObject runtime.Object) (*attempt, error) {
	a := &attempt{read: s.currentState(ctx, key, v, ignoreNotFound)}

	if cachedExistingObject == nil {
		return a, a.reread()
	}

	var err error

	if a.state, err = s.stateFromObject(cachedExistingObject); err != nil {
		return a, err
	}

	// The object of the watch cache has no create revision: the store gives the one of its version when it knows it.
	a.state.created = s.versions.createRevision(key, a.state.rev)

	return a, nil
}

// attempt is the object of an update or a delete: a suggestion of the caller, or the current object in the driver.
type attempt struct {
	state *objState

	// current tells that state is the current object in the driver, not a suggestion.
	current bool

	// read reads the current object in the driver.
	read func() (*objState, error)
}

// reread reads the current object in the driver.
func (a *attempt) reread() error {
	state, err := a.read()
	if err != nil {
		return err
	}

	a.state, a.current = state, true

	return nil
}

// check calls fn with the object. When fn fails on a suggestion, check reads the current object. It returns errRetry
// when the object changed, and the error of fn when it did not.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.conditionalDelete
func (a *attempt) check(fn func(runtime.Object) error) error {
	err := fn(a.state.obj)
	if err == nil || a.current {
		return err
	}

	cachedRev := a.state.rev
	if readErr := a.reread(); readErr != nil {
		return readErr
	}

	if a.state.rev == cachedRev {
		return err
	}

	return errRetry
}

// currentState returns a function that reads the current state of key from the driver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getCurrentState
func (s *Store) currentState(ctx context.Context, key string, v reflect.Value, ignoreNotFound bool) func() (*objState,
	error) {
	return func() (*objState, error) {
		entry, revision, err := s.driver.Get(ctx, key)
		if err != nil {
			return nil, err
		}

		s.remember(key, entry, revision)

		return s.getState(entry, key, v, ignoreNotFound)
	}
}

// remember keeps the version of key that a read of the driver at revision gave: entry, or no entry for nil.
func (s *Store) remember(key string, entry *Entry, revision int64) {
	if entry == nil {
		s.versions.forget(key, revision)

		return
	}

	s.versions.record(key, entry.ModRevision, entry.CreateRevision)
}

// getState returns the state of an entry, or the zero object for no entry with ignoreNotFound.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getState
func (s *Store) getState(entry *Entry, key string, v reflect.Value, ignoreNotFound bool) (*objState, error) {
	state := &objState{meta: &storage.ResponseMeta{}}

	if u, ok := v.Addr().Interface().(runtime.Unstructured); ok {
		state.obj = u.NewEmptyInstance()
	} else if state.obj, ok = reflect.New(v.Type()).Interface().(runtime.Object); !ok {
		return nil, fmt.Errorf("%s is not an object", v.Type())
	}

	if entry == nil {
		if !ignoreNotFound {
			return nil, storage.NewKeyNotFoundError(key, 0)
		}

		if err := runtime.SetZeroValue(state.obj); err != nil {
			return nil, err
		}

		return state, nil
	}

	state.rev, state.created, state.data = entry.ModRevision, entry.CreateRevision, entry.Value
	state.meta.ResourceVersion = resourceVersion(state.rev)

	if err := s.decodeStored(key, state.data, state.obj, state.rev); err != nil {
		return nil, err
	}

	return state, nil
}

// decodeStored decodes the stored value of key into out, with rev as its resourceVersion. A value that does not
// decode is a corrupt object: storage.IsCorruptObject is true, and the API answers InternalError. etcd3 answers a get
// of such a value the same way when the feature AllowUnsafeMalformedObjectDeletion is on, as it is by default.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/corrupt_obj_deleter.go: corruptObjectDeleter.Get
func (s *Store) decodeStored(key string, value []byte, out runtime.Object, rev int64) error {
	if err := s.decoder.Decode(value, out, rev); err != nil {
		etcd3metrics.RecordDecodeError(s.groupResource)

		return storage.NewCorruptObjError(key, err)
	}

	return nil
}

// stateFromObject returns the state of a suggestion of the caller: an object that the caller read before.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getStateFromObject
func (s *Store) stateFromObject(obj runtime.Object) (*objState, error) {
	rv, err := s.versioner.ObjectResourceVersion(obj)
	if err != nil {
		return nil, fmt.Errorf("couldn't get resource version: %w", err)
	}

	state := &objState{obj: obj, meta: &storage.ResponseMeta{ResourceVersion: rv}, rev: revisionOf(rv)}

	// The stored form has no resourceVersion, so the encode removes it for a moment.
	if err := s.versioner.PrepareObjectForStorage(obj); err != nil {
		return nil, fmt.Errorf("PrepareObjectForStorage failed: %w", err)
	}

	if state.data, err = runtime.Encode(s.codec, obj); err != nil {
		return nil, err
	}

	if err := s.versioner.UpdateObject(state.obj, rv); err != nil {
		klog.Errorf("failed to update object version: %v", err)
	}

	return state, nil
}

// updateState calls the update function of the caller with the state. A TTL is an internal error.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.updateState
func (s *Store) updateState(st *objState, userUpdate storage.UpdateFunc) (runtime.Object, error) {
	ret, ttl, err := userUpdate(st.obj, *st.meta)
	if err != nil {
		return nil, err
	}

	if ttl != nil && *ttl > 0 {
		return nil, storage.NewInternalError(errTTL)
	}

	if err := s.versioner.PrepareObjectForStorage(ret); err != nil {
		return nil, fmt.Errorf("PrepareObjectForStorage failed: %w", err)
	}

	return ret, nil
}

// Get implements storage.Interface. It reads the current object, which is at least as new as each resourceVersion. A
// stored object that does not decode gives a corrupt-object error (see decodeStored).
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Get
func (s *Store) Get(ctx context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	entry, revision, err := s.driver.Get(ctx, preparedKey)
	if err != nil {
		return err
	}

	s.remember(preparedKey, entry, revision)

	if err := s.validateMinimumResourceVersion(opts.ResourceVersion, resourceVersion(revision)); err != nil {
		return err
	}

	if entry == nil {
		if opts.IgnoreNotFound {
			return runtime.SetZeroValue(out)
		}

		return storage.NewKeyNotFoundError(preparedKey, 0)
	}

	return s.decodeStored(preparedKey, entry.Value, out, entry.ModRevision)
}

// Stats implements storage.Interface. It counts the objects, with no estimate of their size.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Stats
func (s *Store) Stats(ctx context.Context) (storage.Stats, error) {
	prefix, err := storage.PrepareKey(s.resourcePrefix, s.resourcePrefix, true)
	if err != nil {
		return storage.Stats{}, err
	}

	response, err := s.driver.Range(ctx, RangeRequest{Start: prefix, End: prefixEnd(prefix), Limit: 1, Count: true})
	if err != nil {
		return storage.Stats{}, err
	}

	return storage.Stats{ObjectCount: response.Count}, nil
}

// EnableResourceSizeEstimation implements storage.Interface. The store makes no estimate of the size of its objects.
func (s *Store) EnableResourceSizeEstimation(storage.KeysFunc) error {
	return nil
}

// ReadinessCheck implements storage.Interface. The store has no state to check. A watch that fails ends with the
// error Expired. The watch cache is then not ready until it lists again, and it reports that.
func (s *Store) ReadinessCheck() error {
	return nil
}

// RequestWatchProgress implements storage.Interface. The store sends no bookmark, so it does nothing. The watch cache
// asks for progress only while a read waits for a newer revision. The revisions of a store count the writes of its
// resource only, so each new revision comes to the cache as an event.
func (s *Store) RequestWatchProgress(context.Context) error {
	return nil
}

// IsWatchListSemanticsUnSupported tells the reflector of the watch cache to list and then watch: a watch of the store
// sends no initial events. client-go reads it with watchlist.DoesClientNotSupportWatchListSemantics.
func (s *Store) IsWatchListSemanticsUnSupported() bool {
	return true
}

// GetCurrentResourceVersion implements storage.Interface.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetCurrentResourceVersion
func (s *Store) GetCurrentResourceVersion(ctx context.Context) (uint64, error) {
	current, err := s.driver.Revision(ctx)
	if err != nil {
		return 0, err
	}

	if current <= 0 {
		return 0, errors.New("the current resource version must be greater than 0")
	}

	return resourceVersion(current), nil
}

// CompactRevision implements storage.Interface. The store keeps no history, so it compacts nothing, and returns 0. The
// watch cache trims its events by its own window.
func (s *Store) CompactRevision() int64 {
	return 0
}

// validateMinimumResourceVersion returns the error TooLargeResourceVersion when the resourceVersion of a read is newer
// than the revision of the driver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.validateMinimumResourceVersion
func (s *Store) validateMinimumResourceVersion(minimumResourceVersion string, actualRevision uint64) error {
	if minimumResourceVersion == "" {
		return nil
	}

	minimumRV, err := s.versioner.ParseResourceVersion(minimumResourceVersion)
	if err != nil {
		return apierrors.NewBadRequest(fmt.Sprintf("invalid resource version: %v", err))
	}

	if minimumRV > actualRevision {
		return storage.NewTooLargeResourceVersionError(minimumRV, actualRevision, 0)
	}

	return nil
}

// resourceVersion returns a revision as a resourceVersion. A revision is never negative.
func resourceVersion(revision int64) uint64 {
	if revision < 0 {
		return 0
	}

	return uint64(revision)
}

// revisionOf returns a resourceVersion as a revision. The versioner gives no resourceVersion above the largest
// revision, so the bound only keeps the conversion safe.
func revisionOf(rv uint64) int64 {
	const maxRevision = 1<<63 - 1
	if rv > maxRevision {
		return maxRevision
	}

	return int64(rv)
}

// prefixEnd returns the first key after all the keys that start with prefix, or an empty key when no such key exists.
// Kubernetes: vendor/go.etcd.io/etcd/client/v3/op.go: getPrefix
func prefixEnd(prefix string) string {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++

			return string(end[:i+1])
		}
	}

	return ""
}

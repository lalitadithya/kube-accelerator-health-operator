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

// errTTL is the error of a write with a TTL: the store has no TTL.
var errTTL = errors.New("the storage does not support a TTL")

// Config is the configuration of a Store for one resource.
type Config struct {
	// Codec encodes the objects for the driver.
	Codec runtime.Codec

	// ResourcePrefix is the start of each key of the resource, such as /incidents.
	ResourcePrefix string

	// GroupResource names the resource in the logs and in the errors.
	GroupResource schema.GroupResource

	// Storage names the database of the driver in the list metrics, such as mongodb or postgresql.
	Storage string

	// Estimator estimates the number of the entries of an immutable resource for Stats, or is nil for a count.
	Estimator Estimator
}

// Store is a storage.Interface over a Driver for one resource, with one goroutine for each watch.
type Store struct {
	// driver stores the entries of the resource.
	driver Driver

	// codec encodes the objects for the driver.
	codec runtime.Codec

	// versioner reads and sets the resourceVersion of the objects.
	versioner storage.Versioner

	// decoder decodes the values of the driver, with their resourceVersion.
	decoder etcd3.Decoder

	// resourcePrefix is the start of each key of the resource.
	resourcePrefix string

	// groupResource names the resource in the logs, the errors and the metrics.
	groupResource schema.GroupResource

	// storage names the database of the driver in the list metrics.
	storage string

	// versions gives the create revisions of the suggestions of the watch cache to the writes of the driver.
	versions *versions

	// immutable tells that the objects never change after their create: see Immutable.
	immutable bool

	// estimator estimates the number of the entries of an immutable resource, or is nil.
	estimator Estimator

	// ctx ends at Close, and ends the goroutines of the store.
	ctx context.Context

	// cancel ends ctx.
	cancel context.CancelFunc

	// wg waits for the goroutines of the store.
	wg sync.WaitGroup

	// closeMu guards closed: after Close, the store starts no goroutine.
	closeMu sync.Mutex

	// closed tells that Close ran.
	closed bool
}

var _ storage.Interface = &Store{}

// New returns a Store of the resource of config over the driver. The store does not close the driver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: New
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go: newETCD3Storage
func New(driver Driver, config Config) (*Store, error) {
	prefix := config.ResourcePrefix
	namesResource := prefix != "" && prefix != "/" && prefix[0] == '/'

	if !namesResource {
		return nil, fmt.Errorf("the resource prefix %q must start with / and name a resource", prefix)
	}

	versioner := storage.APIObjectVersioner{}

	store := &Store{
		driver:         driver,
		codec:          config.Codec,
		versioner:      versioner,
		decoder:        etcd3.NewDefaultDecoder(config.Codec, versioner),
		resourcePrefix: config.ResourcePrefix,
		groupResource:  config.GroupResource,
		storage:        config.Storage,
		versions:       &versions{},
		estimator:      config.Estimator,
	}
	store.ctx, store.cancel = context.WithCancel(context.Background())

	return store, nil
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

// objState is the state of an object for an update or a delete.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: objState
type objState struct {
	// obj is the object.
	obj runtime.Object

	// meta is the response meta of the object for the update function of the caller.
	meta *storage.ResponseMeta

	// rev is the mod revision of the object, or 0 when the key has no object.
	rev int64

	// created is the create revision of the entry, or 0 when the store does not know it.
	created int64

	// data is the stored value of the object.
	data []byte
}

// previous returns what the state tells the driver of the entry that a write replaces.
func (st *objState) previous() Previous {
	return Previous{
		CreateRevision: st.created,
		Value:          st.data,
	}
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
		return fmt.Errorf("failed to prepare the key: %w", err)
	}

	if version, err := s.versioner.ObjectResourceVersion(obj); err == nil && version != 0 {
		return storage.ErrResourceVersionSetOnCreate
	}

	data, err := s.encode(obj)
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

	if err := s.decoder.Decode(data, out, revision); err != nil {
		return fmt.Errorf("failed to decode the created object: %w", err)
	}

	return nil
}

// Delete implements storage.Interface. A delete with ExpectTransformOrDecodeError never deletes.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Delete
func (s *Store) Delete(
	ctx context.Context,
	key string,
	out runtime.Object,
	preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc,
	cachedExistingObject runtime.Object,
	opts storage.DeleteOptions,
) error {
	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return fmt.Errorf("failed to prepare the key: %w", err)
	}

	outValue, err := conversion.EnforcePtr(out)
	if err != nil {
		return fmt.Errorf("failed to get the pointer of the output object: %w", err)
	}

	if opts.ExpectTransformOrDecodeError {
		return s.refuseUnsafeDelete(ctx, preparedKey, outValue)
	}

	attempt, err := s.newAttempt(ctx, preparedKey, outValue, false, cachedExistingObject)
	if err != nil {
		return err
	}

	return s.conditionalDelete(ctx, preparedKey, out, attempt, preconditions, validateDeletion)
}

// refuseUnsafeDelete answers an unsafe delete from the current object: NotFound, InvalidObj, or noUnsafeDelete.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getState
func (s *Store) refuseUnsafeDelete(ctx context.Context, key string, outValue reflect.Value) error {
	readState := s.currentState(ctx, key, outValue, false)
	_, err := readState()

	switch {
	case storage.IsCorruptObject(err):
		return s.noUnsafeDelete(key, err)
	case err != nil:
		return err
	}

	return storage.NewInvalidObjError(
		key,
		"unsafe deletion is not allowed because the object is decodable from storage",
	)
}

// noUnsafeDelete returns 405 for an unsafe delete of the corrupt object of key, with the place of key.
func (s *Store) noUnsafeDelete(key string, err error) error {
	message := fmt.Sprintf(
		"this storage of %s has no unsafe delete of the corrupt object in the document of the key %q (%s): %v",
		s.groupResource.String(),
		key,
		s.driver.Locate(key),
		errors.Unwrap(err),
	)

	return &apierrors.StatusError{
		ErrStatus: metav1.Status{
			Status:  metav1.StatusFailure,
			Code:    http.StatusMethodNotAllowed,
			Reason:  metav1.StatusReasonMethodNotAllowed,
			Message: message,
			Details: &metav1.StatusDetails{Group: s.groupResource.Group, Kind: s.groupResource.Resource},
		},
	}
}

// conditionalDelete checks the object of the attempt, and deletes it when no other write changed it since the read.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.conditionalDelete
func (s *Store) conditionalDelete(
	ctx context.Context,
	key string,
	out runtime.Object,
	attempt *writeAttempt,
	preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc,
) error {
	for {
		checkErr := preconditions.Check(key, attempt.state.obj)
		if checkErr == nil {
			checkErr = validateDeletion(ctx, attempt.state.obj)
		}

		if err := attempt.confirm(checkErr); err != nil {
			if errors.Is(err, errRetry) {
				continue
			}

			return err
		}

		revision, err := s.driver.Write(ctx, key, nil, attempt.state.rev, attempt.state.previous())
		if errors.Is(err, ErrConflict) {
			klog.V(4).Infof("deletion of %s failed because of a conflict, going to retry", key)

			if err := attempt.reread(); err != nil {
				return err
			}

			continue
		}

		if err != nil {
			return fmt.Errorf("failed to delete %s: %w", key, err)
		}

		s.versions.forget(key, revision)

		if err := s.decoder.Decode(attempt.state.data, out, revision); err != nil {
			return fmt.Errorf("failed to decode the deleted object: %w", err)
		}

		return nil
	}
}

// GuaranteedUpdate implements storage.Interface. It calls tryUpdate again after each conflict of its write.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) GuaranteedUpdate(
	ctx context.Context,
	key string,
	destination runtime.Object,
	ignoreNotFound bool,
	preconditions *storage.Preconditions,
	tryUpdate storage.UpdateFunc,
	cachedExistingObject runtime.Object,
) error {
	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return fmt.Errorf("failed to prepare the key: %w", err)
	}

	outValue, err := conversion.EnforcePtr(destination)
	if err != nil {
		return fmt.Errorf("failed to get the pointer of the output object: %w", err)
	}

	attempt, err := s.newAttempt(ctx, preparedKey, outValue, ignoreNotFound, cachedExistingObject)
	if err != nil {
		return err
	}

	for {
		revision, data, err := s.updateOnce(ctx, preparedKey, attempt, preconditions, tryUpdate)

		switch {
		case errors.Is(err, errRetry):
			continue
		case err != nil:
			return err
		case data == nil:
			revision = attempt.state.rev
			data = attempt.state.data
		}

		if err := s.decoder.Decode(data, destination, revision); err != nil {
			return fmt.Errorf("failed to decode the object: %w", err)
		}

		return nil
	}
}

// updateOnce does one try of GuaranteedUpdate, and returns the revision and the value of its write, or no value.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) updateOnce(
	ctx context.Context,
	key string,
	attempt *writeAttempt,
	preconditions *storage.Preconditions,
	tryUpdate storage.UpdateFunc,
) (int64, []byte, error) {
	data, err := s.update(key, attempt, preconditions, tryUpdate)
	if err != nil || data == nil {
		return 0, nil, err
	}

	revision, err := s.driver.Write(ctx, key, data, attempt.state.rev, attempt.state.previous())
	if errors.Is(err, ErrConflict) {
		klog.V(4).Infof("GuaranteedUpdate of %s failed because of a conflict, going to retry", key)

		if err := attempt.reread(); err != nil {
			return 0, nil, err
		}

		return 0, nil, errRetry
	}

	if err != nil {
		return 0, nil, err
	}

	created := attempt.state.created
	if attempt.state.rev == 0 {
		created = revision
	}

	s.versions.record(key, revision, created)

	return revision, data, nil
}

// update returns the encoded result of tryUpdate, or nil when the current object in the driver has the same bytes.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) update(
	key string,
	attempt *writeAttempt,
	preconditions *storage.Preconditions,
	tryUpdate storage.UpdateFunc,
) ([]byte, error) {
	preconditionsErr := preconditions.Check(key, attempt.state.obj)
	if err := attempt.confirm(preconditionsErr); err != nil {
		return nil, err
	}

	updated, updateErr := s.updateState(attempt.state, tryUpdate)
	if err := attempt.confirm(updateErr); err != nil {
		return nil, err
	}

	data, err := runtime.Encode(s.codec, updated)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the updated object: %w", err)
	}

	if !bytes.Equal(data, attempt.state.data) {
		return data, nil
	}

	if !attempt.current {
		if err := attempt.reread(); err != nil {
			return nil, err
		}

		if !bytes.Equal(data, attempt.state.data) {
			return nil, errRetry
		}
	}

	return nil, nil
}

// errRetry tells an update or a delete to try again with the object that it read.
var errRetry = errors.New("retry with the current object")

// newAttempt returns the attempt of an update or a delete, from the suggestion of the caller or from the driver.
func (s *Store) newAttempt(
	ctx context.Context,
	key string,
	outValue reflect.Value,
	ignoreNotFound bool,
	cachedExistingObject runtime.Object,
) (*writeAttempt, error) {
	attempt := &writeAttempt{read: s.currentState(ctx, key, outValue, ignoreNotFound)}

	if cachedExistingObject == nil {
		return attempt, attempt.reread()
	}

	var err error

	if attempt.state, err = s.stateFromObject(cachedExistingObject); err != nil {
		return attempt, fmt.Errorf("failed to read the state of the cached object: %w", err)
	}

	attempt.state.created = s.versions.createRevision(key, attempt.state.rev)

	return attempt, nil
}

// writeAttempt is the object of an update or a delete: a suggestion of the caller, or the current object in the driver.
type writeAttempt struct {
	// state is the state of the object.
	state *objState

	// current tells that state is the current object in the driver, not a suggestion.
	current bool

	// read reads the current object in the driver.
	read func() (*objState, error)
}

// reread reads the current object in the driver.
func (a *writeAttempt) reread() error {
	state, err := a.read()
	if err != nil {
		return err
	}

	a.state = state
	a.current = true

	return nil
}

// confirm returns err of a check of the object, or errRetry when the check failed on a suggestion that changed since.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.conditionalDelete
func (a *writeAttempt) confirm(err error) error {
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
func (s *Store) currentState(
	ctx context.Context,
	key string,
	outValue reflect.Value,
	ignoreNotFound bool,
) func() (*objState, error) {
	return func() (*objState, error) {
		entry, revision, err := s.driver.Get(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("failed to read %s: %w", key, err)
		}

		s.remember(key, entry, revision)

		return s.getState(entry, key, outValue, ignoreNotFound)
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
func (s *Store) getState(entry *Entry, key string, outValue reflect.Value, ignoreNotFound bool) (*objState, error) {
	obj, _ := reflect.New(outValue.Type()).Interface().(runtime.Object)
	state := &objState{obj: obj, meta: &storage.ResponseMeta{}}

	if entry == nil {
		if !ignoreNotFound {
			return nil, storage.NewKeyNotFoundError(key, 0)
		}

		if err := runtime.SetZeroValue(state.obj); err != nil {
			return nil, fmt.Errorf("failed to set the zero value of the object: %w", err)
		}

		return state, nil
	}

	state.rev = entry.ModRevision
	state.created = entry.CreateRevision
	state.data = entry.Value
	state.meta.ResourceVersion = resourceVersion(state.rev)

	if err := s.decodeStored(entry, state.obj); err != nil {
		return nil, err
	}

	return state, nil
}

// decodeStored decodes the value of the entry into out, or returns the corrupt-object error of its key.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/corrupt_obj_deleter.go: corruptObjectDeleter.Get
func (s *Store) decodeStored(entry *Entry, out runtime.Object) error {
	if err := s.decoder.Decode(entry.Value, out, entry.ModRevision); err != nil {
		etcd3metrics.RecordDecodeError(s.groupResource)

		return storage.NewCorruptObjError(entry.Key, err)
	}

	return nil
}

// stateFromObject returns the state of a suggestion of the caller: an object that the caller read before.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getStateFromObject
func (s *Store) stateFromObject(obj runtime.Object) (*objState, error) {
	rv, err := s.versioner.ObjectResourceVersion(obj)
	if err != nil {
		return nil, fmt.Errorf("failed to read the resourceVersion of the object: %w", err)
	}

	state := &objState{
		obj:  obj,
		meta: &storage.ResponseMeta{ResourceVersion: rv},
		rev:  revisionOf(rv),
	}

	if state.data, err = s.encode(obj); err != nil {
		return nil, err
	}

	if err := s.versioner.UpdateObject(state.obj, rv); err != nil {
		klog.Errorf("failed to update object version: %v", err)
	}

	return state, nil
}

// encode prepares the object for the storage, and returns its bytes for the driver.
func (s *Store) encode(obj runtime.Object) ([]byte, error) {
	if err := s.versioner.PrepareObjectForStorage(obj); err != nil {
		return nil, fmt.Errorf("failed to prepare the object for the storage: %w", err)
	}

	data, err := runtime.Encode(s.codec, obj)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the object: %w", err)
	}

	return data, nil
}

// updateState calls the update function of the caller with the state. A TTL is an internal error.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.updateState
func (s *Store) updateState(state *objState, userUpdate storage.UpdateFunc) (runtime.Object, error) {
	updated, ttl, err := userUpdate(state.obj, *state.meta)
	if err != nil {
		return nil, err
	}

	if ttl != nil && *ttl > 0 {
		return nil, storage.NewInternalError(errTTL)
	}

	if err := s.versioner.PrepareObjectForStorage(updated); err != nil {
		return nil, fmt.Errorf("failed to prepare the object for the storage: %w", err)
	}

	return updated, nil
}

// Get implements storage.Interface. It reads the current object, which is at least as new as each resourceVersion.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Get
func (s *Store) Get(ctx context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return fmt.Errorf("failed to prepare the key: %w", err)
	}

	entry, revision, err := s.driver.Get(ctx, preparedKey)
	if err != nil {
		return fmt.Errorf("failed to read %s: %w", preparedKey, err)
	}

	s.remember(preparedKey, entry, revision)

	if err := s.validateMinimumResourceVersion(opts.ResourceVersion, resourceVersion(revision)); err != nil {
		return err
	}

	if entry == nil {
		if !opts.IgnoreNotFound {
			return storage.NewKeyNotFoundError(preparedKey, 0)
		}

		if err := runtime.SetZeroValue(out); err != nil {
			return fmt.Errorf("failed to set the zero value of the object: %w", err)
		}

		return nil
	}

	return s.decodeStored(entry, out)
}

// Stats implements storage.Interface: the count of the objects, or the estimate of the driver when immutable.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Stats
func (s *Store) Stats(ctx context.Context) (storage.Stats, error) {
	if s.immutable && s.estimator != nil {
		estimate, err := s.estimator.EstimatedCount(ctx)
		if err != nil {
			return storage.Stats{}, fmt.Errorf("failed to estimate the number of the objects: %w", err)
		}

		return storage.Stats{ObjectCount: estimate}, nil
	}

	prefix, err := storage.PrepareKey(s.resourcePrefix, s.resourcePrefix, true)
	if err != nil {
		return storage.Stats{}, fmt.Errorf("failed to prepare the prefix: %w", err)
	}

	response, err := s.driver.Range(ctx, RangeRequest{
		Start: prefix,
		End:   prefixEnd(prefix),
		Limit: 1,
		Count: true,
	})
	if err != nil {
		return storage.Stats{}, fmt.Errorf("failed to count the objects: %w", err)
	}

	return storage.Stats{ObjectCount: response.Count}, nil
}

// EnableResourceSizeEstimation implements storage.Interface. The store makes no estimate of the size of its objects.
func (s *Store) EnableResourceSizeEstimation(storage.KeysFunc) error {
	return nil
}

// ReadinessCheck implements storage.Interface. The store has no state to check: the watch cache reports its own.
func (s *Store) ReadinessCheck() error {
	return nil
}

// RequestWatchProgress implements storage.Interface. It does nothing: each revision of the store is an event.
func (s *Store) RequestWatchProgress(context.Context) error {
	return nil
}

// IsWatchListSemanticsUnSupported tells the reflector of the watch cache to list, then watch with no initial events.
func (s *Store) IsWatchListSemanticsUnSupported() bool {
	return true
}

// GetCurrentResourceVersion implements storage.Interface.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetCurrentResourceVersion
func (s *Store) GetCurrentResourceVersion(ctx context.Context) (uint64, error) {
	current, err := s.driver.Revision(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to read the current revision: %w", err)
	}

	if current <= 0 {
		return 0, errors.New("the current resource version must be greater than 0")
	}

	return resourceVersion(current), nil
}

// CompactRevision implements storage.Interface. The store keeps no history, so it compacts nothing, and returns 0.
func (s *Store) CompactRevision() int64 {
	return 0
}

// validateMinimumResourceVersion returns TooLargeResourceVersion for a read after the revision of the driver.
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

// revisionOf returns a resourceVersion as a revision, with a bound that only keeps the conversion safe.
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

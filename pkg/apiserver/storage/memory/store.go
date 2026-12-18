// Package memory is a storage.Interface of k8s.io/apiserver that keeps the objects in the memory of one replica. The
// generic registry of k8s.io/apiserver serves a resource over it with the semantics of etcd: create, update, patch,
// server-side apply, delete with finalizers, list and watch. A later backend, such as a database, implements the same
// interface, so the registries do not change.
//
// The store has one lock and a revision counter, which is the resourceVersion. It keeps the last events in a bounded
// history. The history gives the watches that resume from a recent resourceVersion, and the reads at an earlier
// revision. A resourceVersion before the history is too old, as after a compaction of etcd. The store ignores the
// limit of a list, and has no TTL.
package memory

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
)

// History is the number of events that the Decorator keeps for the watches. A watch from an earlier resourceVersion
// gets the error Expired, and its client lists again.
const History = 1000

// The messages of the error Expired, as etcd3 of k8s.io/apiserver words them.
const (
	listTooOld  = "The resourceVersion for the provided list is too old."
	watchTooOld = "The resourceVersion for the provided watch is too old."
)

// object is an object of the store: its bytes from the codec, with no resourceVersion, and the revision of its write.
// A Store never changes an object after the write.
type object struct {
	data     []byte
	revision uint64
}

// event is a write of the store: the object after the write, nil for a delete, and the object before the write, nil
// for a create.
type event struct {
	key      string
	revision uint64
	current  *object
	previous *object
}

// Store keeps the objects of one resource in memory. Its revision counts its writes, as the revision of etcd does.
// The resourceVersion of an object is the revision of its last write.
type Store struct {
	codec          runtime.Codec
	versioner      storage.Versioner
	newFunc        func() runtime.Object
	resourcePrefix string
	historySize    int

	lock     sync.RWMutex
	revision uint64
	// compacted is the revision of the last event that the history dropped. The store has every event after it.
	compacted uint64
	objects   map[string]*object
	// history is the last events, in the order of their revisions.
	history []event
	// changed closes at the next write. Thus the watches wait for a write.
	changed chan struct{}
}

var _ storage.Interface = &Store{}

// New returns an empty Store that encodes the objects with codec, and keeps the last history events. Its revision
// starts at 1, as the revision of etcd: a resourceVersion of 0 means any version to a client. The keys of the objects
// start with resourcePrefix.
func New(codec runtime.Codec, newFunc func() runtime.Object, resourcePrefix string, history int) *Store {
	return &Store{
		codec:          codec,
		versioner:      storage.APIObjectVersioner{},
		newFunc:        newFunc,
		resourcePrefix: resourcePrefix,
		historySize:    max(history, 1),
		revision:       1,
		objects:        map[string]*object{},
		changed:        make(chan struct{}),
	}
}

// Decorator is a generic.StorageDecorator. A generic registry with RESTOptions of this decorator keeps its objects in
// a new Store, which keeps History events. The codec of the storage configuration encodes the objects. A Store has
// no cache, no indexes and no triggers, so the decorator does not use them.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/storage_decorator.go: UndecoratedStorage
func Decorator(config *storagebackend.ConfigForResource, resourcePrefix string, _ func(runtime.Object) (string, error),
	newFunc, _ func() runtime.Object, _ storage.AttrFunc, _ storage.IndexerFuncs, _ *cache.Indexers) (
	storage.Interface, factory.DestroyFunc, error) {
	return New(config.Codec, newFunc, resourcePrefix, History), func() {}, nil
}

// Versioner implements storage.Interface.
func (s *Store) Versioner() storage.Versioner {
	return s.versioner
}

// Create implements storage.Interface. The store has no TTL, so it ignores ttl.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Create
func (s *Store) Create(_ context.Context, key string, obj, out runtime.Object, _ uint64) error {
	key, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	if version, err := s.versioner.ObjectResourceVersion(obj); err == nil && version != 0 {
		return storage.ErrResourceVersionSetOnCreate
	}

	data, err := s.encode(obj)
	if err != nil {
		return err
	}

	created := &object{data: data}
	if _, ok := s.swap(key, nil, created); !ok {
		return storage.NewKeyExistsError(key, 0)
	}

	if out == nil {
		return nil
	}

	return s.decode(created.data, created.revision, out)
}

// Delete implements storage.Interface. It ignores cachedExistingObject: it reads the current object. The store keeps
// no object that it cannot decode, so an unsafe delete of a corrupt object fails.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.conditionalDelete
func (s *Store) Delete(ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc, _ runtime.Object, opts storage.DeleteOptions) error {
	key, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	v, err := conversion.EnforcePtr(out)
	if err != nil {
		return fmt.Errorf("unable to convert output object to pointer: %w", err)
	}

	for {
		stored, current, err := s.current(key, v, false)
		if err != nil {
			return err
		}

		if opts.ExpectTransformOrDecodeError {
			return storage.NewInvalidObjError(key,
				"unsafe deletion is not allowed because the object is decodable from storage")
		}

		if err := preconditions.Check(key, current); err != nil {
			return err
		}

		if err := validateDeletion(ctx, current); err != nil {
			return err
		}

		// The deleted object has the revision of the delete, as in the event of the watches. After another write
		// since the read, the loop reads the object again.
		if revision, ok := s.swap(key, stored, nil); ok {
			return s.decode(stored.data, revision, out)
		}
	}
}

// Get implements storage.Interface. It reads the current object, which is at least as new as each resourceVersion.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.Get
func (s *Store) Get(_ context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	key, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	s.lock.RLock()
	stored, revision := s.objects[key], s.revision
	s.lock.RUnlock()

	if err := s.validateMinimumResourceVersion(opts.ResourceVersion, revision); err != nil {
		return err
	}

	if stored == nil {
		if opts.IgnoreNotFound {
			return runtime.SetZeroValue(out)
		}

		return storage.NewKeyNotFoundError(key, 0)
	}

	return s.decode(stored.data, stored.revision, out)
}

// GetList implements storage.Interface. The list has all the objects that the predicate selects, in the order of
// their keys, with no continue token: the store ignores the limit. With the match Exact, the history gives the
// objects of an earlier revision.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GetList
func (s *Store) GetList(_ context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	key, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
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

	withRev, continueKey, err := storage.ValidateListOptions(key, s.versioner, opts)
	if err != nil {
		return err
	}

	// ValidateListOptions returns no negative revision. The check keeps the conversion safe.
	if withRev < 0 {
		return apierrors.NewBadRequest(fmt.Sprintf("invalid resource version: %d", withRev))
	}

	stored, revision, err := s.list(key, opts.Recursive, continueKey, uint64(withRev), opts.ResourceVersion)
	if err != nil {
		return err
	}

	if err := s.appendItems(v, stored, opts.Predicate); err != nil {
		return err
	}

	return s.versioner.UpdateList(listObj, revision, "", nil)
}

// appendItems decodes the stored objects, and appends the objects that the predicate selects to the items v of a
// list. The items are never nil, so that the JSON of the list has an empty list.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.processListItem
func (s *Store) appendItems(v reflect.Value, stored []*object, pred storage.SelectionPredicate) error {
	for _, item := range stored {
		obj, ok := reflect.New(v.Type().Elem()).Interface().(runtime.Object)
		if !ok {
			return fmt.Errorf("the items of %s are not objects", v.Type())
		}

		if err := s.decode(item.data, item.revision, obj); err != nil {
			return err
		}

		if matched, err := pred.Matches(obj); err == nil && matched {
			v.Set(reflect.Append(v, reflect.ValueOf(obj).Elem()))
		}
	}

	if v.IsNil() {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}

	return nil
}

// GuaranteedUpdate implements storage.Interface. It calls tryUpdate with no lock, and writes the result when no
// other write changed the object since the read. Else it reads the object again and calls tryUpdate again. A result
// with the bytes of the stored object writes nothing. It ignores cachedExistingObject and the TTL.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.GuaranteedUpdate
func (s *Store) GuaranteedUpdate(_ context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, _ runtime.Object) error {
	key, err := storage.PrepareKey(s.resourcePrefix, key, false)
	if err != nil {
		return err
	}

	v, err := conversion.EnforcePtr(destination)
	if err != nil {
		return fmt.Errorf("unable to convert output object to pointer: %w", err)
	}

	for {
		updated, err := s.update(key, v, ignoreNotFound, preconditions, tryUpdate)
		if errors.Is(err, errConflict) {
			continue
		}

		if err != nil {
			return err
		}

		return s.decode(updated.data, updated.revision, destination)
	}
}

// errConflict tells that another write changed an object after the read of an update.
var errConflict = errors.New("another write changed the object")

// update is one try of GuaranteedUpdate. It returns the object after the try: the written object, or the stored
// object when the result of tryUpdate has its bytes. The error is errConflict when another write changed the
// object after the read.
func (s *Store) update(key string, v reflect.Value, ignoreNotFound bool, preconditions *storage.Preconditions,
	tryUpdate storage.UpdateFunc) (*object, error) {
	stored, current, err := s.current(key, v, ignoreNotFound)
	if err != nil {
		return nil, err
	}

	if err := preconditions.Check(key, current); err != nil {
		return nil, err
	}

	var response storage.ResponseMeta
	if stored != nil {
		response.ResourceVersion = stored.revision
	}

	updated, _, err := tryUpdate(current, response)
	if err != nil {
		return nil, err
	}

	data, err := s.encode(updated)
	if err != nil {
		return nil, err
	}

	if stored != nil && bytes.Equal(data, stored.data) {
		return stored, nil
	}

	written := &object{data: data}
	if _, ok := s.swap(key, stored, written); !ok {
		return nil, errConflict
	}

	return written, nil
}

// Stats implements storage.Interface. It counts the objects, with no estimate of their size.
func (s *Store) Stats(context.Context) (storage.Stats, error) {
	s.lock.RLock()
	defer s.lock.RUnlock()

	return storage.Stats{ObjectCount: int64(len(s.objects))}, nil
}

// ReadinessCheck implements storage.Interface. The store is always ready.
func (s *Store) ReadinessCheck() error {
	return nil
}

// RequestWatchProgress implements storage.Interface. Only the watch cache asks for the progress, and it does not run
// over a Store.
func (s *Store) RequestWatchProgress(context.Context) error {
	return nil
}

// GetCurrentResourceVersion implements storage.Interface.
func (s *Store) GetCurrentResourceVersion(context.Context) (uint64, error) {
	s.lock.RLock()
	defer s.lock.RUnlock()

	return s.revision, nil
}

// EnableResourceSizeEstimation implements storage.Interface. The store makes no estimate of the size of its objects.
func (s *Store) EnableResourceSizeEstimation(storage.KeysFunc) error {
	return nil
}

// CompactRevision implements storage.Interface: the revision of the last event that the history dropped.
func (s *Store) CompactRevision() int64 {
	s.lock.RLock()
	defer s.lock.RUnlock()

	return int64(min(s.compacted, math.MaxInt64))
}

// write records a write of key at the next revision, and returns the revision. current is the object after the
// write, or nil for a delete, and previous is the object before it. The history drops its first event when it is
// full. The write wakes the watches. The caller holds the lock.
func (s *Store) write(key string, current, previous *object) uint64 {
	s.revision++

	if current != nil {
		current.revision = s.revision
		s.objects[key] = current
	} else {
		delete(s.objects, key)
	}

	if len(s.history) == s.historySize {
		s.compacted = s.history[0].revision
		s.history = slices.Delete(s.history, 0, 1)
	}

	s.history = append(s.history, event{key: key, revision: s.revision, current: current, previous: previous})

	close(s.changed)
	s.changed = make(chan struct{})

	return s.revision
}

// swap writes current to key when the stored object of key is still previous, and returns the revision of the write.
// It reports false when another write changed the object of key after the read of previous. A previous of nil means
// no object: then swap is a create.
func (s *Store) swap(key string, previous, current *object) (uint64, bool) {
	s.lock.Lock()
	defer s.lock.Unlock()

	if s.objects[key] != previous {
		return 0, false
	}

	return s.write(key, current, previous), true
}

// current returns the stored object of key, and a decoded copy of it of the type of v. When the store has no object
// with key, it returns no stored object and the zero object with ignoreNotFound, else the error NotFound.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.getState
func (s *Store) current(key string, v reflect.Value, ignoreNotFound bool) (*object, runtime.Object, error) {
	s.lock.RLock()
	stored := s.objects[key]
	s.lock.RUnlock()

	obj, ok := reflect.New(v.Type()).Interface().(runtime.Object)
	if !ok {
		return nil, nil, fmt.Errorf("%s is not an object", v.Type())
	}

	if stored == nil {
		if !ignoreNotFound {
			return nil, nil, storage.NewKeyNotFoundError(key, 0)
		}

		return nil, obj, nil
	}

	return stored, obj, s.decode(stored.data, stored.revision, obj)
}

// list returns the objects of key at revision, in the order of their keys, and the revision. With recursive, key is a
// prefix, and the list starts at continueKey. A revision of 0 is the current revision, which must not be older than
// the resourceVersion minimum.
func (s *Store) list(key string, recursive bool, continueKey string, revision uint64, minimum string) ([]*object,
	uint64, error) {
	s.lock.RLock()
	defer s.lock.RUnlock()

	objects, revision, err := s.at(revision, minimum)
	if err != nil {
		return nil, 0, err
	}

	var keys []string

	for k := range objects {
		if (!recursive && k == key) || (recursive && strings.HasPrefix(k, key) && k >= continueKey) {
			keys = append(keys, k)
		}
	}

	slices.Sort(keys)

	stored := make([]*object, 0, len(keys))
	for _, k := range keys {
		stored = append(stored, objects[k])
	}

	return stored, revision, nil
}

// at returns the objects of the store at revision, and the revision. A revision of 0 is the current revision, which
// must not be older than the resourceVersion minimum. The history gives the objects of an earlier revision: the
// store undoes the later events. A revision before the history is too old. The caller holds the lock.
func (s *Store) at(revision uint64, minimum string) (map[string]*object, uint64, error) {
	switch {
	case revision == 0:
		return s.objects, s.revision, s.validateMinimumResourceVersion(minimum, s.revision)
	case revision > s.revision:
		return nil, 0, storage.NewTooLargeResourceVersionError(revision, s.revision, 0)
	case revision < s.compacted:
		return nil, 0, apierrors.NewResourceExpired(listTooOld)
	}

	objects := maps.Clone(s.objects)
	for i := len(s.history) - 1; i >= 0 && s.history[i].revision > revision; i-- {
		if e := s.history[i]; e.previous == nil {
			delete(objects, e.key)
		} else {
			objects[e.key] = e.previous
		}
	}

	return objects, revision, nil
}

// encode returns obj in the form of the codec, with no resourceVersion. It removes the resourceVersion of obj.
func (s *Store) encode(obj runtime.Object) ([]byte, error) {
	if err := s.versioner.PrepareObjectForStorage(obj); err != nil {
		return nil, fmt.Errorf("PrepareObjectForStorage failed: %w", err)
	}

	return runtime.Encode(s.codec, obj)
}

// decode decodes data into out, with revision as its resourceVersion. It removes the fields of out first.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/decoder.go: defaultDecoder.Decode
func (s *Store) decode(data []byte, revision uint64, out runtime.Object) error {
	if err := runtime.SetZeroValue(out); err != nil {
		return fmt.Errorf("unable to convert output object to pointer: %w", err)
	}

	if _, _, err := s.codec.Decode(data, nil, out); err != nil {
		return err
	}

	return s.versioner.UpdateObject(out, revision)
}

// validateMinimumResourceVersion returns the error TooLargeResourceVersion when the resourceVersion of a read is
// newer than the revision.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.validateMinimumResourceVersion
func (s *Store) validateMinimumResourceVersion(resourceVersion string, revision uint64) error {
	if resourceVersion == "" {
		return nil
	}

	minimum, err := s.versioner.ParseResourceVersion(resourceVersion)
	if err != nil {
		return apierrors.NewBadRequest(fmt.Sprintf("invalid resource version: %v", err))
	}

	if minimum > revision {
		return storage.NewTooLargeResourceVersionError(minimum, revision, 0)
	}

	return nil
}

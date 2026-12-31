package mvcc

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	utilflowcontrol "k8s.io/apiserver/pkg/util/flowcontrol"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// Watch implements storage.Interface: each selected event after the resourceVersion of a list.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watcher.Watch
func (s *Store) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	select {
	case <-ctx.Done():
		return watch.NewEmptyWatch(), nil
	default:
	}

	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare the key: %w", err)
	}

	revision, err := s.versioner.ParseResourceVersion(opts.ResourceVersion)
	if err != nil {
		return nil, err
	}

	if err := s.refused(revision, opts); err != nil {
		return nil, err
	}

	current, err := s.GetCurrentResourceVersion(ctx)
	if err != nil {
		return ended(ctx, fmt.Errorf("failed to start the watch: %w", err))
	}

	var startErr error
	if revision > current {
		startErr = storage.NewTooLargeResourceVersionError(revision, current, 1)
	}

	storeWatch := &watcher{
		store:     s,
		key:       preparedKey,
		recursive: opts.Recursive,
		predicate: opts.Predicate,
		result:    make(chan watch.Event, resultBuffer),
	}
	storeWatch.ctx, storeWatch.cancel = context.WithCancel(ctx)
	stopOnClose := context.AfterFunc(s.ctx, storeWatch.cancel)

	started := s.spawn(func() {
		defer stopOnClose()

		storeWatch.run(revisionOf(revision), startErr)
	})
	if !started {
		storeWatch.cancel()

		return nil, fmt.Errorf("the storage is closed: %w", sharederrors.ErrUnavailable)
	}

	utilflowcontrol.WatchInitialized(ctx)

	return storeWatch, nil
}

// refused returns BadRequest for a watch that asks for initial events: from resourceVersion 0 or none, or with them.
func (s *Store) refused(revision uint64, opts storage.ListOptions) error {
	asksInitialEvents := opts.SendInitialEvents != nil && *opts.SendInitialEvents

	if revision == 0 || asksInitialEvents {
		return apierrors.NewBadRequest(fmt.Sprintf(listNeeded, s.groupResource.Resource))
	}

	return nil
}

// ended returns the result of a watch whose start failed with err: an empty watch when ctx ended, else err.
func ended(ctx context.Context, err error) (watch.Interface, error) {
	select {
	case <-ctx.Done():
		return watch.NewEmptyWatch(), nil
	default:
		return nil, err
	}
}

// expired returns the error Expired (410) for an error of the driver, so that the watch cache lists again.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go: interpretWatchError
func expired(err error) error {
	if errors.Is(err, sharederrors.ErrTooOld) {
		return apierrors.NewResourceExpired(watchTooOld)
	}

	return apierrors.NewResourceExpired(fmt.Sprintf("the watch of the storage ended: %v", err))
}

// errorStatus returns the status of the ERROR event of err. Another error with no status is an internal error.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: transformErrorToEvent
func errorStatus(err error) metav1.Status {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		status = apierrors.NewInternalError(err)
	}

	return status.Status()
}

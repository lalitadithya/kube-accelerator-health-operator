package conformance

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
)

// listStore is the store of an env for the tests of the pages of a list. The codec counts the objects of its lists.
type listStore struct {
	storage.Interface

	// codec counts the decodes of the lists.
	codec *countingCodec
}

// GetList implements storage.Interface.
func (s listStore) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	s.codec.listing.Store(true)
	defer s.codec.listing.Store(false)

	return s.Interface.GetList(ctx, key, opts, listObj)
}

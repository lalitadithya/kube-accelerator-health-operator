package mvcc

import (
	"google.golang.org/grpc/codes"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// ErrTooLarge tells that a value is over MaxValueSize: a driver returns it with no wrap, as the handlers expect it.
var ErrTooLarge error = tooLargeError{}

// tooLargeError is the type of ErrTooLarge.
type tooLargeError struct{}

// Error returns the message that the handlers of the API server expect for a request that is too large.
func (tooLargeError) Error() string {
	return "etcdserver: request is too large"
}

// Code returns the gRPC code that the handlers of the API server expect with the message.
func (tooLargeError) Code() codes.Code {
	return codes.InvalidArgument
}

// ReadRevision returns the revision of a read at requested, or current for 0; olderKept: the driver has older states.
func ReadRevision(requested, current int64, olderKept bool) (int64, error) {
	switch {
	case requested == 0:
		return current, nil
	case requested > current:
		return 0, sharederrors.ErrFutureRevision
	case requested == current || olderKept:
		return requested, nil
	default:
		return 0, sharederrors.ErrTooOld
	}
}

// NewRangeResponse returns the response of a request: the entries up to its limit, and More when it drops entries.
func NewRangeResponse(request RangeRequest, entries []Entry, revision, count int64) *RangeResponse {
	response := &RangeResponse{Entries: entries, Revision: revision}
	if request.Count {
		response.Count = count
	}

	if request.Limit > 0 && int64(len(entries)) > request.Limit {
		response.Entries = entries[:request.Limit]
		response.More = true
	}

	return response
}

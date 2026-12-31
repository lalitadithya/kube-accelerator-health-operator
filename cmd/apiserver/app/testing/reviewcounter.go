package testing

import (
	"net/http"
	"strings"
	"sync/atomic"
)

// reviewCounter counts the SubjectAccessReviews that its client sends.
type reviewCounter struct {
	// next sends each request.
	next http.RoundTripper

	// reviews counts the creates of a SubjectAccessReview.
	reviews *atomic.Int32
}

// RoundTrip counts a create of a SubjectAccessReview, and sends the request.
func (c *reviewCounter) RoundTrip(request *http.Request) (*http.Response, error) {
	createsReview := request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/subjectaccessreviews")
	if createsReview {
		c.reviews.Add(1)
	}

	return c.next.RoundTrip(request)
}

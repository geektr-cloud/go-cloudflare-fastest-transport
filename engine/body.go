package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
)

// allowsResponseBody reports whether RFC 9110 permits a message body. A HEAD,
// 1xx, 204 or 304 response can still carry a Content-Length describing the
// corresponding representation.
func allowsResponseBody(method string, status int) bool {
	if method == http.MethodHead {
		return false
	}
	if status >= 100 && status < 200 {
		return false
	}
	return status != http.StatusNoContent && status != http.StatusNotModified
}

// observedBody attributes transport-body failures to the edge selected for the
// response. It deliberately does not inspect HTTP status or downstream digest
// and cache processing: those are not failures of the selected network path.
type observedBody struct {
	body          io.ReadCloser
	ctx           context.Context
	contentLength int64
	onFailure     func()

	mu      sync.Mutex
	closed  bool
	pending int
	read    int64

	failureOnce sync.Once
}

func (b *observedBody) Read(p []byte) (n int, err error) {
	b.mu.Lock()
	if b.closed {
		// A Read first made after Close is caller behaviour, not a network
		// observation. A Read that was already pending when Close happened takes
		// the path below and remains attributable to the edge.
		b.mu.Unlock()
		return b.body.Read(p)
	}
	b.pending++
	b.mu.Unlock()

	n, err = b.body.Read(p)

	b.mu.Lock()
	b.pending--
	b.read += int64(n)
	read := b.read
	b.mu.Unlock()

	if err == nil || b.ctx.Err() != nil || errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return n, err
	}
	if err == io.EOF && (b.contentLength < 0 || read >= b.contentLength) {
		return n, err
	}

	b.failureOnce.Do(b.onFailure)
	return n, err
}

func (b *observedBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return b.body.Close()
}

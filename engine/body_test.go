package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type readFuncBody struct {
	readFunc  func([]byte) (int, error)
	closeFunc func() error
}

func (b *readFuncBody) Read(p []byte) (int, error) { return b.readFunc(p) }

func (b *readFuncBody) Close() error {
	if b.closeFunc != nil {
		return b.closeFunc()
	}
	return nil
}

func errorBody(data string, err error) io.ReadCloser {
	sent := false
	return &readFuncBody{readFunc: func(p []byte) (int, error) {
		if sent {
			return 0, err
		}
		sent = true
		return copy(p, []byte(data)), err
	}}
}

func newFakeEdgeTransport(
	t *testing.T,
	cfg Config,
	gate *netgate.Gate,
	newResponse func() *http.Response,
) (*Engine, *Transport) {
	t.Helper()
	e, err := New(cfg, newFake(), gate)
	if err != nil {
		t.Fatal(err)
	}
	e.latency.Push(scored(7, "192.0.2.1", 800))
	tr := e.LatencyTransport()
	tr.roundTrip = func(_ pool.ScoredIP, _ *http.Request) (*http.Response, error) {
		return newResponse(), nil
	}
	return e, tr
}

func bodyErrorResponse() *http.Response {
	return &http.Response{
		StatusCode:    http.StatusOK,
		ContentLength: -1,
		Body:          errorBody("x", errors.New("upstream body failed")),
	}
}

func readResponseBody(t *testing.T, tr *Transport, req *http.Request) error {
	t.Helper()
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	return err
}

func TestBodyFailurePenaltyAndQuarantine(t *testing.T) {
	clock := newFakeClock()
	e, tr := newFakeEdgeTransport(t, Config{
		Now:     clock.Now,
		Latency: pool.Config{MinimumScore: 1},
	}, nil, bodyErrorResponse)
	edge := Edge{PoolID: 7, IP: "192.0.2.1"}

	if err := readResponseBody(t, tr, newRequest(t)); err == nil {
		t.Fatal("expected a body error")
	}
	entry, _ := e.latency.Get(7, edge.IP)
	if entry.Score != 400 {
		t.Fatalf("score after one body failure = %v, want 400", entry.Score)
	}
	if e.IsQuarantined(edge) {
		t.Fatal("one body failure quarantined the edge")
	}

	if err := readResponseBody(t, tr, newRequest(t)); err == nil {
		t.Fatal("expected a second body error")
	}
	entry, _ = e.latency.Get(7, edge.IP)
	if entry.Score != 200 {
		t.Fatalf("score after two body failures = %v, want 200", entry.Score)
	}
	if !e.IsQuarantined(edge) {
		t.Fatal("two body failures inside the window did not quarantine the edge")
	}
	states := e.QuarantinedEdges()
	if len(states) != 1 || !states[0].QuarantineUntil.Equal(clock.Now().Add(DefaultQuarantine)) {
		t.Fatalf("quarantine states = %+v", states)
	}
}

func TestBodyFailureRecordedOncePerResponse(t *testing.T) {
	e, tr := newFakeEdgeTransport(t, Config{}, nil, bodyErrorResponse)
	resp, err := tr.RoundTrip(newRequest(t))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	buf := make([]byte, 8)
	n, readErr := resp.Body.Read(buf)
	if readErr == nil || n != 1 || string(buf[:n]) != "x" {
		t.Fatalf("first Read = (%d, %v, %q), want data plus the scripted error", n, readErr, buf[:n])
	}
	n, readErr = resp.Body.Read(buf)
	if readErr == nil || n != 0 {
		t.Fatalf("second Read = (%d, %v), want the scripted error without data", n, readErr)
	}
	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 400 {
		t.Fatalf("one response produced more than one penalty: score = %v", entry.Score)
	}
}

func TestBodyFailureEarlyEOF(t *testing.T) {
	e, tr := newFakeEdgeTransport(t, Config{}, nil, func() *http.Response {
		return &http.Response{
			StatusCode:    http.StatusOK,
			ContentLength: 3,
			Body:          io.NopCloser(strings.NewReader("x")),
		}
	})
	if err := readResponseBody(t, tr, newRequest(t)); err != nil {
		t.Fatalf("early EOF must keep the reader's EOF semantics: %v", err)
	}
	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 400 {
		t.Fatalf("early EOF score = %v, want one penalty", entry.Score)
	}
}

func TestBodyFailureSkipsRequestCancellation(t *testing.T) {
	e, tr := newFakeEdgeTransport(t, Config{}, nil, bodyErrorResponse)
	ctx, cancel := context.WithCancel(context.Background())
	req := newRequest(t).WithContext(ctx)
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	cancel()
	_, _ = io.ReadAll(resp.Body)

	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 800 || len(e.health.records) != 0 {
		t.Fatalf("cancellation changed edge health: score=%v records=%d", entry.Score, len(e.health.records))
	}
}

func TestBodyFailureCancellationErrorsAreDiscarded(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			e, tr := newFakeEdgeTransport(t, Config{}, nil, func() *http.Response {
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: -1,
					Body:          errorBody("", test.err),
				}
			})
			if err := readResponseBody(t, tr, newRequest(t)); !errors.Is(err, test.err) {
				t.Fatalf("Read error = %v, want %v", err, test.err)
			}
			entry, _ := e.latency.Get(7, "192.0.2.1")
			if entry.Score != 800 || len(e.health.records) != 0 {
				t.Fatalf("cancellation error changed health: score=%v records=%d", entry.Score, len(e.health.records))
			}
		})
	}
}

func TestBodyFailureNormalCloseDoesNotPenalize(t *testing.T) {
	e, tr := newFakeEdgeTransport(t, Config{}, nil, bodyErrorResponse)
	resp, err := tr.RoundTrip(newRequest(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 800 || len(e.health.records) != 0 {
		t.Fatalf("normal Close changed edge health: score=%v records=%d", entry.Score, len(e.health.records))
	}
}

func TestBodyFailureHTTPErrorWithCompleteBodyDoesNotPenalize(t *testing.T) {
	e, tr := newFakeEdgeTransport(t, Config{}, nil, func() *http.Response {
		return &http.Response{
			StatusCode:    http.StatusInternalServerError,
			ContentLength: 2,
			Body:          io.NopCloser(strings.NewReader("no")),
		}
	})
	if err := readResponseBody(t, tr, newRequest(t)); err != nil {
		t.Fatal(err)
	}
	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 800 || len(e.health.records) != 0 {
		t.Fatalf("HTTP 500 with a complete body changed health: score=%v records=%d", entry.Score, len(e.health.records))
	}
}

func TestBodyFailureBodylessResponseLengthDoesNotPenalize(t *testing.T) {
	tests := []struct {
		name   string
		method string
		status int
	}{
		{name: "head", method: http.MethodHead, status: http.StatusOK},
		{name: "not modified", method: http.MethodGet, status: http.StatusNotModified},
		{name: "no content", method: http.MethodGet, status: http.StatusNoContent},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			e, tr := newFakeEdgeTransport(t, Config{}, nil, func() *http.Response {
				return &http.Response{
					StatusCode:    test.status,
					ContentLength: 20,
					Body:          io.NopCloser(strings.NewReader("")),
				}
			})
			req, err := http.NewRequest(test.method, "http://example.com/x", nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := readResponseBody(t, tr, req); err != nil {
				t.Fatal(err)
			}
			entry, _ := e.latency.Get(7, "192.0.2.1")
			if entry.Score != 800 || len(e.health.records) != 0 {
				t.Fatalf("bodyless response changed health: score=%v records=%d", entry.Score, len(e.health.records))
			}
		})
	}
}

func TestBodyFailureBehindClosedGateIsDiscarded(t *testing.T) {
	gate := netgate.New(netgate.Config{Dial: failingDial()})
	gate.Probe(context.Background())
	e, tr := newFakeEdgeTransport(t, Config{}, gate, bodyErrorResponse)
	if err := readResponseBody(t, tr, newRequest(t)); err == nil {
		t.Fatal("expected the scripted body error")
	}
	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 800 || len(e.health.records) != 0 {
		t.Fatalf("closed gate recorded a body failure: score=%v records=%d", entry.Score, len(e.health.records))
	}
}

func TestBodyFailureCloseInterruptingPendingReadIsAttributed(t *testing.T) {
	started := make(chan struct{})
	closed := make(chan struct{})
	var closeOnce sync.Once
	newResponse := func() *http.Response {
		return &http.Response{
			StatusCode:    http.StatusOK,
			ContentLength: -1,
			Body: &readFuncBody{
				readFunc: func([]byte) (int, error) {
					close(started)
					<-closed
					return 0, errors.New("watchdog closed a stalled body")
				},
				closeFunc: func() error {
					closeOnce.Do(func() { close(closed) })
					return nil
				},
			},
		}
	}
	e, tr := newFakeEdgeTransport(t, Config{}, nil, newResponse)
	resp, err := tr.RoundTrip(newRequest(t))
	if err != nil {
		t.Fatal(err)
	}

	readDone := make(chan error, 1)
	go func() {
		_, readErr := resp.Body.Read(make([]byte, 1))
		readDone <- readErr
	}()
	<-started
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-readDone; err == nil {
		t.Fatal("pending Read did not observe Close")
	}

	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 400 {
		t.Fatalf("active-context Close interruption was not penalized: score = %v", entry.Score)
	}
}

func TestBodyFailureNegativeQuarantineStillPenalizes(t *testing.T) {
	e, tr := newFakeEdgeTransport(t, Config{
		Quarantine: -1,
		Latency:    pool.Config{MinimumScore: 1},
	}, nil, bodyErrorResponse)
	for range 2 {
		if err := readResponseBody(t, tr, newRequest(t)); err == nil {
			t.Fatal("expected the scripted body error")
		}
	}
	entry, _ := e.latency.Get(7, "192.0.2.1")
	if entry.Score != 200 {
		t.Fatalf("disabled quarantine also disabled penalty: score = %v", entry.Score)
	}
	if e.IsQuarantined(Edge{PoolID: 7, IP: "192.0.2.1"}) || len(e.health.records) != 0 {
		t.Fatal("negative quarantine did not disable failure tracking")
	}
}

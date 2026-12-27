package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

func TestTransportExcludeStaysWithinTopN(t *testing.T) {
	e, err := New(Config{TopN: 2}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.latency.Push(scored(1, "192.0.2.1", 900))
	e.latency.Push(scored(2, "192.0.2.2", 800))
	e.latency.Push(scored(3, "192.0.2.3", 700))
	ctx := WithExcludedEdges(context.Background(), Edge{PoolID: 1, IP: "192.0.2.1"})

	for range 200 {
		entry, selectErr := e.LatencyTransport().selectIPForContext(ctx)
		if selectErr != nil {
			t.Fatal(selectErr)
		}
		if entry.IP != "192.0.2.2" {
			t.Fatalf("exclusion selected outside Top-N: %+v", entry)
		}
	}
}

func TestTransportExcludeAllReturnsErrNoAvailableEdge(t *testing.T) {
	e, err := New(Config{TopN: 2}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.latency.Push(scored(1, "192.0.2.1", 900))
	e.latency.Push(scored(2, "192.0.2.2", 800))
	e.latency.Push(scored(3, "192.0.2.3", 700))
	ctx := WithExcludedEdges(context.Background(),
		Edge{PoolID: 1, IP: "192.0.2.1"},
		Edge{PoolID: 2, IP: "192.0.2.2"},
	)
	tr := e.LatencyTransport()
	tr.roundTrip = func(_ pool.ScoredIP, _ *http.Request) (*http.Response, error) {
		t.Fatal("an excluded edge reached the upstream")
		return nil, nil
	}

	resp, roundTripErr := tr.RoundTrip(newRequest(t).WithContext(ctx))
	if resp != nil || !errors.Is(roundTripErr, ErrNoAvailableEdge) {
		t.Fatalf("RoundTrip = (%v, %v), want ErrNoAvailableEdge", resp, roundTripErr)
	}
}

func TestTransportEmptyPoolFallbackAllowsExclusions(t *testing.T) {
	e, err := New(Config{}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithExcludedEdges(context.Background(), Edge{PoolID: 1, IP: "192.0.2.1"})
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/", nil)
	_, roundTripErr := e.LatencyTransport().RoundTrip(req.WithContext(ctx))
	if roundTripErr == nil || errors.Is(roundTripErr, ErrNoAvailableEdge) {
		t.Fatalf("empty pool with exclusions did not retain DNS fallback: %v", roundTripErr)
	}
}

func TestSelectionObserverReceivesSelectedEdge(t *testing.T) {
	var selected Edge
	e, tr := newFakeEdgeTransport(t, Config{}, nil, func() *http.Response {
		return &http.Response{
			StatusCode:    http.StatusOK,
			ContentLength: 2,
			Body:          io.NopCloser(strings.NewReader("ok")),
		}
	})
	ctx := WithSelectionObserver(context.Background(), func(edge Edge) {
		selected = edge
	})
	if err := readResponseBody(t, tr, newRequest(t).WithContext(ctx)); err != nil {
		t.Fatal(err)
	}
	if selected != (Edge{PoolID: 7, IP: "192.0.2.1"}) {
		t.Fatalf("observer received %+v", selected)
	}
	if len(e.health.records) != 0 {
		t.Fatal("normal observed response changed health")
	}
}

func TestSelectionObserverPanicIsolated(t *testing.T) {
	_, tr := newFakeEdgeTransport(t, Config{}, nil, func() *http.Response {
		return &http.Response{
			StatusCode:    http.StatusOK,
			ContentLength: 2,
			Body:          io.NopCloser(strings.NewReader("ok")),
		}
	})
	ctx := WithSelectionObserver(context.Background(), func(Edge) {
		panic("observer bug")
	})
	if err := readResponseBody(t, tr, newRequest(t).WithContext(ctx)); err != nil {
		t.Fatalf("observer panic affected the request: %v", err)
	}
}

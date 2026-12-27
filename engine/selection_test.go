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

func TestSelectionObserversComposeInRegistrationOrder(t *testing.T) {
	edge := Edge{PoolID: 7, IP: "192.0.2.1"}
	calls := []string{}
	ctx := context.Background()
	for _, name := range []string{"first", "second", "third"} {
		ctx = WithSelectionObserver(ctx, func(selected Edge) {
			if selected != edge {
				t.Errorf("observer received %+v, want %+v", selected, edge)
			}
			calls = append(calls, name)
		})
	}

	observeSelection(ctx, edge)
	if got := strings.Join(calls, ","); got != "first,second,third" {
		t.Fatalf("observer calls = %q, want registration order", got)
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
	calls := []string{}
	ctx := WithSelectionObserver(context.Background(), func(Edge) {
		calls = append(calls, "before")
	})
	ctx = WithSelectionObserver(ctx, func(Edge) {
		panic("observer bug")
	})
	ctx = WithSelectionObserver(ctx, func(Edge) {
		calls = append(calls, "after")
	})
	if err := readResponseBody(t, tr, newRequest(t).WithContext(ctx)); err != nil {
		t.Fatalf("observer panic affected the request: %v", err)
	}
	if got := strings.Join(calls, ","); got != "before,after" {
		t.Fatalf("observer calls = %q, want panic isolated from other observers", got)
	}
}

func TestSelectionObserverNilDisablesObservation(t *testing.T) {
	calls := []string{}
	parent := WithSelectionObserver(context.Background(), func(Edge) {
		calls = append(calls, "parent")
	})
	disabled := WithSelectionObserver(parent, nil)
	reenabled := WithSelectionObserver(disabled, func(Edge) {
		calls = append(calls, "child")
	})

	observeSelection(disabled, Edge{})
	observeSelection(parent, Edge{})
	observeSelection(reenabled, Edge{})
	if got := strings.Join(calls, ","); got != "parent,child" {
		t.Fatalf("observer calls = %q, want nil to disable only the derived context", got)
	}
}

func TestSelectionObserverDerivedContextDoesNotOverrideParent(t *testing.T) {
	calls := []string{}
	parent := WithSelectionObserver(context.Background(), func(Edge) {
		calls = append(calls, "parent")
	})
	derived, cancel := context.WithCancel(parent)
	defer cancel()
	derived = WithSelectionObserver(derived, func(Edge) {
		calls = append(calls, "derived")
	})
	sibling := WithSelectionObserver(parent, func(Edge) {
		calls = append(calls, "sibling")
	})

	observeSelection(parent, Edge{})
	observeSelection(derived, Edge{})
	observeSelection(sibling, Edge{})
	if got := strings.Join(calls, ","); got != "parent,parent,derived,parent,sibling" {
		t.Fatalf("observer calls = %q, want inherited observers and isolated branches", got)
	}
}

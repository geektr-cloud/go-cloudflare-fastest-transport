package engine

import (
	"context"
	"testing"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

func TestReportBodyFailurePenaltyQuarantineAndRecovery(t *testing.T) {
	clock := newFakeClock()
	e, err := New(Config{
		Now:     clock.Now,
		Latency: pool.Config{MinimumScore: 1},
	}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	edge := Edge{PoolID: 7, IP: "192.0.2.1"}
	e.latency.Push(scored(edge.PoolID, edge.IP, 800))

	e.ReportBodyFailure(edge)
	entry, _ := e.latency.Get(edge.PoolID, edge.IP)
	if entry.Score != 400 {
		t.Fatalf("score after one report = %v, want 400", entry.Score)
	}
	if e.IsQuarantined(edge) {
		t.Fatal("one report quarantined the edge")
	}

	e.ReportBodyFailure(edge)
	entry, _ = e.latency.Get(edge.PoolID, edge.IP)
	if entry.Score != 200 {
		t.Fatalf("score after two reports = %v, want 200", entry.Score)
	}
	if !e.IsQuarantined(edge) {
		t.Fatal("two reports inside the window did not quarantine the edge")
	}
	states := e.QuarantinedEdges()
	if len(states) != 1 || !states[0].QuarantineUntil.Equal(clock.Now().Add(DefaultQuarantine)) {
		t.Fatalf("quarantine states = %+v", states)
	}

	clock.Advance(DefaultQuarantine)
	if !e.IsQuarantined(edge) {
		t.Fatal("quarantine expired without a successful probe")
	}
	if held := e.recordLatency(measurement{poolID: edge.PoolID, ip: edge.IP, score: 1000}); !held {
		t.Fatal("recovery probe was not accepted by the pool")
	}
	if e.IsQuarantined(edge) {
		t.Fatal("successful post-expiry probe did not release quarantine")
	}
}

func TestReportBodyFailureBehindClosedGateIsDiscarded(t *testing.T) {
	gate := netgate.New(netgate.Config{Dial: failingDial()})
	gate.Probe(context.Background())
	e, err := New(Config{Latency: pool.Config{MinimumScore: 1}}, newFake(), gate)
	if err != nil {
		t.Fatal(err)
	}
	edge := Edge{PoolID: 7, IP: "192.0.2.1"}
	e.latency.Push(scored(edge.PoolID, edge.IP, 800))

	e.ReportBodyFailure(edge)
	e.ReportBodyFailure(edge)
	entry, _ := e.latency.Get(edge.PoolID, edge.IP)
	if entry.Score != 800 || len(e.health.records) != 0 {
		t.Fatalf("closed gate recorded a failure: score=%v records=%d", entry.Score, len(e.health.records))
	}
}

func TestReportBodyFailurePenalizesBothPoolsAndRecordsHealthOnce(t *testing.T) {
	e, err := New(Config{
		Latency: pool.Config{MinimumScore: 1},
		Speed:   pool.Config{MinimumScore: 1},
	}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	edge := Edge{PoolID: 7, IP: "192.0.2.1"}
	e.latency.Push(scored(edge.PoolID, edge.IP, 800))
	e.speed.Push(scored(edge.PoolID, edge.IP, 1600))

	e.ReportBodyFailure(edge)
	latency, _ := e.latency.Get(edge.PoolID, edge.IP)
	speed, _ := e.speed.Get(edge.PoolID, edge.IP)
	if latency.Score != 400 || speed.Score != 800 {
		t.Fatalf("scores after one report = latency %v, speed %v", latency.Score, speed.Score)
	}
	if e.IsQuarantined(edge) {
		t.Fatal("one report counted as two health failures across the pools")
	}

	e.ReportBodyFailure(edge)
	latency, _ = e.latency.Get(edge.PoolID, edge.IP)
	speed, _ = e.speed.Get(edge.PoolID, edge.IP)
	if latency.Score != 200 || speed.Score != 400 {
		t.Fatalf("scores after two reports = latency %v, speed %v", latency.Score, speed.Score)
	}
	if !e.IsQuarantined(edge) {
		t.Fatal("two reports did not quarantine the shared identity")
	}
	if states := e.QuarantinedEdges(); len(states) != 1 {
		t.Fatalf("quarantine states = %+v, want one shared identity", states)
	}
}

func TestReportBodyFailureUnknownEdgeCreatesNoState(t *testing.T) {
	e, err := New(Config{Latency: pool.Config{MinimumScore: 1}}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	held := Edge{PoolID: 7, IP: "192.0.2.1"}
	e.latency.Push(scored(held.PoolID, held.IP, 800))
	unknown := []Edge{
		{PoolID: 8, IP: held.IP},
		{PoolID: held.PoolID, IP: "192.0.2.2"},
	}
	for _, edge := range unknown {
		e.ReportBodyFailure(edge)
		e.ReportBodyFailure(edge)
	}

	entry, _ := e.latency.Get(held.PoolID, held.IP)
	if entry.Score != 800 || len(e.health.records) != 0 {
		t.Fatalf("unknown edge changed state: score=%v records=%d", entry.Score, len(e.health.records))
	}
}

func TestReportBodyFailureInvalidIPIsNoOp(t *testing.T) {
	tests := []struct {
		name string
		ip   string
	}{
		{name: "empty", ip: ""},
		{name: "malformed", ip: "not an IP"},
		{name: "out of range", ip: "192.0.2.999"},
		{name: "surrounding space", ip: " 192.0.2.1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			e, err := New(Config{Latency: pool.Config{MinimumScore: 1}}, newFake(), nil)
			if err != nil {
				t.Fatal(err)
			}
			edge := Edge{PoolID: 7, IP: test.ip}
			// Hold the invalid value deliberately: validation, rather than an
			// ordinary lookup miss, must make the report a no-op.
			e.latency.Push(scored(edge.PoolID, edge.IP, 800))
			e.ReportBodyFailure(edge)
			e.ReportBodyFailure(edge)

			entry, ok := e.latency.Get(edge.PoolID, edge.IP)
			if !ok || entry.Score != 800 || len(e.health.records) != 0 {
				t.Fatalf("invalid IP changed state: entry=%+v held=%v records=%d", entry, ok, len(e.health.records))
			}
		})
	}
}

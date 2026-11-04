package probe

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// newProber points both endpoints at srv, dialled by its IP.
func newProber(t *testing.T, srv *httptest.Server, latencyPath, speedPath string) (*Prober, string) {
	t.Helper()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatal(err)
	}

	p, err := New(Config{
		LatencyURL: "http://edge.example.com:" + port + latencyPath,
		SpeedURL:   "http://edge.example.com:" + port + speedPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, host
}

func TestLatencyMeasuresReachableEndpoint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "edge.example.com:"+strings.Split(r.Host, ":")[1] {
			t.Errorf("Host header was not preserved: %q", r.Host)
		}
		time.Sleep(20 * time.Millisecond)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	p, ip := newProber(t, srv, "/trace", "/down")

	d, ok := p.Latency(context.Background(), ip, 2*time.Second)
	if !ok {
		t.Fatal("latency probe failed against a reachable endpoint")
	}
	if d < 20*time.Millisecond {
		t.Fatalf("latency %v is below the server's 20ms delay; the handshake is not included", d)
	}
}

func TestLatencyFailsOnUnreachableIP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	// A port nothing listens on: bind, note the port, release it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot reserve a port: %v", err)
	}
	deadPort := ln.Addr().(*net.TCPAddr).Port
	ln.Close()

	u := "http://edge.example.com:" + strconv.Itoa(deadPort) + "/trace"
	p2, err := New(Config{LatencyURL: u, SpeedURL: u})
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := p2.Latency(context.Background(), "127.0.0.1", 300*time.Millisecond); ok {
		t.Fatalf("probe succeeded against closed port %d", deadPort)
	}
}

// A hung endpoint must not block a patrol.
func TestLatencyHonoursTimeout(t *testing.T) {
	blocked := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-blocked:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(blocked)

	p, ip := newProber(t, srv, "/trace", "/down")

	start := time.Now()
	if _, ok := p.Latency(context.Background(), ip, 100*time.Millisecond); ok {
		t.Fatal("probe succeeded against a hanging endpoint")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("probe took %v for a 100ms timeout", elapsed)
	}
}

// An edge that answers 403 is refusing the zone, not being slow. Counting it as
// a measurement gives it a good score and then rejects real requests.
func TestLatencyRejectsRefusedStatus(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "no", int(status))
		}))
		p, ip := newProber(t, srv, "/trace", "/down")

		if _, ok := p.Latency(context.Background(), ip, 2*time.Second); ok {
			t.Errorf("%d counted as a measurement; the edge refused the zone", status)
		}
		srv.Close()
	}
}

// A 5xx is the zone's origin failing, not the edge refusing us — disqualifying
// every edge during an origin outage would empty the pools exactly when they
// are needed.
func TestLatencyAcceptsServerErrorStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	p, ip := newProber(t, srv, "/trace", "/down")
	if _, ok := p.Latency(context.Background(), ip, 2*time.Second); !ok {
		t.Fatal("a 500 must still yield a latency measurement")
	}
}

func TestLatencyDoesNotFollowRedirects(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.URL.Path == "/trace" {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
			return
		}
	}))
	defer srv.Close()

	p, ip := newProber(t, srv, "/trace", "/down")

	if _, ok := p.Latency(context.Background(), ip, 2*time.Second); !ok {
		t.Fatal("redirect response should still measure")
	}
	if hits != 1 {
		t.Fatalf("followed the redirect: %d requests", hits)
	}
}

func TestSpeedMeasuresThroughput(t *testing.T) {
	const total = 4 << 20
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		chunk := []byte(strings.Repeat("x", 64<<10))
		for written := 0; written < total; written += len(chunk) {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			time.Sleep(2 * time.Millisecond)
		}
	}))
	defer srv.Close()

	p, ip := newProber(t, srv, "/trace", "/down")

	speed, ok := p.Speed(context.Background(), ip, 300*time.Millisecond)
	if !ok {
		t.Fatal("speed probe failed")
	}
	if speed <= 0 {
		t.Fatalf("speed = %v", speed)
	}
	// Loose lower bound: the point is that it counted bytes, not that the local
	// loopback is fast.
	if speed < 100<<10 {
		t.Fatalf("speed %v bytes/s is implausibly low for loopback", speed)
	}
}

// A stalled transfer reports the throughput it achieved, not the throughput it
// was promised.
func TestSpeedCountsOnlyWhatArrived(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "10485760") // promise 10MB
		w.Write([]byte(strings.Repeat("y", 64<<10))) // deliver 64KB
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	p, ip := newProber(t, srv, "/trace", "/down")

	speed, ok := p.Speed(context.Background(), ip, 150*time.Millisecond)
	if !ok {
		t.Fatal("speed probe failed")
	}

	// 64KB in 150ms ≈ 426KB/s. If it trusted Content-Length the number would be
	// orders of magnitude larger.
	if speed > 2<<20 {
		t.Fatalf("speed %v bytes/s suggests Content-Length was trusted", speed)
	}
}

func TestSpeedReportsFailureWhenNothingArrives(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	p, ip := newProber(t, srv, "/trace", "/down")

	if _, ok := p.Speed(context.Background(), ip, 100*time.Millisecond); ok {
		t.Fatal("a transfer that delivered no bytes must report failure, not zero throughput")
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	cases := map[string]Config{
		"bad latency url": {LatencyURL: "://nope"},
		"bad speed url":   {SpeedURL: "://nope"},
		"wrong scheme":    {LatencyURL: "ftp://example.com/x"},
		"no host":         {LatencyURL: "https:///path"},
	}
	for name, cfg := range cases {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestNewAppliesDefaults(t *testing.T) {
	p, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if p.latencyURL.String() != DefaultLatencyURL {
		t.Errorf("latency url = %q", p.latencyURL)
	}
	if p.speedURL.String() != DefaultSpeedURL {
		t.Errorf("speed url = %q", p.speedURL)
	}
}

// The rate is computed over the middle of the transfer, so the slow start does
// not drag it down and the tail does not decide it.
func TestSpeedTrimsTheEnds(t *testing.T) {
	// 10 samples: the first and last tenths carry no bytes, the middle is a
	// steady 1 MB/s.
	var samples []sample
	var n int64
	for i := 0; i < 10; i++ {
		samples = append(samples, sample{at: time.Duration(i) * 100 * time.Millisecond, n: n})
		if i >= 1 && i < 9 {
			n += 100 << 10 // 100 KiB per 100ms = 1 MB/s
		}
	}

	got := trimmedRate(samples)
	if got < 900<<10 || got > 1100<<10 {
		t.Fatalf("trimmedRate = %.0f B/s, want ~1 MB/s", got)
	}
}

// A transfer with no middle at all must not divide by zero or report an
// invented rate.
func TestSpeedTrimsDegenerateTransfers(t *testing.T) {
	if got := trimmedRate(nil); got != 0 {
		t.Fatalf("empty trace = %v", got)
	}
	if got := trimmedRate([]sample{{at: 0, n: 1000}}); got != 0 {
		t.Fatalf("single sample = %v", got)
	}
	// Everything arrived at once and then stalled: the measurable middle is
	// empty, so the honest answer is zero rather than infinity.
	if got := trimmedRate([]sample{{at: 0, n: 1000}, {at: 150 * time.Millisecond, n: 1000}}); got != 0 {
		t.Fatalf("stalled transfer = %v", got)
	}
}

package engine

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

// ErrNoSnapshot means there is no usable candidate snapshot on disk.
var ErrNoSnapshot = errors.New("engine: no candidate snapshot")

// Snapshot is what the pools held when it was written.
//
// It exists to make a restart cheap: without it, startup re-samples every
// address pool and the relay serves unoptimised until that finishes. The scores
// are recorded for operators reading the file, not for the engine — a score is
// an opinion about a moment, and the moment has passed. Loading a snapshot
// yields *candidates*, which are measured again before anything is admitted.
type Snapshot struct {
	SavedAt time.Time
	Latency []pool.ScoredIP
	Speed   []pool.ScoredIP
}

// Empty reports whether the snapshot holds no candidates at all.
func (s *Snapshot) Empty() bool {
	return s == nil || (len(s.Latency) == 0 && len(s.Speed) == 0)
}

// Candidates returns the distinct IPs in the snapshot, keeping the first known
// PoolID for each.
func (s *Snapshot) Candidates() []target {
	if s.Empty() {
		return nil
	}

	seen := make(map[string]pool.PoolID, len(s.Latency)+len(s.Speed))
	out := make([]target, 0, len(s.Latency)+len(s.Speed))

	add := func(entries []pool.ScoredIP) {
		for _, e := range entries {
			if _, ok := seen[e.IP]; ok {
				continue
			}
			seen[e.IP] = e.PoolID
			out = append(out, target{poolID: e.PoolID, ip: e.IP})
		}
	}
	add(s.Latency)
	add(s.Speed)
	return out
}

const snapshotHeader = "kind,ip,pool_id,score"

// LoadSnapshot reads a candidate snapshot. A missing file is ErrNoSnapshot, not
// an error: the first run on any host has none.
func LoadSnapshot(path string) (*Snapshot, error) {
	if path == "" {
		return nil, ErrNoSnapshot
	}

	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNoSnapshot
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.Comment = '#'
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("parse snapshot: %w", err)
	}

	snap := &Snapshot{SavedAt: time.Now()}
	for i, row := range rows {
		if i == 0 && len(row) > 0 && row[0] == "kind" {
			continue
		}
		if len(row) < 4 {
			continue
		}

		score, err := strconv.ParseFloat(row[3], 64)
		if err != nil {
			continue
		}
		id, err := strconv.ParseUint(row[2], 10, 32)
		if err != nil {
			continue
		}

		entry := pool.ScoredIP{PoolID: pool.PoolID(id), IP: row[1], Score: score}
		switch row[0] {
		case "latency":
			snap.Latency = append(snap.Latency, entry)
		case "speed":
			snap.Speed = append(snap.Speed, entry)
		}
	}

	if snap.Empty() {
		return nil, ErrNoSnapshot
	}
	return snap, nil
}

// SaveSnapshot writes a snapshot atomically.
//
// Atomic because the file is read on the next boot: a crash halfway through a
// non-atomic write would leave a truncated snapshot that loads as "half the IPs
// are gone" rather than as a clear failure.
func SaveSnapshot(path string, snap Snapshot) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}

	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}

	if _, err := fmt.Fprintf(f, "# saved %s\n", time.Now().UTC().Format(time.RFC3339)); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}

	w := csv.NewWriter(f)
	_ = w.Write([]string{"kind", "ip", "pool_id", "score"})

	write := func(kind string, entries []pool.ScoredIP) {
		for _, e := range entries {
			_ = w.Write([]string{
				kind,
				e.IP,
				strconv.FormatUint(uint64(e.PoolID), 10),
				strconv.FormatFloat(e.Score, 'f', 1, 64),
			})
		}
	}
	write("latency", snap.Latency)
	write("speed", snap.Speed)

	w.Flush()
	flushErr := w.Error()

	if err := f.Close(); err != nil && flushErr == nil {
		flushErr = err
	}
	if flushErr != nil {
		_ = os.Remove(tmp)
		return flushErr
	}

	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// snapshot collects the current pools, best first, capped at topN each.
func (e *Engine) snapshot() Snapshot {
	cap_ := e.cfg.TopN
	if cap_ <= 0 {
		cap_ = 3
	}

	return Snapshot{
		SavedAt: time.Now(),
		Latency: e.latency.TopN(cap_),
		Speed:   e.speed.TopN(cap_),
	}
}

// saveSnapshot writes the current pools, best effort.
func (e *Engine) saveSnapshot() {
	path := e.cfg.SnapshotPath
	if path == "" {
		return
	}

	snap := e.snapshot()
	if snap.Empty() {
		// Nothing measured yet. Writing an empty file would look like a warm
		// start on the next boot and send Initialize down the wrong path.
		return
	}
	if err := SaveSnapshot(path, snap); err != nil {
		log.Printf("snapshot write failed: %v", err)
	}
}

// bootstrapCandidates resolves the upstream host and treats what DNS says as a
// candidate list.
//
// Cheaper and better targeted than sampling every published range: the hostname
// a client actually uses resolves to edges Cloudflare believes are appropriate
// from here, which is a far stronger prior than one random IP per /24.
func bootstrapCandidates(ctx context.Context, host string) []target {
	if host == "" {
		return nil
	}

	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
	if err != nil || len(ips) == 0 {
		return nil
	}

	out := make([]target, 0, len(ips))
	seen := make(map[string]bool, len(ips))
	for _, ip := range ips {
		s := ip.Unmap().String()
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, target{poolID: pool.PoolIDForIP(s), ip: s})
	}

	sort.Slice(out, func(i, j int) bool { return out[i].ip < out[j].ip })
	return out
}

// initialCandidates returns the first candidate list to measure at startup:
// the last snapshot if one exists, otherwise whatever the bootstrap host
// resolves to.
func (e *Engine) initialCandidates(ctx context.Context) []target {
	if snap, err := LoadSnapshot(e.cfg.SnapshotPath); err == nil {
		if candidates := snap.Candidates(); len(candidates) > 0 {
			log.Printf("bootstrapping from %d snapshot candidates", len(candidates))
			return candidates
		}
	} else if !errors.Is(err, ErrNoSnapshot) {
		log.Printf("snapshot unreadable, falling back to DNS: %v", err)
	}

	if candidates := bootstrapCandidates(ctx, e.cfg.BootstrapHost); len(candidates) > 0 {
		log.Printf("bootstrapping from %s (%d addresses)", e.cfg.BootstrapHost, len(candidates))
		return candidates
	}

	return nil
}

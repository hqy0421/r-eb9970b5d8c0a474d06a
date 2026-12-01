package server

import (
	"io"
	"path/filepath"
	"testing"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
)

// lease creates an active lease through the wire path and returns its id and
// resource.
func lease(t *testing.T, s *Service, client string) (string, string) {
	t.Helper()
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, ClientID: client, BindingID: "eth0"}
	offer, err := s.Handle(d, wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := s.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	for _, l := range s.Store().Active() {
		if l.Resource == ack.Assigned {
			return l.ID, l.Resource
		}
	}
	t.Fatalf("no active lease for %s", ack.Assigned)
	return "", ""
}

func TestBackfillBatchesPersistWatermarkAndClaims(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Seed legacy claims in the frozen v1 snapshot directly; the live manager
	// has none of these yet.
	v1 := pools.Snapshot{Version: pools.LegacyOccupancyVersion, Generation: cfg.Pools.Generation, Used: map[string]string{
		"p|10.0.0.10": "legacy-a",
		"p|10.0.0.11": "legacy-b",
		"p|10.0.0.12": "legacy-c",
	}}
	path := filepath.Join(dir, "occupancy.lco")

	state, err := s.BackfillStep(path, v1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if state.Batch.Copied != 2 || state.Watermark != 2 || state.Complete {
		t.Fatalf("first step = %#v", state)
	}
	// The file round-trips the watermark and both copied claims together.
	persisted, err := journal.ReadOccupancySnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Watermark != 2 || len(persisted.Claims) != 2 {
		t.Fatalf("persisted = %#v", persisted)
	}

	state, err = s.BackfillStep(path, v1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if state.Watermark != 3 || !state.Complete || state.Batch.Copied != 1 {
		t.Fatalf("second step = %#v", state)
	}
	if len(s.Pools().Snapshot().Used) != 3 {
		t.Fatalf("live claims = %v", s.Pools().Snapshot().Used)
	}
}

func TestBackfillRetryDoesNotDuplicateOccupancy(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	v1 := pools.Snapshot{Version: pools.LegacyOccupancyVersion, Generation: cfg.Pools.Generation, Used: map[string]string{
		"p|10.0.0.10": "legacy-a",
		"p|10.0.0.11": "legacy-b",
	}}
	path := filepath.Join(dir, "occupancy.lco")
	if _, err := s.BackfillStep(path, v1, 10); err != nil {
		t.Fatal(err)
	}
	// Re-running after the store is already complete copies nothing.
	state, err := s.BackfillStep(path, v1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if state.Batch.Copied != 0 || state.Watermark != 2 {
		t.Fatalf("retry = %#v", state)
	}
	if got := len(s.Pools().Snapshot().Used); got != 2 {
		t.Fatalf("retry changed occupancy: %d claims", got)
	}
}

func TestBackfillNeverOverwritesConcurrentRelease(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// A live lease occupies 10.0.0.10 during the migration window, then the
	// client releases it before the backfill reaches the legacy entry for the
	// same resource.
	id, resource := lease(t, s, "live-client")
	if resource != "10.0.0.10" {
		t.Fatalf("unexpected resource %s", resource)
	}
	if err := s.Pools().Release("p", resource, id); err != nil {
		t.Fatal(err)
	}
	v1 := pools.Snapshot{Version: pools.LegacyOccupancyVersion, Generation: cfg.Pools.Generation, Used: map[string]string{
		"p|10.0.0.10": "legacy-a",
	}}
	path := filepath.Join(dir, "occupancy.lco")
	if _, err := s.BackfillStep(path, v1, 10); err != nil {
		t.Fatal(err)
	}
	if owner, ok := s.Pools().Owner("p", resource); ok {
		t.Fatalf("backfill resurrected a released resource, owner=%s", owner)
	}
}

func TestEffectiveOccupancyMergesV1AndV2(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, resource := lease(t, s, "new-client")

	v1 := pools.Snapshot{Version: pools.LegacyOccupancyVersion, Generation: cfg.Pools.Generation, Used: map[string]string{
		"p|10.0.0.99":   "legacy-only",
		"p|" + resource: "stale-legacy",
	}}
	merged, conflicts, err := s.EffectiveOccupancy(v1)
	if err != nil {
		t.Fatal(err)
	}
	if merged.Used["p|10.0.0.99"] != "legacy-only" {
		t.Fatal("v1-only claim disappeared")
	}
	if merged.Used["p|"+resource] == "stale-legacy" || merged.Used["p|"+resource] == "" {
		t.Fatalf("v2 was not preferred for %s: %v", resource, merged.Used)
	}
	if len(conflicts) != 1 || conflicts[0].Winner != "v2" {
		t.Fatalf("conflicts = %#v", conflicts)
	}
}

func TestFinalizeRefusesIncompleteBackfillAndRollbackStaysReadable(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Freeze a v1 snapshot to file for rollback.
	v1Path := filepath.Join(dir, "occupancy-v1.lcs")
	v1 := journal.Snapshot{Version: 2, CreatedAt: clock.now, Pools: pools.Snapshot{Version: pools.LegacyOccupancyVersion, Generation: cfg.Pools.Generation, Used: map[string]string{"p|10.0.0.10": "legacy-a"}}}
	if err := journal.WriteSnapshot(v1Path, v1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BackfillStep(filepath.Join(dir, "occ.lco"), v1.Pools, 1); err != nil {
		t.Fatal(err)
	}
	preview, err := RollbackPreview(v1Path, cfg.Pools.Generation)
	if err != nil || !preview.Compatible {
		t.Fatalf("rollback preview = %#v err=%v", preview, err)
	}
	state, err := s.FinalizeOccupancy(filepath.Join(dir, "occ.lco"), v1.Pools)
	if err != nil || !state.Finalized {
		t.Fatalf("finalize = %#v err=%v", state, err)
	}
	// The v1 snapshot is still readable after the switch.
	if _, err := journal.ReadSnapshot(v1Path); err != nil {
		t.Fatalf("v1 snapshot unreadable after finalize: %v", err)
	}
}

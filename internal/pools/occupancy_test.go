package pools

import (
	"reflect"
	"testing"
)

func occupancyManager(t *testing.T) *Manager {
	t.Helper()
	m, err := NewManager(configForTest())
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func claim(t *testing.T, m *Manager, poolID, resource, leaseID string) {
	t.Helper()
	if err := m.Claim(poolID, resource, leaseID); err != nil {
		t.Fatalf("claim %s: %v", resource, err)
	}
}

func TestSnapshotV2CarriesDefinitionsAndTypes(t *testing.T) {
	m := occupancyManager(t)
	claim(t, m, "default", "10.0.0.10", "lease-a")
	pd, err := m.Candidate("pd", "6:a:x", "")
	if err != nil {
		t.Fatal(err)
	}
	claim(t, m, "pd", pd, "lease-pd")

	snapshot := m.SnapshotV2()
	if err := snapshot.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	addr := snapshot.Claims["default|10.0.0.10"]
	if addr.ResourceType != ResourceAddress {
		t.Fatalf("addr type = %q", addr.ResourceType)
	}
	if addr.PoolDigest == "" || addr.PoolDigest != snapshot.Definitions["default"].Digest {
		t.Fatalf("addr digest not bound to pool definition")
	}
	prefix := snapshot.Claims["pd|"+pd]
	if prefix.ResourceType != ResourcePrefix {
		t.Fatalf("prefix type = %q", prefix.ResourceType)
	}
	if prefix.Generation == 0 {
		t.Fatalf("claim has no generation")
	}
}

func TestNewClaimGenerationAdvancesOnRenelease(t *testing.T) {
	m := occupancyManager(t)
	claim(t, m, "default", "10.0.0.10", "offer")
	firstGen := m.SnapshotV2().Claims["default|10.0.0.10"].Generation
	if err := m.Transfer("default", "10.0.0.10", "offer", "active"); err != nil {
		t.Fatal(err)
	}
	secondGen := m.SnapshotV2().Claims["default|10.0.0.10"].Generation
	if secondGen <= firstGen {
		t.Fatalf("transfer did not advance generation: %d -> %d", firstGen, secondGen)
	}
	if err := m.Release("default", "10.0.0.10", "active"); err != nil {
		t.Fatal(err)
	}
	released := m.SnapshotV2().Claims["default|10.0.0.10"]
	if !released.Released || released.Generation <= secondGen || released.LeaseID != "" {
		t.Fatalf("release tombstone = %#v", released)
	}
	if _, ok := m.SnapshotV2().Claims["default|10.0.0.10"]; !ok {
		t.Fatal("release did not keep a tombstone")
	}
}

func TestMergeV1V2PrefersCommittedGeneration(t *testing.T) {
	v1 := Snapshot{Version: LegacyOccupancyVersion, Generation: 2, Used: map[string]string{
		"default|10.0.0.10": "old-lease",
		"default|10.0.0.11": "kept-lease",
	}, Cursors: map[string]string{"default": "10.0.0.11"}}
	definitions := []PoolDefinition{{PoolID: "default", Family: IPv4, ResourceType: ResourceAddress, Digest: "d"}}
	v2 := NewSnapshotV2(2, definitions)
	v2.Claims["default|10.0.0.10"] = ClaimV2{LeaseID: "new-lease", Generation: 5, ResourceType: ResourceAddress, PoolDigest: "d"}
	v2.Claims["default|10.0.0.12"] = ClaimV2{Generation: 3, ResourceType: ResourceAddress, PoolDigest: "d", Released: true}

	merged, conflicts, err := MergeV1V2(v1, v2)
	if err != nil {
		t.Fatal(err)
	}
	if merged.Used["default|10.0.0.10"] != "new-lease" {
		t.Fatalf("newer v2 generation did not win: %v", merged.Used)
	}
	if merged.Used["default|10.0.0.11"] != "kept-lease" {
		t.Fatalf("v1-only claim lost on merge")
	}
	if _, ok := merged.Used["default|10.0.0.12"]; ok {
		t.Fatalf("v2 release tombstone resurrected the resource")
	}
	if len(conflicts) != 1 || conflicts[0].Key != "default|10.0.0.10" || conflicts[0].Winner != "v2" {
		t.Fatalf("conflicts = %#v", conflicts)
	}
}

func TestBackfillDoesNotOverwriteConcurrentReleaseOrRenewal(t *testing.T) {
	v1 := Snapshot{Version: LegacyOccupancyVersion, Generation: 2, Used: map[string]string{
		"default|10.0.0.10": "legacy-a",
		"default|10.0.0.11": "legacy-b",
		"default|10.0.0.12": "legacy-c",
	}}
	definitions := []PoolDefinition{{PoolID: "default", Family: IPv4, ResourceType: ResourceAddress, Digest: "d"}}
	v2 := NewSnapshotV2(2, definitions)
	// The migration window claims a concurrent release and a renewal.
	v2.Claims["default|10.0.0.10"] = ClaimV2{Generation: 9, ResourceType: ResourceAddress, PoolDigest: "d", Released: true}
	v2.Claims["default|10.0.0.11"] = ClaimV2{LeaseID: "renewed-b", Generation: 7, ResourceType: ResourceAddress, PoolDigest: "d"}

	next, result := BackfillBatch(v1, v2, 256)
	if result.Copied != 1 {
		t.Fatalf("copied = %d, want only the untouched key", result.Copied)
	}
	if next.Claims["default|10.0.0.10"].Released != true {
		t.Fatal("backfill overwrote a concurrent release")
	}
	if next.Claims["default|10.0.0.11"].LeaseID != "renewed-b" || next.Claims["default|10.0.0.11"].Generation != 7 {
		t.Fatal("backfill overwrote a concurrent renewal")
	}
	if next.Claims["default|10.0.0.12"].LeaseID != "legacy-c" || next.Claims["default|10.0.0.12"].Generation != BackfillGeneration {
		t.Fatalf("untouched key not backfilled: %#v", next.Claims["default|10.0.0.12"])
	}
}

func TestBackfillIsIdempotentAndAdvancesWatermark(t *testing.T) {
	v1 := Snapshot{Version: LegacyOccupancyVersion, Generation: 2, Used: map[string]string{
		"default|10.0.0.10": "a",
		"default|10.0.0.11": "b",
		"default|10.0.0.12": "c",
	}}
	definitions := []PoolDefinition{{PoolID: "default", Family: IPv4, ResourceType: ResourceAddress, Digest: "d"}}
	v2 := NewSnapshotV2(2, definitions)

	next, first := BackfillBatch(v1, v2, 2)
	if first.Copied != 2 || next.Watermark != 2 || BackfillComplete(v1, next) {
		t.Fatalf("first batch = %#v watermark=%d", first, next.Watermark)
	}
	// Re-running the same batch against the same starting state is
	// deterministic: a failed write that never persisted copies nothing new.
	replayed, replayedBatch := BackfillBatch(v1, v2, 2)
	if replayedBatch.Copied != first.Copied || replayed.Watermark != next.Watermark {
		t.Fatalf("replay diverged: %#v vs %#v", replayedBatch, first)
	}
	// Retrying against the already-persisted state copies nothing for keys
	// that were already committed.
	_, retry := BackfillBatch(v1, next, 2)
	if retry.Copied != 1 || next.Claims["default|10.0.0.12"].LeaseID != "" {
		t.Fatalf("retry copied an already-committed key: %#v", retry)
	}
	final, last := BackfillBatch(v1, next, 0)
	if last.Copied != 1 || final.Watermark != 3 || !BackfillComplete(v1, final) {
		t.Fatalf("final batch = %#v", last)
	}
}

func TestRestoreV2RejectsChangedDefinition(t *testing.T) {
	m := occupancyManager(t)
	claim(t, m, "default", "10.0.0.10", "a")
	snapshot := m.SnapshotV2()

	other, err := NewManager(configForTest())
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Definitions["default"] = PoolDefinition{PoolID: "default", Family: IPv4, ResourceType: ResourceAddress, Digest: "different"}
	if err := other.RestoreV2(snapshot); err == nil {
		t.Fatal("restore accepted a claim bound to a changed definition")
	}
}

func TestRestoreV2RoundTripsGenerations(t *testing.T) {
	m := occupancyManager(t)
	claim(t, m, "default", "10.0.0.10", "a")
	_ = m.Transfer("default", "10.0.0.10", "a", "b")
	snapshot := m.SnapshotV2()

	fresh := occupancyManager(t)
	if err := fresh.RestoreV2(snapshot); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fresh.SnapshotV2().Claims, snapshot.Claims) {
		t.Fatalf("claims changed across round trip")
	}
	if got := fresh.SnapshotV2().Claims["default|10.0.0.10"].Generation; got != snapshot.Claims["default|10.0.0.10"].Generation {
		t.Fatalf("generation not preserved: %d", got)
	}
}

func TestApplyBackfillKeepsHigherLiveGeneration(t *testing.T) {
	m := occupancyManager(t)
	claim(t, m, "default", "10.0.0.10", "live")
	_ = m.Release("default", "10.0.0.10", "live")
	live := m.SnapshotV2().Claims["default|10.0.0.10"]

	definitions := []PoolDefinition{{PoolID: "default", Family: IPv4, ResourceType: ResourceAddress, Digest: live.PoolDigest}}
	backfilled := NewSnapshotV2(2, definitions)
	backfilled.Claims["default|10.0.0.10"] = ClaimV2{LeaseID: "legacy", Generation: BackfillGeneration, ResourceType: ResourceAddress, PoolDigest: live.PoolDigest}
	backfilled.Watermark = 1

	if err := m.ApplyBackfill(backfilled); err != nil {
		t.Fatal(err)
	}
	if got := m.SnapshotV2().Claims["default|10.0.0.10"]; !got.Released || got.Generation != live.Generation {
		t.Fatalf("backfill replaced a newer live tombstone: %#v", got)
	}
	if m.BackfillWatermark() != 1 {
		t.Fatal("watermark did not advance")
	}
}

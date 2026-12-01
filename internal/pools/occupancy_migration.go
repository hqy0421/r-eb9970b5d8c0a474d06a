package pools

// Migration-window helpers: read merging and batched backfill.

import (
	"fmt"
	"sort"
)

// MergeConflict records a resource that exists in both snapshots. The v2
// record always wins because it carries a committed generation, while a v1
// entry has no generation (implicitly zero).
type MergeConflict struct {
	Key        string `json:"key"`
	V1Lease    string `json:"v1_lease,omitempty"`
	V2Lease    string `json:"v2_lease,omitempty"`
	V2Gen      uint64 `json:"v2_generation"`
	V2Released bool   `json:"v2_released"`
	Winner     string `json:"winner"`
}

// MergeV1V2 produces the effective v1-shaped occupancy view from the frozen
// v1 snapshot and the live v2 overlay. For the same resource the committed v2
// generation wins, including a release tombstone (which removes the claim). A
// v1 entry with no v2 counterpart remains visible, so a backfill does not need
// to have run for reads to be correct.
func MergeV1V2(v1 Snapshot, v2 SnapshotV2) (Snapshot, []MergeConflict, error) {
	if err := v2.Validate(); err != nil {
		return Snapshot{}, nil, err
	}
	out := Snapshot{Generation: v1.Generation, Used: map[string]string{}, Cursors: map[string]string{}}
	for key, owner := range v1.Used {
		out.Used[key] = owner
	}
	for pool, value := range v1.Cursors {
		out.Cursors[pool] = value
	}
	var conflicts []MergeConflict
	for key, claim := range v2.Claims {
		prior, had := out.Used[key]
		if claim.Released {
			delete(out.Used, key)
			if had {
				conflicts = append(conflicts, MergeConflict{Key: key, V1Lease: prior, V2Gen: claim.Generation, V2Released: true, Winner: "v2"})
			}
			continue
		}
		if had && prior != claim.LeaseID {
			conflicts = append(conflicts, MergeConflict{Key: key, V1Lease: prior, V2Lease: claim.LeaseID, V2Gen: claim.Generation, Winner: "v2"})
		}
		out.Used[key] = claim.LeaseID
	}
	for pool, cursor := range v2.Cursors {
		if cursor.Generation == 0 {
			continue
		}
		out.Cursors[pool] = cursor.Value
	}
	sort.Slice(conflicts, func(i, j int) bool { return conflicts[i].Key < conflicts[j].Key })
	return out, conflicts, nil
}

// BackfillResult describes one backfill batch.
type BackfillResult struct {
	Watermark  uint64   `json:"watermark"`
	Copied     int      `json:"copied"`
	Skipped    int      `json:"skipped"`
	Total      int      `json:"total"`
	CopiedKeys []string `json:"copied_keys,omitempty"`
}

// BackfillBatch copies the next batch of v1 claims into v2 and advances the
// watermark. It never overwrites an existing v2 record for the same resource,
// so a concurrent release (tombstone) or renewal (new lease id at a higher
// generation) survives. The caller must persist the returned snapshot (which
// carries both the claims and the new watermark) atomically; re-running the
// same batch against the persisted file is idempotent because already-copied
// keys are skipped.
func BackfillBatch(v1 Snapshot, v2 SnapshotV2, batchSize int) (SnapshotV2, BackfillResult) {
	if batchSize <= 0 {
		batchSize = 256
	}
	keys := make([]string, 0, len(v1.Used))
	for key := range v1.Used {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := BackfillResult{Total: len(keys), Watermark: v2.Watermark}
	// Work on a copy so the caller's snapshot is never mutated. A batch that
	// fails to persist therefore leaves the durable state (and the caller's
	// view of it) untouched.
	v2.Claims = cloneClaims(v2.Claims)
	if v2.Claims == nil {
		v2.Claims = map[string]ClaimV2{}
	}
	if v2.Cursors == nil {
		v2.Cursors = map[string]CursorState{}
	}
	start := int(v2.Watermark)
	if start > len(keys) {
		start = len(keys)
	}
	for _, key := range keys[start:] {
		if result.Copied >= batchSize {
			break
		}
		result.Watermark++
		// A v2 record at any committed generation is newer than a v1 claim.
		// Keep it untouched, whether it is an active claim or a tombstone.
		if _, exists := v2.Claims[key]; exists {
			result.Skipped++
			continue
		}
		poolID, _, ok := SplitClaimKey(key)
		if !ok {
			result.Skipped++
			continue
		}
		definition, ok := v2.Definitions[poolID]
		if !ok {
			result.Skipped++
			continue
		}
		claim := ClaimV2{
			LeaseID:      v1.Used[key],
			Generation:   BackfillGeneration,
			ResourceType: definition.ResourceType,
			PoolDigest:   definition.Digest,
		}
		v2.Claims[key] = claim
		result.Copied++
		result.CopiedKeys = append(result.CopiedKeys, key)
	}
	v2.Watermark = result.Watermark
	return v2, result
}

// BackfillComplete reports whether the backfill watermark has consumed every
// v1 claim, i.e. every legacy resource has either been copied into v2 or been
// superseded there by a newer committed record.
func BackfillComplete(v1 Snapshot, v2 SnapshotV2) bool {
	return int(v2.Watermark) >= len(v1.Used)
}

// FinalizeV2 seals a backfilled snapshot for the final switch. It refuses to
// finalize while the watermark is behind the v1 claim count, so rollback data
// is never dropped prematurely.
func FinalizeV2(v1 Snapshot, v2 SnapshotV2) (SnapshotV2, error) {
	if int(v2.Watermark) < len(v1.Used) {
		return v2, fmt.Errorf("pools: backfill watermark %d is behind %d legacy claims", v2.Watermark, len(v1.Used))
	}
	v2.Finalized = true
	return v2, v2.Validate()
}

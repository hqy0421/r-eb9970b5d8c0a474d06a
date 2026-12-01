package server

// Batched, durable backfill of a frozen v1 occupancy snapshot into the live
// v2 occupancy store, plus the rollback preview used before the final switch.

import (
	"errors"
	"fmt"
	"os"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/pools"
)

// BackfillState is the durable output of one backfill batch.
type BackfillState struct {
	Path      string                `json:"path"`
	Batch     pools.BackfillResult  `json:"batch"`
	Watermark uint64                `json:"watermark"`
	Complete  bool                  `json:"complete"`
	Finalized bool                  `json:"finalized"`
	Conflicts []pools.MergeConflict `json:"conflicts,omitempty"`
}

// loadOccupancy reads the durable v2 occupancy store, or returns a fresh one
// bound to the live pool definitions and the given config generation when the
// file does not exist yet.
func loadOccupancy(path string, definitions []pools.PoolDefinition, configGeneration uint64) (pools.SnapshotV2, error) {
	snapshot, err := journal.ReadOccupancySnapshot(path)
	if err == nil {
		return snapshot, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return pools.SnapshotV2{}, err
	}
	return pools.NewSnapshotV2(configGeneration, definitions), nil
}

// BackfillStep copies the next batch of frozen v1 claims into the durable v2
// occupancy store. The batch result (claims plus watermark) is written to one
// atomically renamed file, then read back, then applied to the live manager.
// Only after the new state is durable does the in-memory manager advance, so a
// crash or retry re-reads the last committed watermark and never re-occupies a
// resource that was already copied.
func (s *Service) BackfillStep(path string, v1 pools.Snapshot, batchSize int) (BackfillState, error) {
	s.mu.Lock()
	definitions := s.pools.Definitions()
	configGeneration := s.pools.Generation()
	s.mu.Unlock()

	state, err := loadOccupancy(path, definitions, configGeneration)
	if err != nil {
		return BackfillState{}, err
	}
	if state.ConfigGeneration != configGeneration {
		return BackfillState{}, fmt.Errorf("server: occupancy store generation %d does not match config %d", state.ConfigGeneration, configGeneration)
	}
	next, batch := pools.BackfillBatch(v1, state, batchSize)
	if err := journal.WriteOccupancySnapshot(path, next); err != nil {
		return BackfillState{}, err
	}
	loaded, err := journal.ReadOccupancySnapshot(path)
	if err != nil {
		return BackfillState{}, err
	}
	if loaded.Watermark != next.Watermark {
		return BackfillState{}, fmt.Errorf("server: occupancy watermark changed after write")
	}
	s.mu.Lock()
	err = s.pools.ApplyBackfill(loaded)
	s.mu.Unlock()
	if err != nil {
		return BackfillState{}, err
	}
	return BackfillState{
		Path:      path,
		Batch:     batch,
		Watermark: loaded.Watermark,
		Complete:  pools.BackfillComplete(v1, loaded),
		Finalized: loaded.Finalized,
	}, nil
}

// FinalizeOccupancy seals the durable v2 store for the final switch. It
// refuses while the watermark is behind the v1 claim count and while any live
// claim was taken under a changed pool definition.
func (s *Service) FinalizeOccupancy(path string, v1 pools.Snapshot) (BackfillState, error) {
	s.mu.Lock()
	definitions := s.pools.Definitions()
	configGeneration := s.pools.Generation()
	checkErr := s.pools.CheckDefinitions()
	s.mu.Unlock()
	if checkErr != nil {
		return BackfillState{}, checkErr
	}
	state, err := loadOccupancy(path, definitions, configGeneration)
	if err != nil {
		return BackfillState{}, err
	}
	sealed, err := pools.FinalizeV2(v1, state)
	if err != nil {
		return BackfillState{}, err
	}
	if err := journal.WriteOccupancySnapshot(path, sealed); err != nil {
		return BackfillState{}, err
	}
	loaded, err := journal.ReadOccupancySnapshot(path)
	if err != nil {
		return BackfillState{}, err
	}
	return BackfillState{Path: path, Watermark: loaded.Watermark, Complete: pools.BackfillComplete(v1, loaded), Finalized: loaded.Finalized}, nil
}

// RollbackPreview reports whether a frozen v1 snapshot can still be read as
// the authoritative source, which is what keeps the final switch reversible
// until the operator drops it.
func RollbackPreview(v1Path string, configGeneration uint64) (RestorePreview, error) {
	snapshot, err := journal.ReadSnapshot(v1Path)
	if err != nil {
		return RestorePreview{}, err
	}
	preview := RestorePreview{SnapshotSequence: snapshot.LastSequence, SnapshotCreatedAt: snapshot.CreatedAt}
	if snapshot.Pools.Generation != configGeneration {
		preview.Reason = fmt.Sprintf("v1 snapshot pool generation %d does not match config %d", snapshot.Pools.Generation, configGeneration)
		return preview, nil
	}
	preview.Compatible = true
	return preview, nil
}

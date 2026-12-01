package pools

// Pool occupancy snapshot v2.
//
// The original pool snapshot (Snapshot, version 1) is a map of
// "pool|resource" to lease id plus a cursor value per pool. It cannot say
// which pool definition a claim was taken under, what kind of resource it is,
// or which of two records for the same resource is newer. SnapshotV2 adds
// exactly that:
//
//   - Definitions: a digest of each pool definition, so a claim can be
//     rejected before it is applied to a pool whose range, selectors,
//     reservations, or lease bounds have changed.
//   - ResourceType: address or delegated prefix, so a claim is never applied
//     to a pool of the wrong family.
//   - Generation: a monotonic per-resource claim generation and a per-pool
//     cursor generation.
//
// During the migration window only new claims are written to v2, while reads
// merge v1 and v2. For the same resource the committed (higher) generation
// wins, so a v2 release tombstone or renewal is never resurrected by a v1
// entry. Backfill copies v1 claims into v2 in batches; it never overwrites an
// entry whose generation is already committed. The watermark and the v2
// claims are stored in one atomically renamed file, so a failed batch can be
// retried without duplicating occupancy. The v1 file stays readable for
// rollback until the final switch.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

const (
	// LegacyOccupancyVersion is the on-disk version of the original pool
	// snapshot (Snapshot).
	LegacyOccupancyVersion = 1
	// OccupancyVersion is the current pool occupancy snapshot version.
	OccupancyVersion = 2
	// BackfillGeneration is the generation written for a claim copied from a
	// v1 snapshot. v1 entries have no generation and are treated as zero.
	BackfillGeneration = 1
)

// ResourceType distinguishes an address from a delegated prefix.
type ResourceType string

const (
	ResourceAddress ResourceType = "address"
	ResourcePrefix  ResourceType = "prefix"
)

func resourceTypeFor(family Family) (ResourceType, error) {
	switch family {
	case IPv4:
		return ResourceAddress, nil
	case IPv6Prefix:
		return ResourcePrefix, nil
	default:
		return "", fmt.Errorf("pools: unknown family %q", family)
	}
}

// PoolDefinition is the durable summary of one pool. Digest binds a claim to
// the exact definition it was taken under.
type PoolDefinition struct {
	PoolID       string       `json:"pool_id"`
	Family       Family       `json:"family"`
	ResourceType ResourceType `json:"resource_type"`
	Digest       string       `json:"digest"`
}

// ClaimV2 is one occupancy record. A released claim is a tombstone: it keeps
// its higher generation so a backfilled v1 entry cannot bring it back.
type ClaimV2 struct {
	LeaseID      string       `json:"lease_id,omitempty"`
	Generation   uint64       `json:"generation"`
	ResourceType ResourceType `json:"resource_type"`
	PoolDigest   string       `json:"pool_digest,omitempty"`
	Released     bool         `json:"released,omitempty"`
}

// CursorState is a pool allocation cursor plus the generation it was read at.
// The generation lets a merge detect that one side advanced the cursor.
type CursorState struct {
	Value      string `json:"value"`
	Generation uint64 `json:"generation"`
}

// SnapshotV2 is the version 2 pool occupancy snapshot.
type SnapshotV2 struct {
	Version          int                       `json:"version"`
	ConfigGeneration uint64                    `json:"config_generation"`
	Definitions      map[string]PoolDefinition `json:"definitions"`
	Claims           map[string]ClaimV2        `json:"claims"`
	Cursors          map[string]CursorState    `json:"cursors"`
	Watermark        uint64                    `json:"watermark"`
	Finalized        bool                      `json:"finalized,omitempty"`
}

// ClaimKey is the canonical "pool|resource" key shared by v1 and v2.
func ClaimKey(poolID, resource string) string { return poolID + "|" + resource }

// SplitClaimKey reverses ClaimKey.
func SplitClaimKey(key string) (poolID, resource string, ok bool) {
	i := strings.IndexByte(key, '|')
	if i < 0 {
		return "", "", false
	}
	return key[:i], key[i+1:], true
}

// definitionDigest hashes the fields that make a resource claim meaningful.
// Map fields are ordered so the digest is independent of map iteration order.
func definitionDigest(p *Pool) string {
	type reservation struct{ identity, resource string }
	reservations := make([]reservation, 0, len(p.Reservations))
	for identity, resource := range p.Reservations {
		reservations = append(reservations, reservation{identity, resource})
	}
	sort.Slice(reservations, func(i, j int) bool {
		if reservations[i].identity == reservations[j].identity {
			return reservations[i].resource < reservations[j].resource
		}
		return reservations[i].identity < reservations[j].identity
	})
	excluded := make([]string, 0, len(p.Excluded))
	for resource := range p.Excluded {
		excluded = append(excluded, resource)
	}
	sort.Strings(excluded)

	var b strings.Builder
	write := func(field, value string) {
		b.WriteString(field)
		b.WriteByte('=')
		b.WriteString(value)
		b.WriteByte('\n')
	}
	write("id", p.ID)
	write("family", string(p.Family))
	write("subnet", p.Subnet.String())
	write("start", p.Start.String())
	write("end", p.End.String())
	write("delegated_bits", fmt.Sprintf("%d", p.DelegatedBits))
	write("relay_circuit", p.RelayCircuit)
	write("relay_remote", p.RelayRemote)
	write("default_lease", fmt.Sprintf("%d", p.DefaultLease))
	write("minimum_lease", fmt.Sprintf("%d", p.MinimumLease))
	write("maximum_lease", fmt.Sprintf("%d", p.MaximumLease))
	for _, r := range reservations {
		write("reservation", r.identity+"="+r.resource)
	}
	for _, resource := range excluded {
		write("excluded", resource)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:16])
}

// Definition builds the durable definition summary for a compiled pool.
func (p *Pool) Definition() (PoolDefinition, error) {
	resourceType, err := resourceTypeFor(p.Family)
	if err != nil {
		return PoolDefinition{}, err
	}
	return PoolDefinition{PoolID: p.ID, Family: p.Family, ResourceType: resourceType, Digest: definitionDigest(p)}, nil
}

// Definitions returns the pool definition summaries in deterministic order.
func (m *Manager) Definitions() []PoolDefinition {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]PoolDefinition, 0, len(m.ordered))
	for _, p := range m.ordered {
		definition, err := p.Definition()
		if err != nil {
			continue
		}
		out = append(out, definition)
	}
	return out
}

// NewSnapshotV2 creates an empty v2 snapshot bound to a config generation and
// a set of pool definitions.
func NewSnapshotV2(configGeneration uint64, definitions []PoolDefinition) SnapshotV2 {
	s := SnapshotV2{
		Version:          OccupancyVersion,
		ConfigGeneration: configGeneration,
		Definitions:      map[string]PoolDefinition{},
		Claims:           map[string]ClaimV2{},
		Cursors:          map[string]CursorState{},
	}
	for _, definition := range definitions {
		s.Definitions[definition.PoolID] = definition
	}
	return s
}

// DefinitionFor returns the definition for a pool id.
func (s SnapshotV2) DefinitionFor(poolID string) (PoolDefinition, bool) {
	definition, ok := s.Definitions[poolID]
	return definition, ok
}

// Validate checks the structural invariants of a v2 snapshot: one definition
// per pool, claims that name a known pool and carry that pool's digest and
// resource type, and monotonic generations.
func (s SnapshotV2) Validate() error {
	if s.Version != OccupancyVersion {
		return fmt.Errorf("pools: unsupported occupancy snapshot version %d", s.Version)
	}
	if s.ConfigGeneration == 0 {
		return fmt.Errorf("pools: occupancy snapshot has no config generation")
	}
	if len(s.Definitions) == 0 {
		return fmt.Errorf("pools: occupancy snapshot has no pool definitions")
	}
	for id, definition := range s.Definitions {
		if definition.PoolID != id {
			return fmt.Errorf("pools: definition key %q names pool %q", id, definition.PoolID)
		}
		if definition.Digest == "" {
			return fmt.Errorf("pools: definition %q has no digest", id)
		}
		if _, err := resourceTypeFor(definition.Family); err != nil {
			return err
		}
		if definition.ResourceType != "" {
			want, _ := resourceTypeFor(definition.Family)
			if definition.ResourceType != want {
				return fmt.Errorf("pools: definition %q resource type %q does not match family %q", id, definition.ResourceType, definition.Family)
			}
		}
	}
	for key, claim := range s.Claims {
		poolID, resource, ok := SplitClaimKey(key)
		if !ok || poolID == "" || resource == "" {
			return fmt.Errorf("pools: malformed claim key %q", key)
		}
		definition, ok := s.Definitions[poolID]
		if !ok {
			return fmt.Errorf("pools: claim %q references unknown pool %q", key, poolID)
		}
		if claim.Generation == 0 {
			return fmt.Errorf("pools: claim %q has zero generation", key)
		}
		if claim.ResourceType == "" {
			return fmt.Errorf("pools: claim %q has no resource type", key)
		}
		if want, _ := resourceTypeFor(definition.Family); claim.ResourceType != want {
			return fmt.Errorf("pools: claim %q resource type %q does not match pool family %q", key, claim.ResourceType, definition.Family)
		}
		if claim.PoolDigest == "" {
			return fmt.Errorf("pools: claim %q has no pool digest", key)
		}
		if claim.PoolDigest != definition.Digest {
			return fmt.Errorf("pools: claim %q digest does not match definition %q", key, poolID)
		}
		if !claim.Released && claim.LeaseID == "" {
			return fmt.Errorf("pools: claim %q is occupied but has no lease", key)
		}
	}
	for poolID, cursor := range s.Cursors {
		if _, ok := s.Definitions[poolID]; !ok {
			return fmt.Errorf("pools: cursor references unknown pool %q", poolID)
		}
		if cursor.Generation == 0 && cursor.Value != "" {
			return fmt.Errorf("pools: cursor for %q has a value but no generation", poolID)
		}
	}
	return nil
}

// MarshalJSON exists so value receivers of SnapshotV2 are encoded with stable
// field names; it is intentionally a thin wrapper.
func (s SnapshotV2) MarshalJSON() ([]byte, error) {
	type plain SnapshotV2
	return json.Marshal(plain(s))
}

// definitionsFor builds definition summaries for an ordered pool list.
func definitionsFor(ordered []*Pool) map[string]PoolDefinition {
	out := map[string]PoolDefinition{}
	for _, p := range ordered {
		definition, err := p.Definition()
		if err != nil {
			continue
		}
		out[p.ID] = definition
	}
	return out
}

// cloneClaims returns a deep copy of a claim map.
func cloneClaims(in map[string]ClaimV2) map[string]ClaimV2 {
	out := make(map[string]ClaimV2, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// SnapshotsV2 assembles a v2 snapshot from manager state. It is exported so
// callers can build a snapshot without holding the manager lock.
func SnapshotsV2(configGeneration uint64, ordered []*Pool, claims map[string]ClaimV2, cursors map[string]string, cursorGen map[string]uint64, watermark uint64) SnapshotV2 {
	s := SnapshotV2{
		Version:          OccupancyVersion,
		ConfigGeneration: configGeneration,
		Definitions:      definitionsFor(ordered),
		Claims:           cloneClaims(claims),
		Cursors:          map[string]CursorState{},
		Watermark:        watermark,
	}
	for pool, value := range cursors {
		s.Cursors[pool] = CursorState{Value: value, Generation: cursorGen[pool]}
	}
	return s
}

// Package pools owns address and delegated-prefix capacity. It deliberately
// does not own lease lifetimes: callers must commit lease and pool state in one
// higher-level transaction.
package pools

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sort"
	"strings"
	"sync"
)

type Family string

const (
	IPv4       Family = "ipv4"
	IPv6Prefix Family = "ipv6-pd"
)

type PoolConfig struct {
	ID            string            `json:"id"`
	Family        Family            `json:"family"`
	Subnet        string            `json:"subnet"`
	Start         string            `json:"start,omitempty"`
	End           string            `json:"end,omitempty"`
	DelegatedBits int               `json:"delegated_bits,omitempty"`
	RelayCircuit  string            `json:"relay_circuit,omitempty"`
	RelayRemote   string            `json:"relay_remote,omitempty"`
	DefaultLease  int64             `json:"default_lease_seconds"`
	MinimumLease  int64             `json:"minimum_lease_seconds"`
	MaximumLease  int64             `json:"maximum_lease_seconds"`
	Reservations  map[string]string `json:"reservations,omitempty"`
	Excluded      []string          `json:"excluded,omitempty"`
}

type Config struct {
	Generation uint64       `json:"generation"`
	Pools      []PoolConfig `json:"pools"`
}

func LoadConfig(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := json.Unmarshal(b, &cfg); err != nil {
		return Config{}, fmt.Errorf("pools: parse config: %w", err)
	}
	return cfg, nil
}

type Pool struct {
	ID            string
	Family        Family
	Subnet        netip.Prefix
	Start         netip.Addr
	End           netip.Addr
	DelegatedBits int
	RelayCircuit  string
	RelayRemote   string
	DefaultLease  int64
	MinimumLease  int64
	MaximumLease  int64
	Reservations  map[string]string
	Excluded      map[string]struct{}
}

func compilePool(c PoolConfig) (*Pool, error) {
	if strings.TrimSpace(c.ID) == "" {
		return nil, errors.New("pools: id is required")
	}
	subnet, err := netip.ParsePrefix(c.Subnet)
	if err != nil {
		return nil, fmt.Errorf("pools: pool %s subnet: %w", c.ID, err)
	}
	subnet = subnet.Masked()
	p := &Pool{ID: c.ID, Family: c.Family, Subnet: subnet, DelegatedBits: c.DelegatedBits, RelayCircuit: strings.TrimSpace(c.RelayCircuit), RelayRemote: strings.TrimSpace(c.RelayRemote), DefaultLease: c.DefaultLease, MinimumLease: c.MinimumLease, MaximumLease: c.MaximumLease, Reservations: map[string]string{}, Excluded: map[string]struct{}{}}
	if p.DefaultLease <= 0 {
		p.DefaultLease = 3600
	}
	if p.MinimumLease <= 0 {
		p.MinimumLease = 60
	}
	if p.MaximumLease <= 0 {
		p.MaximumLease = 86400
	}
	if p.MinimumLease > p.DefaultLease || p.DefaultLease > p.MaximumLease {
		return nil, fmt.Errorf("pools: pool %s lease bounds are not ordered", p.ID)
	}
	switch p.Family {
	case IPv4:
		if !subnet.Addr().Is4() {
			return nil, fmt.Errorf("pools: pool %s ipv4 family has non-ipv4 subnet", p.ID)
		}
		if c.Start == "" || c.End == "" {
			return nil, fmt.Errorf("pools: pool %s requires start and end", p.ID)
		}
		p.Start, err = netip.ParseAddr(c.Start)
		if err != nil {
			return nil, fmt.Errorf("pools: pool %s start: %w", p.ID, err)
		}
		p.End, err = netip.ParseAddr(c.End)
		if err != nil {
			return nil, fmt.Errorf("pools: pool %s end: %w", p.ID, err)
		}
		if !subnet.Contains(p.Start) || !subnet.Contains(p.End) || p.Start.Compare(p.End) > 0 {
			return nil, fmt.Errorf("pools: pool %s range is outside subnet or reversed", p.ID)
		}
	case IPv6Prefix:
		if !subnet.Addr().Is6() || subnet.Addr().Is4In6() {
			return nil, fmt.Errorf("pools: pool %s ipv6-pd family has non-ipv6 subnet", p.ID)
		}
		if p.DelegatedBits <= subnet.Bits() || p.DelegatedBits > 128 {
			return nil, fmt.Errorf("pools: pool %s delegated bits must be larger than subnet bits", p.ID)
		}
	default:
		return nil, fmt.Errorf("pools: pool %s has unknown family %q", p.ID, p.Family)
	}
	for identity, resource := range c.Reservations {
		identity = strings.ToLower(strings.TrimSpace(identity))
		canonical, err := p.canonicalResource(resource)
		if err != nil {
			return nil, fmt.Errorf("pools: pool %s reservation for %s: %w", p.ID, identity, err)
		}
		p.Reservations[identity] = canonical
	}
	for _, resource := range c.Excluded {
		canonical, err := p.canonicalResource(resource)
		if err != nil {
			return nil, fmt.Errorf("pools: pool %s exclusion: %w", p.ID, err)
		}
		p.Excluded[canonical] = struct{}{}
	}
	return p, nil
}

func (p *Pool) canonicalResource(resource string) (string, error) {
	if p.Family == IPv4 {
		a, err := netip.ParseAddr(resource)
		if err != nil {
			return "", err
		}
		if !p.Subnet.Contains(a) || a.Compare(p.Start) < 0 || a.Compare(p.End) > 0 {
			return "", errors.New("address is outside pool range")
		}
		return a.String(), nil
	}
	prefix, err := netip.ParsePrefix(resource)
	if err != nil {
		return "", err
	}
	prefix = prefix.Masked()
	if prefix.Bits() != p.DelegatedBits || !p.Subnet.Contains(prefix.Addr()) {
		return "", errors.New("prefix is outside delegation pool or has wrong length")
	}
	return prefix.String(), nil
}

func (p *Pool) ClampLease(requested int64) int64 {
	if requested == 0 {
		return p.DefaultLease
	}
	if requested < p.MinimumLease {
		return p.MinimumLease
	}
	if requested > p.MaximumLease {
		return p.MaximumLease
	}
	return requested
}

type Snapshot struct {
	// Version is 1 for a legacy occupancy snapshot shell. It is omitted when
	// zero so existing whole-state snapshots and tests keep their shape.
	Version    int               `json:"version,omitempty"`
	Generation uint64            `json:"generation"`
	Used       map[string]string `json:"used"`
	Cursors    map[string]string `json:"cursors"`
}

type Manager struct {
	mu         sync.RWMutex
	generation uint64
	pools      map[string]*Pool
	ordered    []*Pool
	used       map[string]string
	cursors    map[string]string
	// claims is the v2 occupancy record for every resource that has been
	// touched (occupied or released). claimGen is the per-resource committed
	// generation used to order a v2 record against a legacy v1 entry.
	claims    map[string]ClaimV2
	claimGen  map[string]uint64
	cursorGen map[string]uint64
	watermark uint64
}

func NewManager(cfg Config) (*Manager, error) {
	if cfg.Generation == 0 {
		cfg.Generation = 1
	}
	m := &Manager{generation: cfg.Generation, pools: map[string]*Pool{}, used: map[string]string{}, cursors: map[string]string{}, claims: map[string]ClaimV2{}, claimGen: map[string]uint64{}, cursorGen: map[string]uint64{}}
	for _, raw := range cfg.Pools {
		p, err := compilePool(raw)
		if err != nil {
			return nil, err
		}
		if _, exists := m.pools[p.ID]; exists {
			return nil, fmt.Errorf("pools: duplicate pool %s", p.ID)
		}
		m.pools[p.ID] = p
		m.ordered = append(m.ordered, p)
	}
	if len(m.ordered) == 0 {
		return nil, errors.New("pools: at least one pool is required")
	}
	sort.Slice(m.ordered, func(i, j int) bool {
		if m.ordered[i].Subnet.Bits() != m.ordered[j].Subnet.Bits() {
			return m.ordered[i].Subnet.Bits() > m.ordered[j].Subnet.Bits()
		}
		return m.ordered[i].ID < m.ordered[j].ID
	})
	if err := m.validateReservations(); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Manager) validateReservations() error {
	owner := map[string]string{}
	for _, p := range m.ordered {
		for identity, resource := range p.Reservations {
			key := p.ID + "|" + resource
			if prior, ok := owner[key]; ok && prior != identity {
				return fmt.Errorf("pools: %s reserved by both %s and %s", key, prior, identity)
			}
			owner[key] = identity
		}
	}
	return nil
}

func (m *Manager) Generation() uint64 { m.mu.RLock(); defer m.mu.RUnlock(); return m.generation }

func (m *Manager) Pool(id string) (*Pool, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pools[id]
	return p, ok
}

func (m *Manager) Pools() []*Pool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]*Pool(nil), m.ordered...)
}

func (m *Manager) SelectByLink(link netip.Addr, circuit, remote string, family Family) (*Pool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var candidates []*Pool
	for _, p := range m.ordered {
		if p.Family != family || !p.Subnet.Contains(link) {
			continue
		}
		if p.RelayCircuit != "" && p.RelayCircuit != circuit {
			continue
		}
		if p.RelayRemote != "" && p.RelayRemote != remote {
			continue
		}
		candidates = append(candidates, p)
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("pools: no %s pool matches link %s", family, link)
	}
	bestBits := candidates[0].Subnet.Bits()
	best := candidates[:0]
	for _, p := range candidates {
		if p.Subnet.Bits() == bestBits {
			best = append(best, p)
		}
	}
	if len(best) != 1 {
		return nil, fmt.Errorf("pools: ambiguous link %s matches %d equally specific pools", link, len(best))
	}
	return best[0], nil
}

func (m *Manager) Default(family Family) (*Pool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var found *Pool
	for _, p := range m.ordered {
		if p.Family != family || p.RelayCircuit != "" || p.RelayRemote != "" {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("pools: multiple default pools for %s", family)
		}
		found = p
	}
	if found == nil {
		return nil, fmt.Errorf("pools: no default pool for %s", family)
	}
	return found, nil
}

func (m *Manager) isReservedForOther(p *Pool, identity, resource string) bool {
	identity = strings.ToLower(identity)
	for owner, reserved := range p.Reservations {
		if reserved == resource && owner != identity {
			return true
		}
	}
	return false
}

func (m *Manager) Candidate(poolID, identity, requested string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pools[poolID]
	if !ok {
		return "", fmt.Errorf("pools: unknown pool %s", poolID)
	}
	identity = strings.ToLower(strings.TrimSpace(identity))
	if reserved, ok := p.Reservations[identity]; ok {
		if _, occupied := m.used[p.ID+"|"+reserved]; !occupied {
			return reserved, nil
		}
	}
	if requested != "" {
		resource, err := p.canonicalResource(requested)
		if err == nil {
			key := p.ID + "|" + resource
			_, excluded := p.Excluded[resource]
			_, used := m.used[key]
			if !excluded && !used && !m.isReservedForOther(p, identity, resource) {
				return resource, nil
			}
		}
	}
	if p.Family == IPv4 {
		return m.nextAddressLocked(p, identity)
	}
	return m.nextPrefixLocked(p, identity)
}

func (m *Manager) nextAddressLocked(p *Pool, identity string) (string, error) {
	start := p.Start
	if cursor := m.cursors[p.ID]; cursor != "" {
		if a, err := netip.ParseAddr(cursor); err == nil && a.Compare(p.Start) >= 0 && a.Compare(p.End) <= 0 {
			start = a.Next()
		}
	}
	if !start.IsValid() || start.Compare(p.End) > 0 {
		start = p.Start
	}
	current := start
	for {
		resource := current.String()
		_, excluded := p.Excluded[resource]
		_, used := m.used[p.ID+"|"+resource]
		if !excluded && !used && !m.isReservedForOther(p, identity, resource) {
			m.cursors[p.ID] = resource
			m.cursorGen[p.ID]++
			return resource, nil
		}
		current = current.Next()
		if !current.IsValid() || current.Compare(p.End) > 0 {
			current = p.Start
		}
		if current == start {
			break
		}
	}
	return "", fmt.Errorf("pools: pool %s is exhausted", p.ID)
}

func prefixStep(bits int) uint8 { return uint8(128 - bits) }

func addPrefix(addr netip.Addr, bits int) netip.Addr {
	b := addr.As16()
	shift := prefixStep(bits)
	byteIndex := 15 - int(shift/8)
	bitShift := shift % 8
	carry := uint16(1 << bitShift)
	for i := byteIndex; i >= 0 && carry > 0; i-- {
		sum := uint16(b[i]) + carry
		b[i] = byte(sum)
		carry = sum >> 8
	}
	return netip.AddrFrom16(b)
}

func (m *Manager) nextPrefixLocked(p *Pool, identity string) (string, error) {
	start := netip.PrefixFrom(p.Subnet.Addr(), p.DelegatedBits).Masked().Addr()
	current := start
	if cursor := m.cursors[p.ID]; cursor != "" {
		if prefix, err := netip.ParsePrefix(cursor); err == nil {
			current = addPrefix(prefix.Addr(), p.DelegatedBits)
		}
	}
	limit := uint64(1) << min(20, p.DelegatedBits-p.Subnet.Bits())
	for i := uint64(0); i < limit && p.Subnet.Contains(current); i++ {
		resource := netip.PrefixFrom(current, p.DelegatedBits).String()
		_, excluded := p.Excluded[resource]
		_, used := m.used[p.ID+"|"+resource]
		if !excluded && !used && !m.isReservedForOther(p, identity, resource) {
			m.cursors[p.ID] = resource
			m.cursorGen[p.ID]++
			return resource, nil
		}
		current = addPrefix(current, p.DelegatedBits)
		if !p.Subnet.Contains(current) {
			current = start
		}
	}
	return "", fmt.Errorf("pools: pool %s is exhausted or exceeds bounded scan", p.ID)
}

func (m *Manager) Claim(poolID, resource, leaseID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pools[poolID]
	if !ok {
		return fmt.Errorf("pools: unknown pool %s", poolID)
	}
	resource, err := p.canonicalResource(resource)
	if err != nil {
		return err
	}
	key := ClaimKey(poolID, resource)
	if owner, used := m.used[key]; used && owner != leaseID {
		return fmt.Errorf("pools: resource %s already belongs to %s", resource, owner)
	}
	m.used[key] = leaseID
	m.recordClaimLocked(p, key, leaseID)
	return nil
}

// recordClaimLocked writes the v2 occupancy record for a newly claimed
// resource. It always advances the per-resource generation so a v2 claim is
// strictly newer than any legacy v1 entry, which has implicit generation 0.
func (m *Manager) recordClaimLocked(p *Pool, key, leaseID string) {
	resourceType, err := resourceTypeFor(p.Family)
	if err != nil {
		return
	}
	m.claimGen[key]++
	m.claims[key] = ClaimV2{LeaseID: leaseID, Generation: m.claimGen[key], ResourceType: resourceType, PoolDigest: definitionDigest(p)}
}

func (m *Manager) Release(poolID, resource, leaseID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pools[poolID]
	var resourceType ResourceType
	var digest string
	if ok {
		resourceType, _ = resourceTypeFor(p.Family)
		digest = definitionDigest(p)
	}
	key := ClaimKey(poolID, resource)
	owner, used := m.used[key]
	if !used {
		return nil
	}
	if owner != leaseID {
		return fmt.Errorf("pools: resource %s belongs to %s, not %s", resource, owner, leaseID)
	}
	delete(m.used, key)
	// A release leaves a tombstone at a higher generation. A backfill cannot
	// resurrect the v1 claim, and a later read merge hides the resource.
	m.claimGen[key]++
	m.claims[key] = ClaimV2{Generation: m.claimGen[key], ResourceType: resourceType, PoolDigest: digest, Released: true}
	return nil
}

func (m *Manager) Transfer(poolID, resource, fromLeaseID, toLeaseID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pools[poolID]
	if !ok {
		return fmt.Errorf("pools: unknown pool %s", poolID)
	}
	key := ClaimKey(poolID, resource)
	owner, used := m.used[key]
	if !used {
		return fmt.Errorf("pools: resource %s is not claimed", resource)
	}
	if owner != fromLeaseID {
		return fmt.Errorf("pools: resource %s belongs to %s, not %s", resource, owner, fromLeaseID)
	}
	m.used[key] = toLeaseID
	m.recordClaimLocked(p, key, toLeaseID)
	return nil
}

func (m *Manager) Owner(poolID, resource string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.used[poolID+"|"+resource]
	return v, ok
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := Snapshot{Generation: m.generation, Used: map[string]string{}, Cursors: map[string]string{}}
	for k, v := range m.used {
		s.Used[k] = v
	}
	for k, v := range m.cursors {
		s.Cursors[k] = v
	}
	return s
}

// SnapshotV2 exports the live occupancy as a v2 snapshot. The returned
// snapshot carries the pool definitions, resource types, per-resource claim
// generations, cursor generations, and the current backfill watermark.
func (m *Manager) SnapshotV2() SnapshotV2 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.snapshotV2Locked()
}

func (m *Manager) snapshotV2Locked() SnapshotV2 {
	s := SnapshotsV2(m.generation, m.ordered, m.claims, m.cursors, m.cursorGen, m.watermark)
	return s
}

// SnapshotV2For builds a v2 snapshot for a specific backfill watermark from the
// live manager state, without mutating it.
func (m *Manager) SnapshotV2For(watermark uint64) SnapshotV2 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return SnapshotV2{
		Version:          OccupancyVersion,
		ConfigGeneration: m.generation,
		Definitions:      definitionsFor(m.ordered),
		Claims:           cloneClaims(m.claims),
		Cursors:          m.cursorStatesLocked(),
		Watermark:        watermark,
	}
}

func (m *Manager) cursorStatesLocked() map[string]CursorState {
	out := map[string]CursorState{}
	for pool, value := range m.cursors {
		out[pool] = CursorState{Value: value, Generation: m.cursorGen[pool]}
	}
	return out
}

// RestoreV2 replaces the live occupancy with a v2 snapshot. It validates the
// config generation, every pool definition digest, and every claim before
// mutating any state. Legacy v1 claims must be merged in by the caller (see
// MergeV1V2) or copied with BackfillBatch before this is used as the sole
// source of truth.
func (m *Manager) RestoreV2(s SnapshotV2) error {
	if err := s.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.ConfigGeneration != m.generation {
		return fmt.Errorf("pools: occupancy snapshot generation %d does not match config generation %d", s.ConfigGeneration, m.generation)
	}
	for _, p := range m.ordered {
		definition, ok := s.Definitions[p.ID]
		if !ok {
			return fmt.Errorf("pools: occupancy snapshot is missing definition for pool %s", p.ID)
		}
		want, err := p.Definition()
		if err != nil {
			return err
		}
		if definition.Digest != want.Digest {
			return fmt.Errorf("pools: pool %s definition changed since the snapshot was taken", p.ID)
		}
	}
	used := map[string]string{}
	claims := map[string]ClaimV2{}
	claimGen := map[string]uint64{}
	for key, claim := range s.Claims {
		claims[key] = claim
		claimGen[key] = claim.Generation
		if claim.Released {
			continue
		}
		used[key] = claim.LeaseID
	}
	cursors := map[string]string{}
	cursorGen := map[string]uint64{}
	for pool, cursor := range s.Cursors {
		cursors[pool] = cursor.Value
		cursorGen[pool] = cursor.Generation
	}
	m.used = used
	m.claims = claims
	m.claimGen = claimGen
	m.cursors = cursors
	m.cursorGen = cursorGen
	m.watermark = s.Watermark
	return nil
}

// BackfillWatermark returns the current backfill watermark.
func (m *Manager) BackfillWatermark() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.watermark
}

// ApplyBackfill advances the manager to a backfilled v2 snapshot. Claims that
// the manager already holds at a generation >= the incoming record are kept,
// which preserves a concurrent release or renewal that happened while the
// batch was being prepared. The watermark only moves forward.
func (m *Manager) ApplyBackfill(s SnapshotV2) error {
	if err := s.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.ConfigGeneration != m.generation {
		return fmt.Errorf("pools: backfill generation %d does not match config generation %d", s.ConfigGeneration, m.generation)
	}
	for key, incoming := range s.Claims {
		current, ok := m.claims[key]
		if ok && current.Generation > incoming.Generation {
			continue
		}
		m.claims[key] = incoming
		if incoming.Generation > m.claimGen[key] {
			m.claimGen[key] = incoming.Generation
		}
		if incoming.Released {
			delete(m.used, key)
		} else {
			m.used[key] = incoming.LeaseID
		}
	}
	for pool, cursor := range s.Cursors {
		if cursor.Generation >= m.cursorGen[pool] {
			m.cursors[pool] = cursor.Value
			m.cursorGen[pool] = cursor.Generation
		}
	}
	if s.Watermark > m.watermark {
		m.watermark = s.Watermark
	}
	return nil
}

// CheckDefinitions verifies that every live claim was taken under the current
// definition of its pool. It is used before the final switch.
func (m *Manager) CheckDefinitions() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for key, claim := range m.claims {
		poolID, _, ok := SplitClaimKey(key)
		if !ok {
			return fmt.Errorf("pools: malformed claim key %q", key)
		}
		p, ok := m.pools[poolID]
		if !ok {
			return fmt.Errorf("pools: claim %q references unknown pool %q", key, poolID)
		}
		want := definitionDigest(p)
		if claim.PoolDigest != want {
			return fmt.Errorf("pools: claim %q was taken under a different definition of pool %q", key, poolID)
		}
	}
	return nil
}

func (m *Manager) Restore(s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.Generation != m.generation {
		return fmt.Errorf("pools: snapshot generation %d does not match config generation %d", s.Generation, m.generation)
	}
	for key := range s.Used {
		parts := strings.SplitN(key, "|", 2)
		if len(parts) != 2 {
			return fmt.Errorf("pools: malformed used key %q", key)
		}
		p, ok := m.pools[parts[0]]
		if !ok {
			return fmt.Errorf("pools: snapshot references unknown pool %s", parts[0])
		}
		if _, err := p.canonicalResource(parts[1]); err != nil {
			return fmt.Errorf("pools: snapshot resource %s: %w", parts[1], err)
		}
	}
	m.used = map[string]string{}
	m.cursors = map[string]string{}
	for k, v := range s.Used {
		m.used[k] = v
	}
	for k, v := range s.Cursors {
		m.cursors[k] = v
	}
	return nil
}

func (m *Manager) Capacity(poolID string) (used int, known bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pools[poolID]
	if !ok {
		return 0, false
	}
	for key := range m.used {
		if strings.HasPrefix(key, p.ID+"|") {
			used++
		}
	}
	return used, true
}

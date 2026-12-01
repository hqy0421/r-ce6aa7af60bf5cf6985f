package pools

import (
	"fmt"
	"math"
	"net/netip"
	"sort"
	"strings"
)

type Inventory struct {
	PoolID        string   `json:"pool_id"`
	Family        Family   `json:"family"`
	Generation    uint64   `json:"generation"`
	Total         uint64   `json:"total"`
	Used          uint64   `json:"used"`
	Reserved      uint64   `json:"reserved"`
	Excluded      uint64   `json:"excluded"`
	Available     uint64   `json:"available"`
	Utilization   float64  `json:"utilization"`
	LargestFree   uint64   `json:"largest_free_run,omitempty"`
	Fragmentation float64  `json:"fragmentation,omitempty"`
	Warnings      []string `json:"warnings,omitempty"`
}

func addressDistance(start, end netip.Addr) (uint64, bool) {
	if !start.Is4() || !end.Is4() || start.Compare(end) > 0 {
		return 0, false
	}
	a, b := start.As4(), end.As4()
	av := uint64(a[0])<<24 | uint64(a[1])<<16 | uint64(a[2])<<8 | uint64(a[3])
	bv := uint64(b[0])<<24 | uint64(b[1])<<16 | uint64(b[2])<<8 | uint64(b[3])
	return bv - av + 1, true
}

func prefixCapacity(subnetBits, delegatedBits int) (uint64, bool) {
	delta := delegatedBits - subnetBits
	if delta < 0 || delta > 63 {
		return 0, false
	}
	return uint64(1) << delta, true
}

func (m *Manager) Inventory(poolID string) (Inventory, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pools[poolID]
	if !ok {
		return Inventory{}, fmt.Errorf("pools: unknown pool %s", poolID)
	}
	result := Inventory{PoolID: p.ID, Family: p.Family, Generation: m.generation, Reserved: uint64(len(p.Reservations)), Excluded: uint64(len(p.Excluded))}
	if p.Family == IPv4 {
		result.Total, _ = addressDistance(p.Start, p.End)
	} else {
		var exact bool
		result.Total, exact = prefixCapacity(p.Subnet.Bits(), p.DelegatedBits)
		if !exact {
			result.Total = math.MaxUint64
			result.Warnings = append(result.Warnings, "capacity exceeds uint64")
		}
	}
	occupied := map[string]struct{}{}
	for key := range m.used {
		if strings.HasPrefix(key, p.ID+"|") {
			resource := strings.TrimPrefix(key, p.ID+"|")
			occupied[resource] = struct{}{}
		}
	}
	result.Used = uint64(len(occupied))
	unavailable := map[string]struct{}{}
	for resource := range occupied {
		unavailable[resource] = struct{}{}
	}
	for _, resource := range p.Reservations {
		unavailable[resource] = struct{}{}
	}
	for resource := range p.Excluded {
		unavailable[resource] = struct{}{}
	}
	if uint64(len(unavailable)) >= result.Total {
		result.Available = 0
	} else {
		result.Available = result.Total - uint64(len(unavailable))
	}
	if result.Total > 0 {
		result.Utilization = float64(result.Used) / float64(result.Total)
	}
	if p.Family == IPv4 {
		result.LargestFree, result.Fragmentation = ipv4Fragmentation(p, unavailable)
	}
	if result.Used > result.Total {
		result.Warnings = append(result.Warnings, "used count exceeds capacity")
	}
	if result.Available == 0 {
		result.Warnings = append(result.Warnings, "pool has no allocatable resources")
	}
	sort.Strings(result.Warnings)
	return result, nil
}

func ipv4Fragmentation(p *Pool, unavailable map[string]struct{}) (uint64, float64) {
	var largest, current, totalFree uint64
	for addr := p.Start; addr.IsValid() && addr.Compare(p.End) <= 0; addr = addr.Next() {
		if _, blocked := unavailable[addr.String()]; blocked {
			if current > largest {
				largest = current
			}
			current = 0
		} else {
			current++
			totalFree++
		}
	}
	if current > largest {
		largest = current
	}
	if totalFree == 0 {
		return 0, 1
	}
	return largest, 1 - float64(largest)/float64(totalFree)
}

type ClaimIssue struct {
	PoolID   string `json:"pool_id"`
	Resource string `json:"resource"`
	LeaseID  string `json:"lease_id"`
	Kind     string `json:"kind"`
	Detail   string `json:"detail"`
}

func (m *Manager) AuditClaims() []ClaimIssue {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []ClaimIssue
	for key, leaseID := range m.used {
		parts := strings.SplitN(key, "|", 2)
		if len(parts) != 2 {
			out = append(out, ClaimIssue{LeaseID: leaseID, Kind: "malformed-key", Detail: key})
			continue
		}
		p, ok := m.pools[parts[0]]
		if !ok {
			out = append(out, ClaimIssue{PoolID: parts[0], Resource: parts[1], LeaseID: leaseID, Kind: "missing-pool", Detail: "claim references a pool absent from this generation"})
			continue
		}
		if _, err := p.canonicalResource(parts[1]); err != nil {
			out = append(out, ClaimIssue{PoolID: p.ID, Resource: parts[1], LeaseID: leaseID, Kind: "outside-pool", Detail: err.Error()})
		}
		if _, excluded := p.Excluded[parts[1]]; excluded {
			out = append(out, ClaimIssue{PoolID: p.ID, Resource: parts[1], LeaseID: leaseID, Kind: "excluded-resource", Detail: "claimed resource is excluded"})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PoolID == out[j].PoolID {
			return out[i].Resource < out[j].Resource
		}
		return out[i].PoolID < out[j].PoolID
	})
	return out
}

type ReservationIssue struct {
	PoolID   string `json:"pool_id"`
	Identity string `json:"identity"`
	Resource string `json:"resource"`
	Owner    string `json:"owner,omitempty"`
	Kind     string `json:"kind"`
}

func (m *Manager) AuditReservations(identityOwners map[string]string) []ReservationIssue {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []ReservationIssue
	for _, p := range m.ordered {
		for identity, resource := range p.Reservations {
			claim := m.used[p.ID+"|"+resource]
			if claim == "" {
				continue
			}
			owner := identityOwners[claim]
			if owner != "" && !strings.EqualFold(owner, identity) {
				out = append(out, ReservationIssue{PoolID: p.ID, Identity: identity, Resource: resource, Owner: owner, Kind: "reserved-resource-owned-by-other-identity"})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PoolID == out[j].PoolID {
			return out[i].Identity < out[j].Identity
		}
		return out[i].PoolID < out[j].PoolID
	})
	return out
}

type ResourcePage struct {
	PoolID    string   `json:"pool_id"`
	Resources []string `json:"resources"`
	Next      string   `json:"next,omitempty"`
	Complete  bool     `json:"complete"`
}

func (m *Manager) ListResources(poolID, after string, limit int) (ResourcePage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pools[poolID]
	if !ok {
		return ResourcePage{}, fmt.Errorf("pools: unknown pool %s", poolID)
	}
	if limit <= 0 || limit > 10000 {
		limit = 100
	}
	page := ResourcePage{PoolID: poolID}
	if p.Family == IPv4 {
		current := p.Start
		if after != "" {
			a, err := netip.ParseAddr(after)
			if err != nil {
				return page, err
			}
			current = a.Next()
		}
		for current.IsValid() && current.Compare(p.End) <= 0 && len(page.Resources) < limit {
			page.Resources = append(page.Resources, current.String())
			current = current.Next()
		}
		page.Complete = !current.IsValid() || current.Compare(p.End) > 0
		if !page.Complete && len(page.Resources) > 0 {
			page.Next = page.Resources[len(page.Resources)-1]
		}
		return page, nil
	}
	current := netip.PrefixFrom(p.Subnet.Addr(), p.DelegatedBits).Masked().Addr()
	if after != "" {
		prefix, err := netip.ParsePrefix(after)
		if err != nil {
			return page, err
		}
		current = addPrefix(prefix.Addr(), p.DelegatedBits)
	}
	for p.Subnet.Contains(current) && len(page.Resources) < limit {
		page.Resources = append(page.Resources, netip.PrefixFrom(current, p.DelegatedBits).String())
		current = addPrefix(current, p.DelegatedBits)
	}
	page.Complete = !p.Subnet.Contains(current)
	if !page.Complete && len(page.Resources) > 0 {
		page.Next = page.Resources[len(page.Resources)-1]
	}
	return page, nil
}

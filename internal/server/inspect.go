package server

import (
	"fmt"
	"sort"
	"time"

	"leasecanvas/internal/leases"
)

type PoolStatus struct {
	PoolID            string `json:"pool_id"`
	Used              int    `json:"used"`
	Active            int    `json:"active"`
	Offered           int    `json:"offered"`
	ExpiredButIndexed int    `json:"expired_but_indexed"`
}
type Status struct {
	At             time.Time    `json:"at"`
	ServerID       string       `json:"server_id"`
	PoolGeneration uint64       `json:"pool_generation"`
	Leases         int          `json:"leases"`
	Pools          []PoolStatus `json:"pools"`
	Problems       []string     `json:"problems,omitempty"`
}

func (s *Service) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	result := Status{At: now, ServerID: s.cfg.ServerID, PoolGeneration: s.pools.Generation()}
	all := s.leases.List()
	result.Leases = len(all)
	byPool := map[string]*PoolStatus{}
	for _, p := range s.pools.Pools() {
		used, _ := s.pools.Capacity(p.ID)
		byPool[p.ID] = &PoolStatus{PoolID: p.ID, Used: used}
	}
	for _, l := range all {
		p := byPool[l.PoolID]
		if p == nil {
			result.Problems = append(result.Problems, fmt.Sprintf("lease %s references missing pool %s", l.ID, l.PoolID))
			continue
		}
		switch l.State {
		case leases.Active:
			if now.Before(l.ExpiresAt) {
				p.Active++
			} else {
				p.ExpiredButIndexed++
			}
		case leases.Offered:
			if now.Before(l.ExpiresAt) {
				p.Offered++
			} else {
				p.ExpiredButIndexed++
			}
		}
		if l.Occupies(now) {
			owner, ok := s.pools.Owner(l.PoolID, l.Resource)
			if !ok {
				result.Problems = append(result.Problems, fmt.Sprintf("lease %s has no pool claim", l.ID))
			} else if owner != l.ID {
				result.Problems = append(result.Problems, fmt.Sprintf("lease %s claim belongs to %s", l.ID, owner))
			}
		}
	}
	for _, p := range byPool {
		if p.Used != p.Active+p.Offered {
			result.Problems = append(result.Problems, fmt.Sprintf("pool %s has %d claims but %d occupying leases", p.PoolID, p.Used, p.Active+p.Offered))
		}
		result.Pools = append(result.Pools, *p)
	}
	sort.Slice(result.Pools, func(i, j int) bool { return result.Pools[i].PoolID < result.Pools[j].PoolID })
	sort.Strings(result.Problems)
	return result
}

type RepairAction struct {
	Kind     string `json:"kind"`
	PoolID   string `json:"pool_id"`
	Resource string `json:"resource"`
	LeaseID  string `json:"lease_id,omitempty"`
	Detail   string `json:"detail"`
}

func (s *Service) PlanRepairs() []RepairAction {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	var out []RepairAction
	expected := map[string]leases.Lease{}
	for _, l := range s.leases.List() {
		if l.Occupies(now) {
			expected[l.PoolID+"|"+l.Resource] = l
			owner, ok := s.pools.Owner(l.PoolID, l.Resource)
			if !ok {
				out = append(out, RepairAction{Kind: "claim-missing", PoolID: l.PoolID, Resource: l.Resource, LeaseID: l.ID, Detail: "occupying lease has no pool claim"})
			} else if owner != l.ID {
				out = append(out, RepairAction{Kind: "claim-owner-mismatch", PoolID: l.PoolID, Resource: l.Resource, LeaseID: l.ID, Detail: "pool claim belongs to " + owner})
			}
		}
	}
	snapshot := s.pools.Snapshot()
	for key, owner := range snapshot.Used {
		if _, ok := expected[key]; ok {
			continue
		}
		poolID, resource := splitClaimKey(key)
		out = append(out, RepairAction{Kind: "stale-claim", PoolID: poolID, Resource: resource, LeaseID: owner, Detail: "pool claim has no occupying lease"})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PoolID == out[j].PoolID {
			return out[i].Resource < out[j].Resource
		}
		return out[i].PoolID < out[j].PoolID
	})
	return out
}
func splitClaimKey(key string) (string, string) {
	for i := 0; i < len(key); i++ {
		if key[i] == '|' {
			return key[:i], key[i+1:]
		}
	}
	return key, ""
}

package server

import (
	"fmt"
	"sort"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

type ReplayResult struct {
	At           time.Time       `json:"at"`
	BaseSequence uint64          `json:"base_sequence"`
	LastSequence uint64          `json:"last_sequence"`
	Applied      int             `json:"applied"`
	Ignored      int             `json:"ignored"`
	Leases       leases.Snapshot `json:"leases"`
	Handoffs     []handoff.Plan  `json:"handoffs"`
	Pools        pools.Snapshot  `json:"pools"`
	Problems     []string        `json:"problems,omitempty"`
}

// ReplayOffline builds the state that would be visible at a chosen wall-clock
// time without opening a UDP listener or mutating the source journal. The pool
// claims are reconstructed from occupying lease generations, not trusted from
// a later or earlier snapshot.
func ReplayOffline(cfg pools.Config, base *journal.Snapshot, events []journal.Event, at time.Time) (ReplayResult, error) {
	if at.IsZero() {
		return ReplayResult{}, fmt.Errorf("server: replay time is required")
	}
	pm, err := pools.NewManager(cfg)
	if err != nil {
		return ReplayResult{}, err
	}
	store := leases.NewStore()
	plans := handoff.NewRegistry()
	result := ReplayResult{At: at}
	if base != nil {
		if base.Pools.Generation != cfg.Generation {
			return result, fmt.Errorf("server: snapshot pool generation %d does not match config %d", base.Pools.Generation, cfg.Generation)
		}
		if err := store.Restore(base.Leases); err != nil {
			return result, err
		}
		result.BaseSequence = base.LastSequence
		result.LastSequence = base.LastSequence
	}
	sorted := append([]journal.Event(nil), events...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Sequence < sorted[j].Sequence })
	expected := result.BaseSequence + 1
	for _, event := range sorted {
		if event.Sequence <= result.BaseSequence {
			result.Ignored++
			continue
		}
		if event.Sequence != expected {
			result.Problems = append(result.Problems, fmt.Sprintf("sequence %d follows %d", event.Sequence, expected-1))
			expected = event.Sequence
		}
		expected++
		result.LastSequence = event.Sequence
		switch event.Kind {
		case journal.LeaseApplied:
			if event.Lease == nil {
				result.Problems = append(result.Problems, fmt.Sprintf("event %d has no lease", event.Sequence))
				continue
			}
			if err := store.Apply(*event.Lease); err != nil {
				result.Problems = append(result.Problems, fmt.Sprintf("event %d: %v", event.Sequence, err))
				continue
			}
			result.Applied++
		case journal.HandoffApplied:
			if event.Handoff == nil {
				result.Problems = append(result.Problems, fmt.Sprintf("event %d has no handoff plan", event.Sequence))
				continue
			}
			if err := plans.Apply(*event.Handoff); err != nil {
				result.Problems = append(result.Problems, fmt.Sprintf("event %d: %v", event.Sequence, err))
				continue
			}
			result.Applied++
		case journal.PoolSnapshot:
			result.Ignored++
		default:
			result.Ignored++
		}
	}
	for _, l := range store.List() {
		if l.Occupies(at) {
			if err := pm.Claim(l.PoolID, l.Resource, l.ID); err != nil {
				result.Problems = append(result.Problems, fmt.Sprintf("claim %s: %v", l.ID, err))
			}
		}
	}
	result.Leases = store.Snapshot()
	result.Handoffs = plans.List()
	result.Pools = pm.Snapshot()
	for _, p := range plans.List() {
		if !p.LiveAt(at) {
			continue
		}
		if l, ok := store.ByResource(p.PoolID, p.Resource); ok && l.Occupies(at) {
			switch {
			case l.Identity == p.To && !p.PastDeadline(at):
				result.Problems = append(result.Problems, fmt.Sprintf("handoff %s recipient occupies resource before deadline", p.ID))
			case l.Identity == p.From && l.ExpiresAt.After(p.Deadline):
				result.Problems = append(result.Problems, fmt.Sprintf("handoff %s donor expiry crosses deadline", p.ID))
			case l.Identity != p.To && l.Identity != p.From:
				result.Problems = append(result.Problems, fmt.Sprintf("handoff %s resource held by third party", p.ID))
			}
		}
	}
	sort.Strings(result.Problems)
	if err := store.CheckInvariants(at); err != nil {
		result.Problems = append(result.Problems, err.Error())
	}
	if len(result.Problems) > 0 {
		return result, fmt.Errorf("server: offline replay contains %d problem(s)", len(result.Problems))
	}
	return result, nil
}

type TimeSlice struct {
	At      time.Time      `json:"at"`
	Active  []leases.Lease `json:"active"`
	Expired []leases.Lease `json:"expired"`
	Offered []leases.Lease `json:"offered"`
}

func SliceAt(snapshot leases.Snapshot, at time.Time) TimeSlice {
	slice := TimeSlice{At: at}
	for _, l := range snapshot.Leases {
		switch {
		case l.State == leases.Offered && at.Before(l.ExpiresAt):
			slice.Offered = append(slice.Offered, l)
		case l.State == leases.Active && at.Before(l.ExpiresAt):
			slice.Active = append(slice.Active, l)
		case (l.State == leases.Active || l.State == leases.Offered) && !at.Before(l.ExpiresAt):
			slice.Expired = append(slice.Expired, l)
		}
	}
	less := func(items []leases.Lease) {
		sort.Slice(items, func(i, j int) bool {
			if items[i].ExpiresAt.Equal(items[j].ExpiresAt) {
				return items[i].ID < items[j].ID
			}
			return items[i].ExpiresAt.Before(items[j].ExpiresAt)
		})
	}
	less(slice.Active)
	less(slice.Offered)
	less(slice.Expired)
	return slice
}

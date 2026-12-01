package pools

import (
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

type ChangeKind string

const (
	PoolAdded          ChangeKind = "pool-added"
	PoolRemoved        ChangeKind = "pool-removed"
	RangeChanged       ChangeKind = "range-changed"
	SelectorChanged    ChangeKind = "selector-changed"
	LeasePolicyChanged ChangeKind = "lease-policy-changed"
	ReservationChanged ChangeKind = "reservation-changed"
)

type Change struct {
	Kind        ChangeKind `json:"kind"`
	PoolID      string     `json:"pool_id"`
	Before      string     `json:"before,omitempty"`
	After       string     `json:"after,omitempty"`
	Destructive bool       `json:"destructive"`
}
type ConfigDiff struct {
	FromGeneration uint64   `json:"from_generation"`
	ToGeneration   uint64   `json:"to_generation"`
	Changes        []Change `json:"changes"`
}

func configMap(cfg Config) (map[string]*Pool, error) {
	out := map[string]*Pool{}
	for _, raw := range cfg.Pools {
		p, err := compilePool(raw)
		if err != nil {
			return nil, err
		}
		if _, ok := out[p.ID]; ok {
			return nil, fmt.Errorf("pools: duplicate pool %s", p.ID)
		}
		out[p.ID] = p
	}
	return out, nil
}
func rangeSignature(p *Pool) string {
	if p.Family == IPv4 {
		return p.Subnet.String() + ":" + p.Start.String() + "-" + p.End.String()
	}
	return fmt.Sprintf("%s=>/%d", p.Subnet, p.DelegatedBits)
}
func selectorSignature(p *Pool) string { return p.RelayCircuit + "|" + p.RelayRemote }
func policySignature(p *Pool) string {
	return fmt.Sprintf("%d/%d/%d", p.MinimumLease, p.DefaultLease, p.MaximumLease)
}
func mapSignature(values map[string]string) string {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+values[k])
	}
	return strings.Join(parts, ",")
}

func DiffConfig(from, to Config) (ConfigDiff, error) {
	a, err := configMap(from)
	if err != nil {
		return ConfigDiff{}, err
	}
	b, err := configMap(to)
	if err != nil {
		return ConfigDiff{}, err
	}
	result := ConfigDiff{FromGeneration: from.Generation, ToGeneration: to.Generation}
	ids := map[string]struct{}{}
	for id := range a {
		ids[id] = struct{}{}
	}
	for id := range b {
		ids[id] = struct{}{}
	}
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	for _, id := range ordered {
		old, oldOK := a[id]
		next, newOK := b[id]
		switch {
		case !oldOK:
			result.Changes = append(result.Changes, Change{Kind: PoolAdded, PoolID: id, After: rangeSignature(next)})
		case !newOK:
			result.Changes = append(result.Changes, Change{Kind: PoolRemoved, PoolID: id, Before: rangeSignature(old), Destructive: true})
		default:
			if rangeSignature(old) != rangeSignature(next) {
				result.Changes = append(result.Changes, Change{Kind: RangeChanged, PoolID: id, Before: rangeSignature(old), After: rangeSignature(next), Destructive: true})
			}
			if selectorSignature(old) != selectorSignature(next) {
				result.Changes = append(result.Changes, Change{Kind: SelectorChanged, PoolID: id, Before: selectorSignature(old), After: selectorSignature(next), Destructive: true})
			}
			if policySignature(old) != policySignature(next) {
				result.Changes = append(result.Changes, Change{Kind: LeasePolicyChanged, PoolID: id, Before: policySignature(old), After: policySignature(next)})
			}
			if mapSignature(old.Reservations) != mapSignature(next.Reservations) {
				result.Changes = append(result.Changes, Change{Kind: ReservationChanged, PoolID: id, Before: mapSignature(old.Reservations), After: mapSignature(next.Reservations), Destructive: true})
			}
		}
	}
	return result, nil
}

type LiveBinding struct {
	LeaseID  string `json:"lease_id"`
	Identity string `json:"identity"`
	PoolID   string `json:"pool_id"`
	Resource string `json:"resource"`
}
type BindingAction string

const (
	Keep        BindingAction = "keep"
	Move        BindingAction = "move"
	Grandfather BindingAction = "grandfather"
	Reject      BindingAction = "reject"
)

type MigrationItem struct {
	LiveBinding
	Action         BindingAction `json:"action"`
	TargetPool     string        `json:"target_pool,omitempty"`
	TargetResource string        `json:"target_resource,omitempty"`
	Reason         string        `json:"reason"`
}
type MigrationPlan struct {
	FromGeneration uint64          `json:"from_generation"`
	ToGeneration   uint64          `json:"to_generation"`
	Items          []MigrationItem `json:"items"`
	Blocking       int             `json:"blocking"`
}

func PlanMigration(from, to Config, live []LiveBinding, allowGrandfather bool) (MigrationPlan, error) {
	oldPools, err := configMap(from)
	if err != nil {
		return MigrationPlan{}, err
	}
	newPools, err := configMap(to)
	if err != nil {
		return MigrationPlan{}, err
	}
	plan := MigrationPlan{FromGeneration: from.Generation, ToGeneration: to.Generation}
	reservedTargets := map[string]string{}
	ordered := append([]LiveBinding(nil), live...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].LeaseID < ordered[j].LeaseID })
	for _, binding := range ordered {
		item := MigrationItem{LiveBinding: binding}
		old := oldPools[binding.PoolID]
		next := newPools[binding.PoolID]
		if old == nil {
			item.Action = Reject
			item.Reason = "live binding references unknown source pool"
			plan.Blocking++
			plan.Items = append(plan.Items, item)
			continue
		}
		if next != nil {
			if resource, err := next.canonicalResource(binding.Resource); err == nil {
				key := next.ID + "|" + resource
				if owner, used := reservedTargets[key]; used && owner != binding.LeaseID {
					item.Action = Reject
					item.Reason = "two live bindings map to one target resource"
					plan.Blocking++
				} else {
					item.Action = Keep
					item.TargetPool = next.ID
					item.TargetResource = resource
					item.Reason = "resource remains valid in same pool"
					reservedTargets[key] = binding.LeaseID
				}
				plan.Items = append(plan.Items, item)
				continue
			}
		}
		var candidates []*Pool
		for _, candidate := range newPools {
			if candidate.Family != old.Family {
				continue
			}
			if _, err := candidate.canonicalResource(binding.Resource); err == nil {
				candidates = append(candidates, candidate)
			}
		}
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
		if len(candidates) == 1 {
			target := candidates[0]
			key := target.ID + "|" + binding.Resource
			if owner, used := reservedTargets[key]; used && owner != binding.LeaseID {
				item.Action = Reject
				item.Reason = "target resource already assigned by migration"
				plan.Blocking++
			} else {
				item.Action = Move
				item.TargetPool = target.ID
				item.TargetResource = binding.Resource
				item.Reason = "resource moved to a unique compatible pool"
				reservedTargets[key] = binding.LeaseID
			}
		} else if allowGrandfather {
			item.Action = Grandfather
			item.TargetPool = binding.PoolID
			item.TargetResource = binding.Resource
			item.Reason = "no new pool contains live resource; retain until expiry"
		} else {
			item.Action = Reject
			item.Reason = fmt.Sprintf("resource fits %d target pools", len(candidates))
			plan.Blocking++
		}
		plan.Items = append(plan.Items, item)
	}
	return plan, nil
}

type TopologyIssue struct {
	Pools  []string `json:"pools"`
	Kind   string   `json:"kind"`
	Detail string   `json:"detail"`
}

func ValidateTopology(cfg Config) ([]TopologyIssue, error) {
	compiled, err := configMap(cfg)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(compiled))
	for id := range compiled {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var issues []TopologyIssue
	for i := 0; i < len(ids); i++ {
		a := compiled[ids[i]]
		for j := i + 1; j < len(ids); j++ {
			b := compiled[ids[j]]
			if a.Family != b.Family {
				continue
			}
			if !prefixesOverlap(a.Subnet, b.Subnet) {
				continue
			}
			sameSelector := a.RelayCircuit == b.RelayCircuit && a.RelayRemote == b.RelayRemote
			if sameSelector && a.Subnet.Bits() == b.Subnet.Bits() {
				issues = append(issues, TopologyIssue{Pools: []string{a.ID, b.ID}, Kind: "ambiguous-selector", Detail: "equal-specificity overlapping pools share a relay selector"})
			}
			for identity, resource := range a.Reservations {
				if other, ok := b.Reservations[identity]; ok && other != resource {
					issues = append(issues, TopologyIssue{Pools: []string{a.ID, b.ID}, Kind: "reservation-split", Detail: "identity " + identity + " reserves different resources"})
				}
			}
		}
	}
	return issues, nil
}
func prefixesOverlap(a, b netip.Prefix) bool {
	if a.Addr().BitLen() != b.Addr().BitLen() {
		return false
	}
	return a.Contains(b.Addr()) || b.Contains(a.Addr())
}

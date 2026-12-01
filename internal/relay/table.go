package relay

import (
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

type Rule struct {
	ID        string       `json:"id"`
	Family    string       `json:"family"`
	Link      netip.Prefix `json:"link"`
	CircuitID string       `json:"circuit_id,omitempty"`
	RemoteID  string       `json:"remote_id,omitempty"`
	PoolID    string       `json:"pool_id"`
	Priority  int          `json:"priority"`
}

type RuleInput struct {
	Link      string `json:"link"`
	CircuitID string `json:"circuit_id,omitempty"`
	RemoteID  string `json:"remote_id,omitempty"`
	PoolID    string `json:"pool_id"`
	Family    string `json:"family"`
	Priority  int    `json:"priority"`
}

type Table struct {
	Generation uint64 `json:"generation"`
	Rules      []Rule `json:"rules"`
}

func CompileTable(generation uint64, inputs []RuleInput) (Table, error) {
	if generation == 0 {
		return Table{}, fmt.Errorf("relay: table generation must be positive")
	}
	table := Table{Generation: generation}
	ids := map[string]struct{}{}
	for i, input := range inputs {
		prefix, err := netip.ParsePrefix(input.Link)
		if err != nil {
			return Table{}, fmt.Errorf("relay: rule %d link: %w", i, err)
		}
		prefix = prefix.Masked()
		if input.PoolID == "" {
			return Table{}, fmt.Errorf("relay: rule %d has no pool", i)
		}
		family := strings.ToLower(input.Family)
		if family != "ipv4" && family != "ipv6-pd" {
			return Table{}, fmt.Errorf("relay: rule %d family %q", i, input.Family)
		}
		if family == "ipv4" && !prefix.Addr().Is4() {
			return Table{}, fmt.Errorf("relay: rule %d family/link mismatch", i)
		}
		if family == "ipv6-pd" && (!prefix.Addr().Is6() || prefix.Addr().Is4In6()) {
			return Table{}, fmt.Errorf("relay: rule %d family/link mismatch", i)
		}
		id := fmt.Sprintf("%s|%s|%s|%s|%d", family, prefix, input.CircuitID, input.RemoteID, input.Priority)
		if _, ok := ids[id]; ok {
			return Table{}, fmt.Errorf("relay: duplicate rule %s", id)
		}
		ids[id] = struct{}{}
		table.Rules = append(table.Rules, Rule{ID: id, Family: family, Link: prefix, CircuitID: input.CircuitID, RemoteID: input.RemoteID, PoolID: input.PoolID, Priority: input.Priority})
	}
	sort.Slice(table.Rules, func(i, j int) bool {
		a, b := table.Rules[i], table.Rules[j]
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		if a.Link.Bits() != b.Link.Bits() {
			return a.Link.Bits() > b.Link.Bits()
		}
		return a.ID < b.ID
	})
	if issues := table.Ambiguities(); len(issues) > 0 {
		return Table{}, fmt.Errorf("relay: %d ambiguous rule pair(s), first: %s", len(issues), issues[0].Detail)
	}
	return table, nil
}

type Match struct {
	RuleID      string `json:"rule_id"`
	PoolID      string `json:"pool_id"`
	Generation  uint64 `json:"generation"`
	Specificity int    `json:"specificity"`
	Priority    int    `json:"priority"`
}

func (t Table) Match(family string, link netip.Addr, circuit, remote string) (Match, error) {
	var matches []Rule
	for _, r := range t.Rules {
		if r.Family != family || !r.Link.Contains(link) {
			continue
		}
		if r.CircuitID != "" && r.CircuitID != circuit {
			continue
		}
		if r.RemoteID != "" && r.RemoteID != remote {
			continue
		}
		matches = append(matches, r)
	}
	if len(matches) == 0 {
		return Match{}, fmt.Errorf("relay: no rule matches %s %s", family, link)
	}
	best := matches[0]
	for _, candidate := range matches[1:] {
		if candidate.Priority > best.Priority || (candidate.Priority == best.Priority && candidate.Link.Bits() > best.Link.Bits()) {
			best = candidate
			continue
		}
		if candidate.Priority == best.Priority && candidate.Link.Bits() == best.Link.Bits() && candidate.PoolID != best.PoolID {
			return Match{}, fmt.Errorf("relay: rules %s and %s are equally authoritative", best.ID, candidate.ID)
		}
	}
	return Match{RuleID: best.ID, PoolID: best.PoolID, Generation: t.Generation, Specificity: best.Link.Bits(), Priority: best.Priority}, nil
}

type Ambiguity struct {
	A      string `json:"a"`
	B      string `json:"b"`
	Detail string `json:"detail"`
}

func (t Table) Ambiguities() []Ambiguity {
	var out []Ambiguity
	for i := 0; i < len(t.Rules); i++ {
		a := t.Rules[i]
		for j := i + 1; j < len(t.Rules); j++ {
			b := t.Rules[j]
			if a.Family != b.Family || a.Priority != b.Priority || a.Link.Bits() != b.Link.Bits() || a.PoolID == b.PoolID {
				continue
			}
			if !prefixOverlap(a.Link, b.Link) {
				continue
			}
			if selectorsOverlap(a.CircuitID, b.CircuitID) && selectorsOverlap(a.RemoteID, b.RemoteID) {
				out = append(out, Ambiguity{A: a.ID, B: b.ID, Detail: "equal-priority and equal-specificity selectors can match one request"})
			}
		}
	}
	return out
}
func selectorsOverlap(a, b string) bool { return a == "" || b == "" || a == b }
func prefixOverlap(a, b netip.Prefix) bool {
	if a.Addr().BitLen() != b.Addr().BitLen() {
		return false
	}
	return a.Contains(b.Addr()) || b.Contains(a.Addr())
}

type RolloutDifference struct {
	Family    string `json:"family"`
	Link      string `json:"link"`
	CircuitID string `json:"circuit_id,omitempty"`
	RemoteID  string `json:"remote_id,omitempty"`
	OldPool   string `json:"old_pool,omitempty"`
	NewPool   string `json:"new_pool,omitempty"`
	OldError  string `json:"old_error,omitempty"`
	NewError  string `json:"new_error,omitempty"`
}
type Probe struct {
	Family    string
	Link      netip.Addr
	CircuitID string
	RemoteID  string
}

func CompareTables(oldTable, newTable Table, probes []Probe) []RolloutDifference {
	var out []RolloutDifference
	for _, p := range probes {
		oldMatch, oldErr := oldTable.Match(p.Family, p.Link, p.CircuitID, p.RemoteID)
		newMatch, newErr := newTable.Match(p.Family, p.Link, p.CircuitID, p.RemoteID)
		oldError, newError := "", ""
		if oldErr != nil {
			oldError = oldErr.Error()
		}
		if newErr != nil {
			newError = newErr.Error()
		}
		if oldMatch.PoolID != newMatch.PoolID || oldError != newError {
			out = append(out, RolloutDifference{Family: p.Family, Link: p.Link.String(), CircuitID: p.CircuitID, RemoteID: p.RemoteID, OldPool: oldMatch.PoolID, NewPool: newMatch.PoolID, OldError: oldError, NewError: newError})
		}
	}
	return out
}

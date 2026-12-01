package leases

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

type Transition struct {
	Sequence uint64 `json:"sequence"`
	Lease    Lease  `json:"lease"`
}
type HistoryIssue struct {
	Sequence uint64 `json:"sequence"`
	LeaseID  string `json:"lease_id"`
	Kind     string `json:"kind"`
	Detail   string `json:"detail"`
}
type HistoryReport struct {
	Applied    int            `json:"applied"`
	Identities int            `json:"identities"`
	Resources  int            `json:"resources"`
	Issues     []HistoryIssue `json:"issues,omitempty"`
	Final      Snapshot       `json:"final"`
}

// AuditHistory performs stricter checks than Store.Restore: it verifies event
// sequence, predecessor identity, generation continuity, immutable affinity,
// and the absence of a second occupying lease at each event time.
func AuditHistory(events []Transition) (HistoryReport, error) {
	report := HistoryReport{}
	store := NewStore()
	lastSeq := uint64(0)
	currentByIdentity := map[string]Lease{}
	for _, event := range events {
		l := event.Lease
		if event.Sequence != lastSeq+1 {
			report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "sequence-gap", Detail: fmt.Sprintf("expected %d", lastSeq+1)})
		}
		lastSeq = event.Sequence
		if err := l.Validate(); err != nil {
			report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "invalid-lease", Detail: err.Error()})
			continue
		}
		identity := strings.ToLower(l.Identity)
		prior, hadPrior := currentByIdentity[identity]
		if hadPrior {
			if l.PreviousID != "" && l.PreviousID != prior.ID {
				report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "wrong-predecessor", Detail: "previous id does not name current identity generation"})
			}
			if l.Generation != prior.Generation+1 {
				report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "generation-gap", Detail: fmt.Sprintf("previous %d current %d", prior.Generation, l.Generation)})
			}
			if l.State == Active && prior.State == Active && (l.PoolID != prior.PoolID || l.Resource != prior.Resource) {
				report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "implicit-move", Detail: "renewal changed pool or resource without terminal migration"})
			}
			if l.State == Active && prior.Relay.Link != "" && l.Relay.Link != prior.Relay.Link {
				report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "relay-drift", Detail: "active generation changed persisted relay link"})
			}
		}
		if err := store.Apply(l); err != nil {
			report.Issues = append(report.Issues, HistoryIssue{Sequence: event.Sequence, LeaseID: l.ID, Kind: "apply-conflict", Detail: err.Error()})
			continue
		}
		currentByIdentity[identity] = l
		report.Applied++
	}
	report.Final = store.Snapshot()
	identities := map[string]struct{}{}
	resources := map[string]struct{}{}
	for _, l := range report.Final.Leases {
		identities[strings.ToLower(l.Identity)] = struct{}{}
		if l.Occupies(l.UpdatedAt) {
			resources[l.PoolID+"|"+l.Resource] = struct{}{}
		}
	}
	report.Identities = len(identities)
	report.Resources = len(resources)
	sort.Slice(report.Issues, func(i, j int) bool {
		if report.Issues[i].Sequence == report.Issues[j].Sequence {
			return report.Issues[i].Kind < report.Issues[j].Kind
		}
		return report.Issues[i].Sequence < report.Issues[j].Sequence
	})
	if len(report.Issues) > 0 {
		return report, fmt.Errorf("leases: history contains %d issue(s)", len(report.Issues))
	}
	return report, nil
}

type TimelinePoint struct {
	At         time.Time `json:"at"`
	State      State     `json:"state"`
	LeaseID    string    `json:"lease_id"`
	Generation uint64    `json:"generation"`
	PoolID     string    `json:"pool_id"`
	Resource   string    `json:"resource"`
	Reason     string    `json:"reason,omitempty"`
}

func Timeline(events []Transition, identity string) []TimelinePoint {
	identity = strings.ToLower(identity)
	var out []TimelinePoint
	for _, event := range events {
		l := event.Lease
		if strings.ToLower(l.Identity) != identity {
			continue
		}
		out = append(out, TimelinePoint{At: l.UpdatedAt, State: l.State, LeaseID: l.ID, Generation: l.Generation, PoolID: l.PoolID, Resource: l.Resource, Reason: l.Reason})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out
}

type Conflict struct {
	At       time.Time `json:"at"`
	Resource string    `json:"resource"`
	LeaseIDs []string  `json:"lease_ids"`
}

func DetectHistoricalConflicts(events []Transition) []Conflict {
	byResource := map[string][]Lease{}
	for _, event := range events {
		l := event.Lease
		if l.State == Active || l.State == Offered {
			key := l.PoolID + "|" + l.Resource
			byResource[key] = append(byResource[key], l)
		}
	}
	var out []Conflict
	for resource, items := range byResource {
		sort.Slice(items, func(i, j int) bool { return items[i].AcquiredAt.Before(items[j].AcquiredAt) })
		for i := 0; i < len(items); i++ {
			for j := i + 1; j < len(items); j++ {
				a, b := items[i], items[j]
				start := a.AcquiredAt
				if b.AcquiredAt.After(start) {
					start = b.AcquiredAt
				}
				end := a.ExpiresAt
				if b.ExpiresAt.Before(end) {
					end = b.ExpiresAt
				}
				if start.Before(end) && a.Identity != b.Identity {
					out = append(out, Conflict{At: start, Resource: resource, LeaseIDs: []string{a.ID, b.ID}})
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At.Equal(out[j].At) {
			return out[i].Resource < out[j].Resource
		}
		return out[i].At.Before(out[j].At)
	})
	return out
}

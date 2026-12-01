package server

import (
	"fmt"
	"strings"
	"time"

	"leasecanvas/internal/handoff"
)

// HandoffRequest is the operator-facing input for scheduling a transfer. The
// donor identity is resolved from its current active lease so the caller only
// names the recipient and the absolute cutover deadline.
type HandoffRequest struct {
	PoolID   string
	Resource string
	To       string
	Deadline time.Time
	Reason   string
}

// ScheduleHandoff creates and durably commits a handoff plan. The donor is
// taken from the lease currently occupying the resource. The deadline must be
// strictly in the future and must not precede an expiry the donor has already
// been promised: the boundary can never shorten an existing commitment.
func (s *Service) ScheduleHandoff(req HandoffRequest) (handoff.Plan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	req.PoolID = strings.TrimSpace(req.PoolID)
	req.Resource = strings.TrimSpace(req.Resource)
	req.To = strings.ToLower(strings.TrimSpace(req.To))
	if req.PoolID == "" || req.Resource == "" || req.To == "" {
		return handoff.Plan{}, fmt.Errorf("server: pool, resource and recipient are required")
	}
	p, ok := s.pools.Pool(req.PoolID)
	if !ok {
		return handoff.Plan{}, fmt.Errorf("server: unknown pool %s", req.PoolID)
	}
	canonical, err := p.CanonicalResource(req.Resource)
	if err != nil {
		return handoff.Plan{}, fmt.Errorf("server: handoff resource: %w", err)
	}
	req.Resource = canonical
	deadline := req.Deadline.UTC()
	if !deadline.After(now) {
		return handoff.Plan{}, fmt.Errorf("server: handoff deadline %s must be in the future", deadline.Format(time.RFC3339Nano))
	}
	current, occupied := s.leases.ByResource(req.PoolID, req.Resource)
	var donor string
	var committedExpiry time.Time
	if occupied && current.Occupies(now) {
		donor = strings.ToLower(current.Identity)
		committedExpiry = current.ExpiresAt
	} else {
		return handoff.Plan{}, fmt.Errorf("server: resource %s has no occupying lease to hand off", req.Resource)
	}
	if strings.EqualFold(donor, req.To) {
		return handoff.Plan{}, fmt.Errorf("server: recipient %s already owns %s", req.To, req.Resource)
	}
	// The boundary may not sit in front of the donor's current commitment.
	if deadline.Before(committedExpiry) {
		return handoff.Plan{}, fmt.Errorf("server: deadline %s precedes committed donor expiry %s", deadline.Format(time.RFC3339Nano), committedExpiry.Format(time.RFC3339Nano))
	}
	if _, conflict := s.handoffs.LiveForResource(req.PoolID, req.Resource); conflict {
		return handoff.Plan{}, fmt.Errorf("server: resource %s already has a live handoff plan", req.Resource)
	}
	sequence := s.nextPlanSequenceLocked(req.PoolID, req.Resource)
	plan := handoff.NewPlan(sequence, req.PoolID, req.Resource, donor, req.To, deadline, now)
	plan.Reason = req.Reason
	if err := plan.Validate(); err != nil {
		return handoff.Plan{}, err
	}
	if err := s.appendHandoff(plan); err != nil {
		return handoff.Plan{}, fmt.Errorf("durable handoff schedule failed: %w", err)
	}
	if err := s.handoffs.Apply(plan); err != nil {
		return handoff.Plan{}, err
	}
	s.writeAudit(Audit{Type: "HANDOFF", Outcome: "scheduled", LeaseID: current.ID, Resource: req.Resource, Detail: plan.ID})
	return plan, nil
}

// CancelHandoff terminates a live plan before completion.
func (s *Service) CancelHandoff(planID, reason string) (handoff.Plan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	plan, ok := s.handoffs.Get(planID)
	if !ok {
		return handoff.Plan{}, fmt.Errorf("server: unknown handoff plan %s", planID)
	}
	canceled, err := handoff.MarkCanceled(plan, s.clock.Now(), reason)
	if err != nil {
		return handoff.Plan{}, err
	}
	if err := s.appendHandoff(canceled); err != nil {
		return handoff.Plan{}, fmt.Errorf("durable handoff cancel failed: %w", err)
	}
	if err := s.handoffs.Apply(canceled); err != nil {
		return handoff.Plan{}, err
	}
	s.writeAudit(Audit{Type: "HANDOFF", Outcome: "cancelled", Resource: plan.Resource, Detail: plan.ID})
	return canceled, nil
}

// ListHandoffs returns every plan, including terminal ones.
func (s *Service) ListHandoffs() []handoff.Plan {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handoffs.List()
}

// nextPlanSequenceLocked counts prior plans for the resource so reusing a
// resource after completion yields a fresh deterministic plan id.
func (s *Service) nextPlanSequenceLocked(poolID, resource string) uint64 {
	var max uint64
	for _, p := range s.handoffs.List() {
		if p.PoolID == poolID && p.Resource == resource && p.Sequence > max {
			max = p.Sequence
		}
	}
	return max + 1
}

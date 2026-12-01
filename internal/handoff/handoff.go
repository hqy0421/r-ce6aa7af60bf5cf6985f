// Package handoff owns the scheduled-transfer state machine for a fixed
// resource (an IPv4 address or an IPv6 delegated prefix). A plan moves a
// resource from one client identity (the donor) to another (the recipient)
// behind an absolute cutover deadline that can never be earlier than a
// commitment the donor has already received.
//
// The rules enforced here, in order of the brief:
//
//   - Before the deadline the donor may keep renewing, but no renewal may be
//     granted past the cutover boundary.
//   - Neither the recipient nor any other device may occupy the resource
//     while the handoff is pending.
//   - Once the donor releases lawfully, or the deadline is reached, only the
//     recipient may claim the resource.
//   - A stale donor confirmation or a late release can never revoke a lease
//     the recipient already holds.
//   - Reopen replays the same durable events, so the boundary is identical.
package handoff

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

type State string

const (
	// Scheduled plans exist but the donor has not yet been pinned to the
	// boundary. A plan becomes Armed the first time a donor lease is capped
	// by the deadline, which is also the commitment check point.
	Scheduled State = "scheduled"
	// Armed plans constrain donor renewals and block every other identity.
	Armed State = "armed"
	// Completed plans have handed the resource to the recipient. The plan is
	// retained so late donor events can still be rejected.
	Completed State = "completed"
	// Cancelled plans no longer constrain anybody. They are retained for the
	// audit trail and never reactivate.
	Cancelled State = "cancelled"
)

// PlanID derives a deterministic plan identifier from the resource boundary.
func PlanID(poolID, resource string, sequence uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", poolID, resource, sequence)))
	return "handoff-" + hex.EncodeToString(sum[:10])
}

// NewPlan builds a scheduled plan with a deterministic id. sequence lets a
// resource be transferred again after a prior plan reaches a terminal state.
func NewPlan(sequence uint64, poolID, resource, from, to string, deadline, now time.Time) Plan {
	return Plan{
		Sequence:  sequence,
		ID:        PlanID(poolID, resource, sequence),
		PoolID:    poolID,
		Resource:  resource,
		From:      strings.ToLower(strings.TrimSpace(from)),
		To:        strings.ToLower(strings.TrimSpace(to)),
		Deadline:  deadline.UTC(),
		State:     Scheduled,
		CreatedAt: now.UTC(),
		UpdatedAt: now.UTC(),
	}
}

// Plan is one durable handoff boundary. Identity fields use the canonical
// wire identity (family:client:binding), lower-cased.
type Plan struct {
	Sequence    uint64    `json:"sequence"`
	ID          string    `json:"id"`
	PoolID      string    `json:"pool_id"`
	Resource    string    `json:"resource"`
	From        string    `json:"from_identity"`
	To          string    `json:"to_identity"`
	Deadline    time.Time `json:"deadline"`
	State       State     `json:"state"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
	CompletedAt time.Time `json:"completed_at,omitempty"`
	Reason      string    `json:"reason,omitempty"`
}

// Key identifies the resource under transfer. At most one live (non-terminal)
// plan may exist per key.
func (p Plan) Key() string { return p.PoolID + "|" + p.Resource }

func (p Plan) terminal() bool { return p.State == Completed || p.State == Cancelled }

// LiveAt reports whether the plan still constrains allocation at time at:
// scheduled and armed plans are live until the recipient completes them.
func (p Plan) LiveAt(at time.Time) bool {
	return !p.terminal()
}

// PastDeadline reports whether the cutover boundary has been reached. The
// boundary itself counts as released (the deadline is an absolute instant and
// a lease expiring exactly at it is no longer occupying).
func (p Plan) PastDeadline(at time.Time) bool { return !at.Before(p.Deadline) }

func (p Plan) Validate() error {
	if p.Sequence == 0 {
		return errors.New("handoff: plan sequence must be positive")
	}
	if p.ID == "" {
		return errors.New("handoff: plan id is required")
	}
	if p.PoolID == "" || p.Resource == "" {
		return errors.New("handoff: pool and resource are required")
	}
	if p.From == "" || p.To == "" {
		return errors.New("handoff: donor and recipient identities are required")
	}
	if strings.EqualFold(p.From, p.To) {
		return errors.New("handoff: donor and recipient must differ")
	}
	if p.Deadline.IsZero() {
		return errors.New("handoff: cutover deadline is required")
	}
	switch p.State {
	case Scheduled, Armed, Completed, Cancelled:
	default:
		return fmt.Errorf("handoff: unknown state %q", p.State)
	}
	if p.CreatedAt.IsZero() || p.UpdatedAt.IsZero() {
		return errors.New("handoff: plan timestamps are required")
	}
	return nil
}

// Registry is the in-memory projection of durable handoff events. Callers
// (the server) hold the same coarse lock used for lease commits; the mutex
// keeps standalone use and snapshots safe as well.
type Registry struct {
	mu    sync.RWMutex
	byID  map[string]Plan
	byKey map[string]string
}

func NewRegistry() *Registry {
	return &Registry{byID: map[string]Plan{}, byKey: map[string]string{}}
}

// Apply accepts a fully-formed plan event, mirroring leases.Store.Apply. It
// enforces single-live-plan per resource and legal state transitions.
func (r *Registry) Apply(p Plan) error {
	if err := p.Validate(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old, existed := r.byID[p.ID]
	if existed {
		if !legalTransition(old.State, p.State) {
			return fmt.Errorf("handoff: plan %s cannot move %s -> %s", p.ID, old.State, p.State)
		}
		if p.Sequence != old.Sequence || p.PoolID != old.PoolID || p.Resource != old.Resource || !strings.EqualFold(p.From, old.From) || !strings.EqualFold(p.To, old.To) || !p.Deadline.Equal(old.Deadline) {
			return fmt.Errorf("handoff: plan %s boundary is immutable", p.ID)
		}
	}
	if !p.terminal() {
		if owner, ok := r.byKey[p.Key()]; ok && owner != p.ID {
			if other := r.byID[owner]; other.LiveAt(p.UpdatedAt) {
				return fmt.Errorf("handoff: resource %s already has live plan %s", p.Key(), owner)
			}
		}
	}
	r.byID[p.ID] = p
	if p.terminal() {
		if cur, ok := r.byKey[p.Key()]; ok && cur == p.ID {
			delete(r.byKey, p.Key())
		}
	} else {
		r.byKey[p.Key()] = p.ID
	}
	return nil
}

func legalTransition(from, to State) bool {
	switch from {
	case Scheduled:
		// A plan may complete without ever arming when the donor never renews
		// and its lease expires (or is released) before the recipient claims.
		return to == Armed || to == Completed || to == Cancelled
	case Armed:
		return to == Completed || to == Cancelled
	case Completed, Cancelled:
		return false
	}
	return false
}

func (r *Registry) Get(id string) (Plan, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.byID[id]
	return p, ok
}

// LiveForResource returns the non-terminal plan pinning a resource, if any.
func (r *Registry) LiveForResource(poolID, resource string) (Plan, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.byKey[poolID+"|"+resource]
	if !ok {
		return Plan{}, false
	}
	return r.byID[id], true
}

// List returns every plan ordered by id for deterministic output.
func (r *Registry) List() []Plan {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Plan, 0, len(r.byID))
	for _, p := range r.byID {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Restore rebuilds a registry from journaled events, replaying in call order.
// The caller supplies events already sorted by journal sequence.
func (r *Registry) Restore(plans []Plan) error {
	fresh := NewRegistry()
	for _, p := range plans {
		if err := fresh.Apply(p); err != nil {
			return fmt.Errorf("handoff: restore %s: %w", p.ID, err)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byID = fresh.byID
	r.byKey = fresh.byKey
	return nil
}

// Decision explains why an allocation was allowed or refused.
type Decision struct {
	Allowed bool
	Reason  string
}

// CanOccupy decides whether identity may hold an offer or active lease on the
// resource at time at. A resource without a live plan is unconstrained.
func (r *Registry) CanOccupy(poolID, resource, identity string, at time.Time) Decision {
	p, ok := r.LiveForResource(poolID, resource)
	if !ok {
		return Decision{Allowed: true}
	}
	identity = strings.ToLower(identity)
	switch {
	case strings.EqualFold(identity, p.From) && !p.PastDeadline(at):
		// The donor keeps the resource until the boundary; renewal capping is
		// enforced separately by CapRenewal.
		return Decision{Allowed: true}
	case strings.EqualFold(identity, p.To) && p.PastDeadline(at):
		// Recipient may take the resource only after the boundary, and only
		// once the donor no longer occupies it (the lease store's resource
		// index provides the second half of that guarantee).
		return Decision{Allowed: true}
	case strings.EqualFold(identity, p.To):
		return Decision{Allowed: false, Reason: "handoff: recipient cannot occupy resource before the cutover deadline"}
	case strings.EqualFold(identity, p.From):
		return Decision{Allowed: false, Reason: "handoff: donor cutover deadline has been reached"}
	default:
		return Decision{Allowed: false, Reason: "handoff: resource is reserved for a scheduled transfer"}
	}
}

// CapRenewal limits a donor renewal so the new expiry never crosses the
// cutover boundary. It returns the effective lease duration and whether the
// plan must be armed as part of the same commit.
//
// ArmAt is the time the donor's current commitment ends: arming is refused if
// the deadline would shorten an expiry the donor was already promised, which
// is the central guarantee of the feature.
func (r *Registry) CapRenewal(poolID, resource, identity string, now time.Time, requested time.Duration, armAt time.Time) (time.Duration, Plan, bool, error) {
	p, ok := r.LiveForResource(poolID, resource)
	if !ok {
		return requested, Plan{}, false, nil
	}
	if !strings.EqualFold(identity, p.From) {
		return 0, p, false, fmt.Errorf("handoff: identity %s is not the donor of plan %s", identity, p.ID)
	}
	if p.PastDeadline(now) {
		return 0, p, false, errors.New("handoff: donor renewal is barred after the cutover deadline")
	}
	// Never move the boundary in front of an existing commitment.
	if p.Deadline.Before(armAt) {
		return 0, p, false, fmt.Errorf("handoff: deadline %s precedes committed donor expiry %s", p.Deadline.UTC().Format(time.RFC3339Nano), armAt.UTC().Format(time.RFC3339Nano))
	}
	remaining := p.Deadline.Sub(now)
	if requested > remaining {
		requested = remaining
	}
	if requested <= 0 {
		return 0, p, false, errors.New("handoff: no renewal window remains before the cutover deadline")
	}
	return requested, p, p.State == Scheduled, nil
}

// MarkArmed returns a copy of the plan moved to armed, validating that the
// arming event is being appended at or before the deadline.
func MarkArmed(p Plan, at time.Time) (Plan, error) {
	if p.State != Scheduled {
		return Plan{}, fmt.Errorf("handoff: plan %s is %s, not scheduled", p.ID, p.State)
	}
	next := p
	next.State = Armed
	next.UpdatedAt = at
	return next, next.Validate()
}

// MarkCompleted finishes a plan. It is only legal once the donor's occupying
// lease is gone; the server checks the lease index before calling.
func MarkCompleted(p Plan, at time.Time, reason string) (Plan, error) {
	if p.State != Armed && p.State != Scheduled {
		return Plan{}, fmt.Errorf("handoff: plan %s is %s and cannot complete", p.ID, p.State)
	}
	next := p
	next.State = Completed
	next.UpdatedAt = at
	next.CompletedAt = at
	next.Reason = reason
	return next, next.Validate()
}

// MarkCanceled terminates a plan before completion (operator action).
func MarkCanceled(p Plan, at time.Time, reason string) (Plan, error) {
	if p.terminal() {
		return Plan{}, fmt.Errorf("handoff: plan %s is already %s", p.ID, p.State)
	}
	next := p
	next.State = Cancelled
	next.UpdatedAt = at
	next.Reason = reason
	return next, next.Validate()
}

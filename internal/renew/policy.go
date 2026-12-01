// Package renew centralizes lease-window decisions. Absolute timestamps remain
// authoritative across restart; this package never extends a lease merely
// because the server was offline.
package renew

import (
	"fmt"
	"time"

	"leasecanvas/internal/leases"
)

type Phase string

const (
	BeforeT1    Phase = "before-t1"
	Renewing    Phase = "renewing"
	Rebinding   Phase = "rebinding"
	AfterExpiry Phase = "after-expiry"
)

func PhaseAt(l leases.Lease, now time.Time) Phase {
	if !now.Before(l.ExpiresAt) {
		return AfterExpiry
	}
	if !now.Before(l.T2At) {
		return Rebinding
	}
	if !now.Before(l.T1At) {
		return Renewing
	}
	return BeforeT1
}

type Intent string

const (
	Renew  Intent = "renew"
	Rebind Intent = "rebind"
)

type Decision struct {
	Allowed bool   `json:"allowed"`
	Phase   Phase  `json:"phase"`
	Reason  string `json:"reason"`
}

func Decide(l leases.Lease, intent Intent, serverID, requestServerID string, relayPresent bool, now time.Time) Decision {
	phase := PhaseAt(l, now)
	if l.State != leases.Active {
		return Decision{Phase: phase, Reason: "lease is not active"}
	}
	if phase == AfterExpiry {
		return Decision{Phase: phase, Reason: "lease expired"}
	}
	switch intent {
	case Renew:
		if phase == Rebinding {
			return Decision{Phase: phase, Reason: "renew is no longer valid after T2; client must rebind"}
		}
		if requestServerID != "" && requestServerID != serverID {
			return Decision{Phase: phase, Reason: "renew targets a different server"}
		}
		return Decision{Allowed: true, Phase: phase, Reason: "renew accepted by owning server"}
	case Rebind:
		if phase != Rebinding {
			return Decision{Phase: phase, Reason: "rebind is only valid from T2 until expiry"}
		}
		if !relayPresent && l.Relay.Link != "" {
			return Decision{Allowed: true, Phase: phase, Reason: "direct rebind retains persisted relay affinity"}
		}
		return Decision{Allowed: true, Phase: phase, Reason: "rebind accepted"}
	default:
		return Decision{Phase: phase, Reason: fmt.Sprintf("unknown intent %q", intent)}
	}
}

type Expiry struct {
	Lease leases.Lease
	At    time.Time
}

func Due(active []leases.Lease, now time.Time) []leases.Lease {
	out := make([]leases.Lease, 0)
	for _, l := range active {
		if l.State == leases.Active && !now.Before(l.ExpiresAt) {
			out = append(out, l)
		}
	}
	return out
}

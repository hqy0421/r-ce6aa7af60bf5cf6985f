package renew

import (
	"leasecanvas/internal/leases"
	"testing"
	"time"
)

func timedLease() leases.Lease {
	base := time.Unix(1000, 0).UTC()
	return leases.Lease{State: leases.Active, T1At: base.Add(10 * time.Second), T2At: base.Add(20 * time.Second), ExpiresAt: base.Add(30 * time.Second), Relay: leases.RelayBinding{Link: "10.0.0.1"}}
}
func TestPhases(t *testing.T) {
	l := timedLease()
	base := time.Unix(1000, 0).UTC()
	cases := []struct {
		at   time.Time
		want Phase
	}{{base, BeforeT1}, {base.Add(10 * time.Second), Renewing}, {base.Add(20 * time.Second), Rebinding}, {base.Add(30 * time.Second), AfterExpiry}}
	for _, c := range cases {
		if got := PhaseAt(l, c.at); got != c.want {
			t.Fatalf("at %s got %s want %s", c.at, got, c.want)
		}
	}
}
func TestRenewRejectedAfterT2ButRebindAllowed(t *testing.T) {
	l := timedLease()
	at := time.Unix(1021, 0).UTC()
	if Decide(l, Renew, "s", "s", false, at).Allowed {
		t.Fatal("renew allowed")
	}
	if !Decide(l, Rebind, "s", "", false, at).Allowed {
		t.Fatal("rebind rejected")
	}
}
func TestWrongServerRejected(t *testing.T) {
	l := timedLease()
	at := time.Unix(1011, 0).UTC()
	if Decide(l, Renew, "a", "b", false, at).Allowed {
		t.Fatal("wrong server allowed")
	}
}

func TestDeadlineWheelReplacesRenewedGeneration(t *testing.T) {
	w := NewDeadlineWheel()
	base := time.Unix(1000, 0).UTC()
	if err := w.Schedule(Deadline{Identity: "a", LeaseID: "old", Generation: 1, At: base.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(Deadline{Identity: "a", LeaseID: "new", Generation: 2, At: base.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if due := w.Due(base.Add(2*time.Second), 10); len(due) != 0 {
		t.Fatalf("old deadline fired: %#v", due)
	}
	due := w.Due(base.Add(time.Minute), 10)
	if len(due) != 1 || due[0].LeaseID != "new" {
		t.Fatalf("due=%#v", due)
	}
}

func TestDeadlineWheelRejectsStaleGeneration(t *testing.T) {
	w := NewDeadlineWheel()
	at := time.Unix(1000, 0).UTC()
	_ = w.Schedule(Deadline{Identity: "a", LeaseID: "new", Generation: 2, At: at})
	if err := w.Schedule(Deadline{Identity: "a", LeaseID: "old", Generation: 1, At: at}); err == nil {
		t.Fatal("expected stale generation error")
	}
}

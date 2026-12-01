package leases

import (
	"testing"
	"time"
)

func makeOffer(t *testing.T) (*Store, Lease, time.Time) {
	t.Helper()
	s := NewStore()
	now := time.Unix(1000, 0).UTC()
	o, err := s.BuildOffer("4:a:eth0", "a", "eth0", "ipv4", "p", "10.0.0.10", 1, 7, RelayBinding{}, now, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(o); err != nil {
		t.Fatal(err)
	}
	return s, o, now
}
func TestOfferActivateReplacesIndex(t *testing.T) {
	s, o, now := makeOffer(t)
	a, err := Activate(o, o.OfferToken, 7, now.Add(time.Second), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(a); err != nil {
		t.Fatal(err)
	}
	got, ok := s.ByIdentity(o.Identity)
	if !ok || got.ID != a.ID || got.State != Active {
		t.Fatalf("got %#v", got)
	}
	if _, ok := s.ByOfferToken(o.OfferToken); ok {
		t.Fatal("offer token still indexed")
	}
	if err := s.CheckInvariants(now.Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
}
func TestWrongTransactionCannotActivate(t *testing.T) {
	_, o, now := makeOffer(t)
	if _, err := Activate(o, o.OfferToken, 8, now, time.Hour); err == nil {
		t.Fatal("expected transaction rejection")
	}
}
func TestResourceConflict(t *testing.T) {
	s, o, now := makeOffer(t)
	other := o
	other.ID = "other"
	other.Identity = "4:b:eth0"
	other.ClientID = "b"
	other.OfferToken = "different"
	other.UpdatedAt = now.Add(time.Second)
	if err := s.Apply(other); err == nil {
		t.Fatal("expected resource conflict")
	}
}
func TestRenewAndTerminal(t *testing.T) {
	s, o, now := makeOffer(t)
	a, _ := Activate(o, o.OfferToken, 7, now.Add(time.Second), time.Hour)
	if err := s.Apply(a); err != nil {
		t.Fatal(err)
	}
	r, err := RenewLease(a, now.Add(20*time.Minute), 2*time.Hour, "renew")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(r); err != nil {
		t.Fatal(err)
	}
	done, err := Terminal(r, Released, now.Add(21*time.Minute), "release")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(done); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.ByIdentity(o.Identity); ok {
		t.Fatal("terminal lease remained indexed")
	}
}
func TestRestoreRejectsConflictingSnapshot(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	a := Lease{ID: "a", Generation: 1, Identity: "4:a:x", ClientID: "a", Family: "ipv4", PoolID: "p", PoolGeneration: 1, Resource: "10.0.0.1", State: Active, AcquiredAt: now, T1At: now.Add(time.Minute), T2At: now.Add(2 * time.Minute), ExpiresAt: now.Add(3 * time.Minute), UpdatedAt: now}
	b := a
	b.ID = "b"
	b.Identity = "4:b:x"
	b.ClientID = "b"
	s := NewStore()
	if err := s.Restore(Snapshot{Leases: []Lease{a, b}}); err == nil {
		t.Fatal("expected conflict")
	}
}

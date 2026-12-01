package server

import (
	"io"
	"testing"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
)

type movingClock struct{ now time.Time }

func (c *movingClock) Now() time.Time { return c.now }
func (c *movingClock) add(d time.Duration) {
	c.now = c.now.Add(d)
}

func handoffTestConfig(dir string) Config {
	return Config{
		ServerID:          "s",
		Listen:            "127.0.0.1:0",
		JournalPath:       dir + "/handoff.lcj",
		OfferSeconds:      10,
		SweepMilliseconds: 10,
		Pools: pools.Config{Generation: 1, Pools: []pools.PoolConfig{{
			ID: "p", Family: pools.IPv4, Subnet: "10.0.0.0/24",
			Start: "10.0.0.10", End: "10.0.0.20",
			DefaultLease: 100, MinimumLease: 10, MaximumLease: 1000,
		}}},
	}
}

func discoverReq(client string, xid uint32) wire.Message {
	return wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: xid, ClientID: client, BindingID: "eth0"}
}

func requestReq(client string, xid uint32, offer wire.Message) wire.Message {
	return wire.Message{Type: wire.Request, Family: wire.IPv4, TransactionID: offer.TransactionID, ClientID: client, BindingID: "eth0", Requested: offer.Assigned, OfferToken: offer.OfferToken}
}

func renewReq(client string, xid uint32, resource string, leaseSeconds uint32) wire.Message {
	return wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: xid, ClientID: client, BindingID: "eth0", Requested: resource, ServerID: "s", LeaseSeconds: leaseSeconds}
}

// acquire drives discover+request for a client and returns the ack.
func acquire(t *testing.T, s *Service, client string, xid uint32, leaseSeconds uint32) wire.Message {
	t.Helper()
	offer, err := s.Handle(discoverReq(client, xid), wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("%s offer=%#v err=%v", client, offer, err)
	}
	ack, err := s.Handle(requestReq(client, xid, offer), wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("%s ack=%#v err=%v", client, ack, err)
	}
	if leaseSeconds > 0 && ack.LeaseSeconds != leaseSeconds {
		t.Fatalf("%s lease seconds=%d want %d", client, ack.LeaseSeconds, leaseSeconds)
	}
	return ack
}

const (
	donorID     = "4:client-a:eth0"
	recipientID = "4:client-b:eth0"
	thirdID     = "4:client-c:eth0"
)

// latestLease finds the highest-generation lease for a resource; terminal
// generations leave the occupying indexes but remain in List().
func latestLease(s *Service, resource string) leases.Lease {
	var best leases.Lease
	for _, l := range s.Store().List() {
		if l.Resource == resource && l.Generation >= best.Generation {
			best = l
		}
	}
	return best
}

func TestHandoffFullLifecycle(t *testing.T) {
	clock := &movingClock{now: time.Unix(1000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Client A (donor) takes 10.0.0.10 with a 100s lease: committed expiry 1100.
	ackA := acquire(t, s, "client-a", 1, 100)
	if ackA.Assigned != "10.0.0.10" {
		t.Fatalf("donor assigned %s", ackA.Assigned)
	}

	// Scheduling before the committed expiry is refused.
	bad := HandoffRequest{PoolID: "p", Resource: "10.0.0.10", To: recipientID, Deadline: clock.now.Add(50 * time.Second)}
	if _, err := s.ScheduleHandoff(bad); err == nil {
		t.Fatal("deadline before committed expiry accepted")
	}

	// A lawful boundary at t=1300 is accepted.
	deadline := clock.now.Add(300 * time.Second)
	plan, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: "10.0.0.10", To: recipientID, Deadline: deadline, Reason: "planned cutover"})
	if err != nil {
		t.Fatal(err)
	}
	if plan.State != handoff.Scheduled || !plan.Deadline.Equal(deadline) {
		t.Fatalf("plan=%#v", plan)
	}

	// Before the boundary, B and C cannot obtain an offer for the protected
	// resource, even when asking for it explicitly.
	for _, client := range []string{"client-b", "client-c"} {
		explicit := discoverReq(client, 2)
		explicit.Requested = "10.0.0.10"
		reply, hErr := s.Handle(explicit, wireAddr())
		if hErr != nil {
			t.Fatal(hErr)
		}
		if reply.Type != wire.Nak {
			t.Fatalf("%s obtained protected resource before deadline: %#v", client, reply)
		}
	}
	explicit := discoverReq("client-b", 3)
	explicit.Requested = "10.0.0.10"
	reply, err := s.Handle(explicit, wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != wire.Nak {
		t.Fatalf("recipient explicit request before deadline: %#v", reply)
	}

	// Donor renewal crossing the boundary is capped to the boundary and arms the plan.
	clock.add(50 * time.Second) // t=1050; a 900s renewal would reach 1950, past 1300.
	renewAck, err := s.Handle(renewReq("client-a", 4, "10.0.0.10", 900), wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if renewAck.Type != wire.Ack {
		t.Fatalf("donor renewal rejected: %s", renewAck.Error)
	}
	// Capped expiry must be exactly the deadline (1300 - 1050 = 250s).
	if renewAck.LeaseSeconds != 250 {
		t.Fatalf("capped lease seconds=%d want 250", renewAck.LeaseSeconds)
	}
	armed, ok := s.Handoffs().Get(plan.ID)
	if !ok || armed.State != handoff.Armed {
		t.Fatalf("plan not armed: %#v", armed)
	}

	// A second renewal still cannot cross the boundary.
	clock.add(100 * time.Second) // t=1150; remaining to deadline 150s.
	renewAck2, err := s.Handle(renewReq("client-a", 5, "10.0.0.10", 900), wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if renewAck2.LeaseSeconds != 150 {
		t.Fatalf("second cap=%d want 150", renewAck2.LeaseSeconds)
	}

	// The donor releases lawfully before the boundary.
	release := wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: 6, ClientID: "client-a", BindingID: "eth0", Requested: "10.0.0.10"}
	rel, err := s.Handle(release, wireAddr())
	if err != nil || rel.Type != wire.Ack {
		t.Fatalf("release=%#v err=%v", rel, err)
	}
	// The plan stays live: C still cannot take the resource explicitly.
	cExplicit := discoverReq("client-c", 7)
	cExplicit.Requested = "10.0.0.10"
	cReply, _ := s.Handle(cExplicit, wireAddr())
	if cReply.Type != wire.Nak {
		t.Fatal("third party obtained resource after donor release")
	}
	// B is still blocked before the deadline.
	bEarlyExplicit := discoverReq("client-b", 8)
	bEarlyExplicit.Requested = "10.0.0.10"
	bEarly, _ := s.Handle(bEarlyExplicit, wireAddr())
	if bEarly.Type != wire.Nak {
		t.Fatal("recipient obtained resource before deadline")
	}

	// Cross the boundary. Now only B may claim the address, explicitly.
	clock.add(200 * time.Second) // t=1350
	bDiscover := discoverReq("client-b", 9)
	bDiscover.Requested = "10.0.0.10"
	bOffer, err := s.Handle(bDiscover, wireAddr())
	if err != nil || bOffer.Type != wire.Offer || bOffer.Assigned != "10.0.0.10" {
		t.Fatalf("recipient discover after deadline=%#v err=%v", bOffer, err)
	}
	bAck, err := s.Handle(requestReq("client-b", 9, bOffer), wireAddr())
	if err != nil || bAck.Type != wire.Ack {
		t.Fatalf("recipient request=%#v err=%v", bAck, err)
	}
	done, ok := s.Handoffs().Get(plan.ID)
	if !ok || done.State != handoff.Completed {
		t.Fatalf("plan not completed: %#v", done)
	}

	// A late donor release / stale confirmation cannot revoke B's lease.
	stale := wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: 10, ClientID: "client-a", BindingID: "eth0", Requested: "10.0.0.10"}
	staleReply, _ := s.Handle(stale, wireAddr())
	if staleReply.Type != wire.Nak {
		t.Fatalf("stale donor release accepted: %#v", staleReply)
	}
	recipientLease, ok := s.Store().ByIdentity(recipientID)
	if !ok || recipientLease.State != leases.Active || recipientLease.Resource != "10.0.0.10" {
		t.Fatalf("recipient lease disturbed: %#v", recipientLease)
	}
	if owner, ok := s.Pools().Owner("p", "10.0.0.10"); !ok || owner != recipientLease.ID {
		t.Fatalf("pool owner changed by stale release: %s", owner)
	}
}

// TestHandoffDeadlineExpiryPath covers the branch where A never releases: the
// sweeper expires A at the boundary, after which B claims and the plan closes.
func TestHandoffDeadlineExpiryPath(t *testing.T) {
	clock := &movingClock{now: time.Unix(2000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ackA := acquire(t, s, "client-a", 1, 100) // initial expiry 2100
	plan, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: clock.now.Add(300 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	// Arm via a renewal crossing the boundary; the expiry is capped to 2300.
	clock.add(50 * time.Second) // t=2050
	capped, err := s.Handle(renewReq("client-a", 2, ackA.Assigned, 900), wireAddr())
	if err != nil || capped.LeaseSeconds != 250 {
		t.Fatalf("capped=%d err=%v", capped.LeaseSeconds, err)
	}
	armed, _ := s.Handoffs().Get(plan.ID)
	if armed.State != handoff.Armed {
		t.Fatalf("state=%s", armed.State)
	}
	// Pass both the deadline (2300) and the capped donor expiry (also 2300).
	clock.add(260 * time.Second) // t=2310
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}
	latest := latestLease(s, ackA.Assigned)
	if latest.State != leases.Expired {
		t.Fatalf("donor not expired: %#v", latest)
	}
	bDiscover := discoverReq("client-b", 3)
	bDiscover.Requested = ackA.Assigned
	offer, err := s.Handle(bDiscover, wireAddr())
	if err != nil || offer.Type != wire.Offer || offer.Assigned != ackA.Assigned {
		t.Fatalf("recipient after sweep=%#v err=%v", offer, err)
	}
	bAck, err := s.Handle(requestReq("client-b", 3, offer), wireAddr())
	if err != nil || bAck.Type != wire.Ack {
		t.Fatalf("recipient ack=%#v err=%v", bAck, err)
	}
	done, _ := s.Handoffs().Get(plan.ID)
	if done.State != handoff.Completed {
		t.Fatalf("plan state=%s", done.State)
	}
}

// TestHandoffBoundarySurvivesReopen verifies the durable boundary is identical
// after a journal replay: caps, blocks and completion all still hold.
func TestHandoffBoundarySurvivesReopen(t *testing.T) {
	clock := &movingClock{now: time.Unix(3000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ackA := acquire(t, s, "client-a", 1, 100)
	deadline := clock.now.Add(300 * time.Second)
	plan, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: deadline})
	if err != nil {
		t.Fatal(err)
	}
	clock.add(50 * time.Second)
	capped, err := s.Handle(renewReq("client-a", 2, ackA.Assigned, 900), wireAddr())
	if err != nil || capped.LeaseSeconds != 250 {
		t.Fatalf("cap before close=%d err=%v", capped.LeaseSeconds, err)
	}
	s.Close()

	reopened, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var handoffEvents int
	for _, e := range scan.Events {
		if e.Kind == "handoff-applied" {
			handoffEvents++
		}
	}
	if handoffEvents != 2 { // scheduled + armed
		t.Fatalf("handoff events=%d want 2", handoffEvents)
	}
	got, ok := reopened.Handoffs().Get(plan.ID)
	if !ok || got.State != handoff.Armed || !got.Deadline.Equal(deadline) {
		t.Fatalf("replayed plan=%#v ok=%t", got, ok)
	}
	// The donor lease still occupies the resource with the capped expiry.
	l, ok := reopened.Store().ByResource("p", ackA.Assigned)
	if !ok || l.ExpiresAt.After(deadline) {
		t.Fatalf("replayed donor lease crosses deadline: %#v", l)
	}
	// B remains blocked before the deadline.
	blockedReq := discoverReq("client-b", 3)
	blockedReq.Requested = ackA.Assigned
	blocked, _ := reopened.Handle(blockedReq, wireAddr())
	if blocked.Type != wire.Nak {
		t.Fatal("boundary lost after reopen")
	}
	// After the boundary B takes over using only replayed state. The capped
	// donor expiry equals the deadline 3300, so advance past both.
	clock.add(260 * time.Second) // t=3310
	if err := reopened.Sweep(); err != nil {
		t.Fatal(err)
	}
	bDiscover := discoverReq("client-b", 4)
	bDiscover.Requested = ackA.Assigned
	offer, _ := reopened.Handle(bDiscover, wireAddr())
	if offer.Type != wire.Offer || offer.Assigned != ackA.Assigned {
		t.Fatalf("recipient offer after reopen=%#v", offer)
	}
	if _, err := reopened.Handle(requestReq("client-b", 4, offer), wireAddr()); err != nil {
		t.Fatal(err)
	}
	done, _ := reopened.Handoffs().Get(plan.ID)
	if done.State != handoff.Completed {
		t.Fatalf("plan=%s after reopen completion", done.State)
	}
}

// TestDonorRenewalRejectedAtBoundary covers the exact boundary instant: the
// donor's capped expiry equals the deadline, so a renewal arriving at or after
// it is refused even before the sweeper runs.
func TestDonorRenewalRejectedAtBoundary(t *testing.T) {
	clock := &movingClock{now: time.Unix(5000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ackA := acquire(t, s, "client-a", 1, 100)
	deadline := clock.now.Add(300 * time.Second)
	if _, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	clock.add(50 * time.Second)
	capped, err := s.Handle(renewReq("client-a", 2, ackA.Assigned, 900), wireAddr())
	if err != nil || capped.LeaseSeconds != 250 {
		t.Fatalf("cap=%d err=%v", capped.LeaseSeconds, err)
	}
	// Jump exactly to the deadline without sweeping; renewal must be refused.
	clock.now = deadline
	reply, err := s.Handle(renewReq("client-a", 3, ackA.Assigned, 100), wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != wire.Nak {
		t.Fatalf("donor renewal at boundary accepted: %#v", reply)
	}
}

// TestDonorDiscoverRejectedAfterDeadline covers the gap after the boundary but
// before the sweeper runs: the donor's lease is time-expired yet still indexed
// as active, and a fresh discover must still be refused.
func TestDonorDiscoverRejectedAfterDeadline(t *testing.T) {
	clock := &movingClock{now: time.Unix(5500, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ackA := acquire(t, s, "client-a", 1, 100)
	deadline := clock.now.Add(300 * time.Second)
	if _, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	clock.add(50 * time.Second)
	if r, _ := s.Handle(renewReq("client-a", 2, ackA.Assigned, 900), wireAddr()); r.Type != wire.Ack {
		t.Fatalf("arming renewal failed: %s", r.Error)
	}
	// At the deadline, without any sweep, the donor cannot rediscover the resource.
	clock.now = deadline
	d := discoverReq("client-a", 3)
	d.Requested = ackA.Assigned
	reply, err := s.Handle(d, wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != wire.Nak {
		t.Fatalf("donor discover after deadline accepted: %#v", reply)
	}
}

// TestUnplannedResourceUnaffected is the control case: without a plan the
// handoff layer never interferes with ordinary allocation.
func TestUnplannedResourceUnaffected(t *testing.T) {
	clock := &movingClock{now: time.Unix(6000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first := acquire(t, s, "client-a", 1, 100)
	second := acquire(t, s, "client-b", 2, 100)
	if first.Assigned == second.Assigned {
		t.Fatal("two clients received the same resource")
	}
	if len(s.ListHandoffs()) != 0 {
		t.Fatal("unexpected handoff plans")
	}
}

// TestHandoffWithoutArming covers a donor that never renews: the plan stays
// scheduled, the donor lease expires naturally, the sweeper clears it, and the
// recipient still takes over at the boundary and completes the plan.
func TestHandoffWithoutArming(t *testing.T) {
	clock := &movingClock{now: time.Unix(9000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ackA := acquire(t, s, "client-a", 1, 100) // expiry 9100
	// Deadline deliberately later than the natural donor expiry.
	plan, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: clock.now.Add(500 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Handoffs().Get(plan.ID); got.State != handoff.Scheduled {
		t.Fatalf("state without arming=%s", got.State)
	}
	// The donor lease expires on its own and the sweeper records it.
	clock.add(150 * time.Second) // t=9150, past donor expiry 9100, before deadline 9500
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}
	if latestLease(s, ackA.Assigned).State != leases.Expired {
		t.Fatal("donor lease did not expire naturally")
	}
	// Still before the deadline: B remains blocked even though the address is free.
	early := discoverReq("client-b", 2)
	early.Requested = ackA.Assigned
	if r, _ := s.Handle(early, wireAddr()); r.Type != wire.Nak {
		t.Fatal("recipient took resource before deadline")
	}
	// Past the deadline, B claims and the scheduled plan completes directly.
	clock.add(400 * time.Second) // t=9550
	bDiscover := discoverReq("client-b", 3)
	bDiscover.Requested = ackA.Assigned
	offer, err := s.Handle(bDiscover, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("recipient discover=%#v err=%v", offer, err)
	}
	if _, err := s.Handle(requestReq("client-b", 3, offer), wireAddr()); err != nil {
		t.Fatal(err)
	}
	done, _ := s.Handoffs().Get(plan.ID)
	if done.State != handoff.Completed {
		t.Fatalf("plan state=%s want completed", done.State)
	}
}

func TestHandoffCancelReleasesResource(t *testing.T) {
	clock := &movingClock{now: time.Unix(4000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ackA := acquire(t, s, "client-a", 1, 100)
	plan, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: clock.now.Add(300 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	canceled, err := s.CancelHandoff(plan.ID, "operator abort")
	if err != nil {
		t.Fatal(err)
	}
	if canceled.State != handoff.Cancelled {
		t.Fatalf("state=%s", canceled.State)
	}
	// A fresh third party can now explicitly request the freed resource.
	if _, err := s.Handle(wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: 2, ClientID: "client-a", BindingID: "eth0", Requested: ackA.Assigned}, wireAddr()); err != nil {
		t.Fatal(err)
	}
	cDiscover := discoverReq("client-c", 3)
	cDiscover.Requested = ackA.Assigned
	offer, err := s.Handle(cDiscover, wireAddr())
	if err != nil || offer.Type != wire.Offer || offer.Assigned != ackA.Assigned {
		t.Fatalf("resource not reusable after cancel: %#v err=%v", offer, err)
	}
}

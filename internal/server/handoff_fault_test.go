package server

import (
	"io"
	"testing"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/journal"
)

// TestHandoffJournalFailureLeavesNoState verifies that a failed handoff
// journal append leaves no in-memory plan: the durable boundary is
// authoritative, mirroring the existing journal-before-reply rule.
func TestHandoffJournalFailureLeavesNoState(t *testing.T) {
	clock := &movingClock{now: time.Unix(7000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ackA := acquire(t, s, "client-a", 1, 100)
	s.SetJournalFault(journal.FaultBeforeSync)
	_, err = s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: clock.now.Add(300 * time.Second)})
	if err == nil {
		t.Fatal("failed handoff append reported success")
	}
	if len(s.Handoffs().List()) != 0 {
		t.Fatalf("failed handoff reached memory: %#v", s.Handoffs().List())
	}
	// The resource remains normally allocatable; no phantom plan pins it.
	if d := s.Handoffs().CanOccupy("p", ackA.Assigned, "4:client-z:eth0", clock.Now()); !d.Allowed {
		t.Fatalf("phantom handoff blocks allocation: %s", d.Reason)
	}
}

// TestHandoffTailTruncationOnReopen verifies a torn handoff frame is truncated
// on reopen exactly like lease frames, so a partial arming never appears.
func TestHandoffTailTruncationOnReopen(t *testing.T) {
	clock := &movingClock{now: time.Unix(8000, 0).UTC()}
	cfg := handoffTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ackA := acquire(t, s, "client-a", 1, 100)
	plan, err := s.ScheduleHandoff(HandoffRequest{PoolID: "p", Resource: ackA.Assigned, To: recipientID, Deadline: clock.now.Add(300 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	s.SetJournalFault(journal.FaultMidPayload)
	armed, armErr := handoff.MarkArmed(plan, clock.Now())
	if armErr != nil {
		t.Fatal(armErr)
	}
	if appendErr := s.appendHandoff(armed); appendErr == nil {
		t.Fatal("injected fault did not fire")
	}
	s.Close()

	reopened, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !scan.TailTruncated {
		t.Fatal("torn handoff frame not truncated")
	}
	got, ok := reopened.Handoffs().Get(plan.ID)
	if !ok || got.State != handoff.Scheduled {
		t.Fatalf("partial arming survived reopen: %#v", got)
	}
}

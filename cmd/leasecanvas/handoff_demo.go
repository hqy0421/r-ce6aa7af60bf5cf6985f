package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"leasecanvas/internal/pools"
	"leasecanvas/internal/server"
	"leasecanvas/internal/wire"
)

// scriptClock is a manually advanced clock for the deterministic handoff demo.
type scriptClock struct{ at time.Time }

func (c *scriptClock) Now() time.Time { return c.at }
func (c *scriptClock) advance(d time.Duration) time.Time {
	c.at = c.at.Add(d)
	return c.at
}

// handoffDemo walks every rule in the handoff brief against an in-process
// service, using a scripted clock so the output is deterministic:
//
//  1. client A holds 10.0.0.10 with a committed expiry.
//  2. A plan to transfer the address to B is scheduled; a boundary earlier
//     than A's commitment is refused.
//  3. A keeps renewing, but every renewal is capped at the cutover deadline.
//  4. B and a third device C are refused the address before the boundary.
//  5. After the boundary only B can claim it, which completes the plan.
//  6. A stale release from A cannot disturb B's lease.
//  7. Reopening the service replays the same boundary from the journal.
func handoffDemo(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("handoff-demo", flag.ContinueOnError)
	fs.SetOutput(errOut)
	keep := fs.String("dir", "", "directory for journal; temporary when empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	root := *keep
	if root == "" {
		var err error
		root, err = os.MkdirTemp("", "leasecanvas-handoff-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(root)
	} else if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}

	start := time.Unix(1_700_000_000, 0).UTC()
	clock := &scriptClock{at: start}
	cfg := server.Config{
		ServerID: "handoff-demo", Listen: "127.0.0.1:0",
		JournalPath:       filepath.Join(root, "handoff.lcj"),
		OfferSeconds:      30,
		SweepMilliseconds: 100,
		Pools: pools.Config{Generation: 1, Pools: []pools.PoolConfig{{
			ID: "p", Family: pools.IPv4, Subnet: "10.0.0.0/24",
			Start: "10.0.0.10", End: "10.0.0.30",
			DefaultLease: 100, MinimumLease: 10, MaximumLease: 1000,
		}}},
	}
	trace := []map[string]any{}
	logStep := func(step string, value any) {
		trace = append(trace, map[string]any{"at": clock.Now().Format(time.RFC3339), "step": step, "value": value})
	}

	svc, scan, err := server.Open(cfg, clock, io.Discard)
	if err != nil {
		return err
	}
	logStep("open", map[string]any{"recovered_events": len(scan.Events)})

	// 1. A discovers and requests the first address with a 100s lease.
	offerA, err := svc.Handle(wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "client-a", BindingID: "eth0"}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		return err
	}
	ackA, err := svc.Handle(wire.Message{Type: wire.Request, Family: wire.IPv4, TransactionID: 1, ClientID: "client-a", BindingID: "eth0", Requested: offerA.Assigned, OfferToken: offerA.OfferToken, LeaseSeconds: 100}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		return err
	}
	logStep("A acquired address", ackA)
	resource := ackA.Assigned

	// 2. Scheduling inside A's committed window must fail; the lawful boundary is +300s.
	deadline := clock.Now().Add(300 * time.Second)
	if _, err := svc.ScheduleHandoff(server.HandoffRequest{PoolID: "p", Resource: resource, To: "4:client-b:eth0", Deadline: clock.Now().Add(10 * time.Second)}); err == nil {
		return fmt.Errorf("handoff-demo: boundary before committed expiry was accepted")
	} else {
		logStep("early boundary refused", err.Error())
	}
	plan, err := svc.ScheduleHandoff(server.HandoffRequest{PoolID: "p", Resource: resource, To: "4:client-b:eth0", Deadline: deadline, Reason: "demo cutover"})
	if err != nil {
		return err
	}
	logStep("handoff scheduled", plan)

	// 3. B and C are blocked before the boundary.
	for _, client := range []string{"client-b", "client-c"} {
		blocked, hErr := svc.Handle(wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 2, ClientID: client, BindingID: "eth0", Requested: resource}, netip.MustParseAddr("127.0.0.1"))
		if hErr != nil {
			return hErr
		}
		logStep(client+" blocked before deadline", map[string]any{"type": blocked.Type.String(), "error": blocked.Error})
	}

	// 4. A renews across the boundary; the lease is capped and the plan arms.
	clock.advance(50 * time.Second)
	renewed, err := svc.Handle(wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 3, ClientID: "client-a", BindingID: "eth0", Requested: resource, ServerID: cfg.ServerID, LeaseSeconds: 900}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		return err
	}
	logStep("A renewal capped at boundary", map[string]any{"granted_seconds": renewed.LeaseSeconds, "deadline": deadline.Format(time.RFC3339)})
	armed, _ := svc.Handoffs().Get(plan.ID)
	logStep("plan armed", armed)

	// 5. A releases lawfully; the plan stays live and keeps protecting B's claim.
	releaseAck, err := svc.Handle(wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: 4, ClientID: "client-a", BindingID: "eth0", Requested: resource}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		return err
	}
	logStep("A released", releaseAck.Type.String())

	// 6. Past the boundary, B claims the address and completes the handoff.
	clock.advance(260 * time.Second)
	offerB, err := svc.Handle(wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 5, ClientID: "client-b", BindingID: "eth0", Requested: resource}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		return err
	}
	ackB, err := svc.Handle(wire.Message{Type: wire.Request, Family: wire.IPv4, TransactionID: 5, ClientID: "client-b", BindingID: "eth0", Requested: resource, OfferToken: offerB.OfferToken}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		return err
	}
	logStep("B acquired after boundary", ackB)
	completed, _ := svc.Handoffs().Get(plan.ID)
	logStep("plan completed", completed)

	// 7. A stale release cannot revoke B's lease.
	stale, _ := svc.Handle(wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: 6, ClientID: "client-a", BindingID: "eth0", Requested: resource}, netip.MustParseAddr("127.0.0.1"))
	logStep("stale A release rejected", map[string]any{"type": stale.Type.String(), "error": stale.Error})
	bLease, _ := svc.Store().ByIdentity("4:client-b:eth0")
	logStep("B lease unchanged", map[string]any{"state": bLease.State, "resource": bLease.Resource})
	svc.Close()

	// 8. Reopen and prove the boundary (and completion) survive journal replay.
	reopened, scan2, err := server.Open(cfg, clock, io.Discard)
	if err != nil {
		return err
	}
	defer reopened.Close()
	replayed, ok := reopened.Handoffs().Get(plan.ID)
	if !ok || string(replayed.State) != "completed" {
		return fmt.Errorf("handoff-demo: replayed plan state=%v ok=%t", replayed.State, ok)
	}
	logStep("reopen replay", map[string]any{"recovered_events": len(scan2.Events), "plan_state": replayed.State, "plan_id": replayed.ID})

	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(map[string]any{"journal": cfg.JournalPath, "deadline": deadline.Format(time.RFC3339), "trace": trace})
}

package server

import (
	"context"
	"io"
	"leasecanvas/internal/journal"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
	"net"
	"net/netip"
	"path/filepath"
	"testing"
	"time"
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }
func testConfig(dir string) Config {
	return Config{ServerID: "s", Listen: "127.0.0.1:0", JournalPath: filepath.Join(dir, "leases.lcj"), OfferSeconds: 10, SweepMilliseconds: 10, Pools: pools.Config{Generation: 1, Pools: []pools.PoolConfig{{ID: "p", Family: pools.IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.10", End: "10.0.0.20", DefaultLease: 60, MinimumLease: 10, MaximumLease: 100}}}}
}
func TestLifecycleAndRestart(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, err := s.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := s.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	s.Close()
	s2, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if len(scan.Events) != 2 {
		t.Fatalf("events=%d", len(scan.Events))
	}
	if l, ok := s2.Store().ByIdentity("4:a:eth0"); !ok || l.Resource != ack.Assigned {
		t.Fatalf("lease=%#v ok=%t", l, ok)
	}
}
func wireAddr() netip.Addr { return netip.MustParseAddr("127.0.0.1") }

func TestJournalFailureDoesNotPublishOffer(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, _ := Open(cfg, clock, io.Discard)
	defer s.Close()
	s.SetJournalFault(journal.FaultBeforeSync)
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	reply, err := s.Handle(d, wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != wire.Nak {
		t.Fatalf("reply=%#v", reply)
	}
	if _, ok := s.Store().ByIdentity("4:a:eth0"); ok {
		t.Fatal("failed offer reached memory")
	}
}
func TestUDPExchange(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, _ := Open(cfg, clock, io.Discard)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u, err := Listen(ctx, cfg, s)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	defer s.Close()
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 9, ClientID: "udp", BindingID: "eth0"}
	raw, _ := d.MarshalBinary()
	conn, err := net.Dial("udp", u.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	_, _ = conn.Write(raw)
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := wire.Unmarshal(buf[:n])
	if err != nil || reply.Type != wire.Offer {
		t.Fatalf("reply=%#v err=%v", reply, err)
	}
}

func TestSnapshotAndOfflineReplay(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, _ := s.Handle(d, wireAddr())
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	_, _ = s.Handle(r, wireAddr())
	snapshot := s.Snapshot()
	path := filepath.Join(t.TempDir(), "state.lcs")
	if _, err := s.SaveSnapshot(path); err != nil {
		t.Fatal(err)
	}
	s.Close()
	result, err := ReplayOffline(cfg.Pools, &snapshot, nil, clock.now)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Leases.Leases) != 1 || len(result.Pools.Used) != 1 {
		t.Fatalf("result=%#v", result)
	}
}

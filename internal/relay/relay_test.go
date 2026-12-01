package relay

import (
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
	"net/netip"
	"testing"
)

func relayManager(t *testing.T) *pools.Manager {
	t.Helper()
	m, err := pools.NewManager(pools.Config{Generation: 1, Pools: []pools.PoolConfig{{ID: "default", Family: pools.IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.10", End: "10.0.0.20", DefaultLease: 60, MinimumLease: 10, MaximumLease: 100}, {ID: "rack", Family: pools.IPv4, Subnet: "10.1.0.0/24", Start: "10.1.0.10", End: "10.1.0.20", RelayCircuit: "c1", DefaultLease: 60, MinimumLease: 10, MaximumLease: 100}}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}
func TestDirectUsesDefault(t *testing.T) {
	s, err := Select(relayManager(t), wire.Message{Family: wire.IPv4}, netip.Addr{})
	if err != nil || s.Pool.ID != "default" {
		t.Fatalf("selection=%#v err=%v", s, err)
	}
}
func TestRelayAffinity(t *testing.T) {
	m := wire.Message{Family: wire.IPv4, Relay: []wire.RelayHop{{LinkAddress: netip.MustParseAddr("10.1.0.1"), PeerAddress: netip.MustParseAddr("127.0.0.1"), CircuitID: "c1", RemoteID: "r"}}}
	s, err := Select(relayManager(t), m, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	if s.Pool.ID != "rack" || s.Binding.ChainHash == "" {
		t.Fatalf("selection=%#v", s)
	}
}
func TestRepeatedHopRejected(t *testing.T) {
	hop := wire.RelayHop{LinkAddress: netip.MustParseAddr("10.1.0.1"), CircuitID: "c1"}
	_, err := Select(relayManager(t), wire.Message{Family: wire.IPv4, Relay: []wire.RelayHop{hop, hop}}, netip.Addr{})
	if err == nil {
		t.Fatal("expected repeated hop error")
	}
}

func TestCompiledTableChoosesPriority(t *testing.T) {
	table, err := CompileTable(2, []RuleInput{{Link: "10.0.0.0/8", Family: "ipv4", PoolID: "broad", Priority: 1}, {Link: "10.1.0.0/16", Family: "ipv4", PoolID: "specific", Priority: 1}})
	if err != nil {
		t.Fatal(err)
	}
	match, err := table.Match("ipv4", netip.MustParseAddr("10.1.2.3"), "", "")
	if err != nil {
		t.Fatal(err)
	}
	if match.PoolID != "specific" {
		t.Fatalf("match=%#v", match)
	}
}

func TestCompiledTableRejectsEqualAuthority(t *testing.T) {
	_, err := CompileTable(1, []RuleInput{{Link: "10.0.0.0/8", Family: "ipv4", PoolID: "a"}, {Link: "10.0.0.0/8", Family: "ipv4", PoolID: "b"}})
	if err == nil {
		t.Fatal("expected ambiguity")
	}
}

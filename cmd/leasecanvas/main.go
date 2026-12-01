package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/server"
	"leasecanvas/internal/wire"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out, errOut io.Writer) error {
	if len(args) == 0 {
		return usage(errOut)
	}
	switch args[0] {
	case "serve":
		return serve(args[1:], out, errOut)
	case "client":
		return client(args[1:], out, errOut)
	case "inspect":
		return inspect(args[1:], out, errOut)
	case "state":
		return state(args[1:], out, errOut)
	case "handoff":
		return handoff(args[1:], out, errOut)
	case "migrate-v1":
		return migrateV1(args[1:], out, errOut)
	case "demo":
		return demo(args[1:], out, errOut)
	case "fault-demo":
		return faultDemo(args[1:], out, errOut)
	case "handoff-demo":
		return handoffDemo(args[1:], out, errOut)
	case "help", "-h", "--help":
		return usage(out)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func usage(w io.Writer) error {
	fmt.Fprintln(w, "leasecanvas serve|client|inspect|state|migrate-v1|demo|fault-demo|handoff-demo")
	return nil
}

func serve(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(errOut)
	config := fs.String("config", "config/example.json", "server configuration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := server.LoadConfig(*config)
	if err != nil {
		return err
	}
	svc, scan, err := server.Open(cfg, server.RealClock{}, out)
	if err != nil {
		return err
	}
	defer svc.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	udp, err := server.Listen(ctx, cfg, svc)
	if err != nil {
		return err
	}
	defer udp.Close()
	fmt.Fprintf(out, "leasecanvas listening=%s recovered_events=%d tail_truncated=%t\n", udp.Addr(), len(scan.Events), scan.TailTruncated)
	for err := range udp.Errors {
		fmt.Fprintf(errOut, "udp: %v\n", err)
	}
	return nil
}

func parseFamily(v string) (wire.Family, error) {
	switch strings.ToLower(v) {
	case "4", "ipv4":
		return wire.IPv4, nil
	case "6", "ipv6", "ipv6-pd":
		return wire.IPv6, nil
	default:
		return 0, fmt.Errorf("unknown family %q", v)
	}
}

type relayFlags []wire.RelayHop

func (r *relayFlags) String() string { return fmt.Sprint([]wire.RelayHop(*r)) }
func (r *relayFlags) Set(value string) error {
	parts := strings.Split(value, ",")
	if len(parts) < 1 || len(parts) > 4 {
		return errors.New("relay must be link[,peer,circuit,remote]")
	}
	link, err := netip.ParseAddr(parts[0])
	if err != nil {
		return err
	}
	hop := wire.RelayHop{LinkAddress: link}
	if len(parts) > 1 && parts[1] != "" {
		hop.PeerAddress, err = netip.ParseAddr(parts[1])
		if err != nil {
			return err
		}
	}
	if len(parts) > 2 {
		hop.CircuitID = parts[2]
	}
	if len(parts) > 3 {
		hop.RemoteID = parts[3]
	}
	*r = append(*r, hop)
	return nil
}

func client(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	fs.SetOutput(errOut)
	addr := fs.String("addr", "127.0.0.1:6767", "server UDP address")
	typ := fs.String("type", "discover", "message type")
	familyRaw := fs.String("family", "ipv4", "ipv4 or ipv6-pd")
	clientID := fs.String("client", "client-a", "client id")
	binding := fs.String("binding", "default", "binding id")
	requested := fs.String("requested", "", "address or prefix")
	token := fs.String("offer-token", "", "offer token")
	serverID := fs.String("server-id", "", "target server")
	lease := fs.Uint("lease", 0, "requested lease seconds")
	xid := fs.Uint("xid", uint(time.Now().UnixNano()), "transaction id")
	timeout := fs.Duration("timeout", 2*time.Second, "response timeout")
	var hops relayFlags
	fs.Var(&hops, "relay", "link[,peer,circuit,remote], repeatable")
	if err := fs.Parse(args); err != nil {
		return err
	}
	t, err := wire.ParseMessageType(*typ)
	if err != nil {
		return err
	}
	family, err := parseFamily(*familyRaw)
	if err != nil {
		return err
	}
	m := wire.Message{Type: t, Family: family, TransactionID: uint32(*xid), ClientID: *clientID, BindingID: *binding, Requested: *requested, OfferToken: *token, ServerID: *serverID, LeaseSeconds: uint32(*lease), Relay: hops}
	reply, err := exchange(*addr, m, *timeout)
	if err != nil {
		return err
	}
	return writeJSON(out, reply)
}

func exchange(addr string, m wire.Message, timeout time.Duration) (wire.Message, error) {
	raw, err := m.MarshalBinary()
	if err != nil {
		return wire.Message{}, err
	}
	conn, err := net.Dial("udp", addr)
	if err != nil {
		return wire.Message{}, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if _, err := conn.Write(raw); err != nil {
		return wire.Message{}, err
	}
	buf := make([]byte, wire.MaxDatagram)
	n, err := conn.Read(buf)
	if err != nil {
		return wire.Message{}, err
	}
	return wire.Unmarshal(buf[:n])
}

func inspect(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	fs.SetOutput(errOut)
	path := fs.String("journal", "var/leases.lcj", "journal path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	scan, err := journal.Scan(*path)
	if err != nil {
		return err
	}
	return writeJSON(out, scan)
}

func state(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("state", flag.ContinueOnError)
	fs.SetOutput(errOut)
	config := fs.String("config", "config/example.json", "server configuration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := server.LoadConfig(*config)
	if err != nil {
		return err
	}
	svc, scan, err := server.Open(cfg, server.RealClock{}, io.Discard)
	if err != nil {
		return err
	}
	defer svc.Close()
	return writeJSON(out, map[string]any{"recovery": scan, "leases": svc.Store().List(), "handoffs": svc.ListHandoffs(), "pools": svc.Pools().Snapshot()})
}

// handoff manages scheduled transfers against a stopped server's journal:
//
//	leasecanvas handoff schedule -config ... -pool p -resource 10.0.0.10 -to 4:b:eth0 -deadline 2026-12-01T12:00:00Z
//	leasecanvas handoff cancel   -config ... -id handoff-xxxx
//	leasecanvas handoff list     -config ...
func handoff(args []string, out, errOut io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("handoff requires schedule|cancel|list")
	}
	action := args[0]
	fs := flag.NewFlagSet("handoff-"+action, flag.ContinueOnError)
	fs.SetOutput(errOut)
	config := fs.String("config", "config/example.json", "server configuration")
	poolID := fs.String("pool", "", "pool id (schedule)")
	resource := fs.String("resource", "", "address or prefix (schedule)")
	to := fs.String("to", "", "recipient canonical identity, e.g. 4:client-b:eth0 (schedule)")
	deadlineRaw := fs.String("deadline", "", "absolute cutover time RFC3339 (schedule)")
	id := fs.String("id", "", "plan id (cancel)")
	reason := fs.String("reason", "", "operator note")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	cfg, err := server.LoadConfig(*config)
	if err != nil {
		return err
	}
	svc, _, err := server.Open(cfg, server.RealClock{}, io.Discard)
	if err != nil {
		return err
	}
	defer svc.Close()
	switch action {
	case "list":
		return writeJSON(out, svc.ListHandoffs())
	case "schedule":
		if *poolID == "" || *resource == "" || *to == "" || *deadlineRaw == "" {
			return errors.New("schedule requires -pool, -resource, -to and -deadline")
		}
		deadline, err := time.Parse(time.RFC3339, *deadlineRaw)
		if err != nil {
			return fmt.Errorf("invalid deadline %q: %w", *deadlineRaw, err)
		}
		plan, err := svc.ScheduleHandoff(server.HandoffRequest{PoolID: *poolID, Resource: *resource, To: *to, Deadline: deadline, Reason: *reason})
		if err != nil {
			return err
		}
		return writeJSON(out, plan)
	case "cancel":
		if *id == "" {
			return errors.New("cancel requires -id")
		}
		plan, err := svc.CancelHandoff(*id, *reason)
		if err != nil {
			return err
		}
		return writeJSON(out, plan)
	default:
		return fmt.Errorf("unknown handoff action %q", action)
	}
}

func migrateV1(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("migrate-v1", flag.ContinueOnError)
	fs.SetOutput(errOut)
	input := fs.String("input", "fixtures/legacy-v1.jsonl", "legacy JSONL")
	output := fs.String("output", "var/migrated.lcj", "v2 journal")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if _, err := os.Stat(*output); err == nil {
		return fmt.Errorf("output %s already exists", *output)
	}
	rows, err := journal.ReadLegacyV1(*input)
	if err != nil {
		return err
	}
	log, _, err := journal.Open(*output)
	if err != nil {
		return err
	}
	defer log.Close()
	migrated := 0
	for i, row := range rows {
		family := wire.IPv4
		if strings.Contains(row.Family, "6") {
			family = wire.IPv6
		}
		identity, err := wire.CanonicalIdentity(row.ClientID, row.BindingID, family)
		if err != nil {
			return fmt.Errorf("legacy row %d: %w", i+1, err)
		}
		acquired := time.Unix(row.AcquiredUnix, 0).UTC()
		gen := uint64(1)
		id := leases.LeaseID(identity, row.PoolID, row.Resource, gen)
		l := leases.Lease{ID: id, Generation: gen, Identity: identity, ClientID: row.ClientID, BindingID: row.BindingID, Family: family.String(), PoolID: row.PoolID, PoolGeneration: 1, Resource: row.Resource, State: leases.Active, AcquiredAt: acquired, T1At: acquired.Add(time.Duration(row.T1Seconds) * time.Second), T2At: acquired.Add(time.Duration(row.T2Seconds) * time.Second), ExpiresAt: acquired.Add(time.Duration(row.LeaseSeconds) * time.Second), UpdatedAt: acquired, Relay: leases.RelayBinding{Link: row.RelayLink}, Reason: "migrated from v1"}
		if err := log.Append(journal.Event{Kind: journal.LeaseApplied, At: acquired, Lease: &l}); err != nil {
			return err
		}
		migrated++
	}
	return writeJSON(out, map[string]any{"input": *input, "output": *output, "migrated": migrated})
}

func demoConfig(root string) server.Config {
	return server.Config{ServerID: "demo-server", Listen: "127.0.0.1:0", JournalPath: filepath.Join(root, "demo.lcj"), OfferSeconds: 20, SweepMilliseconds: 50, Pools: pools.Config{Generation: 7, Pools: []pools.PoolConfig{{ID: "lab-v4", Family: pools.IPv4, Subnet: "10.44.0.0/24", Start: "10.44.0.10", End: "10.44.0.30", DefaultLease: 120, MinimumLease: 30, MaximumLease: 600}, {ID: "relay-v4", Family: pools.IPv4, Subnet: "10.55.0.0/24", Start: "10.55.0.10", End: "10.55.0.30", RelayCircuit: "rack-7", DefaultLease: 120, MinimumLease: 30, MaximumLease: 600}, {ID: "lab-v6", Family: pools.IPv6Prefix, Subnet: "2001:db8:4400::/48", DelegatedBits: 56, DefaultLease: 240, MinimumLease: 60, MaximumLease: 1200}}}}
}

func demo(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.SetOutput(errOut)
	keep := fs.String("dir", "", "directory for journal; temporary when empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	root := *keep
	if root == "" {
		var err error
		root, err = os.MkdirTemp("", "leasecanvas-demo-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(root)
	} else if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	cfg := demoConfig(root)
	svc, scan, err := server.Open(cfg, server.RealClock{}, io.Discard)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	udp, err := server.Listen(ctx, cfg, svc)
	if err != nil {
		svc.Close()
		return err
	}
	defer udp.Close()
	defer svc.Close()
	addr := udp.Addr().String()
	trace := []any{map[string]any{"recovered": len(scan.Events), "address": addr}}
	discover := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1001, ClientID: "02:00:00:00:00:01", BindingID: "eth0"}
	offer, err := exchange(addr, discover, time.Second)
	if err != nil {
		return err
	}
	trace = append(trace, offer)
	request := discover
	request.Type = wire.Request
	request.Requested = offer.Assigned
	request.OfferToken = offer.OfferToken
	ack, err := exchange(addr, request, time.Second)
	if err != nil {
		return err
	}
	trace = append(trace, ack)
	renewMsg := discover
	renewMsg.Type = wire.Renew
	renewMsg.Requested = ack.Assigned
	renewMsg.ServerID = ack.ServerID
	renewMsg.LeaseSeconds = 180
	renewAck, err := exchange(addr, renewMsg, time.Second)
	if err != nil {
		return err
	}
	trace = append(trace, renewAck)
	release := discover
	release.Type = wire.Release
	release.Requested = renewAck.Assigned
	released, err := exchange(addr, release, time.Second)
	if err != nil {
		return err
	}
	trace = append(trace, released)
	cancel()
	udp.Close()
	svc.Close()
	return writeJSON(out, map[string]any{"journal": cfg.JournalPath, "trace": trace})
}

func faultDemo(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("fault-demo", flag.ContinueOnError)
	fs.SetOutput(errOut)
	root := fs.String("dir", "", "directory for journal; temporary when empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	dir := *root
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "leasecanvas-fault-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	cfg := demoConfig(dir)
	svc, _, err := server.Open(cfg, server.RealClock{}, io.Discard)
	if err != nil {
		return err
	}
	svc.SetJournalFault(journal.FaultMidPayload)
	reply, handleErr := svc.Handle(wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 77, ClientID: "fault-client", BindingID: "eth0"}, netip.MustParseAddr("127.0.0.1"))
	svc.Close()
	reopened, scan, openErr := server.Open(cfg, server.RealClock{}, io.Discard)
	if openErr == nil {
		reopened.Close()
	}
	return writeJSON(out, map[string]any{"reply": reply, "handle_error": errorString(handleErr), "reopen_error": errorString(openErr), "tail_truncated": scan.TailTruncated, "recovered_events": len(scan.Events), "last_good_offset": scan.LastGoodOffset})
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
func writeJSON(w io.Writer, value any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(value)
}

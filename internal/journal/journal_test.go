package journal

import (
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func event(seqTime time.Time) Event {
	l := leases.Lease{ID: "a", Generation: 1, Identity: "4:a:x", ClientID: "a", Family: "ipv4", PoolID: "p", PoolGeneration: 1, Resource: "10.0.0.1", State: leases.Active, AcquiredAt: seqTime, T1At: seqTime.Add(time.Minute), T2At: seqTime.Add(2 * time.Minute), ExpiresAt: seqTime.Add(3 * time.Minute), UpdatedAt: seqTime}
	return Event{Kind: LeaseApplied, At: seqTime, Lease: &l}
}

func TestSnapshotRoundTripAndVerification(t *testing.T) {
	at := time.Unix(1000, 0).UTC()
	e := event(at)
	snapshot := Snapshot{Version: 2, CreatedAt: at, LastSequence: 1, Leases: leases.Snapshot{Leases: []leases.Lease{*e.Lease}}, Pools: pools.Snapshot{Generation: 1, Used: map[string]string{"p|10.0.0.1": "a"}, Cursors: map[string]string{}}}
	path := filepath.Join(t.TempDir(), "snapshot.lcs")
	if err := WriteSnapshot(path, snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := ReadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastSequence != 1 {
		t.Fatalf("got %#v", got)
	}
	if _, err := VerifySnapshot(got, at); err != nil {
		t.Fatal(err)
	}
}

func TestDoctorPlansTailSalvage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broken.lcj")
	l, _, _ := Open(path)
	_ = l.Append(event(time.Unix(1, 0).UTC()))
	l.SetFault(FaultMidPayload)
	_ = l.Append(event(time.Unix(2, 0).UTC()))
	_ = l.Close()
	plan, err := PlanTailSalvage(path, filepath.Join(dir, "salvaged.lcj"))
	if err != nil {
		t.Fatal(err)
	}
	if plan.Refused || plan.CopyBytes == 0 {
		t.Fatalf("plan=%#v", plan)
	}
	if err := ExecuteSalvage(plan); err != nil {
		t.Fatal(err)
	}
	scan, err := Scan(plan.Destination)
	if err != nil || len(scan.Events) != 1 {
		t.Fatalf("scan=%#v err=%v", scan, err)
	}
}
func TestAppendScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.lcj")
	l, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(event(time.Unix(1, 0).UTC())); err != nil {
		t.Fatal(err)
	}
	l.Close()
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Events) != 1 || scan.Events[0].Sequence != 1 {
		t.Fatalf("scan=%#v", scan)
	}
}
func TestTornTailIsTruncatedOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.lcj")
	l, _, _ := Open(path)
	if err := l.Append(event(time.Unix(1, 0).UTC())); err != nil {
		t.Fatal(err)
	}
	l.SetFault(FaultMidPayload)
	if err := l.Append(event(time.Unix(2, 0).UTC())); err == nil {
		t.Fatal("expected fault")
	}
	l.Close()
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if !scan.TailTruncated || len(scan.Events) != 1 {
		t.Fatalf("scan=%#v", scan)
	}
	reopened, after, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	reopened.Close()
	if !after.TailTruncated {
		t.Fatal("open did not report truncation")
	}
	clean, err := Scan(path)
	if err != nil || clean.TailTruncated {
		t.Fatalf("clean=%#v err=%v", clean, err)
	}
}
func TestMidLogCorruptionStopsRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.lcj")
	l, _, _ := Open(path)
	_ = l.Append(event(time.Unix(1, 0).UTC()))
	_ = l.Append(event(time.Unix(2, 0).UTC()))
	l.Close()
	b, _ := os.ReadFile(path)
	b[20] ^= 0xff
	_ = os.WriteFile(path, b, 0o600)
	if _, err := Scan(path); err == nil {
		t.Fatal("expected crc failure")
	}
}
func TestLegacyReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.jsonl")
	_ = os.WriteFile(path, []byte("{\"client_id\":\"a\",\"pool_id\":\"p\",\"resource\":\"10.0.0.1\",\"lease_seconds\":60}\n"), 0o600)
	rows, err := ReadLegacyV1(path)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
}

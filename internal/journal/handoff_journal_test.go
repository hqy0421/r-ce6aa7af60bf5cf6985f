package journal

import (
	"path/filepath"
	"testing"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

func TestHandoffEventRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/handoff.lcj"
	now := time.Unix(1000, 0).UTC()
	log, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	plan := handoff.NewPlan(1, "p", "10.0.0.10", "4:a:eth0", "4:b:eth0", now.Add(300*time.Second), now)
	if err := log.Append(Event{Kind: HandoffApplied, At: now, Handoff: &plan}); err != nil {
		t.Fatal(err)
	}
	armed, err := handoff.MarkArmed(plan, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := log.Append(Event{Kind: HandoffApplied, At: now.Add(10 * time.Second), Handoff: &armed}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Events) != 2 {
		t.Fatalf("events=%d", len(scan.Events))
	}
	for i, e := range scan.Events {
		if e.Kind != HandoffApplied || e.Handoff == nil {
			t.Fatalf("event %d=%#v", i, e)
		}
		if e.Sequence != uint64(i+1) {
			t.Fatalf("sequence=%d", e.Sequence)
		}
	}
	if scan.Events[1].Handoff.State != handoff.Armed {
		t.Fatalf("state=%s", scan.Events[1].Handoff.State)
	}

	// A handoff event missing its plan must fail validation rather than scan silently.
	bad := Event{Kind: HandoffApplied, At: now}
	if err := bad.Validate(); err == nil {
		t.Fatal("empty handoff event validated")
	}
}

func TestSnapshotIncludesHandoffs(t *testing.T) {
	at := time.Unix(2000, 0).UTC()
	plan := handoff.NewPlan(1, "p", "10.0.0.10", "4:a:eth0", "4:b:eth0", at.Add(time.Hour), at)
	snapshot := Snapshot{
		Version: 2, CreatedAt: at, LastSequence: 1,
		Leases:   leases.Snapshot{},
		Handoffs: []handoff.Plan{plan},
		Pools:    pools.Snapshot{Generation: 1, Used: map[string]string{}, Cursors: map[string]string{}},
	}
	path := filepath.Join(t.TempDir(), "with-handoffs.lcs")
	if err := WriteSnapshot(path, snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := ReadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Handoffs) != 1 || got.Handoffs[0].ID != plan.ID {
		t.Fatalf("handoffs=%#v", got.Handoffs)
	}
}

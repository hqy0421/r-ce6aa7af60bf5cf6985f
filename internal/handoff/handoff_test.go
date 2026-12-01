package handoff

import (
	"strings"
	"testing"
	"time"
)

func testTime(sec int64) time.Time { return time.Unix(sec, 0).UTC() }

func samplePlan(now time.Time, state State) Plan {
	p := NewPlan(1, "p", "10.0.0.15", "4:a:eth0", "4:b:eth0", testTime(2000), now)
	p.State = state
	return p
}

func TestPlanValidateAndIdentity(t *testing.T) {
	now := testTime(1000)
	p := NewPlan(1, "p", "10.0.0.15", "4:A:eth0", "4:b:eth0", testTime(2000), now)
	if err := p.Validate(); err != nil {
		t.Fatalf("valid plan rejected: %v", err)
	}
	if p.From != "4:a:eth0" {
		t.Fatalf("donor identity not normalized: %q", p.From)
	}
	if p.Key() != "p|10.0.0.15" {
		t.Fatalf("key=%q", p.Key())
	}
	bad := p
	bad.To = "4:a:eth0"
	if err := bad.Validate(); err == nil {
		t.Fatal("same donor/recipient accepted")
	}
	bad = p
	bad.Deadline = time.Time{}
	if err := bad.Validate(); err == nil {
		t.Fatal("zero deadline accepted")
	}
}

func TestRegistrySingleLivePlanAndTransitions(t *testing.T) {
	now := testTime(1000)
	r := NewRegistry()
	p := samplePlan(now, Scheduled)
	if err := r.Apply(p); err != nil {
		t.Fatal(err)
	}
	// A second live plan on the same resource is refused.
	conflict := NewPlan(2, "p", "10.0.0.15", "4:a:eth0", "4:c:eth0", testTime(3000), now)
	if err := r.Apply(conflict); err == nil {
		t.Fatal("two live plans on one resource accepted")
	}
	// Scheduled -> armed -> completed is the normal path; scheduled plans may
	// also complete directly when the donor never renews.
	armed, err := MarkArmed(p, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Apply(armed); err != nil {
		t.Fatal(err)
	}
	done, err := MarkCompleted(armed, testTime(2500), "recipient took over")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Apply(done); err != nil {
		t.Fatal(err)
	}
	// After completion the key is free and a new plan on the resource is allowed.
	if _, ok := r.LiveForResource("p", "10.0.0.15"); ok {
		t.Fatal("completed plan still pins resource")
	}
	next := NewPlan(2, "p", "10.0.0.15", "4:b:eth0", "4:d:eth0", testTime(4000), testTime(2600))
	if err := r.Apply(next); err != nil {
		t.Fatalf("new plan after completion refused: %v", err)
	}
	// A plan may complete without arming when the donor never renews.
	unarmed := samplePlan(testTime(900), Scheduled)
	r3 := NewRegistry()
	if err := r3.Apply(unarmed); err != nil {
		t.Fatal(err)
	}
	direct, err := MarkCompleted(unarmed, testTime(2100), "donor lease expired")
	if err != nil {
		t.Fatal(err)
	}
	if err := r3.Apply(direct); err != nil {
		t.Fatalf("scheduled -> completed refused: %v", err)
	}
	// Terminal plans never move again.
	if _, err := MarkCanceled(done, testTime(2700), "too late"); err == nil {
		t.Fatal("completed plan was cancellable")
	}
}

func TestCanOccupyBoundary(t *testing.T) {
	now := testTime(1000)
	r := NewRegistry()
	p := samplePlan(now, Armed)
	if err := r.Apply(p); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		identity string
		at       int64
		want     bool
	}{
		{"donor before deadline", "4:a:eth0", 1500, true},
		{"donor at deadline is barred", "4:a:eth0", 2000, false},
		{"donor after deadline barred", "4:a:eth0", 2001, false},
		{"recipient before deadline blocked", "4:b:eth0", 1999, false},
		{"recipient at deadline allowed", "4:b:eth0", 2000, true},
		{"recipient after deadline allowed", "4:b:eth0", 2500, true},
		{"third party before deadline blocked", "4:c:eth0", 1500, false},
		{"third party after deadline still blocked", "4:c:eth0", 2500, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := r.CanOccupy("p", "10.0.0.15", tc.identity, testTime(tc.at))
			if got.Allowed != tc.want {
				t.Fatalf("allowed=%t reason=%q want %t", got.Allowed, got.Reason, tc.want)
			}
		})
	}
	// A resource without a plan is unconstrained.
	if d := r.CanOccupy("p", "10.0.0.16", "4:z:eth0", now); !d.Allowed {
		t.Fatal("unrelated resource constrained")
	}
}

func TestCapRenewalNeverCrossesDeadline(t *testing.T) {
	now := testTime(1000)
	r := NewRegistry()
	p := samplePlan(now, Scheduled)
	if err := r.Apply(p); err != nil {
		t.Fatal(err)
	}
	// Donor was promised expiry at 1800; deadline 2000 is later, so arming is legal.
	dur, armedPlan, shouldArm, err := r.CapRenewal("p", "10.0.0.15", "4:a:eth0", now, 900*time.Second, testTime(1800))
	if err != nil {
		t.Fatal(err)
	}
	if !shouldArm || armedPlan.State != Scheduled {
		t.Fatal("first capping renewal must arm the plan")
	}
	// Requested 900s would land at 1900, still inside the boundary -> unchanged.
	if dur != 900*time.Second {
		t.Fatalf("duration inside boundary was capped: %v", dur)
	}
	// A request crossing the boundary is shortened to the boundary.
	dur, _, _, err = r.CapRenewal("p", "10.0.0.15", "4:a:eth0", testTime(1500), 900*time.Second, testTime(1800))
	if err != nil {
		t.Fatal(err)
	}
	if dur != 500*time.Second {
		t.Fatalf("capped duration=%v want 500s", dur)
	}
	// A deadline earlier than the committed expiry is refused outright.
	r2 := NewRegistry()
	early := NewPlan(1, "p", "10.0.0.15", "4:a:eth0", "4:b:eth0", testTime(1700), now)
	if err := r2.Apply(early); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := r2.CapRenewal("p", "10.0.0.15", "4:a:eth0", now, 100*time.Second, testTime(1800)); err == nil {
		t.Fatal("deadline before committed expiry accepted")
	} else if !strings.Contains(err.Error(), "committed donor expiry") {
		t.Fatalf("unexpected error: %v", err)
	}
	// After the boundary even the donor cannot renew.
	if _, _, _, err := r.CapRenewal("p", "10.0.0.15", "4:a:eth0", testTime(2000), 10*time.Second, testTime(2000)); err == nil {
		t.Fatal("donor renewal at deadline accepted")
	}
	// A non-donor identity cannot use the renewal path.
	if _, _, _, err := r.CapRenewal("p", "10.0.0.15", "4:b:eth0", now, 10*time.Second, testTime(1800)); err == nil {
		t.Fatal("recipient renewal treated as donor renewal")
	}
}

func TestRestoreReplaysSameBoundary(t *testing.T) {
	now := testTime(1000)
	p := samplePlan(now, Scheduled)
	armed, _ := MarkArmed(p, now)
	events := []Plan{p, armed}
	r := NewRegistry()
	if err := r.Restore(events); err != nil {
		t.Fatal(err)
	}
	got, ok := r.LiveForResource("p", "10.0.0.15")
	if !ok || got.State != Armed || !got.Deadline.Equal(testTime(2000)) {
		t.Fatalf("restored plan=%#v ok=%t", got, ok)
	}
	// Replaying an illegal transition must fail loudly: completed plans are terminal.
	done, _ := MarkCompleted(armed, testTime(2500), "recipient took over")
	bad := NewRegistry()
	recompleted, _ := MarkCompleted(done, now, "second completion")
	if err := bad.Restore([]Plan{p, armed, done, recompleted}); err == nil {
		t.Fatal("restore accepted a transition out of a completed plan")
	}
}

func TestCancelReleasesResource(t *testing.T) {
	now := testTime(1000)
	r := NewRegistry()
	p := samplePlan(now, Armed)
	if err := r.Apply(p); err != nil {
		t.Fatal(err)
	}
	canceled, err := MarkCanceled(p, testTime(1200), "operator abort")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Apply(canceled); err != nil {
		t.Fatal(err)
	}
	if d := r.CanOccupy("p", "10.0.0.15", "4:c:eth0", testTime(1500)); !d.Allowed {
		t.Fatalf("cancelled plan still blocks: %s", d.Reason)
	}
}

func TestAccessorsAndValidationErrors(t *testing.T) {
	now := testTime(1000)
	r := NewRegistry()
	if _, ok := r.Get("missing"); ok {
		t.Fatal("missing plan reported present")
	}
	if got := r.List(); len(got) != 0 {
		t.Fatalf("empty registry listed %d", len(got))
	}
	p := samplePlan(now, Scheduled)
	if err := r.Apply(p); err != nil {
		t.Fatal(err)
	}
	if got, ok := r.Get(p.ID); !ok || got.ID != p.ID {
		t.Fatalf("Get=%#v ok=%t", got, ok)
	}
	if got := r.List(); len(got) != 1 || got[0].ID != p.ID {
		t.Fatalf("List=%#v", got)
	}
	if _, ok := r.LiveForResource("p", "10.0.0.99"); ok {
		t.Fatal("unrelated resource has a plan")
	}

	base := samplePlan(now, Scheduled)
	for _, mutate := range []func(Plan) Plan{
		func(p Plan) Plan { p.Sequence = 0; return p },
		func(p Plan) Plan { p.ID = ""; return p },
		func(p Plan) Plan { p.PoolID = ""; return p },
		func(p Plan) Plan { p.From = ""; return p },
		func(p Plan) Plan { p.Deadline = time.Time{}; return p },
		func(p Plan) Plan { p.State = "bogus"; return p },
		func(p Plan) Plan { p.CreatedAt = time.Time{}; return p },
	} {
		bad := mutate(base)
		if err := bad.Validate(); err == nil {
			t.Fatalf("invalid plan accepted: %#v", bad)
		}
	}
	// A plan targeting a missing pool resource key still validates structurally.
	empty := Registry{}
	if d := empty.CanOccupy("p", "10.0.0.15", "4:z:eth0", now); !d.Allowed {
		t.Fatal("zero-value registry constrained a resource")
	}
	if _, _, _, err := empty.CapRenewal("p", "10.0.0.15", "4:a:eth0", now, time.Second, now); err != nil {
		t.Fatalf("cap without plan should be a no-op: %v", err)
	}
}

func TestMarkArmedGuards(t *testing.T) {
	now := testTime(1000)
	completed, _ := MarkCompleted(samplePlan(now, Scheduled), now, "done")
	if _, err := MarkArmed(completed, now); err == nil {
		t.Fatal("armed a completed plan")
	}
	if _, err := MarkCanceled(completed, now, "late"); err == nil {
		t.Fatal("canceled a completed plan")
	}
}

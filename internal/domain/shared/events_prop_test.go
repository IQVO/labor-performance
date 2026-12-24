package shared_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/domain/shared"
)

func eventsPropOptInt(t *rapid.T, label string) *int64 {
	if rapid.Bool().Draw(t, label+"Nil") {
		return nil
	}
	v := rapid.Int64Range(-5, 5000).Draw(t, label)
	return &v
}

// TestEventBuildersCarryExactlyTheirFieldsProp: each constructor yields its documented event name and instant and
// carries every argument unchanged; WithHandling and WithSite return a copy that sets only their own fields (the
// receiver is untouched), applying one twice is the same as once, and the two commute.
func TestEventBuildersCarryExactlyTheirFieldsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		at := time.Unix(rapid.Int64Range(0, 1<<32).Draw(t, "at"), 0).UTC()
		from := at.Add(time.Duration(rapid.IntRange(-5, 5).Draw(t, "from")) * time.Hour)
		id := shared.StandardId(rapid.StringMatching(`std-[0-9]{1,3}`).Draw(t, "id"))
		tt := rapid.SampledFrom([]shared.TaskType{"", shared.Pick, shared.Pack, shared.Slam}).Draw(t, "type")
		unit := rapid.SampledFrom([]shared.HandlingUnit{"", shared.Each, shared.Case, shared.Pallet}).Draw(t, "unit")
		site := shared.SiteCode(rapid.SampledFrom([]string{"", "A", "SITE-9"}).Draw(t, "site"))
		travel, g, sec := eventsPropOptInt(t, "travel"), eventsPropOptInt(t, "g"), eventsPropOptInt(t, "sec")
		expected, previous := rapid.Int64Range(1, 500).Draw(t, "expected"), rapid.Int64Range(1, 500).Draw(t, "previous")

		d := shared.NewLaborStandardDefined(at, id, tt, expected, travel, from)
		checkBase(t, d, "LaborStandardDefined", at)
		withD := d.WithHandling(unit, g, sec).WithSite(site)
		if !reflect.DeepEqual(withD, d.WithSite(site).WithHandling(unit, g, sec)) || !reflect.DeepEqual(withD, withD.WithHandling(unit, g, sec).WithSite(site)) {
			t.Fatalf("Defined builders do not commute or are not idempotent: %+v", withD)
		}
		if slices.Contains([]bool{
			withD.StandardId == id, withD.TaskType == tt, withD.ExpectedSeconds == expected, withD.TravelComponentSeconds == travel,
			withD.EffectiveFrom.Equal(from), withD.HandlingUnit == unit, withD.TeamLiftThresholdG == g,
			withD.TeamLiftExpectedSeconds == sec, withD.SiteCode == site, d.HandlingUnit == "", d.TeamLiftThresholdG == nil, d.SiteCode == "",
		}, false) {
			t.Fatalf("Defined %+v (receiver %+v)", withD, d)
		}

		r := shared.NewLaborStandardRevised(at, id, tt, previous, expected, travel, from).WithHandling(unit, g, sec).WithSite(site)
		checkBase(t, r, "LaborStandardRevised", at)
		if slices.Contains([]bool{
			r.StandardId == id, r.TaskType == tt, r.PreviousExpectedSeconds == previous, r.NewExpectedSeconds == expected,
			r.NewTravelComponentSeconds == travel, r.EffectiveFrom.Equal(from), r.HandlingUnit == unit,
			r.TeamLiftThresholdG == g, r.TeamLiftExpectedSeconds == sec, r.SiteCode == site,
		}, false) {
			t.Fatalf("Revised %+v", r)
		}

		checkRecorded(t, at, from, tt, unit)
	})
}

func checkBase(t *rapid.T, e shared.DomainEvent, name string, at time.Time) {
	if e.EventName() != name || !e.OccurredAt().Equal(at) {
		t.Fatalf("event %s at %v, want %s at %v", e.EventName(), e.OccurredAt(), name, at)
	}
}

func checkRecorded(t *rapid.T, at, completed time.Time, tt shared.TaskType, unit shared.HandlingUnit) {
	eff := rapid.Float64Range(0, 400).Draw(t, "eff")
	var effPtr *float64
	if rapid.Bool().Draw(t, "scored") {
		effPtr = &eff
	}
	idle := eventsPropOptInt(t, "idle")
	actual := rapid.Int64Range(-2, 900).Draw(t, "actual")
	lift := rapid.Bool().Draw(t, "lift")
	p := shared.NewTaskPerformanceRecorded(at, "task-1", "assoc-1", tt, actual, effPtr, idle, completed)
	checkBase(t, p, "TaskPerformanceRecorded", at)
	if p.HandlingUnit != "" || p.TeamLift {
		t.Fatalf("constructor set handling fields: %+v", p)
	}
	w := p.WithHandling(unit, lift)
	if slices.Contains([]bool{
		w.TaskId == "task-1", w.AssociateId == "assoc-1", w.TaskType == tt, w.ActualSeconds == actual,
		w.EfficiencyPct == effPtr, w.IdleSecondsBefore == idle, w.CompletedAt.Equal(completed),
		w.HandlingUnit == unit, w.TeamLift == lift, p.HandlingUnit == "", reflect.DeepEqual(w, w.WithHandling(unit, lift)),
	}, false) {
		t.Fatalf("Recorded %+v (receiver %+v)", w, p)
	}
}

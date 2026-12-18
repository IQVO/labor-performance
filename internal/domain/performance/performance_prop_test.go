package performance_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/domain/performance"
	"github.com/claudioed/labor-performance/internal/domain/shared"
)

var propBase = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func propSeconds() *rapid.Generator[int64] {
	return rapid.OneOf(rapid.Int64Range(-5, 600), rapid.Int64(), rapid.SampledFrom([]int64{0, 1, math.MaxInt64, math.MinInt64}))
}

// TestEfficiencyPctIsStandardOverActualProp: efficiency is nil (never 0, never NaN or Inf) exactly when the completion
// is unmeasurable (actual <= 0) or has no standard (standard <= 0); otherwise it is 100 * standard / actual, so the
// product efficiency * actual always gives back 100 * standard, 100 means "exactly on standard", and a slower task
// never scores higher than a faster one.
func TestEfficiencyPctIsStandardOverActualProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		actual, std := propSeconds().Draw(t, "actual"), propSeconds().Draw(t, "standard")
		p, err := performance.New("evt", "task", "assoc", shared.Pick, actual, std, propBase)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		eff := p.EfficiencyPct()
		if actual <= 0 || std <= 0 {
			if eff != nil {
				t.Fatalf("actual %d standard %d scored %v, want nil", actual, std, *eff)
			}
			return
		}
		if eff == nil || math.IsNaN(*eff) || math.IsInf(*eff, 0) || *eff <= 0 {
			t.Fatalf("actual %d standard %d: efficiency %v, want a positive finite number", actual, std, eff)
		}
		if want := 100 * float64(std); math.Abs(*eff*float64(actual)-want) > 1e-9*want {
			t.Fatalf("efficiency %v * actual %d = %v, want 100*standard = %v", *eff, actual, *eff*float64(actual), want)
		}
		if (actual == std) != (*eff == 100) {
			t.Fatalf("actual %d standard %d: efficiency %v (100 iff on standard)", actual, std, *eff)
		}
		if actual < math.MaxInt64 {
			slower, _ := performance.New("evt", "task", "assoc", shared.Pick, actual+1, std, propBase)
			if *slower.EfficiencyPct() > *eff {
				t.Fatalf("a slower task (%d > %d) scored higher", actual+1, actual)
			}
		}
	})
}

// TestNewKeepsEveryFactAndRefusesEmptyIdsProp: the aggregate echoes what it was given, refuses an empty event id (first)
// or task id with the documented errors, and Rehydrate trusts the persisted efficiency instead of recomputing it.
func TestNewKeepsEveryFactAndRefusesEmptyIdsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := propInput{
			eventID:  rapid.SampledFrom([]string{"", "evt-1", " "}).Draw(t, "event"),
			taskID:   rapid.SampledFrom([]string{"", "task-1", " "}).Draw(t, "task"),
			assoc:    shared.AssociateId(rapid.SampledFrom([]string{"", "a-1"}).Draw(t, "assoc")),
			taskType: shared.ParseTaskTypeLenient(rapid.SampledFrom([]string{"", "PICK", "PACK", "SLAM"}).Draw(t, "type")),
			unit:     shared.ParseHandlingUnitLenient(rapid.SampledFrom([]string{"", "EACH", "CASE", "PALLET"}).Draw(t, "unit")),
			teamLift: rapid.Bool().Draw(t, "teamLift"),
			actual:   propSeconds().Draw(t, "actual"),
			std:      propSeconds().Draw(t, "std"),
			at:       propBase.Add(time.Duration(rapid.Int64Range(-1e6, 1e6).Draw(t, "at")) * time.Second),
		}
		p, err := performance.NewWithHandling(in.eventID, in.taskID, in.assoc, in.taskType, in.unit, in.teamLift, in.actual, in.std, in.at)
		if want := in.wantError(); want != nil {
			if !errors.Is(err, want) || p != nil {
				t.Fatalf("event %q task %q: (%v, %v), want %v", in.eventID, in.taskID, p, err, want)
			}
			return
		}
		if err != nil || !in.matches(p) {
			t.Fatalf("New lost a fact: %+v (%v)", p, err)
		}
		persisted := rapid.OneOf(rapid.Just[*float64](nil), rapid.Map(rapid.Float64Range(0, 500), func(f float64) *float64 { return &f })).Draw(t, "persisted")
		r := performance.RehydrateWithHandling(in.eventID, in.taskID, in.assoc, in.taskType, in.unit, in.teamLift, in.actual, in.std, persisted, in.at)
		if (r.EfficiencyPct() == nil) != (persisted == nil) || (persisted != nil && *r.EfficiencyPct() != *persisted) {
			t.Fatalf("Rehydrate changed the frozen efficiency: %v -> %v", persisted, r.EfficiencyPct())
		}
	})
}

type propInput struct {
	eventID, taskID string
	assoc           shared.AssociateId
	taskType        shared.TaskType
	unit            shared.HandlingUnit
	teamLift        bool
	actual, std     int64
	at              time.Time
}

func (in propInput) wantError() error {
	switch {
	case in.eventID == "":
		return performance.ErrEmptyEventId
	case in.taskID == "":
		return performance.ErrEmptyTaskId
	}
	return nil
}

func (in propInput) matches(p *performance.TaskPerformance) bool {
	return p.EventId() == in.eventID && p.TaskId() == in.taskID && p.AssociateId() == in.assoc && p.TaskType() == in.taskType &&
		p.HandlingUnit() == in.unit && p.TeamLift() == in.teamLift && p.ActualSeconds() == in.actual &&
		p.StandardSecondsAtCompletion() == in.std && p.CompletedAt().Equal(in.at)
}

// propPct draws integer-valued percentages so differences against the 5-point trend threshold are exact.
func propPct() *rapid.Generator[*float64] {
	return rapid.OneOf(rapid.Just[*float64](nil), rapid.Map(rapid.IntRange(0, 300), func(i int) *float64 { f := float64(i); return &f }))
}

// TestClassifyTrendIsSymmetricAndNeverGuessesProp: a missing mean or fewer than 3 scored tasks is always
// INSUFFICIENT_DATA; otherwise swapping the recent and the baseline mean swaps IMPROVING and DECLINING (STABLE and
// INSUFFICIENT_DATA stay), and moving both means by the same amount changes nothing.
func TestClassifyTrendIsSymmetricAndNeverGuessesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		recent, baseline := propPct().Draw(t, "recent"), propPct().Draw(t, "baseline")
		n := rapid.IntRange(0, 12).Draw(t, "n")
		got := performance.ClassifyTrend(recent, baseline, n)
		if recent == nil || baseline == nil || n < 3 {
			if got != performance.TrendInsufficientData {
				t.Fatalf("recent %v baseline %v n %d: %s, want INSUFFICIENT_DATA", recent, baseline, n, got)
			}
			return
		}
		swapped := performance.ClassifyTrend(baseline, recent, n)
		want := map[performance.TrendDirection]performance.TrendDirection{
			performance.TrendImproving: performance.TrendDeclining,
			performance.TrendDeclining: performance.TrendImproving,
			performance.TrendStable:    performance.TrendStable,
		}[got]
		if want == "" || swapped != want {
			t.Fatalf("recent %v baseline %v: %s but swapped gives %s", *recent, *baseline, got, swapped)
		}
		shift := float64(rapid.IntRange(0, 100).Draw(t, "shift"))
		a, b := *recent+shift, *baseline+shift
		if shifted := performance.ClassifyTrend(&a, &b, n); shifted != got {
			t.Fatalf("shifting both means by %v changed %s to %s", shift, got, shifted)
		}
	})
}

// TestDetectCoachingFlagLooksOnlyAtTheLastThreeProp: the flag needs at least 3 values and depends only on the last 3: all
// of them below 85. History before them never matters; one more value at or above 85 clears a raised flag; one more
// value below 85 never clears it.
func TestDetectCoachingFlagLooksOnlyAtTheLastThreeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pcts := rapid.SliceOfN(rapid.Float64Range(0, 200), 0, 8).Draw(t, "pcts")
		got := performance.DetectCoachingFlag(pcts)
		if len(pcts) < 3 {
			if got {
				t.Fatalf("%v flagged with fewer than 3 values", pcts)
			}
			return
		}
		tail := pcts[len(pcts)-3:]
		if want := tail[0] < 85 && tail[1] < 85 && tail[2] < 85; got != want {
			t.Fatalf("%v: flag %v, want %v", pcts, got, want)
		}
		older := rapid.SliceOfN(rapid.Float64Range(0, 200), 0, 4).Draw(t, "older")
		if performance.DetectCoachingFlag(append(append([]float64{}, older...), tail...)) != got {
			t.Fatalf("history %v before %v changed the flag", older, tail)
		}
		low, high := rapid.Float64Range(0, 84.999).Draw(t, "low"), rapid.Float64Range(85, 300).Draw(t, "high")
		if got && !performance.DetectCoachingFlag(append(append([]float64{}, pcts...), low)) {
			t.Fatalf("%v + %v cleared a raised flag", pcts, low)
		}
		if performance.DetectCoachingFlag(append(append([]float64{}, pcts...), high)) {
			t.Fatalf("%v + %v still flagged", pcts, high)
		}
	})
}

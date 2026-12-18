package idleness_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/domain/idleness"
	"github.com/claudioed/labor-performance/internal/domain/shared"
)

var propStart = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

// TestIdlePeriodCapsAtConstructionProp: an empty associate is refused first, then a gap that does not end strictly after
// it starts; otherwise Seconds is the whole seconds of the gap, clipped to the cap when a cap is positive, and Capped
// is true exactly when the clip took effect (so Seconds never exceeds a positive cap).
func TestIdlePeriodCapsAtConstructionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		assoc := shared.AssociateId(rapid.SampledFrom([]string{"", "a-1", "a-1"}).Draw(t, "assoc"))
		offset := time.Duration(rapid.Int64Range(-7200, 7200).Draw(t, "offsetSeconds")) * time.Second
		nanos := time.Duration(rapid.SampledFrom([]int64{0, 0, 1, 999_999_999, 500_000_000}).Draw(t, "nanos"))
		end := propStart.Add(offset + nanos)
		capSeconds := rapid.OneOf(rapid.Int64Range(-2, 3600), rapid.SampledFrom([]int64{0, 1, math.MaxInt64})).Draw(t, "cap")

		p, err := idleness.New(assoc, shared.Pick, propStart, end, capSeconds)
		if wantErr := wantIdleError(assoc, end); wantErr != nil {
			if !errors.Is(err, wantErr) || p != nil {
				t.Fatalf("associate %q gap %v: (%v, %v), want %v", assoc, end.Sub(propStart), p, err, wantErr)
			}
			return
		}
		raw := int64(end.Sub(propStart) / time.Second)
		wantSeconds, wantCapped := raw, false
		if capSeconds > 0 && raw > capSeconds {
			wantSeconds, wantCapped = capSeconds, true
		}
		if err != nil || p.Seconds() != wantSeconds || p.Capped() != wantCapped || p.Seconds() < 0 ||
			!p.StartedAt().Equal(propStart) || !p.EndedAt().Equal(end) || p.AssociateId() != assoc {
			t.Fatalf("gap %v cap %d: %+v (%v), want %d seconds capped=%v", end.Sub(propStart), capSeconds, p, err, wantSeconds, wantCapped)
		}
	})
}

// wantIdleError is the refusal the documented rules demand, in the order they are checked, or nil.
func wantIdleError(assoc shared.AssociateId, end time.Time) error {
	switch {
	case assoc == "":
		return idleness.ErrEmptyAssociateId
	case !end.After(propStart):
		return idleness.ErrNegativeGap
	}
	return nil
}

// TestUtilizationPctIsTheBusyShareProp: nil when there is nothing to take a share of, otherwise 100 * task / (task +
// idle), which is within [0, 100], 100 with no idle time, 0 with no task time, never rises when idle time grows, and
// does not change when both figures are scaled by the same factor.
func TestUtilizationPctIsTheBusyShareProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		task, idle := rapid.Int64Range(0, 1e9).Draw(t, "task"), rapid.Int64Range(0, 1e9).Draw(t, "idle")
		got := idleness.UtilizationPct(task, idle)
		if task+idle == 0 {
			if got != nil {
				t.Fatalf("nothing observed but %v", *got)
			}
			return
		}
		if got == nil || *got < 0 || *got > 100 || math.IsNaN(*got) {
			t.Fatalf("task %d idle %d: %v", task, idle, got)
		}
		if (idle == 0) != (*got == 100) || (task == 0) != (*got == 0) {
			t.Fatalf("task %d idle %d: %v (100 iff no idle, 0 iff no task)", task, idle, *got)
		}
		if more := idleness.UtilizationPct(task, idle+1); *more > *got {
			t.Fatalf("more idle time raised utilization: %v -> %v", *got, *more)
		}
		k := rapid.Int64Range(1, 1000).Draw(t, "k")
		if scaled := idleness.UtilizationPct(task*k, idle*k); math.Abs(*scaled-*got) > 1e-9 {
			t.Fatalf("scaling by %d moved %v to %v", k, *got, *scaled)
		}
	})
}

// TestUtilizationPctRefusesToFabricateProp: whenever the totals are not positive the answer is nil, never 0.
func TestUtilizationPctRefusesToFabricateProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		task, idle := rapid.Int64Range(-1e6, 1e6).Draw(t, "task"), rapid.Int64Range(-1e6, 1e6).Draw(t, "idle")
		if got := idleness.UtilizationPct(task, idle); task+idle <= 0 && got != nil {
			t.Fatalf("task %d idle %d: %v, want nil", task, idle, *got)
		}
	})
}

package standard_test

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/domain/shared"
	"github.com/claudioed/labor-performance/internal/domain/standard"
)

var propEpoch = time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)

func propInstant() *rapid.Generator[time.Time] {
	return rapid.Map(rapid.Int64Range(-48, 48), func(h int64) time.Time { return propEpoch.Add(time.Duration(h) * time.Hour) })
}

func propScope() *rapid.Generator[standard.Scope] {
	return rapid.Custom(func(t *rapid.T) standard.Scope {
		return standard.Scope{
			TaskType:     rapid.SampledFrom([]shared.TaskType{shared.Pick, shared.Pack, shared.Slam}).Draw(t, "type"),
			HandlingUnit: rapid.SampledFrom([]shared.HandlingUnit{"", shared.Each, shared.Case, shared.Pallet}).Draw(t, "unit"),
			SiteCode:     rapid.SampledFrom([]shared.SiteCode{"", "A", "B"}).Draw(t, "site"),
		}
	})
}

func propOptInt() *rapid.Generator[*int64] {
	return rapid.OneOf(rapid.Just[*int64](nil), rapid.Map(rapid.Int64Range(-3, 130), func(v int64) *int64 { return &v }))
}

// TestNewForScopeEnforcesEveryInvariantInOrderProp: the constructor refuses, in this order, a non-positive expected time,
// a travel component outside [0, expected], and a team lift on anything but a CASE standard; everything else yields
// an open (no end), version 1 standard that carries the scope and figures it was given.
func TestNewForScopeEnforcesEveryInvariantInOrderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		scope := propScope().Draw(t, "scope")
		expected := rapid.Int64Range(-3, 120).Draw(t, "expected")
		travel := propOptInt().Draw(t, "travel")
		var lift *standard.TeamLift
		if rapid.Bool().Draw(t, "hasLift") {
			l, err := standard.NewTeamLift(5000, 90)
			if err != nil {
				t.Fatalf("NewTeamLift: %v", err)
			}
			lift = &l
		}
		from := propInstant().Draw(t, "from")

		s, err := standard.NewForScope("std-1", scope, expected, travel, lift, from)
		if want := wantNewError(scope, expected, travel, lift != nil); want != nil {
			if !errors.Is(err, want) || s != nil {
				t.Fatalf("expected %d travel %v lift %v scope %+v: (%v, %v), want %v", expected, travel, lift != nil, scope, s, err, want)
			}
			return
		}
		if err != nil || s.Scope() != scope || s.ExpectedSeconds() != expected || s.EffectiveTo() != nil || s.Version() != 1 ||
			!s.EffectiveFrom().Equal(from) || s.TravelComponentSeconds() != travel || s.TeamLift() != lift || !s.IsActiveAt(from) {
			t.Fatalf("accepted standard lost a fact: %+v (%v)", s, err)
		}
	})
}

func wantNewError(scope standard.Scope, expected int64, travel *int64, hasLift bool) error {
	switch {
	case expected <= 0:
		return standard.ErrNonPositiveExpectedSeconds
	case travel != nil && *travel < 0:
		return standard.ErrNegativeTravelComponentSeconds
	case travel != nil && *travel > expected:
		return standard.ErrTravelComponentExceedsExpectedSeconds
	case hasLift && scope.HandlingUnit != shared.Case:
		return standard.ErrTeamLiftRequiresCaseUnit
	}
	return nil
}

// TestIsActiveAtIsAHalfOpenRangeProp: a standard is active on [EffectiveFrom, EffectiveTo): from the instant it starts,
// never before, and never at or after the instant it was closed; closing never rewrites what it said.
func TestIsActiveAtIsAHalfOpenRangeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		from, at, probe := propInstant().Draw(t, "from"), propInstant().Draw(t, "closeAt"), propInstant().Draw(t, "probe")
		s, err := standard.New("std-1", shared.Pick, 45, nil, from)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got, want := s.IsActiveAt(probe), !probe.Before(from); got != want {
			t.Fatalf("open standard from %v at %v: %v, want %v", from, probe, got, want)
		}
		s.Close(at)
		if got, want := s.IsActiveAt(probe), !probe.Before(from) && probe.Before(at); got != want {
			t.Fatalf("standard [%v, %v) at %v: %v, want %v", from, at, probe, got, want)
		}
		if s.ExpectedSeconds() != 45 || !s.EffectiveFrom().Equal(from) || s.EffectiveTo() == nil || !s.EffectiveTo().Equal(at) {
			t.Fatalf("Close rewrote the standard: %+v", s)
		}
	})
}

// TestSupersedeClosesOnlyTheSameScopeProp: a revision closes its prior at the instant it starts when both have exactly
// the same scope; a prior of any other scope (task type, handling unit or site) is refused and left untouched.
func TestSupersedeClosesOnlyTheSameScopeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		priorScope, nextScope := propScope().Draw(t, "priorScope"), propScope().Draw(t, "nextScope")
		priorFrom, nextFrom := propInstant().Draw(t, "priorFrom"), propInstant().Draw(t, "nextFrom")
		prior, err := standard.NewForScope("std-1", priorScope, 40, nil, nil, priorFrom)
		if err != nil {
			t.Fatalf("prior: %v", err)
		}
		next, err := standard.NewForScope("std-2", nextScope, 50, nil, nil, nextFrom)
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		err = next.Supersede(prior)
		if priorScope != nextScope {
			if !errors.Is(err, standard.ErrScopeMismatch) || prior.EffectiveTo() != nil {
				t.Fatalf("scopes %+v and %+v: err %v, closed %v", priorScope, nextScope, err, prior.EffectiveTo())
			}
			return
		}
		if err != nil || prior.EffectiveTo() == nil || !prior.EffectiveTo().Equal(nextFrom) || next.EffectiveTo() != nil {
			t.Fatalf("same scope: err %v, prior closed at %v, next closed %v", err, prior.EffectiveTo(), next.EffectiveTo())
		}
	})
}

// TestSecondsForUsesTheTeamLiftOnlyAboveTheThresholdProp: with a declared team lift, a known weight strictly above the
// threshold is scored against the team-lift time (and says so); a weight at or below it, an unknown weight and a
// standard with no team lift are scored against the standard's own time. A weight is never guessed.
func TestSecondsForUsesTheTeamLiftOnlyAboveTheThresholdProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		threshold := rapid.Int64Range(1, 30000).Draw(t, "threshold")
		liftSeconds := rapid.Int64Range(1, 300).Draw(t, "liftSeconds")
		own := rapid.Int64Range(1, 300).Draw(t, "own")
		withLift := rapid.Bool().Draw(t, "withLift")
		var lift *standard.TeamLift
		if withLift {
			l, err := standard.NewTeamLift(threshold, liftSeconds)
			if err != nil {
				t.Fatalf("NewTeamLift: %v", err)
			}
			lift = &l
		}
		s, err := standard.NewForScope("std-1", standard.Scope{TaskType: shared.Pack, HandlingUnit: shared.Case}, own, nil, lift, propEpoch)
		if err != nil {
			t.Fatalf("NewForScope: %v", err)
		}
		var weight *int64
		if rapid.Bool().Draw(t, "known") {
			w := rapid.OneOf(rapid.Int64Range(-5, 60000), rapid.SampledFrom([]int64{threshold - 1, threshold, threshold + 1})).Draw(t, "weight")
			weight = &w
		}
		seconds, isLift := s.SecondsFor(weight)
		if want := withLift && weight != nil && *weight > threshold; isLift != want || (want && seconds != liftSeconds) || (!want && seconds != own) {
			t.Fatalf("lift %v threshold %d weight %v: (%d, %v)", withLift, threshold, weight, seconds, isLift)
		}
	})
}

// TestNewTeamLiftRefusesNonPositiveFiguresProp: both figures must be strictly positive (threshold checked first).
func TestNewTeamLiftRefusesNonPositiveFiguresProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		threshold, seconds := rapid.Int64Range(-3, 3).Draw(t, "threshold"), rapid.Int64Range(-3, 3).Draw(t, "seconds")
		l, err := standard.NewTeamLift(threshold, seconds)
		switch {
		case threshold <= 0:
			if !errors.Is(err, standard.ErrNonPositiveTeamLiftThreshold) {
				t.Fatalf("(%d, %d): %v", threshold, seconds, err)
			}
		case seconds <= 0:
			if !errors.Is(err, standard.ErrNonPositiveTeamLiftExpectedSeconds) {
				t.Fatalf("(%d, %d): %v", threshold, seconds, err)
			}
		default:
			if err != nil || l.ThresholdG() != threshold || l.ExpectedSeconds() != seconds || l.Operators() != standard.TeamLiftOperators {
				t.Fatalf("(%d, %d): %+v %v", threshold, seconds, l, err)
			}
		}
	})
}

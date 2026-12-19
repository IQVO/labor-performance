package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/memory"
	"github.com/claudioed/labor-performance/internal/application/ports"
	"github.com/claudioed/labor-performance/internal/application/usecases"
	"github.com/claudioed/labor-performance/internal/domain/performance"
	"github.com/claudioed/labor-performance/internal/domain/shared"
	"github.com/claudioed/labor-performance/internal/domain/standard"
)

// propClock is a clock the model moves forward by hand.
type propClock struct{ at time.Time }

func (c *propClock) Now() time.Time { return c.at }

// propPublisher keeps every published event, in order, and tees it through the real CloudEvents encoders.
type propPublisher struct {
	events []shared.DomainEvent
	wire   *propWireTap
}

func (p *propPublisher) Publish(ctx context.Context, evs ...shared.DomainEvent) error {
	p.events = append(p.events, evs...)
	return p.wire.tee(ctx, evs)
}

// propStd is the model's record of one standard of the append-only history.
type propStd struct {
	id          shared.StandardId
	scope       standard.Scope
	expected    int64
	travel      *int64
	hasLift     bool
	liftThresh  int64
	liftSeconds int64
	from        time.Time
	to          *time.Time
}

func (s *propStd) activeAt(t time.Time) bool {
	return !t.Before(s.from) && (s.to == nil || t.Before(*s.to))
}

// propRow is the model's record of one recorded TaskPerformance.
type propRow struct {
	assoc     shared.AssociateId
	taskType  shared.TaskType
	completed time.Time
	eff       *float64
}

var (
	propTypes  = []shared.TaskType{shared.Pick, shared.Pack, shared.Slam}
	propUnits  = []shared.HandlingUnit{"", shared.Each, shared.Case, shared.Pallet}
	propSites  = []shared.SiteCode{"", "A", "B"}
	propAssocs = []shared.AssociateId{"a1", "a2"}
)

const propIdleCap = 3600 // the use case's documented default idle-gap cap

// propHarness drives the real DefineStandard / RecordTaskPerformance / read use cases over the in-memory adapters and
// mirrors every accepted command in a plain model. The model keeps only the documented rules: at most one open
// standard per (task type, handling unit, site) scope; a revision closes the prior of the SAME scope at the instant
// it starts and publishes Revised (Defined for a first one); a refused definition changes nothing; a completion is
// scored against the standard of its own scope in force AT ITS COMPLETION TIME (the unit's standard first, the task
// type's as the fallback, never a site's), using the team-lift time for a case heavier than the threshold; the
// frozen score never moves when the standard is later revised; a redelivered event id is a no-op; the idle gap is
// previous completion to this claim, capped; scorecards are built from exactly the recorded rows.
type propHarness struct {
	clock     *propClock
	standards *memory.StandardRepo
	perfs     *memory.PerformanceRepo
	pub       *propPublisher
	define    *usecases.DefineStandard
	record    *usecases.RecordTaskPerformance
	getStd    *usecases.GetStandard
	scorecard *usecases.GetAssociateScorecard

	history []*propStd
	open    map[standard.Scope]*propStd
	rows    []propRow
	seen    []string
	seq     int
	pinned  *shared.AssociateId // set while a burst records for one associate
	cov     *propCoverage
	ceIDs   map[string]bool
	revised bool // the last accepted definition closed a prior of its scope
}

func newPropHarness(cov *propCoverage) *propHarness {
	clock := &propClock{at: time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)}
	standards, perfs, pub := memory.NewStandardRepo(), memory.NewPerformanceRepo(), &propPublisher{wire: newPropWireTap()}
	return &propHarness{
		clock: clock, standards: standards, perfs: perfs, pub: pub, cov: cov, ceIDs: map[string]bool{},
		define: &usecases.DefineStandard{Standards: standards, Events: pub, Clock: clock},
		record: &usecases.RecordTaskPerformance{
			Performances: perfs, Standards: standards, Processed: memory.NewProcessedEventRepo(), Events: pub, Clock: clock,
			IdlePeriods: memory.NewIdlePeriodRepo(),
		},
		getStd:    &usecases.GetStandard{Standards: standards},
		scorecard: &usecases.GetAssociateScorecard{Performances: perfs},
		open:      map[standard.Scope]*propStd{},
	}
}

func (h *propHarness) ctx() context.Context { return context.Background() }

// tick moves the clock forward by whole half hours (possibly not at all: two definitions at one instant).
func (h *propHarness) tick(t *rapid.T) {
	h.clock.at = h.clock.at.Add(time.Duration(rapid.IntRange(0, 6).Draw(t, "halfHours")) * 30 * time.Minute)
}

// --- define ------------------------------------------------------------------------------------------------------

func propWild(t *rapid.T) bool { return rapid.IntRange(0, 4).Draw(t, "wild") == 0 }

func (h *propHarness) drawSpec(t *rapid.T) usecases.DefineStandardSpec {
	spec := usecases.DefineStandardSpec{
		TaskType:     rapid.SampledFrom(propTypes).Draw(t, "type"),
		HandlingUnit: rapid.SampledFrom([]shared.HandlingUnit{"", shared.Each, shared.Case, shared.Case, shared.Pallet}).Draw(t, "unit"),
		SiteCode:     rapid.SampledFrom([]shared.SiteCode{"", "", "A", "B"}).Draw(t, "site"),
	}
	spec.ExpectedSeconds = rapid.Int64Range(1, 120).Draw(t, "expected")
	if propWild(t) {
		spec.ExpectedSeconds = rapid.Int64Range(-2, 0).Draw(t, "badExpected")
	}
	if rapid.Bool().Draw(t, "hasTravel") {
		v := rapid.Int64Range(0, max(spec.ExpectedSeconds, 0)).Draw(t, "travel")
		if propWild(t) {
			v = rapid.SampledFrom([]int64{-1, spec.ExpectedSeconds + 1}).Draw(t, "badTravel")
		}
		spec.TravelComponentSeconds = &v
	}
	if rapid.IntRange(0, 2).Draw(t, "hasLift") == 0 {
		spec.TeamLift = &usecases.TeamLiftSpec{
			ThresholdG:      rapid.Int64Range(1, 30000).Draw(t, "threshold"),
			ExpectedSeconds: rapid.Int64Range(1, 200).Draw(t, "liftSeconds"),
		}
		if propWild(t) {
			spec.TeamLift.ThresholdG = rapid.Int64Range(-1, 0).Draw(t, "badThreshold")
		}
		if propWild(t) {
			spec.TeamLift.ExpectedSeconds = rapid.Int64Range(-1, 0).Draw(t, "badLiftSeconds")
		}
	}
	return spec
}

// wantDefineError names the refusal the documented invariants demand, in the order they are checked, or nil.
func wantDefineError(spec usecases.DefineStandardSpec) (label string, err error) {
	switch {
	case spec.TeamLift != nil && spec.TeamLift.ThresholdG <= 0:
		return "lift-threshold", standard.ErrNonPositiveTeamLiftThreshold
	case spec.TeamLift != nil && spec.TeamLift.ExpectedSeconds <= 0:
		return "lift-seconds", standard.ErrNonPositiveTeamLiftExpectedSeconds
	case spec.ExpectedSeconds <= 0:
		return "expected", standard.ErrNonPositiveExpectedSeconds
	case spec.TravelComponentSeconds != nil && *spec.TravelComponentSeconds < 0:
		return "travel-negative", standard.ErrNegativeTravelComponentSeconds
	case spec.TravelComponentSeconds != nil && *spec.TravelComponentSeconds > spec.ExpectedSeconds:
		return "travel-exceeds", standard.ErrTravelComponentExceedsExpectedSeconds
	case spec.TeamLift != nil && spec.HandlingUnit != shared.Case:
		return "lift-not-case", standard.ErrTeamLiftRequiresCaseUnit
	}
	return "", nil
}

func (h *propHarness) defineStandard(t *rapid.T) {
	spec := h.drawSpec(t)
	before, wireBefore := len(h.pub.events), len(h.pub.wire.msgs)
	got, err := h.define.ExecuteSpec(h.ctx(), spec)
	if label, want := wantDefineError(spec); want != nil {
		h.cov.hit("define:refused:" + label)
		if !errors.Is(err, want) || got != nil || len(h.pub.events) != before {
			t.Fatalf("define %+v: (%v, %v) with %d new events, want %v and nothing published", spec, got, err, len(h.pub.events)-before, want)
		}
		h.noWire(t, wireBefore, "a refused definition")
		return
	}
	if err != nil {
		t.Fatalf("define %+v: %v", spec, err)
	}
	h.acceptDefinition(t, spec, got, before)
	h.checkWire(t, wireBefore, propWireWant{
		typ:     map[bool]string{false: cloudevents.TypeLaborStandardDefined, true: cloudevents.TypeLaborStandardRevised}[h.revised],
		subject: string(got.ID()), integrationKey: string(spec.TaskType), anaKey: string(spec.TaskType), at: h.clock.at,
	})
}

func (h *propHarness) acceptDefinition(t *rapid.T, spec usecases.DefineStandardSpec, got *standard.LaborStandard, before int) {
	scope := standard.Scope{TaskType: spec.TaskType, HandlingUnit: spec.HandlingUnit, SiteCode: spec.SiteCode}
	prior := h.open[scope]
	next := &propStd{id: got.ID(), scope: scope, expected: spec.ExpectedSeconds, travel: spec.TravelComponentSeconds, from: h.clock.at}
	if spec.TeamLift != nil {
		next.hasLift, next.liftThresh, next.liftSeconds = true, spec.TeamLift.ThresholdG, spec.TeamLift.ExpectedSeconds
	}
	for _, s := range h.history {
		if s.id == next.id {
			t.Fatalf("standard id %q was handed out twice", next.id)
		}
	}
	if got.Scope() != scope || got.ExpectedSeconds() != spec.ExpectedSeconds || !got.EffectiveFrom().Equal(h.clock.at) ||
		got.EffectiveTo() != nil || (got.TeamLift() != nil) != next.hasLift {
		t.Fatalf("define %+v returned %+v", spec, got)
	}
	h.revised = prior != nil
	if prior != nil {
		end := h.clock.at
		prior.to = &end
		h.cov.hit("define:revised")
	} else {
		h.cov.hit("define:defined")
	}
	h.history = append(h.history, next)
	h.open[scope] = next
	h.checkDefinitionEvent(t, spec, next, prior, before)
}

func (h *propHarness) checkDefinitionEvent(t *rapid.T, spec usecases.DefineStandardSpec, next, prior *propStd, before int) {
	if len(h.pub.events) != before+1 {
		t.Fatalf("define %+v published %d events, want exactly one", spec, len(h.pub.events)-before)
	}
	var lift *int64
	if next.hasLift {
		lift = &next.liftSeconds
	}
	switch ev := h.pub.events[before].(type) {
	case shared.LaborStandardDefined:
		checkDefinedEvent(t, ev, spec, next, prior, lift)
	case shared.LaborStandardRevised:
		checkRevisedEvent(t, ev, spec, next, prior, lift)
	default:
		t.Fatalf("define published %T", ev)
	}
}

func checkDefinedEvent(t *rapid.T, ev shared.LaborStandardDefined, spec usecases.DefineStandardSpec, next, prior *propStd, lift *int64) {
	ok := prior == nil && ev.StandardId == next.id && ev.TaskType == spec.TaskType && ev.ExpectedSeconds == next.expected &&
		ev.EffectiveFrom.Equal(next.from) && ev.OccurredAt().Equal(next.from)
	if !ok || !sameScopeFields(ev.HandlingUnit, ev.SiteCode, ev.TeamLiftExpectedSeconds, spec, lift) {
		t.Fatalf("Defined event %+v for %+v (prior %v)", ev, next, prior != nil)
	}
}

func checkRevisedEvent(t *rapid.T, ev shared.LaborStandardRevised, spec usecases.DefineStandardSpec, next, prior *propStd, lift *int64) {
	ok := prior != nil && ev.StandardId == next.id && ev.TaskType == spec.TaskType && ev.PreviousExpectedSeconds == prior.expected &&
		ev.NewExpectedSeconds == next.expected && ev.EffectiveFrom.Equal(next.from)
	if !ok || !sameScopeFields(ev.HandlingUnit, ev.SiteCode, ev.TeamLiftExpectedSeconds, spec, lift) {
		t.Fatalf("Revised event %+v for %+v (prior %+v)", ev, next, prior)
	}
}

// sameScopeFields compares the handling unit, site and team-lift figure an event carries with what was declared.
func sameScopeFields(unit shared.HandlingUnit, site shared.SiteCode, liftSeconds *int64, spec usecases.DefineStandardSpec, wantLift *int64) bool {
	return unit == spec.HandlingUnit && site == spec.SiteCode && samePtr(liftSeconds, wantLift)
}

func samePtr(a, b *int64) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// --- record ------------------------------------------------------------------------------------------------------

func (h *propHarness) drawTask(t *rapid.T) (usecases.RecordTaskPerformanceRequest, bool) {
	h.seq++
	req := usecases.RecordTaskPerformanceRequest{
		KafkaEventId:  fmt.Sprintf("evt-%d", h.seq),
		TaskId:        fmt.Sprintf("task-%d", h.seq),
		AssociateId:   rapid.SampledFrom(append([]shared.AssociateId{""}, propAssocs...)).Draw(t, "assoc"),
		TaskType:      rapid.SampledFrom(append([]shared.TaskType{""}, propTypes...)).Draw(t, "type"),
		HandlingUnit:  rapid.SampledFrom(propUnits).Draw(t, "unit"),
		ActualSeconds: rapid.Int64Range(-2, 200).Draw(t, "actual"),
		// seq seconds keep every CompletedAt distinct, so "most recent" is unambiguous.
		CompletedAt: h.clock.at.Add(time.Duration(rapid.IntRange(-30, 3).Draw(t, "hours"))*time.Hour + time.Duration(h.seq)*time.Second),
	}
	if h.pinned != nil {
		req.AssociateId = *h.pinned
	}
	if rapid.Bool().Draw(t, "hasWeight") {
		w := rapid.Int64Range(1, 40000).Draw(t, "weight")
		req.WeightG = &w
	}
	redelivery := len(h.seen) > 0 && rapid.IntRange(0, 3).Draw(t, "redeliver") == 0
	if redelivery {
		req.KafkaEventId = rapid.SampledFrom(h.seen).Draw(t, "seenId")
	}
	if !redelivery && rapid.IntRange(0, 6).Draw(t, "noTask") == 0 {
		req.TaskId = ""
	}
	return req, redelivery
}

// scoreAt resolves the standard a completion must be scored against, from the model alone, and which one it was.
func (h *propHarness) scoreAt(req usecases.RecordTaskPerformanceRequest) (seconds int64, teamLift bool, source string) {
	if req.TaskType == "" {
		return 0, false, ""
	}
	find := func(unit shared.HandlingUnit) *propStd {
		for _, s := range h.history {
			if s.scope == (standard.Scope{TaskType: req.TaskType, HandlingUnit: unit}) && s.activeAt(req.CompletedAt) {
				return s
			}
		}
		return nil
	}
	if req.HandlingUnit != "" {
		if s := find(req.HandlingUnit); s != nil {
			if s.hasLift && req.WeightG != nil && *req.WeightG > s.liftThresh {
				return s.liftSeconds, true, "unit-standard"
			}
			return s.expected, false, "unit-standard"
		}
	}
	if s := find(""); s != nil {
		if req.HandlingUnit != "" {
			return s.expected, false, "unit-fallback"
		}
		return s.expected, false, ""
	}
	return 0, false, ""
}

// idleBefore is the gap from the associate's latest recorded completion to this task's claim, capped, or nil, and
// what kind of gap it was.
func (h *propHarness) idleBefore(req usecases.RecordTaskPerformanceRequest) (*int64, string) {
	if req.AssociateId == "" {
		return nil, ""
	}
	var prev *time.Time
	for _, r := range h.rows {
		if r.assoc == req.AssociateId && (prev == nil || r.completed.After(*prev)) {
			c := r.completed
			prev = &c
		}
	}
	if prev == nil {
		return nil, ""
	}
	claimed := req.CompletedAt.Add(-time.Duration(req.ActualSeconds) * time.Second)
	if !claimed.After(*prev) {
		return nil, "idle:out-of-order"
	}
	gap := int64(claimed.Sub(*prev) / time.Second)
	if gap > propIdleCap {
		gap = propIdleCap
		return &gap, "idle:capped"
	}
	return &gap, "idle:measured"
}

func (h *propHarness) recordTask(t *rapid.T) {
	req, redelivery := h.drawTask(t)
	before, wireBefore := len(h.pub.events), len(h.pub.wire.msgs)
	got, err := h.record.Execute(h.ctx(), req)
	switch {
	case req.TaskId == "":
		h.cov.hit("record:no-task")
		if !errors.Is(err, performance.ErrEmptyTaskId) || got != nil || len(h.pub.events) != before {
			t.Fatalf("record without a task id: (%v, %v), %d new events", got, err, len(h.pub.events)-before)
		}
		h.noWire(t, wireBefore, "a completion without a task id")
	case redelivery:
		h.cov.hit("record:redelivery")
		if err != nil || got != nil || len(h.pub.events) != before {
			t.Fatalf("redelivered event %q: (%v, %v), %d new events, want a silent no-op", req.KafkaEventId, got, err, len(h.pub.events)-before)
		}
		h.noWire(t, wireBefore, "a redelivered event id")
	default:
		if err != nil {
			t.Fatalf("record %+v: %v", req, err)
		}
		h.acceptRecord(t, req, got, before, wireBefore)
	}
}

func (h *propHarness) acceptRecord(t *rapid.T, req usecases.RecordTaskPerformanceRequest, got *performance.TaskPerformance, before, wireBefore int) {
	std, lift, source := h.scoreAt(req)
	var wantEff *float64
	if req.ActualSeconds > 0 && std > 0 {
		v := 100 * float64(std) / float64(req.ActualSeconds)
		wantEff = &v
	}
	h.hitRecord(wantEff != nil, lift, source)
	if got == nil || got.StandardSecondsAtCompletion() != std || got.TeamLift() != lift || got.HandlingUnit() != req.HandlingUnit ||
		!nearFloat(got.EfficiencyPct(), wantEff) || got.TaskType() != req.TaskType || got.AssociateId() != req.AssociateId {
		t.Fatalf("record %+v: got %+v, want standard %ds teamLift %v efficiency %v", req, got, std, lift, wantEff)
	}
	idle := h.checkRecordedEvent(t, req, before, wantEff, lift)
	subject := string(req.AssociateId)
	if subject == "" {
		subject = req.TaskId // a CloudEvents subject is never empty: an unattributed task is its own subject
	}
	h.checkWire(t, wireBefore, propWireWant{
		typ: cloudevents.TypeTaskPerformanceRecorded, subject: subject, integrationKey: string(req.AssociateId),
		anaKey: string(req.TaskType), at: h.clock.at,
		nullable: map[string]bool{"efficiency_pct": wantEff == nil, "idle_seconds_before": idle == nil},
	})
	h.rows = append(h.rows, propRow{assoc: req.AssociateId, taskType: req.TaskType, completed: req.CompletedAt, eff: wantEff})
	h.seen = append(h.seen, req.KafkaEventId)
}

func (h *propHarness) hitRecord(scored, lift bool, source string) {
	h.cov.hit(map[bool]string{true: "record:scored", false: "record:unscored"}[scored])
	if lift {
		h.cov.hit("record:team-lift")
	}
	if source != "" {
		h.cov.hit("record:" + source)
	}
}

func (h *propHarness) checkRecordedEvent(t *rapid.T, req usecases.RecordTaskPerformanceRequest, before int, wantEff *float64, lift bool) *int64 {
	if len(h.pub.events) != before+1 {
		t.Fatalf("record %+v published %d events, want one", req, len(h.pub.events)-before)
	}
	idle, kind := h.idleBefore(req)
	if kind != "" {
		h.cov.hit(kind)
	}
	ev, ok := h.pub.events[before].(shared.TaskPerformanceRecorded)
	if !ok || ev.TaskId != req.TaskId || ev.AssociateId != req.AssociateId || ev.ActualSeconds != req.ActualSeconds ||
		!ev.CompletedAt.Equal(req.CompletedAt) || !nearFloat(ev.EfficiencyPct, wantEff) || !samePtr(ev.IdleSecondsBefore, idle) ||
		ev.TeamLift != lift || ev.HandlingUnit != req.HandlingUnit {
		t.Fatalf("record %+v published %+v, want idle %v efficiency %v", req, h.pub.events[before], idle, wantEff)
	}
	return idle
}

func nearFloat(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return math.Abs(*a-*b) <= 1e-9*math.Max(1, math.Abs(*b))
}

// burst records a run of completions for one associate, so a scorecard soon holds more rows than its 10-row recent
// window and the trend is computed over a strict subset of the history.
func (h *propHarness) burst(t *rapid.T) {
	assoc := rapid.SampledFrom(propAssocs).Draw(t, "burstAssoc")
	h.pinned = &assoc
	defer func() { h.pinned = nil }()
	for range rapid.IntRange(6, 14).Draw(t, "burstLen") {
		h.recordTask(t)
	}
}

// --- invariants ----------------------------------------------------------------------------------------------------

func (h *propHarness) check(t *rapid.T) {
	h.checkStandards(t)
	h.checkAsOf(t)
	for _, a := range append([]shared.AssociateId{""}, propAssocs...) {
		h.checkScorecard(t, a)
	}
}

// checkStandards: the open standard of every scope the repository reports is exactly the model's, whichever read
// path is used (exact scope, resolved with fallback, site read).
func (h *propHarness) checkStandards(t *rapid.T) {
	for _, tt := range propTypes {
		for _, unit := range propUnits {
			for _, site := range propSites {
				scope := standard.Scope{TaskType: tt, HandlingUnit: unit, SiteCode: site}
				got, err := h.standards.FindCurrentlyActiveForScope(h.ctx(), scope)
				if err != nil || !sameStd(got, h.open[scope]) {
					t.Fatalf("open standard of %+v: got %+v (%v), model %+v", scope, got, err, h.open[scope])
				}
				h.checkRead(t, scope)
			}
		}
	}
}

func (h *propHarness) checkRead(t *rapid.T, scope standard.Scope) {
	want := h.open[scope]
	if scope.SiteCode == "" && scope.HandlingUnit != "" && want == nil {
		want = h.open[standard.Scope{TaskType: scope.TaskType}] // resolved read falls back to the task type's standard
	}
	got, err := h.getStd.ExecuteForSite(h.ctx(), scope.TaskType, scope.HandlingUnit, scope.SiteCode)
	if want == nil {
		if !errors.Is(err, usecases.ErrStandardNotFound) {
			t.Fatalf("read of %+v: (%+v, %v), want ErrStandardNotFound", scope, got, err)
		}
		return
	}
	if err != nil || !sameStd(got, want) {
		t.Fatalf("read of %+v: got %+v (%v), want %+v", scope, got, err, want)
	}
}

func sameStd(got *standard.LaborStandard, want *propStd) bool {
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	return got.ID() == want.id && got.Scope() == want.scope && got.ExpectedSeconds() == want.expected &&
		got.EffectiveFrom().Equal(want.from) && got.EffectiveTo() == nil && samePtr(got.TravelComponentSeconds(), want.travel) &&
		(got.TeamLift() != nil) == want.hasLift
}

// checkAsOf: the standard in force at an arbitrary past instant is the model's (history is never rewritten).
func (h *propHarness) checkAsOf(t *rapid.T) {
	if len(h.history) == 0 {
		return
	}
	s := rapid.SampledFrom(h.history).Draw(t, "probeStd")
	probe := rapid.SampledFrom([]time.Time{s.from, s.from.Add(-time.Nanosecond), s.from.Add(time.Nanosecond), h.clock.at, h.clock.at.Add(-time.Hour)}).Draw(t, "probe")
	if s.to != nil {
		probe = rapid.SampledFrom([]time.Time{probe, *s.to, s.to.Add(-time.Nanosecond)}).Draw(t, "probeEnd")
	}
	for _, tt := range propTypes {
		for _, unit := range propUnits {
			got, err := h.standards.FindActiveAsOfForUnit(h.ctx(), tt, unit, probe)
			var want *propStd
			for _, c := range h.history {
				if c.scope == (standard.Scope{TaskType: tt, HandlingUnit: unit}) && c.activeAt(probe) {
					want = c
				}
			}
			if err != nil || (got == nil) != (want == nil) || (got != nil && (got.ID() != want.id || got.ExpectedSeconds() != want.expected)) {
				t.Fatalf("standard of (%s, %q) as of %v: got %+v (%v), model %+v", tt, unit, probe, got, err, want)
			}
		}
	}
}

// checkScorecard: a scorecard exists exactly when a row of that (non-empty) associate was recorded and is built from
// exactly those rows: counts, means (null, never 0, when nothing was scored), the per-type split, and the trend and
// coaching signals over the 10 most recent completions.
func (h *propHarness) checkScorecard(t *rapid.T, assoc shared.AssociateId) {
	var mine []propRow
	for _, r := range h.rows {
		if r.assoc == assoc {
			mine = append(mine, r)
		}
	}
	sc, err := h.scorecard.Execute(h.ctx(), assoc)
	if assoc == "" || len(mine) == 0 {
		if !errors.Is(err, usecases.ErrAssociateNotFound) {
			t.Fatalf("scorecard of %q with %d rows: (%+v, %v), want ErrAssociateNotFound", assoc, len(mine), sc, err)
		}
		return
	}
	mean := propMean(mine)
	if err != nil || sc.TaskCount != len(mine) || !nearFloat(sc.MeanEfficiencyPct, mean) {
		t.Fatalf("scorecard of %q: %+v (%v), want %d tasks mean %v", assoc, sc, err, len(mine), mean)
	}
	checkTypeSplit(t, assoc, sc.ByTaskType, mine)
	trend, flag := propSignals(mine, mean)
	h.cov.hit("trend:" + string(trend))
	if flag {
		h.cov.hit("coaching:raised")
	}
	if sc.Trend != trend || sc.CoachingFlag != flag {
		t.Fatalf("scorecard of %q: trend %s flag %v, want %s %v", assoc, sc.Trend, sc.CoachingFlag, trend, flag)
	}
}

func checkTypeSplit(t *rapid.T, assoc shared.AssociateId, got map[shared.TaskType]ports.TaskTypeBreakdown, mine []propRow) {
	for _, tt := range append([]shared.TaskType{""}, propTypes...) {
		var ofType []propRow
		for _, r := range mine {
			if r.taskType == tt {
				ofType = append(ofType, r)
			}
		}
		b, present := got[tt]
		if present != (len(ofType) > 0) || b.TaskCount != len(ofType) || (present && !nearFloat(b.MeanEfficiencyPct, propMean(ofType))) {
			t.Fatalf("scorecard of %q, type %q: %+v (present %v), want %d rows mean %v", assoc, tt, b, present, len(ofType), propMean(ofType))
		}
	}
}

func propMean(rows []propRow) *float64 {
	var sum float64
	n := 0
	for _, r := range rows {
		if r.eff != nil {
			sum += *r.eff
			n++
		}
	}
	if n == 0 {
		return nil
	}
	m := sum / float64(n)
	return &m
}

func propSignals(rows []propRow, baseline *float64) (performance.TrendDirection, bool) {
	recent := slices.Clone(rows)
	slices.SortFunc(recent, func(a, b propRow) int { return b.completed.Compare(a.completed) })
	if len(recent) > 10 {
		recent = recent[:10]
	}
	var scored []float64
	for i := len(recent) - 1; i >= 0; i-- {
		if recent[i].eff != nil {
			scored = append(scored, *recent[i].eff)
		}
	}
	var recentMean *float64
	if len(scored) > 0 {
		var sum float64
		for _, v := range scored {
			sum += v
		}
		m := sum / float64(len(scored))
		recentMean = &m
	}
	return propTrend(recentMean, baseline, len(scored)), propCoaching(scored)
}

// TestLaborStandardsAndScoringFollowTheModelProp runs random sequences of definitions, revisions, completions (fresh and
// redelivered) and clock movements against the use cases and compares them with the model after every step,
// including the CloudEvents each accepted fact puts on the integration and analytics topics (none for a refused or
// redelivered command).
func TestLaborStandardsAndScoringFollowTheModelProp(t *testing.T) { runLaborModel(t, nil) }

func runLaborModel(t *testing.T, cov *propCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newPropHarness(cov)
		t.Repeat(map[string]func(*rapid.T){
			"tick":   h.tick,
			"define": h.defineStandard,
			"record": h.recordTask,
			"burst":  h.burst,
			"":       h.check,
		})
	})
}

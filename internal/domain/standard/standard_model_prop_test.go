package standard_test

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/domain/shared"
	"github.com/claudioed/labor-performance/internal/domain/standard"
)

// The model-based test of the LaborStandard aggregate (fleet rule, section 2). The model is a plain record per
// standard (scope, figures, effective range as Unix nanoseconds, version) and the documented rules written out by
// hand: construction refuses, in order, a non-positive expected time, a travel component outside [0, expected] and
// a team lift on anything but a CASE standard (a team-lift declaration itself refuses a non-positive threshold
// first, then a non-positive time); Supersede closes the prior at the instant the revision starts only when both
// have exactly the same scope (ErrScopeMismatch otherwise, nothing changes); Close ends the range at the given
// instant; a standard is active on [from, to); a known weight strictly above the team-lift threshold is scored
// against the team-lift time. The model never calls the package's own helpers.

// mbtStd is the model of one constructed standard.
type mbtStd struct {
	id                 shared.StandardId
	scope              standard.Scope
	expected           int64
	hasTravel          bool
	travel             int64
	hasLift            bool
	liftG, liftSeconds int64
	from               int64 // Unix nanoseconds
	closed             bool
	to                 int64 // Unix nanoseconds, meaningful when closed
	closes             int   // how many times the range was ended (Close or Supersede)
}

// mbtView is everything the aggregate exposes, flattened so two views compare with reflect.DeepEqual.
type mbtView struct {
	ID                 shared.StandardId
	Scope              standard.Scope
	TaskType           shared.TaskType
	HandlingUnit       shared.HandlingUnit
	SiteCode           shared.SiteCode
	Expected           int64
	HasTravel          bool
	Travel             int64
	HasLift            bool
	LiftG, LiftSeconds int64
	LiftOperators      int
	From               int64
	Closed             bool
	To                 int64
	Version            int
}

func viewOfStd(s *standard.LaborStandard) mbtView {
	v := mbtView{
		ID: s.ID(), Scope: s.Scope(), TaskType: s.TaskType(), HandlingUnit: s.HandlingUnit(), SiteCode: s.SiteCode(),
		Expected: s.ExpectedSeconds(), From: s.EffectiveFrom().UnixNano(), Version: s.Version(),
	}
	if tc := s.TravelComponentSeconds(); tc != nil {
		v.HasTravel, v.Travel = true, *tc
	}
	if tl := s.TeamLift(); tl != nil {
		v.HasLift, v.LiftG, v.LiftSeconds, v.LiftOperators = true, tl.ThresholdG(), tl.ExpectedSeconds(), tl.Operators()
	}
	if to := s.EffectiveTo(); to != nil {
		v.Closed, v.To = true, to.UnixNano()
	}
	return v
}

func (m *mbtStd) view() mbtView {
	v := mbtView{
		ID: m.id, Scope: m.scope, TaskType: m.scope.TaskType, HandlingUnit: m.scope.HandlingUnit, SiteCode: m.scope.SiteCode,
		Expected: m.expected, HasTravel: m.hasTravel, Travel: m.travel, From: m.from, Closed: m.closed, To: m.to, Version: 1,
	}
	if m.hasLift {
		v.HasLift, v.LiftG, v.LiftSeconds, v.LiftOperators = true, m.liftG, m.liftSeconds, 2 // "team lift" means two operators
	}
	return v
}

func (m *mbtStd) activeAt(t int64) bool { return m.from <= t && (!m.closed || t < m.to) }

func (m *mbtStd) state() string {
	switch {
	case !m.closed:
		return "OPEN"
	case m.closes > 1:
		return "RECLOSED"
	}
	return "CLOSED"
}

// mbtCoverage counts what a run exercised (Hughes: test your generators). A nil *mbtCoverage counts nothing.
type mbtCoverage struct{ actions, states map[string]int }

func newMbtCoverage() *mbtCoverage {
	return &mbtCoverage{actions: map[string]int{}, states: map[string]int{}}
}

func (c *mbtCoverage) hit(name string) {
	if c != nil {
		c.actions[name]++
	}
}

func (c *mbtCoverage) reached(state string) {
	if c != nil {
		c.states[state]++
	}
}

var (
	mbtEpoch = time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	mbtTypes = []shared.TaskType{shared.Pick, shared.Pack, shared.Slam}
	mbtUnits = []shared.HandlingUnit{"", shared.Each, shared.Case, shared.Case, shared.Pallet}
	mbtSites = []shared.SiteCode{"", "", "A", "B"}
)

// mbtHarness holds the real aggregates and their models side by side.
type mbtHarness struct {
	cov    *mbtCoverage
	real   []*standard.LaborStandard
	models []*mbtStd
	seq    int
}

func mbtInstant(t *rapid.T, label string) time.Time {
	return mbtEpoch.Add(time.Duration(rapid.IntRange(-20, 20).Draw(t, label)) * 30 * time.Minute)
}

func (h *mbtHarness) drawScope(t *rapid.T) standard.Scope {
	return standard.Scope{
		TaskType:     rapid.SampledFrom(mbtTypes).Draw(t, "type"),
		HandlingUnit: rapid.SampledFrom(mbtUnits).Draw(t, "unit"),
		SiteCode:     rapid.SampledFrom(mbtSites).Draw(t, "site"),
	}
}

// mbtArgs is one construction request, as drawn.
type mbtArgs struct {
	scope    standard.Scope
	expected int64
	travel   *int64
	lift     *[2]int64 // threshold grams, seconds
	from     time.Time
}

// drawArgs draws a construction request that is legal in most draws and breaks at most one rule otherwise, with the
// boundaries of every rule drawn explicitly (expected 0 and 1, travel 0, expected and expected+1, threshold 0 and 1).
func (h *mbtHarness) drawArgs(t *rapid.T, scope standard.Scope) mbtArgs {
	a := mbtArgs{scope: scope, expected: rapid.SampledFrom([]int64{1, 2, 45, 120}).Draw(t, "expected"), from: mbtInstant(t, "from")}
	if rapid.Bool().Draw(t, "hasTravel") {
		v := rapid.SampledFrom([]int64{0, a.expected / 2, a.expected}).Draw(t, "travel")
		a.travel = &v
	}
	if scope.HandlingUnit == shared.Case && rapid.Bool().Draw(t, "hasLift") {
		a.lift = &[2]int64{rapid.SampledFrom([]int64{1, 1000, 20000}).Draw(t, "liftG"), rapid.SampledFrom([]int64{1, 90}).Draw(t, "liftSeconds")}
	}
	switch rapid.IntRange(0, 9).Draw(t, "fault") {
	case 0:
		a.expected = rapid.SampledFrom([]int64{0, -1}).Draw(t, "badExpected")
	case 1:
		v := rapid.SampledFrom([]int64{-1, a.expected + 1}).Draw(t, "badTravel")
		a.travel = &v
	case 2:
		a.lift = &[2]int64{rapid.SampledFrom([]int64{1, 500}).Draw(t, "anyLiftG"), 30} // on any unit; refused unless CASE
	case 3:
		a.lift = &[2]int64{rapid.SampledFrom([]int64{0, -5}).Draw(t, "badLiftG"), rapid.SampledFrom([]int64{0, 30}).Draw(t, "anyLiftSeconds")}
	case 4:
		a.lift = &[2]int64{700, rapid.SampledFrom([]int64{0, -1}).Draw(t, "badLiftSeconds")}
	}
	return a
}

// predictNew names the outcome and the refusal the documented rules demand, in the order they are checked.
func predictNew(a mbtArgs) (string, error) {
	if a.lift != nil && a.lift[0] <= 0 {
		return "lift-threshold", standard.ErrNonPositiveTeamLiftThreshold
	}
	if a.lift != nil && a.lift[1] <= 0 {
		return "lift-seconds", standard.ErrNonPositiveTeamLiftExpectedSeconds
	}
	if a.expected <= 0 {
		return "expected", standard.ErrNonPositiveExpectedSeconds
	}
	if a.travel != nil && *a.travel < 0 {
		return "travel-negative", standard.ErrNegativeTravelComponentSeconds
	}
	if a.travel != nil && *a.travel > a.expected {
		return "travel-exceeds", standard.ErrTravelComponentExceedsExpectedSeconds
	}
	if a.lift != nil && a.scope.HandlingUnit != shared.Case {
		return "lift-not-case", standard.ErrTeamLiftRequiresCaseUnit
	}
	return "ok", nil
}

// construct runs the real constructors for a; on success the new standard and its model join the pool.
func (h *mbtHarness) construct(t *rapid.T, a mbtArgs) (*standard.LaborStandard, *mbtStd) {
	label, want := predictNew(a)
	h.seq++
	id := shared.StandardId(fmt.Sprintf("std-%d", h.seq))
	var lift *standard.TeamLift
	var err error
	if a.lift != nil {
		var tl standard.TeamLift
		tl, err = standard.NewTeamLift(a.lift[0], a.lift[1])
		lift = &tl
	}
	var got *standard.LaborStandard
	if err == nil {
		got, err = standard.NewForScope(id, a.scope, a.expected, a.travel, lift, a.from)
	}
	h.cov.hit("new:" + label)
	if want != nil {
		if !errors.Is(err, want) || got != nil {
			t.Fatalf("construct %+v: (%v, %v), want %v", a, got, err, want)
		}
		return nil, nil
	}
	if err != nil {
		t.Fatalf("construct %+v: %v", a, err)
	}
	m := &mbtStd{id: id, scope: a.scope, expected: a.expected, from: a.from.UnixNano()}
	if a.travel != nil {
		m.hasTravel, m.travel = true, *a.travel
	}
	if a.lift != nil {
		m.hasLift, m.liftG, m.liftSeconds = true, a.lift[0], a.lift[1]
	}
	h.real, h.models = append(h.real, got), append(h.models, m)
	return got, m
}

// New: construct a standard of any scope.
func (h *mbtHarness) New(t *rapid.T) {
	h.construct(t, h.drawArgs(t, h.drawScope(t)))
}

func (h *mbtHarness) pick(t *rapid.T, label string) int {
	return rapid.IntRange(0, len(h.real)-1).Draw(t, label)
}

// Revise: construct a revision (of the prior's own scope in most draws, of another scope otherwise) and let it
// supersede the prior. A revision that construction refuses never gets to supersede anything.
func (h *mbtHarness) Revise(t *rapid.T) {
	if len(h.real) == 0 {
		h.New(t)
		return
	}
	i := h.pick(t, "prior")
	scope := h.models[i].scope
	if rapid.IntRange(0, 3).Draw(t, "otherScope") == 0 {
		scope = h.drawScope(t)
	}
	next, nm := h.construct(t, h.drawArgs(t, scope))
	if next == nil {
		return
	}
	h.supersede(t, next, nm, i)
}

// Supersede: any standard of the pool supersedes any other (or itself), whatever their scopes and ranges.
func (h *mbtHarness) Supersede(t *rapid.T) {
	if len(h.real) == 0 {
		h.New(t)
		return
	}
	j := h.pick(t, "next")
	h.supersede(t, h.real[j], h.models[j], h.pick(t, "prior"))
}

func (h *mbtHarness) supersede(t *rapid.T, next *standard.LaborStandard, nm *mbtStd, i int) {
	prior, pm := h.real[i], h.models[i]
	err := next.Supersede(prior)
	if pm.scope != nm.scope {
		h.cov.hit("supersede:mismatch")
		if !errors.Is(err, standard.ErrScopeMismatch) {
			t.Fatalf("supersede %s by %s across scopes %+v / %+v: %v, want ErrScopeMismatch", pm.id, nm.id, pm.scope, nm.scope, err)
		}
		return // the invariant check proves neither side changed
	}
	if err != nil {
		t.Fatalf("supersede %s by %s (same scope): %v", pm.id, nm.id, err)
	}
	h.cov.hit("supersede:ok")
	h.end(pm, nm.from)
}

func (h *mbtHarness) end(m *mbtStd, at int64) {
	if m.closed {
		h.cov.hit("reclose")
	}
	m.closed, m.to = true, at
	m.closes++
	h.cov.reached(m.state())
}

// Close: end any standard's range at an arbitrary instant (before, at or after its start).
func (h *mbtHarness) Close(t *rapid.T) {
	if len(h.real) == 0 {
		h.New(t)
		return
	}
	i := h.pick(t, "closed")
	at := mbtInstant(t, "at")
	h.real[i].Close(at)
	h.cov.hit("close")
	h.end(h.models[i], at.UnixNano())
}

// Observe: IsActiveAt and SecondsFor answer what the model predicts, at the edges of the range and the threshold.
func (h *mbtHarness) Observe(t *rapid.T) {
	if len(h.real) == 0 {
		h.New(t)
		return
	}
	i := h.pick(t, "observed")
	s, m := h.real[i], h.models[i]
	h.cov.hit("observe")
	probes := []int64{m.from - 1, m.from, m.from + 1, mbtInstant(t, "probe").UnixNano()}
	if m.closed {
		probes = append(probes, m.to-1, m.to, m.to+1)
	}
	for _, p := range probes {
		if got := s.IsActiveAt(time.Unix(0, p).UTC()); got != m.activeAt(p) {
			t.Fatalf("%s IsActiveAt(%d) = %v, model %v (from %d, closed %v to %d)", m.id, p, got, m.activeAt(p), m.from, m.closed, m.to)
		}
	}
	h.observeWeight(t, s, m)
}

func (h *mbtHarness) observeWeight(t *rapid.T, s *standard.LaborStandard, m *mbtStd) {
	weights := []*int64{nil}
	for _, w := range []int64{m.liftG - 1, m.liftG, m.liftG + 1, rapid.Int64Range(0, 40000).Draw(t, "weight")} {
		weights = append(weights, &w)
	}
	for _, w := range weights {
		wantSeconds, wantLift := m.expected, false
		if m.hasLift && w != nil && *w > m.liftG {
			wantSeconds, wantLift = m.liftSeconds, true
			h.cov.hit("observe:team-lift")
		}
		if got, lift := s.SecondsFor(w); got != wantSeconds || lift != wantLift {
			t.Fatalf("%s SecondsFor(%v) = (%d, %v), model (%d, %v)", m.id, w, got, lift, wantSeconds, wantLift)
		}
	}
}

// TeamLift: the declaration on its own, at the boundaries, and Applies is strictly above the threshold.
func (h *mbtHarness) TeamLift(t *rapid.T) {
	g := rapid.SampledFrom([]int64{-1, 0, 1, 2500}).Draw(t, "g")
	sec := rapid.SampledFrom([]int64{-1, 0, 1, 60}).Draw(t, "sec")
	tl, err := standard.NewTeamLift(g, sec)
	switch {
	case g <= 0:
		h.cov.hit("teamlift:threshold")
		if !errors.Is(err, standard.ErrNonPositiveTeamLiftThreshold) {
			t.Fatalf("NewTeamLift(%d, %d) = %v, want ErrNonPositiveTeamLiftThreshold", g, sec, err)
		}
	case sec <= 0:
		h.cov.hit("teamlift:seconds")
		if !errors.Is(err, standard.ErrNonPositiveTeamLiftExpectedSeconds) {
			t.Fatalf("NewTeamLift(%d, %d) = %v, want ErrNonPositiveTeamLiftExpectedSeconds", g, sec, err)
		}
	default:
		h.cov.hit("teamlift:ok")
		if err != nil || tl.ThresholdG() != g || tl.ExpectedSeconds() != sec || tl.Operators() != 2 ||
			tl.Applies(g) || !tl.Applies(g+1) || tl.Applies(g-1) {
			t.Fatalf("NewTeamLift(%d, %d) = %+v, %v", g, sec, tl, err)
		}
	}
}

// check: every standard of the pool shows exactly its model (a refused supersede changed neither side, a close
// touched only its own standard), and the persisted shape round-trips through RehydrateForScope unchanged; a
// non-positive persisted version reads back as 1, a positive one as itself.
func (h *mbtHarness) check(t *rapid.T) {
	for i, s := range h.real {
		m := h.models[i]
		h.cov.reached(m.state())
		want := m.view()
		if got := viewOfStd(s); !reflect.DeepEqual(got, want) {
			t.Fatalf("standard %s:\n got   %+v\n model %+v", m.id, got, want)
		}
		version := rapid.SampledFrom([]int{-1, 0, 1, 7}).Draw(t, "version")
		back := standard.RehydrateForScope(s.ID(), s.Scope(), s.ExpectedSeconds(), s.TravelComponentSeconds(), s.TeamLift(), s.EffectiveFrom(), s.EffectiveTo(), version)
		want.Version = max(version, 1)
		if got := viewOfStd(back); !reflect.DeepEqual(got, want) {
			t.Fatalf("rehydrated %s (version %d):\n got   %+v\n model %+v", m.id, version, got, want)
		}
	}
}

func runStandardModel(t *testing.T, cov *mbtCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := &mbtHarness{cov: cov}
		t.Repeat(map[string]func(*rapid.T){
			"New": h.New, "Revise": h.Revise, "Supersede": h.Supersede, "Close": h.Close,
			"Observe": h.Observe, "TeamLift": h.TeamLift, "": h.check,
		})
	})
}

// TestLaborStandardModelProp: every command of the LaborStandard aggregate (construction, Supersede, Close, the team
// lift declaration), legal and illegal, is checked against an independent model after every step: the documented
// refusal (errors.Is) and nothing changed on a refusal, the full getter view of every standard, IsActiveAt and
// SecondsFor at the edges of the range and the threshold, and the RehydrateForScope round trip.
func TestLaborStandardModelProp(t *testing.T) { runStandardModel(t, nil) }

// TestLaborStandardModelPropCoverage: the generators reach every command outcome (each refusal kind included) and
// every non-initial state (CLOSED and a re-closed range) at rapid's default 100 checks.
func TestLaborStandardModelPropCoverage(t *testing.T) {
	cov := newMbtCoverage()
	runStandardModel(t, cov)
	for _, a := range []string{
		"new:ok", "new:expected", "new:travel-negative", "new:travel-exceeds", "new:lift-not-case", "new:lift-threshold",
		"new:lift-seconds", "supersede:ok", "supersede:mismatch", "close", "reclose", "observe", "observe:team-lift",
		"teamlift:ok", "teamlift:threshold", "teamlift:seconds",
	} {
		if cov.actions[a] == 0 {
			t.Errorf("outcome %q never ran: %v", a, mbtKeys(cov.actions))
		}
	}
	for _, s := range []string{"OPEN", "CLOSED", "RECLOSED"} {
		if cov.states[s] == 0 {
			t.Errorf("state %s never reached: %v", s, cov.states)
		}
	}
}

func mbtKeys(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

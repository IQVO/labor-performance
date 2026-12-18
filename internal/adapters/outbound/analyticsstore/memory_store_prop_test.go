package analyticsstore

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/analytics/report"
)

var propEpoch = time.Date(2026, 9, 5, 0, 0, 0, 0, time.UTC)

type propCell struct {
	recorded, scored, measured, defined, revised int
	effSum                                       float64
	secSum                                       int64
}

type propKey struct {
	taskType string
	hour     time.Time
}

// propModel applies each distinct event id once, buckets by the UTC hour of the BUSINESS time and normalises the task
// type: the documented projection rules, nothing else.
type propModel struct {
	store *MemoryStore
	cells map[propKey]*propCell
	seen  map[string]bool
}

func (m *propModel) cell(taskType string, at time.Time) *propCell {
	k := propKey{strings.ToUpper(strings.TrimSpace(taskType)), at.UTC().Truncate(time.Hour)}
	if k.taskType == "" {
		k.taskType = report.UnclassifiedTaskType
	}
	if m.cells[k] == nil {
		m.cells[k] = &propCell{}
	}
	return m.cells[k]
}

// claim reports whether this is the first delivery of id.
func (m *propModel) claim(id string) bool {
	first := !m.seen[id]
	m.seen[id] = true
	return first
}

func (m *propModel) applyTask(t *rapid.T, id, taskType string, business, occurred time.Time) {
	actual := rapid.Int64Range(-5, 300).Draw(t, "actual")
	var eff *float64
	if rapid.Bool().Draw(t, "scored") {
		v := float64(rapid.IntRange(1, 250).Draw(t, "eff"))
		eff = &v
	}
	fact := report.TaskPerformanceFact{TaskType: taskType, ActualSeconds: actual, EfficiencyPct: eff, CompletedAt: business, OccurredAt: occurred}
	if err := m.store.ApplyTaskPerformanceRecorded(context.Background(), id, fact); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !m.claim(id) {
		return
	}
	c := m.cell(taskType, business)
	c.recorded++
	if eff != nil {
		c.scored++
		c.effSum += *eff
	}
	if actual > 0 {
		c.measured++
		c.secSum += actual
	}
}

func (m *propModel) applyStandard(t *rapid.T, id, taskType string, business, occurred time.Time, revised bool) {
	fact := report.StandardFact{TaskType: taskType, ExpectedSeconds: 30, EffectiveFrom: business, OccurredAt: occurred}
	apply := m.store.ApplyLaborStandardDefined
	if revised {
		apply = m.store.ApplyLaborStandardRevised
	}
	if err := apply(context.Background(), id, fact); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !m.claim(id) {
		return
	}
	if revised {
		m.cell(taskType, business).revised++
		return
	}
	m.cell(taskType, business).defined++
}

func (m *propModel) step(t *rapid.T) {
	id := rapid.SampledFrom([]string{"e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8"}).Draw(t, "id")
	taskType := rapid.SampledFrom([]string{"PICK", "pick", " Pick ", "PACK", "", "  ", "SLAM"}).Draw(t, "type")
	business := propEpoch.Add(time.Duration(rapid.IntRange(0, 4*3600).Draw(t, "businessSeconds")) * time.Second)
	occurred := propEpoch.Add(time.Duration(rapid.IntRange(0, 100).Draw(t, "occurred")) * time.Second)
	switch rapid.IntRange(0, 2).Draw(t, "kind") {
	case 0:
		m.applyTask(t, id, taskType, business, occurred)
	case 1:
		m.applyStandard(t, id, taskType, business, occurred, false)
	default:
		m.applyStandard(t, id, taskType, business, occurred, true)
	}
}

// TestMemoryStoreProjectionMatchesAModelProp: an arbitrary at-least-once stream of task, standard-defined and
// standard-revised facts (with repeated event ids and spelling variants of a task type) projects, for any query
// window and task-type filter, to exactly the rows of a model that applies each distinct event id once, buckets by
// the UTC hour of the BUSINESS time, and normalises the task type.
func TestMemoryStoreProjectionMatchesAModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := &propModel{store: NewMemoryStore(), cells: map[propKey]*propCell{}, seen: map[string]bool{}}
		for range rapid.IntRange(0, 25).Draw(t, "events") {
			m.step(t)
		}
		from := propEpoch.Add(time.Duration(rapid.IntRange(-1, 4).Draw(t, "fromHour")) * time.Hour)
		to := from.Add(time.Duration(rapid.IntRange(0, 5).Draw(t, "spanHours")) * time.Hour)
		filter := rapid.SampledFrom([]string{"", "", "PICK", "PACK", "SLAM", report.UnclassifiedTaskType, "NOPE"}).Draw(t, "filter")
		got, err := m.store.Query(context.Background(), report.ReportQuery{From: from, To: to, TaskType: filter, Granularity: report.GranularityHour})
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		m.compare(t, got.Rows, from, to, filter)
	})
}

func (m *propModel) compare(t *rapid.T, rows []report.Row, from, to time.Time, filter string) {
	want := 0
	for k, c := range m.cells {
		if k.hour.Before(from) || !k.hour.Before(to) || (filter != "" && k.taskType != filter) {
			continue
		}
		want++
		row := findRow(rows, k)
		if row == nil || row.TasksRecorded != c.recorded || row.TasksScored != c.scored || row.TasksMeasured != c.measured ||
			row.ActualSecondsSum != c.secSum || math.Abs(row.EfficiencyPctSum-c.effSum) > 1e-9 ||
			row.StandardsDefined != c.defined || row.StandardsRevised != c.revised {
			t.Fatalf("row %+v: got %+v, want %+v", k, row, c)
		}
	}
	if len(rows) != want {
		t.Fatalf("%d rows in [%v, %v) filter %q, want %d", len(rows), from, to, filter, want)
	}
}

func findRow(rows []report.Row, k propKey) *report.Row {
	for i := range rows {
		if rows[i].Key.TaskType == k.taskType && rows[i].Key.HourBucket.Equal(k.hour) {
			return &rows[i]
		}
	}
	return nil
}

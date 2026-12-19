package mcp

import (
	"math"
	"testing"
	"time"

	"github.com/claudioed/labor-performance/internal/domain/shared"
)

// maxWindowSeconds is the largest windowSeconds a time.Duration can hold (math.MaxInt64 / 1e9).
const maxWindowSeconds = 9223372036

// seededFuzzHarness: PICK has a 60s standard and two 30s rows by assoc-1 (70s idle gap between them), PACK has one
// 45s row by assoc-2 and no standard, SLAM was never observed.
func seededFuzzHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	h.mustDefineStandard(shared.Pick, 60)
	h.mustRecordTaskPerformance("evt-1", "task-1", "assoc-1", shared.Pick, 30, base.Add(30*time.Second))
	h.mustRecordTaskPerformance("evt-2", "task-2", "assoc-1", shared.Pick, 30, base.Add(130*time.Second))
	h.mustRecordTaskPerformance("evt-3", "task-3", "assoc-2", shared.Pack, 45, base.Add(time.Minute))
	return h
}

// FuzzToolArgsTaskType: the task-type taking tools never panic for any argument. A task type that is not exactly
// PICK, PACK or SLAM is refused (never a result), a known one is answered with that type echoed back, and nullable
// figures are null, never 0, when nothing was measured.
func FuzzToolArgsTaskType(f *testing.F) {
	for _, s := range []string{"PICK", "PACK", "SLAM", "pick", " PICK", "PICK\x00", "REBIN", ""} {
		f.Add(s, int64(7200))
	}
	f.Add("PICK", int64(0))
	f.Add("PICK", int64(-1))
	f.Add("SLAM", int64(maxWindowSeconds))
	f.Add("PICK", int64(maxWindowSeconds+1))
	f.Add("PICK", int64(math.MaxInt64))
	f.Add("PICK", int64(math.MinInt64))
	f.Fuzz(func(t *testing.T, taskType string, window int64) {
		h := seededFuzzHarness(t)
		perf, perr := h.deps.getTaskTypePerformance(h.ctx(), taskTypePerformanceInput{TaskType: taskType})
		std, serr := h.deps.getLaborStandard(h.ctx(), laborStandardInput{TaskType: taskType})
		util, uerr := h.deps.getTaskTypeUtilization(h.ctx(), taskTypeUtilizationInput{TaskType: taskType, WindowSeconds: window})

		if window > maxWindowSeconds && uerr == nil {
			// A window that does not fit a time.Duration used to wrap around and silently fall back to the 1h default.
			t.Fatalf("window %ds was accepted: %+v", window, util)
		}
		if known := taskType == "PICK" || taskType == "PACK" || taskType == "SLAM"; !known {
			if perr == nil || serr == nil || uerr == nil {
				t.Fatalf("task type %q accepted: %v %v %v", taskType, perr, serr, uerr)
			}
			return
		}
		if window > maxWindowSeconds {
			return // refused above, whatever the task type
		}
		if perr != nil || uerr != nil || (serr != nil && taskType == "PICK") {
			t.Fatalf("task type %q refused: %v %v %v", taskType, perr, uerr, serr)
		}
		checkKnownTaskType(t, taskType, perf, util, serr == nil, std)
		checkToolUtilization(t, taskType, window, util)
	})
}

func checkKnownTaskType(t *testing.T, taskType string, perf taskTypePerformanceDTO, util utilizationDTO, hasStd bool, std standardDTO) {
	t.Helper()
	if perf.TaskType != taskType || util.TaskType != taskType || (hasStd && std.TaskType != taskType) {
		t.Fatalf("task type %q echoed as %q / %q / %q", taskType, perf.TaskType, util.TaskType, std.TaskType)
	}
	if perf.TaskCount == 0 && (perf.MeanEfficiencyPct != nil || perf.MeanActualSeconds != nil) {
		t.Fatalf("%s: no tasks but a fabricated mean %+v", taskType, perf)
	}
}

func checkToolUtilization(t *testing.T, taskType string, window int64, util utilizationDTO) {
	t.Helper()
	if util.TaskSeconds < 0 || util.IdleSeconds < 0 || util.OpenGapSeconds != 0 {
		t.Fatalf("%s: task-type utilization %+v (open gap is always 0 for a task type)", taskType, util)
	}
	if window <= maxWindowSeconds {
		want := window
		if want < 0 {
			want = 0 // a non-positive window means the default
		}
		if want == 0 {
			want = 3600
		}
		if util.WindowSeconds != want {
			t.Fatalf("window %ds answered as %ds, want %ds", window, util.WindowSeconds, want)
		}
	}
	if p := util.UtilizationPct; p != nil && (*p < 0 || *p > 100) {
		t.Fatalf("utilization %v outside [0,100]", *p)
	}
}

// FuzzToolArgsAssociateScorecard: any associate id never panics; an empty id or one never recorded is refused, a
// recorded one is answered for exactly that associate.
func FuzzToolArgsAssociateScorecard(f *testing.F) {
	for _, s := range []string{"assoc-1", "assoc-2", "ASSOC-1", "assoc-1 ", "", "\x00", "assoc-3"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, associateID string) {
		h := seededFuzzHarness(t)
		sc, err := h.deps.getAssociateScorecard(h.ctx(), associateScorecardInput{AssociateId: associateID})
		recorded := associateID == "assoc-1" || associateID == "assoc-2"
		if recorded != (err == nil) {
			t.Fatalf("associate %q: err %v, recorded %v", associateID, err, recorded)
		}
		if err != nil {
			return
		}
		if sc.AssociateId != associateID || sc.TaskCount < 1 || sc.Trend == "" {
			t.Fatalf("associate %q answered %+v", associateID, sc)
		}
		if sc.MeanEfficiencyPct == nil && associateID == "assoc-1" {
			t.Fatalf("assoc-1 has two scored rows but a null mean efficiency")
		}
		if sc.MeanEfficiencyPct != nil && associateID == "assoc-2" {
			t.Fatalf("assoc-2 has no standard (unscored) but a mean efficiency %v", *sc.MeanEfficiencyPct)
		}
	})
}

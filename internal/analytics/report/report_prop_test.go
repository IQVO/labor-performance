package report

import (
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propHour = time.Date(2026, 9, 5, 0, 0, 0, 0, time.UTC)

// TestHourBucketIsTheUTCHourOfTheInstantProp: the bucket is never after the instant, less than an hour before it, UTC,
// on a whole hour, idempotent, and the same whatever zone the instant is expressed in.
func TestHourBucketIsTheUTCHourOfTheInstantProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		unix := rapid.Int64Range(-1e10, 1e10).Draw(t, "unix")
		zone := time.FixedZone("z", int(rapid.Int64Range(-14*3600, 14*3600).Draw(t, "offset")))
		at := time.Unix(unix, rapid.Int64Range(0, 999_999_999).Draw(t, "nanos")).In(zone)
		b := HourBucket(at)
		if b.After(at) || at.Sub(b) >= time.Hour || b.Location() != time.UTC || b.Minute() != 0 || b.Second() != 0 || b.Nanosecond() != 0 {
			t.Fatalf("HourBucket(%v) = %v", at, b)
		}
		if !HourBucket(b).Equal(b) || !HourBucket(at.UTC()).Equal(b) {
			t.Fatalf("HourBucket(%v) = %v is not idempotent / zone independent", at, b)
		}
	})
}

// TestNormalizeTaskTypeIsACanonicalFormProp: the result is never empty, has no outer whitespace, is idempotent, ignores
// case and surrounding whitespace, and a blank input is the explicit UNCLASSIFIED bucket (never an error or "").
func TestNormalizeTaskTypeIsACanonicalFormProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := rapid.OneOf(rapid.String(), rapid.StringMatching(`[ \t]{0,3}[a-zA-Z]{0,5}[ \t]{0,3}`)).Draw(t, "in")
		got := NormalizeTaskType(in)
		if got == "" || got != strings.TrimSpace(got) || NormalizeTaskType(got) != got {
			t.Fatalf("NormalizeTaskType(%q) = %q", in, got)
		}
		if NormalizeTaskType("\t "+strings.ToLower(in)+" ") != NormalizeTaskType(strings.ToUpper(in)) && utf8Stable(in) {
			t.Fatalf("NormalizeTaskType is not case/space insensitive for %q", in)
		}
		if strings.TrimSpace(in) == "" && got != UnclassifiedTaskType {
			t.Fatalf("blank %q normalised to %q, want %q", in, got, UnclassifiedTaskType)
		}
	})
}

// utf8Stable reports whether lower-casing then upper-casing s equals upper-casing s (true for ASCII; a few runes such
// as the Turkish dotted I do not round-trip through case mapping, which is Unicode's rule and not this function's).
func utf8Stable(s string) bool {
	for _, r := range s {
		if r > 127 {
			return false
		}
	}
	return true
}

func propRow() *rapid.Generator[Row] {
	return rapid.Custom(func(t *rapid.T) Row {
		recorded := rapid.IntRange(0, 50).Draw(t, "recorded")
		scored := rapid.IntRange(0, recorded).Draw(t, "scored")
		measured := rapid.IntRange(0, recorded).Draw(t, "measured")
		return Row{
			Key: RowKey{
				TaskType:   rapid.SampledFrom([]string{"PICK", "PACK", "SLAM", UnclassifiedTaskType}).Draw(t, "type"),
				HourBucket: propHour.Add(time.Duration(rapid.IntRange(0, 5).Draw(t, "hour")) * time.Hour),
			},
			TasksRecorded: recorded, TasksScored: scored, TasksMeasured: measured,
			EfficiencyPctSum: float64(scored) * float64(rapid.IntRange(1, 200).Draw(t, "effEach")),
			ActualSecondsSum: int64(measured) * int64(rapid.IntRange(1, 600).Draw(t, "secEach")),
			StandardsDefined: rapid.IntRange(0, 2).Draw(t, "defined"),
			StandardsRevised: rapid.IntRange(0, 2).Draw(t, "revised"),
		}
	})
}

func nearPtr(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return math.Abs(*a-*b) <= 1e-9*math.Max(1, math.Abs(*b))
}

// TestBuildTotalsAreTheSumOfTheRowsProp: the headline and every per-task-type bar are sums of the raw counters (never an
// average of averages), a mean is nil exactly when its denominator is zero, unscored is recorded - scored, the bars
// are unique and sorted, and the rows come back sorted by hour then type whatever order they arrived in.
func TestBuildTotalsAreTheSumOfTheRowsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rows := rapid.SliceOfN(propRow(), 0, 12).Draw(t, "rows")
		rep := Build(rows)
		if len(rep.Rows) != len(rows) || rep.Rows == nil || rep.ByTaskType == nil {
			t.Fatalf("Build dropped or nil'd rows: %d of %d", len(rep.Rows), len(rows))
		}
		var sum Row
		perType := map[string]*Row{}
		for _, r := range rows {
			propAdd(&sum, r)
			if perType[r.Key.TaskType] == nil {
				perType[r.Key.TaskType] = &Row{}
			}
			propAdd(perType[r.Key.TaskType], r)
		}
		if !propSameAs(rep.Totals.TasksRecorded, rep.Totals.TasksScored, rep.Totals.TasksMeasured, rep.Totals.TasksUnscored, rep.Totals.MeanEfficiencyPct, rep.Totals.MeanActualSeconds, sum) {
			t.Fatalf("totals %+v do not match the summed rows %+v", rep.Totals, sum)
		}
		checkBars(t, rep.ByTaskType, perType)
		checkRowOrder(t, rep.Rows)
	})
}

func checkBars(t *rapid.T, bars []TaskTypeBar, perType map[string]*Row) {
	if len(bars) != len(perType) {
		t.Fatalf("%d bars for %d task types", len(bars), len(perType))
	}
	for i, bar := range bars {
		want := perType[bar.TaskType]
		if want == nil || (i > 0 && bars[i-1].TaskType >= bar.TaskType) ||
			!propSameAs(bar.TasksRecorded, bar.TasksScored, bar.TasksMeasured, bar.TasksUnscored, bar.MeanEfficiencyPct, bar.MeanActualSeconds, *want) ||
			bar.StandardsDefined != want.StandardsDefined || bar.StandardsRevised != want.StandardsRevised {
			t.Fatalf("bar %+v does not match %+v", bar, want)
		}
	}
}

func checkRowOrder(t *rapid.T, rows []Row) {
	for i := 1; i < len(rows); i++ {
		a, b := rows[i-1].Key, rows[i].Key
		if b.HourBucket.Before(a.HourBucket) || (b.HourBucket.Equal(a.HourBucket) && b.TaskType < a.TaskType) {
			t.Fatalf("rows out of order: %+v then %+v", a, b)
		}
	}
}

// TestBuildDoesNotDependOnInputOrderProp: shuffling the rows changes neither the totals nor the bars, and the input
// slice is never reordered or modified.
func TestBuildDoesNotDependOnInputOrderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rows := rapid.SliceOfN(propRow(), 0, 12).Draw(t, "rows")
		// Distinct keys, so the sorted order is total and the whole report is comparable.
		for i := range rows {
			rows[i].Key.HourBucket = propHour.Add(time.Duration(i) * time.Hour)
		}
		before := slices.Clone(rows)
		a := Build(rows)
		shuffled := rapid.Permutation(slices.Clone(rows)).Draw(t, "shuffled")
		b := Build(shuffled)
		if !reflect.DeepEqual(a, b) || !reflect.DeepEqual(rows, before) {
			t.Fatalf("Build depends on input order or mutated its input")
		}
	})
}

func propAdd(acc *Row, r Row) {
	acc.TasksRecorded += r.TasksRecorded
	acc.TasksScored += r.TasksScored
	acc.TasksMeasured += r.TasksMeasured
	acc.EfficiencyPctSum += r.EfficiencyPctSum
	acc.ActualSecondsSum += r.ActualSecondsSum
	acc.StandardsDefined += r.StandardsDefined
	acc.StandardsRevised += r.StandardsRevised
}

// propSameAs compares a derived summary (counts, unscored, nullable means) with the summed raw counters.
func propSameAs(recorded, scored, measured, unscored int, eff, secs *float64, want Row) bool {
	return recorded == want.TasksRecorded && scored == want.TasksScored && measured == want.TasksMeasured &&
		unscored == want.TasksRecorded-want.TasksScored &&
		nearPtr(eff, want.MeanEfficiencyPct()) && nearPtr(secs, want.MeanActualSeconds()) &&
		(eff == nil) == (want.TasksScored == 0) && (secs == nil) == (want.TasksMeasured == 0)
}

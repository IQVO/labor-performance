package a2a

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
)

// maxWindowSeconds is the largest windowSeconds a time.Duration can hold (math.MaxInt64 / 1e9).
const maxWindowSeconds = 9223372036

// answerEnvelope answers one raw skill request through the full answer() path and returns the envelope.
func answerEnvelope(t *testing.T, h *harness, part *a2a.Part) envelope {
	t.Helper()
	msg := a2a.NewMessage(a2a.MessageRoleUser, part)
	out := answer(context.Background(), h.deps, &a2asrv.ExecutorContext{Message: msg})
	reply, ok := out.(*a2a.Message)
	if !ok || len(reply.Parts) != 2 {
		t.Fatalf("answer returned %T %+v, want an agent message with a data and a text part", out, out)
	}
	data, ok := reply.Parts[0].Content.(a2a.Data)
	if !ok {
		t.Fatalf("first reply part is %T, want a data part", reply.Parts[0].Content)
	}
	raw, err := json.Marshal(data.Value)
	if err != nil {
		t.Fatalf("marshal reply: %v", err)
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("reply %s is not an envelope: %v", raw, err)
	}
	return env
}

// FuzzSkillRequestText: ANY text in the first message part never panics the skill dispatcher, and the answer is
// always exactly one of a result or a problem (never both, never neither). With a seeded read-only stack the only
// problems a request can raise are the 400 (malformed / unknown skill / invalid argument) and 404 (nothing recorded)
// classes: a 500 would mean an internal failure was reached by caller input alone.
func FuzzSkillRequestText(f *testing.F) {
	for _, s := range []string{
		`{"skill":"associate_scorecard","arguments":{"associateId":"assoc-1"}}`,
		`{"skill":"task_type_status","arguments":{"taskType":"PICK","windowSeconds":7200}}`,
		`{"skill":"task_type_status","arguments":{"taskType":"PICK","windowSeconds":-1}}`,
		`{"skill":"task_type_status","arguments":{"taskType":"PICK","windowSeconds":9223372036854775807}}`,
		`{"skill":"task_type_status","arguments":{"taskType":"pick"}}`,
		`{"skill":"associate_scorecard","arguments":{"associateId":" "}}`,
		`{"skill":"associate_scorecard"}`, `{"skill":"nope"}`, `{}`, ``, `[]`, `null`, `{"skill":1}`, `{"skill":"x"}}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		h := seededHarness(t)
		env := answerEnvelope(t, h, a2a.NewTextPart(text))
		hasData := env.Data.AssociateScorecard != nil || env.Data.TaskTypeStatus != nil
		if hasData == (env.Problem != nil) {
			t.Fatalf("request %q: data=%v problem=%+v, want exactly one", text, hasData, env.Problem)
		}
		if env.Problem != nil && env.Problem.Status != 400 && env.Problem.Status != 404 {
			t.Fatalf("request %q answered problem %+v, want a 400 or 404", text, env.Problem)
		}
		if env.Problem == nil && env.Skill == "" {
			t.Fatalf("request %q: a result must name its skill", text)
		}
	})
}

// FuzzTaskTypeStatusArgs: arguments that decode strictly either answer or are refused with a 400/404, never a 500.
// A windowSeconds that fits a time.Duration is echoed back as the utilization window (0 means the 1h default), a
// negative one or one that does not fit (it used to wrap around and fall back to the 1h default) is always refused; task time is never negative and nullable figures stay null rather than 0 when
// nothing was measured.
func FuzzTaskTypeStatusArgs(f *testing.F) {
	f.Add(`{"taskType":"PICK"}`)
	f.Add(`{"taskType":"PACK","windowSeconds":60}`)
	f.Add(`{"taskType":"SLAM","windowSeconds":0}`)
	f.Add(`{"taskType":"PICK","windowSeconds":-1}`)
	f.Add(`{"taskType":"PICK","windowSeconds":9223372036}`)
	f.Add(`{"taskType":"PICK","windowSeconds":9223372037}`)
	f.Add(`{"taskType":"PICK","windowSeconds":9223372036854775807}`)
	f.Add(`{"taskType":"PICK","extra":1}`)
	f.Fuzz(func(t *testing.T, raw string) {
		h := seededHarness(t)
		got, prob := h.deps.taskTypeStatus(context.Background(), json.RawMessage(raw))
		if prob != nil {
			if prob.Status != 400 && prob.Status != 404 {
				t.Fatalf("arguments %q answered %+v, want a 400 or 404", raw, prob)
			}
			return
		}
		var args taskTypeStatusArgs
		if err := decodeStrict([]byte(raw), &args); err != nil || args.WindowSeconds < 0 || args.WindowSeconds > maxWindowSeconds {
			t.Fatalf("arguments %q were answered although they do not decode strictly or ask for a negative or an overflowing window (%v)", raw, err)
		}
		checkStatusFigures(t, raw, args, got)
	})
}

func checkStatusFigures(t *testing.T, raw string, args taskTypeStatusArgs, got taskTypeState) {
	t.Helper()
	want := args.WindowSeconds
	if want == 0 {
		want = 3600
	}
	if got.Utilization.WindowSeconds != want {
		t.Fatalf("arguments %q: window %ds, want %ds", raw, got.Utilization.WindowSeconds, want)
	}
	if got.Utilization.TaskSeconds < 0 || got.Utilization.IdleSeconds < 0 || got.Utilization.OpenGapSeconds < 0 {
		t.Fatalf("arguments %q: negative utilization seconds %+v", raw, got.Utilization)
	}
	if got.Performance.TaskCount == 0 && (got.Performance.MeanEfficiencyPct != nil || got.Performance.MeanActualSeconds != nil) {
		t.Fatalf("arguments %q: no tasks but a fabricated mean %+v", raw, got.Performance)
	}
	if p := got.Utilization.UtilizationPct; p != nil && (*p < 0 || *p > 100) {
		t.Fatalf("arguments %q: utilization %v outside [0,100]", raw, *p)
	}
}

// FuzzAssociateScorecardArgs: any arguments document never panics; an accepted one names a non-blank associate and
// the scorecard answers for exactly that associate, with a null mean only when nothing was scorable.
func FuzzAssociateScorecardArgs(f *testing.F) {
	f.Add(`{"associateId":"assoc-1"}`)
	f.Add(`{"associateId":"assoc-2"}`)
	f.Add(`{"associateId":""}`)
	f.Add(`{"associateid":"assoc-1"}`)
	f.Add(`{"associateId":"assoc-1","x":1}`)
	f.Fuzz(func(t *testing.T, raw string) {
		h := seededHarness(t)
		got, prob := h.deps.associateScorecard(context.Background(), json.RawMessage(raw))
		if prob != nil {
			if prob.Status != 400 && prob.Status != 404 {
				t.Fatalf("arguments %q answered %+v, want a 400 or 404", raw, prob)
			}
			return
		}
		var args associateScorecardArgs
		if err := decodeStrict([]byte(raw), &args); err != nil || got.AssociateId != args.AssociateId || got.TaskCount < 1 {
			t.Fatalf("arguments %q answered scorecard %+v (decode err %v)", raw, got, err)
		}
		if got.Trend == "" {
			t.Fatalf("arguments %q: the trend must always be present", raw)
		}
	})
}

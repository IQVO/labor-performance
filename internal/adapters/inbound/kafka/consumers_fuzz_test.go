package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"unicode/utf8"

	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/labor-performance/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/labor-performance/internal/domain/performance"
	"github.com/claudioed/labor-performance/internal/domain/shared"
)

// fuzzEnvelope wraps data (as JSON when valid, else as a JSON string) in a CloudEvents 1.0 structured-mode envelope.
func fuzzEnvelope(eventType, id string, data []byte) ([]byte, bool) {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": eventType, "subject": "s-1",
		"time": "2026-10-25T10:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	raw, err := json.Marshal(env)
	return raw, err == nil
}

var fuzzFulfillmentTypes = []string{
	cloudevents.TypeFulfillmentTaskCompleted,
	cloudevents.TypeFulfillmentTaskCompleted,
	"com.warehouse.wes.fulfillment-execution.task.TaskClaimed",
	"com.warehouse.wes.other.task.TaskCompleted",
}

// checkFulfillment drives handleFulfillmentEvent for one decoded event against a never-failing stack and checks it
// against an oracle derived independently from the wire bytes:
//   - any type other than TaskCompleted is skipped (nil, nothing recorded);
//   - a data payload that is not a TaskCompleted object, or carries no task_id, is a deterministic problem: the only
//     errors allowed are the JSON decode error and performance.ErrEmptyTaskId (handleMessage retries those
//     maxHandlerAttempts times and then dead-letters; see Observations in PBT.md), and nothing is recorded;
//   - any other payload is recorded exactly once, and a redelivery is a no-op.
func checkFulfillment(t *testing.T, raw []byte) {
	t.Helper()
	evt, err := cloudevents.Decode(raw)
	if err != nil {
		if !errors.Is(err, cloudevents.ErrNotCloudEvent) {
			t.Fatalf("Decode returned %v, want nil or ErrNotCloudEvent", err)
		}
		return
	}
	f := newFixture()
	handleErr := f.consumer.handleFulfillmentEvent(context.Background(), evt)

	var want taskCompletedData
	var wantErr error
	if len(evt.Data()) > 0 {
		wantErr = json.Unmarshal(evt.Data(), &want)
	}
	recorded := func() int {
		sc, err := f.performances.ScorecardFor(context.Background(), shared.AssociateId(want.AssociateId))
		if err != nil {
			t.Fatalf("ScorecardFor: %v", err)
		}
		return sc.TaskCount
	}
	switch {
	case evt.Type() != cloudevents.TypeFulfillmentTaskCompleted:
		if handleErr != nil || recorded() != 0 {
			t.Fatalf("type %q must be skipped: err %v, %d recorded", evt.Type(), handleErr, recorded())
		}
	case wantErr != nil:
		if handleErr == nil || recorded() != 0 {
			t.Fatalf("undecodable data %q: err %v, %d recorded", evt.Data(), handleErr, recorded())
		}
	case want.TaskId == "":
		if !errors.Is(handleErr, performance.ErrEmptyTaskId) || recorded() != 0 {
			t.Fatalf("no task_id in %q: err %v, %d recorded, want ErrEmptyTaskId and nothing recorded", evt.Data(), handleErr, recorded())
		}
	default:
		checkRecordedOnce(t, f, evt, handleErr, recorded)
	}
}

func checkRecordedOnce(t *testing.T, f fixture, evt ce.Event, handleErr error, recorded func() int) {
	t.Helper()
	if handleErr != nil || recorded() != 1 {
		t.Fatalf("valid data %q: err %v, %d recorded, want nil and exactly 1", evt.Data(), handleErr, recorded())
	}
	if err := f.consumer.handleFulfillmentEvent(context.Background(), evt); err != nil || recorded() != 1 {
		t.Fatalf("redelivery: err %v, %d recorded, want a no-op", err, recorded())
	}
}

// FuzzConsumersFulfillmentEventData: a valid CloudEvents envelope around ANY data payload never panics the
// TaskCompleted consumer and follows the oracle in checkFulfillment.
func FuzzConsumersFulfillmentEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"task_id":"t1","associate_id":"a1","duration_seconds":52,"task_type":"PICK"}`))
	f.Add(uint8(0), "ev-2", []byte(`{"task_id":"t1","handling_unit":"CASE","weight_g":20000}`))
	f.Add(uint8(0), "ev-3", []byte(`{"task_id":"t1","handling_unit":7,"weight_g":"x","duration_seconds":-5}`))
	f.Add(uint8(0), "ev-4", []byte(`{"station_id":"s"}`))
	f.Add(uint8(0), "ev-5", []byte(`[1]`))
	f.Add(uint8(0), "ev-6", []byte(`null`))
	f.Add(uint8(0), "ev-7", []byte(`"text"`))
	f.Add(uint8(0), "ev-8", []byte(`{"task_id":`))
	f.Add(uint8(0), "a\x00b", []byte(`{"task_id":"t","duration_seconds":9223372036854775807}`))
	f.Add(uint8(2), "ev-9", []byte(`{"task_id":"t1"}`))
	f.Add(uint8(3), "ev-10", []byte(`{"task_id":"t1"}`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		if !utf8.ValidString(id) {
			t.Skip() // JSON cannot carry it byte for byte
		}
		raw, ok := fuzzEnvelope(fuzzFulfillmentTypes[int(typeIdx)%len(fuzzFulfillmentTypes)], id, data)
		if !ok {
			t.Skip()
		}
		checkFulfillment(t, raw)
	})
}

// FuzzConsumersFulfillmentRawMessage: any bytes on the topic never panic the consumer; a message that is not a valid
// CloudEvent is the classified poison error (ErrNotCloudEvent, dead-lettered once by handleMessage), and a valid one
// follows the same oracle as the EventData fuzz.
func FuzzConsumersFulfillmentRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"specversion":"1.0","id":"x","source":"/s","type":"` + cloudevents.TypeFulfillmentTaskCompleted + `","data":{"task_id":"t"}}`))
	f.Add([]byte(`{"specversion":"1.0","id":"x","source":"/s","type":"` + cloudevents.TypeFulfillmentTaskCompleted + `"}`))
	f.Add([]byte(`{"event_id":"e","event_type":"TaskCompleted","occurred_at":"2026-01-01T00:00:00Z","data":{"task_id":"t"}}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		checkFulfillment(t, raw)
	})
}

// FuzzConsumersFulfillmentOptionalFields: the optional handling_unit / weight_g fields degrade leniently: a handling
// unit is one of EACH/CASE/PALLET or empty, a weight is absent or strictly positive, and neither ever panics.
func FuzzConsumersFulfillmentOptionalFields(f *testing.F) {
	for _, s := range []string{``, `null`, `"CASE"`, `"INNER"`, `7`, `-3`, `0`, `12.5`, `1e3`, `{}`, `"`, `9223372036854775808`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		switch u := handlingUnitFrom(raw); u {
		case "", shared.Each, shared.Case, shared.Pallet:
		default:
			t.Fatalf("handlingUnitFrom(%q) = %q, not a known unit", raw, u)
		}
		if w := weightGFrom(raw); w != nil && *w <= 0 {
			t.Fatalf("weightGFrom(%q) = %d, a non-positive weight must be unknown", raw, *w)
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil && handlingUnitFrom(raw) != shared.ParseHandlingUnitLenient(s) {
			t.Fatalf("handlingUnitFrom(%q) disagrees with ParseHandlingUnitLenient(%q)", raw, s)
		}
		var g int64
		if err := json.Unmarshal(raw, &g); err == nil && g > 0 && (weightGFrom(raw) == nil || *weightGFrom(raw) != g) {
			t.Fatalf("weightGFrom(%q) lost the weight %d", raw, g)
		}
	})
}

var fuzzAnalyticsTypes = []string{
	cloudevents.TypeLaborStandardDefined,
	cloudevents.TypeLaborStandardRevised,
	cloudevents.TypeTaskPerformanceRecorded,
	"com.warehouse.wes.labor-performance.performance.SomethingElse",
}

func newFuzzAnalyticsConsumer() (*AnalyticsConsumer, *recordingProjection, *fakeProcessedEvents) {
	proj, gate := &recordingProjection{}, newFakeProcessedEvents()
	c := newTestAnalyticsConsumer(proj, gate)
	c.Logger = slog.New(slog.DiscardHandler)
	return c, proj, gate
}

// FuzzConsumersAnalyticsEventData: a valid envelope around ANY data payload never panics the projector and always
// answers nil with never-failing fakes (deterministic problems are logged and skipped, never returned). A projecting
// type whose data decodes reaches exactly the matching projection method once with the envelope id and a non-zero
// effective/completed time; anything else reaches none; a redelivery is a no-op.
func FuzzConsumersAnalyticsEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"task_type":"PICK","expected_seconds":45,"effective_from":"2026-01-01T00:00:00Z"}`))
	f.Add(uint8(1), "ev-2", []byte(`{"task_type":"PACK","expected_seconds":-1}`))
	f.Add(uint8(2), "ev-3", []byte(`{"task_type":"SLAM","actual_seconds":30,"efficiency_pct":null,"completed_at":"2026-01-01T00:00:00Z"}`))
	f.Add(uint8(2), "ev-4", []byte(`{"efficiency_pct":"x"}`))
	f.Add(uint8(2), "ev-5", []byte(`{"completed_at":"nope"}`))
	f.Add(uint8(0), "ev-6", []byte(`[1]`))
	f.Add(uint8(3), "ev-7", []byte(`null`))
	f.Add(uint8(0), "a\x00b", []byte(`{"a":`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		if !utf8.ValidString(id) {
			t.Skip()
		}
		eventType := fuzzAnalyticsTypes[int(typeIdx)%len(fuzzAnalyticsTypes)]
		raw, ok := fuzzEnvelope(eventType, id, data)
		if !ok {
			t.Skip()
		}
		evt, derr := cloudevents.Decode(raw)
		c, proj, gate := newFuzzAnalyticsConsumer()
		if err := c.HandleMessage(context.Background(), raw); err != nil {
			t.Fatalf("HandleMessage returned %v for %s id %q data %q", err, eventType, id, data)
		}
		if err := c.Handle(context.Background(), kafkago.Message{Topic: cloudevents.TopicLaborPerformanceAnalytics, Value: raw}); err != nil {
			t.Fatalf("Handle returned %v", err)
		}
		want := 0
		if derr == nil && isProjecting(evt.Type()) {
			var d analyticsData
			if len(evt.Data()) == 0 || json.Unmarshal(evt.Data(), &d) == nil {
				want = 1
			}
		}
		if got := len(proj.tasks) + len(proj.defined) + len(proj.revised); got != want {
			t.Fatalf("%d projection calls for %s data %q, want %d (the second delivery of the same id must be a no-op)", got, eventType, data, want)
		}
		if len(gate.seen) != want {
			t.Fatalf("%d event ids claimed for %s data %q, want %d (an ignored type or undecodable data must not be marked processed)", len(gate.seen), eventType, data, want)
		}
		checkAnalyticsFacts(t, proj, evt, want)
	})
}

func checkAnalyticsFacts(t *testing.T, proj *recordingProjection, evt interface{ ID() string }, want int) {
	t.Helper()
	if want == 0 {
		return
	}
	switch {
	case len(proj.defined) == 1:
		if a := proj.defined[0]; a.eventId != evt.ID() || a.fact.EffectiveFrom.IsZero() || a.fact.OccurredAt.IsZero() {
			t.Fatalf("defined fact %+v for event %q", a, evt.ID())
		}
	case len(proj.revised) == 1:
		if a := proj.revised[0]; a.eventId != evt.ID() || a.fact.EffectiveFrom.IsZero() || a.fact.OccurredAt.IsZero() {
			t.Fatalf("revised fact %+v for event %q", a, evt.ID())
		}
	case len(proj.tasks) == 1:
		if a := proj.tasks[0]; a.eventId != evt.ID() || a.fact.CompletedAt.IsZero() || a.fact.OccurredAt.IsZero() {
			t.Fatalf("task fact %+v for event %q", a, evt.ID())
		}
	default:
		t.Fatalf("projection calls %+v %+v %+v, want exactly one", proj.defined, proj.revised, proj.tasks)
	}
}

// FuzzConsumersAnalyticsRawMessage: any bytes never panic the projector and are always answered nil (an invalid
// CloudEvent is logged and skipped, never returned: the consumer has no DLQ and Run commits past it); a rejected
// message touches nothing.
func FuzzConsumersAnalyticsRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"specversion":"1.0","id":"x","source":"/s","type":"` + cloudevents.TypeTaskPerformanceRecorded + `","data":{"actual_seconds":3}}`))
	f.Add([]byte(`{"event_id":"e","event_type":"TaskPerformanceRecorded","occurred_at":"2026-01-01T00:00:00Z","data":{}}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		c, proj, gate := newFuzzAnalyticsConsumer()
		err := c.HandleMessage(context.Background(), raw)
		if err != nil {
			t.Fatalf("HandleMessage returned %v for raw %q, want nil", err, raw)
		}
		if _, derr := cloudevents.Decode(raw); derr != nil && len(proj.tasks)+len(proj.defined)+len(proj.revised)+len(gate.seen) != 0 {
			t.Fatalf("a rejected message reached the projection or claimed an id")
		}
	})
}

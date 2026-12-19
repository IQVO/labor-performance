package usecases_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/kafka"
	"github.com/claudioed/labor-performance/internal/domain/performance"
	"github.com/claudioed/labor-performance/internal/domain/shared"
)

// The wire half of the application-layer model test: every domain event the use cases publish is also run through the
// real integration and analytics encoders (nil writers, nothing is sent) and decoded back with cloudevents.Decode, so
// the model checks what a consumer would see on each topic: the CloudEvents type, subject, partition key, time and
// the nullable figures, one message per topic per published fact and none for a refused or redelivered command.

// propWireMsg is one decoded CloudEvent as it would leave on a topic.
type propWireMsg struct {
	topic, typ, subject, key, id string
	at                           time.Time
	data                         map[string]any
}

// propWireTap encodes and decodes what the publisher sees.
type propWireTap struct {
	encoders []kafka.Encoder
	msgs     []propWireMsg
	minted   int
}

func newPropWireTap() *propWireTap {
	w := &propWireTap{}
	newID := func() string {
		w.minted++
		return fmt.Sprintf("ce-%d", w.minted)
	}
	w.encoders = []kafka.Encoder{&kafka.IntegrationPublisher{NewID: newID}, &kafka.AnalyticsPublisher{NewID: newID}}
	return w
}

func (w *propWireTap) tee(ctx context.Context, evs []shared.DomainEvent) error {
	for _, enc := range w.encoders {
		encoded, err := enc.Encode(ctx, evs...)
		if err != nil {
			return err
		}
		for _, m := range encoded {
			ev, err := cloudevents.Decode(m.Value)
			if err != nil {
				return err
			}
			var data map[string]any
			if err := ev.DataAs(&data); err != nil {
				return err
			}
			w.msgs = append(w.msgs, propWireMsg{topic: m.Topic, typ: ev.Type(), subject: ev.Subject(), key: string(m.Key), id: ev.ID(), at: ev.Time(), data: data})
		}
	}
	return nil
}

// propWireWant is what the model predicts for one published fact.
type propWireWant struct {
	typ, subject           string
	integrationKey, anaKey string
	at                     time.Time
	nullable               map[string]bool // data field -> must be JSON null
}

// checkWire: exactly one integration and one analytics CloudEvent for the fact, carrying the predicted attributes,
// with ids never seen before.
func (h *propHarness) checkWire(t *rapid.T, before int, want propWireWant) {
	got := h.pub.wire.msgs[before:]
	if len(got) != 2 {
		t.Fatalf("one published fact put %d CloudEvents on the wire, want 2 (integration + analytics): %+v", len(got), got)
	}
	for i, topic := range []string{cloudevents.TopicLaborPerformanceEvents, cloudevents.TopicLaborPerformanceAnalytics} {
		m, key := got[i], []string{want.integrationKey, want.anaKey}[i]
		if m.topic != topic || m.typ != want.typ || m.subject != want.subject || m.key != key || !m.at.Equal(want.at) {
			t.Fatalf("CloudEvent on %s: %+v, want type %s subject %q key %q time %v", topic, m, want.typ, want.subject, key, want.at)
		}
		for field, null := range want.nullable {
			if v, present := m.data[field]; !present || (v == nil) != null {
				t.Fatalf("CloudEvent %s on %s: data %q = %v (present %v), want null %v", m.typ, topic, field, v, present, null)
			}
		}
		if h.ceIDs[m.id] {
			t.Fatalf("CloudEvent id %q minted twice", m.id)
		}
		h.ceIDs[m.id] = true
	}
}

// noWire: a refused or redelivered command put nothing on any topic.
func (h *propHarness) noWire(t *rapid.T, before int, what string) {
	if n := len(h.pub.wire.msgs) - before; n != 0 {
		t.Fatalf("%s put %d CloudEvents on the wire, want none", what, n)
	}
}

// propTrend and propCoaching are the documented scorecard signals, written out from the ADR rather than calling
// performance.ClassifyTrend / DetectCoachingFlag: fewer than 3 scored recent tasks or a missing mean is
// INSUFFICIENT_DATA; otherwise a recent mean at least 5 points above the baseline is IMPROVING, at least 5 below is
// DECLINING, anything between is STABLE. The coaching flag is raised when the 3 most recent scored tasks are all
// below 85.
func propTrend(recent, baseline *float64, scored int) performance.TrendDirection {
	if recent == nil || baseline == nil || scored < 3 {
		return performance.TrendInsufficientData
	}
	if d := *recent - *baseline; d >= 5 {
		return performance.TrendImproving
	} else if d <= -5 {
		return performance.TrendDeclining
	}
	return performance.TrendStable
}

func propCoaching(scoredOldestFirst []float64) bool {
	n := len(scoredOldestFirst)
	return n >= 3 && scoredOldestFirst[n-1] < 85 && scoredOldestFirst[n-2] < 85 && scoredOldestFirst[n-3] < 85
}

// propCoverage counts what a run exercised (Hughes: test your generators). A nil *propCoverage counts nothing.
type propCoverage struct{ seen map[string]int }

func (c *propCoverage) hit(name string) {
	if c != nil {
		c.seen[name]++
	}
}

// TestLaborStandardsAndScoringFollowTheModelPropCoverage: across three default-size runs (pooled, so a rare deep
// outcome is not left to one run's luck) the generators reach every definition outcome (each refusal kind, a first
// definition and a revision), every recording outcome (scored, unscored, a team lift, the unit's own standard and
// the task-type fallback, a redelivery, a missing task id, a measured, a capped and an out-of-order idle gap) and
// every scorecard signal (each trend and a raised coaching flag).
func TestLaborStandardsAndScoringFollowTheModelPropCoverage(t *testing.T) {
	cov := &propCoverage{seen: map[string]int{}}
	for range 3 {
		runLaborModel(t, cov)
	}
	var missing []string
	for _, name := range []string{
		"define:defined", "define:revised", "define:refused:expected", "define:refused:travel-negative",
		"define:refused:travel-exceeds", "define:refused:lift-not-case", "define:refused:lift-threshold",
		"define:refused:lift-seconds", "record:scored", "record:unscored", "record:team-lift", "record:unit-standard",
		"record:unit-fallback", "record:redelivery", "record:no-task", "idle:measured", "idle:capped", "idle:out-of-order",
		"trend:" + string(performance.TrendImproving), "trend:" + string(performance.TrendDeclining),
		"trend:" + string(performance.TrendStable), "trend:" + string(performance.TrendInsufficientData), "coaching:raised",
	} {
		if cov.seen[name] == 0 {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		keys := make([]string, 0, len(cov.seen))
		for k := range cov.seen {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		t.Fatalf("never reached %v; reached %v", missing, keys)
	}
}

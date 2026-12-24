//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	inboundkafka "github.com/claudioed/labor-performance/internal/adapters/inbound/kafka"
	"github.com/claudioed/labor-performance/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/events"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/memory"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/system"
	"github.com/claudioed/labor-performance/internal/analytics/report"
	"github.com/claudioed/labor-performance/internal/application/usecases"
	"github.com/claudioed/labor-performance/internal/domain/shared"
)

// A consumer group that joins while its topic does not exist yet must pick
// the topic up once it appears, without a restart (ADR 0041). Each consumer
// of this repo (the OLTP Consumer on warehouse.fulfillment.events and the
// AnalyticsConsumer on the analytics topic) starts BEFORE its topic exists;
// the topic and one valid event appear afterwards; the effect must land.
//
// The broker here has topic auto-creation DISABLED and the group coordinator
// is bootstrapped BEFORE the consumer starts. Both matter:
//
//   - On an auto-creating broker the consumer's own offset/metadata round
//     trips create the topic, so the missing-topic window never exists.
//   - On a fresh cluster the FIRST group join fails for several seconds with
//     "Group Coordinator Not Available" while the internal offsets topic
//     bootstraps; a topic appearing inside that window beats the first
//     SUCCESSFUL join and masks the defect. Bootstrapping the coordinator
//     with a throwaway group makes the consumer's join succeed immediately,
//     while its topic is still missing: kafka-go's leader then assigns no
//     partitions and, with WatchPartitionChanges off, nothing rebalances when
//     the topic comes into being.

// startBrokerNoAutoCreate starts a broker private to the calling test with
// auto.create.topics.enable=false and a bootstrapped group coordinator.
func startBrokerNoAutoCreate(ctx context.Context, t *testing.T) []string {
	t.Helper()
	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1",
		tckafka.WithClusterID(fmt.Sprintf("labor-topic-wait-itest-%d", time.Now().UnixNano())),
		testcontainers.WithEnv(map[string]string{"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}),
	)
	if err != nil {
		t.Fatalf("start Kafka container: %v", err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Errorf("terminate Kafka container: %v", err)
		}
	})
	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("resolve Kafka brokers: %v", err)
	}
	bootstrapGroupCoordinator(ctx, t, brokers)
	return brokers
}

// bootstrapGroupCoordinator joins a throwaway group on a throwaway topic and
// commits one offset, so the cluster's group coordinator is fully up before
// the consumer under test starts (see the file comment).
func bootstrapGroupCoordinator(ctx context.Context, t *testing.T, brokers []string) {
	t.Helper()
	topic := fmt.Sprintf("bootstrap.itest-%d", time.Now().UnixNano())
	createTopicAndWaitForLeader(t, ctx, brokers[0], topic)
	publishOne(ctx, t, brokers, topic, []byte("bootstrap"))
	r := kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic + "-group", StartOffset: kafkago.FirstOffset})
	defer func() { _ = r.Close() }()
	m, err := r.FetchMessage(ctx)
	if err != nil {
		t.Fatalf("bootstrap reader: %v", err)
	}
	if err := r.CommitMessages(ctx, m); err != nil {
		t.Fatalf("bootstrap commit: %v", err)
	}
}

func publishOne(ctx context.Context, t *testing.T, brokers []string, topic string, value []byte) {
	t.Helper()
	w := &kafkago.Writer{RequiredAcks: kafkago.RequireOne, Addr: kafkago.TCP(brokers...), Topic: topic}
	defer func() { _ = w.Close() }()
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		if err = w.WriteMessages(ctx, kafkago.Message{Key: []byte("k"), Value: value, Headers: []kafkago.Header{cloudevents.ContentTypeHeader()}}); err == nil {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("publish to %s: %v", topic, err)
}

// lateTopicRun starts run against a topic that does not exist, leaves it
// alone for 3 s (the join succeeds and assigns nothing), then creates the
// topic and publishes one event. It returns once the event is on the topic;
// the caller then asserts the consumer's effect.
func lateTopicRun(ctx context.Context, t *testing.T, brokers []string, topic string, run func(context.Context) error, closeFn func() error, value []byte) {
	t.Helper()
	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- run(runCtx) }()
	t.Cleanup(func() {
		stop()
		select {
		case <-runDone:
		case <-time.After(15 * time.Second):
			t.Error("consumer did not stop after cancellation")
		}
		_ = closeFn()
	})
	time.Sleep(3 * time.Second)
	createTopicAndWaitForLeader(t, ctx, brokers[0], topic) // the topic did NOT exist until now
	publishOne(ctx, t, brokers, topic, value)
}

func eventually(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not reached within %s", what, within)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestConsumerPicksUpTopicCreatedAfterStart is the red-first evidence for
// the OLTP consumer (warehouse.fulfillment.events, ADR 0041).
func TestConsumerPicksUpTopicCreatedAfterStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	brokers := startBrokerNoAutoCreate(ctx, t)

	performances := memory.NewPerformanceRepo()
	record := &usecases.RecordTaskPerformance{
		Performances: performances,
		Standards:    memory.NewStandardRepo(),
		Processed:    memory.NewProcessedEventRepo(),
		Events:       events.NewLogPublisher(nil),
		Clock:        system.Clock{},
	}
	topic := fmt.Sprintf("labor-fulfillment-late-%d", time.Now().UnixNano())
	consumer := inboundkafka.NewConsumerForTopic(brokers, topic+"-group", topic, record, nil)
	assoc := fmt.Sprintf("late-assoc-%d", time.Now().UnixNano())
	value := mustTaskCompletedCloudEvent(t, "evt-late-1", map[string]any{
		"task_id": "late-task-1", "station_id": "station-1", "work_unit_id": "wu-1",
		"associate_id": assoc, "duration_seconds": 52, "task_type": "PICK",
	})
	lateTopicRun(ctx, t, brokers, topic, consumer.Run, consumer.Close, value)
	eventually(t, 60*time.Second, "the consumer picked the topic up after it appeared", func() bool {
		ok, err := performances.ExistsByAssociateID(ctx, shared.AssociateId(assoc))
		return err == nil && ok
	})
}

// lateProjection records that ApplyTaskPerformanceRecorded ran; every other
// method is the embedded nil interface (the test publishes only that event).
type lateProjection struct {
	report.ProjectionStore
	seen atomic.Bool
}

func (p *lateProjection) ApplyTaskPerformanceRecorded(context.Context, string, report.TaskPerformanceFact) error {
	p.seen.Store(true)
	return nil
}

type lateProcessed struct{}

func (lateProcessed) MarkProcessed(context.Context, string) (bool, error) { return true, nil }

// TestAnalyticsConsumerPicksUpTopicCreatedAfterStart is the red-first
// evidence for the analytics consumer (ADR 0041).
func TestAnalyticsConsumerPicksUpTopicCreatedAfterStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	brokers := startBrokerNoAutoCreate(ctx, t)

	topic := fmt.Sprintf("labor-analytics-late-%d", time.Now().UnixNano())
	proj := &lateProjection{}
	consumer := inboundkafka.NewAnalyticsConsumerForTopic(brokers, topic+"-group", topic, proj, lateProcessed{}, nil, nil)
	lateTopicRun(ctx, t, brokers, topic, consumer.Run, consumer.Close, taskPerformanceRecordedJSON(t, "evt-late-2"))
	eventually(t, 60*time.Second, "the analytics consumer picked the topic up after it appeared", proj.seen.Load)
}

func taskPerformanceRecordedJSON(t *testing.T, id string) []byte {
	t.Helper()
	completedAt := time.Now().UTC().Truncate(time.Hour)
	e := ce.New(cloudevents.SpecVersion)
	e.SetID(id)
	e.SetSource("/warehouse/labor-performance")
	e.SetType(cloudevents.TypeTaskPerformanceRecorded)
	e.SetSubject("assoc-1")
	e.SetTime(completedAt)
	e.SetDataSchema("urn:warehouse:labor-performance:analytics:TaskPerformanceRecorded:v1")
	if err := e.SetData(cloudevents.DataContentType, map[string]any{
		"task_id": "task-1", "associate_id": "assoc-1", "task_type": "PICK",
		"efficiency_pct": 90.0, "actual_seconds": 50, "completed_at": completedAt,
	}); err != nil {
		t.Fatalf("set data: %v", err)
	}
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal cloudevent: %v", err)
	}
	return body
}

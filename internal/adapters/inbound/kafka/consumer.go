// Package kafka is the inbound Kafka adapter: it consumes
// warehouse.fulfillment.events (the shared, fan-out topic
// wes-work-planning already consumes) and feeds TaskCompleted into the
// existing RecordTaskPerformance use case, including the task's own type
// (as of fulfillment-execution's ADR-0023) so per-task-type utilization
// buckets correctly instead of collapsing into "unclassified". Every
// other event type on that topic is silently skipped — mirroring
// wes-work-planning's own consumer's skip-unrecognized-event-type
// behavior — since this is a shared topic by convention even though
// fulfillment-execution publishes no other event type to it today.
//
// As of ADR 0021 every message is a CloudEvents 1.0 event in structured
// content mode, decoded and validated by cloudevents.Decode. Dispatch is
// on the FULL `type` string (cloudevents.TypeFulfillmentTaskCompleted);
// any other type is ignored. A message that is not a valid CloudEvent
// (including the retired flat envelope) is a deterministic poison message:
// it goes straight to the dead-letter topic without retries, and the
// offset is committed.
//
// As of ADR-0017 (Phase 2 resilience, mirroring order-management's
// RepromiseConsumer / ADR-0025 exactly), a message whose
// handleFulfillmentEvent call fails is retried in-process, with jittered
// exponential backoff, up to maxHandlerAttempts total attempts before
// being dead-lettered to topic+dlqTopicSuffix with the raw payload and
// error context — see handleMessage/handleWithRetry/dlqPublish below.
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/claudioed/labor-performance/internal/application/errdesc"

	"github.com/cenkalti/backoff/v4"
	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/labor-performance/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/labor-performance/internal/adapters/kafka/otelkafka"
	"github.com/claudioed/labor-performance/internal/adapters/safeerr"
	"github.com/claudioed/labor-performance/internal/application/usecases"
	"github.com/claudioed/labor-performance/internal/domain/shared"
)

// dlqTopicSuffix names the dead-letter topic this consumer publishes a
// poison message to, relative to its OWN source topic (never a fixed
// constant): NewConsumerForTopic's isolated test topics each get their
// own matching "<topic>.dlq", mirroring order-management's
// RepromiseConsumer (ADR-0025) exactly.
const dlqTopicSuffix = ".dlq"

// maxHandlerAttempts bounds handleFulfillmentEvent's in-process retry
// before a message is dead-lettered: 1 initial attempt plus up to 2
// retries, matching the fleet plan's "up to 3" bound.
const maxHandlerAttempts = 3

const (
	retryInitialInterval = 100 * time.Millisecond
	retryMaxInterval     = 2 * time.Second
)

// taskCompletedData is fulfillment-execution's TaskCompleted payload, as
// verified against fulfillment-execution's actual publisher
// (internal/adapters/outbound/kafka/publisher.go's TaskCompletedData
// struct). AssociateId, DurationSeconds, and TaskType are marked
// `omitempty` on that struct's OWN JSON tags, so an older
// fulfillment-execution payload that predates one of those enrichments
// simply omits it from the wire — this struct's zero values ("" / 0)
// already degrade gracefully to exactly the "unmeasurable"/"no
// occupant"/"unclassified" cases CLAUDE.md's aggregate invariants
// require, so no special-casing is needed here beyond ordinary Go
// zero-value JSON unmarshaling. TaskType went from a real, documented
// wire gap (see shared.ParseTaskTypeLenient's doc comment, and
// fulfillment-execution's ADR-0023) to actually present on the wire as
// of that ADR; ParseTaskTypeLenient itself is unchanged and still
// degrades an unrecognized/absent value to "" (unclassified) exactly as
// before — this consumer now simply has something real to hand it most
// of the time instead of a hardcoded "".
type taskCompletedData struct {
	TaskId          string `json:"task_id"`
	StationId       string `json:"station_id"`
	WorkUnitId      string `json:"work_unit_id"`
	AssociateId     string `json:"associate_id"`
	DurationSeconds int64  `json:"duration_seconds"`
	TaskType        string `json:"task_type"`
	// HandlingUnit and WeightG are the OPTIONAL, additive handling-unit
	// resolution inputs of ADR 0035. fulfillment-execution's TaskCompleted
	// v1 does not carry them today (its data holds neither a handling unit
	// nor a case weight), so on every payload published so far they are
	// absent and the completion is scored against the task-type-only
	// standard exactly as before. They are kept raw and parsed leniently
	// (see handlingFrom): a malformed optional field must degrade to
	// "absent", never fail the decode and dead-letter a real completion.
	HandlingUnit json.RawMessage `json:"handling_unit,omitempty"`
	WeightG      json.RawMessage `json:"weight_g,omitempty"`
}

// Consumer consumes warehouse.fulfillment.events, feeding TaskCompleted
// into the existing RecordTaskPerformance use case.
type Consumer struct {
	// reader, when set, is used as-is; nil means Run builds the real
	// reader after the topic wait (ADR 0041).
	reader                *kafkago.Reader
	lazy                  lazyReader // builds the real reader after the wait
	wait                  topicWait  // ADR 0041: no group join before the topic exists
	recordTaskPerformance *usecases.RecordTaskPerformance
	logger                *slog.Logger
	// dlqWriter publishes a poison message (ADR-0017 §DLQ) to
	// topic+dlqTopicSuffix after maxHandlerAttempts in-process retries
	// of handleFulfillmentEvent all fail. nil in the zero-value struct
	// existing unit tests build directly (they call
	// handleFulfillmentEvent directly and never reach handleMessage's
	// DLQ path) — dlqPublish itself guards against a nil writer so
	// those tests keep compiling and passing unchanged.
	dlqWriter *kafkago.Writer
}

// NewConsumer constructs a Consumer reading TopicFulfillmentEvents on
// brokers under groupID.
func NewConsumer(brokers []string, groupID string, recordTaskPerformance *usecases.RecordTaskPerformance, logger *slog.Logger) *Consumer {
	return NewConsumerForTopic(brokers, groupID, cloudevents.TopicFulfillmentEvents, recordTaskPerformance, logger)
}

// NewConsumerForTopic constructs a Consumer reading topic on brokers under
// groupID. It supports isolated integration topics while NewConsumer retains
// the production fulfillment-events topic. The dead-letter topic is always
// derived as topic+dlqTopicSuffix, so an isolated test topic gets its own
// isolated DLQ topic for free. Nothing dials Kafka and no group joins here:
// the reader is built by Run once the topic exists (ADR 0041).
func NewConsumerForTopic(brokers []string, groupID, topic string, recordTaskPerformance *usecases.RecordTaskPerformance, logger *slog.Logger) *Consumer {
	return &Consumer{
		lazy: lazyReader{cfg: kafkago.ReaderConfig{
			Brokers: brokers,
			GroupID: groupID,
			Topic:   topic,
		}},
		wait:                  newTopicWait(brokers, topic, logger),
		recordTaskPerformance: recordTaskPerformance,
		logger:                logger,
		dlqWriter: &kafkago.Writer{
			Addr:  kafkago.TCP(brokers...),
			Topic: topic + dlqTopicSuffix,
			// The fleet auto-creates every topic on first write (warehouse-infra
			// kafka.tf); without this a missing "<topic>.dlq" fails the DLQ
			// publish with "Unknown Topic Or Partition" and stops the consumer.
			AllowAutoTopicCreation: true,
			// BatchTimeout: a DLQ write is a synchronous single message; with
			// kafka-go's 1s default the writer holds every write for a full second
			// waiting to fill a batch, capping dead-lettering at ~1 msg/s/partition
			// (observed live: a backlog of legacy messages took hours to drain while
			// the consumer processed nothing else).
			BatchTimeout: dlqBatchTimeout,
			// RequiredAcks + Balancer align this writer with every outbound
			// Kafka writer in the fleet (see outbound/kafka's
			// syncWriterRequiredAcks/Hash doc comments and ADR-0018): kafka-go's
			// RequireNone default would report a DLQ write successful before the
			// broker actually stored it, silently losing the one copy of a
			// message that already failed every in-process retry. Hash keeps
			// every dead-lettered message for a given Kafka key on the same DLQ
			// partition, so a human replaying the topic sees one key's failures
			// in original order rather than interleaved across partitions.
			RequiredAcks: dlqRequiredAcks,
			Balancer:     &kafkago.Hash{},
		},
	}
}

// activeReader returns the reader in use: the injected one, else the one Run
// built (nil before Run).
func (c *Consumer) activeReader() *kafkago.Reader {
	if c.reader != nil {
		return c.reader
	}
	return c.lazy.get()
}

// Close releases the underlying Kafka reader (the injected one, or the one
// Run built; none before Run is a no-op) and, if configured, the DLQ writer.
func (c *Consumer) Close() error {
	var readerErr error
	if r := c.activeReader(); r != nil {
		readerErr = r.Close()
	}
	if c.dlqWriter == nil {
		return readerErr
	}
	return errors.Join(readerErr, c.dlqWriter.Close())
}

// Run first waits for the topic to exist (ADR 0041) and only then builds the
// reader and joins the group; a cancellation during the wait is a clean stop.
// It then consumes the topic until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	if err := c.wait.await(ctx); err != nil {
		if ctx.Err() != nil {
			return nil // stopped while waiting for the topic: a clean stop
		}
		return err
	}
	reader := c.reader
	if reader == nil {
		reader = c.lazy.open()
	}
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}

		if err := c.handleMessage(ctx, msg); err != nil {
			// A commit/DLQ write interrupted by shutdown is not a
			// failure: the uncommitted offset is simply redelivered
			// to the next consumer, and the handler is idempotent on
			// the CloudEvents id.
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// handleMessage processes one fetched message inside a
// "kafka.consume <topic>" span whose parent is the producing service's
// publish span, recovered from the message's W3C trace-context headers.
// A message that fails CloudEvents validation is dead-lettered once (no
// retries: the failure is deterministic) and committed past.
//
// A handleFulfillmentEvent failure (ADR-0017 §DLQ, mirroring
// order-management's RepromiseConsumer/ADR-0025 exactly) is retried
// in-process, with jittered exponential backoff, up to
// maxHandlerAttempts total attempts — a transient blip (a momentary
// Postgres hiccup, a lost connection) heals itself without ever
// reaching the DLQ. Only once ALL attempts are exhausted does the
// message go to the dead-letter topic (topic+dlqTopicSuffix) with the
// raw payload and the last error's context, and the offset is committed
// anyway — one poison message must never block every task behind it on
// this partition. A commit failure, or a DLQ publish failure, is the
// only thing that still aborts the consume loop. A handler failure that
// only the cancellation of ctx caused (pod shutdown mid-handle) is NOT
// poison: ctx.Err() is returned without dead-lettering or committing.
func (c *Consumer) handleMessage(ctx context.Context, msg kafkago.Message) error {
	topic := c.activeReader().Config().Topic

	msgCtx, span := otelkafka.StartConsumeSpan(otelkafka.Extract(ctx, &msg), topic,
		semconv.MessagingKafkaOffset(int(msg.Offset)),
		semconv.MessagingDestinationPartitionID(strconv.Itoa(msg.Partition)),
	)
	defer span.End()

	evt, err := cloudevents.Decode(msg.Value)
	if err != nil {
		// Not a valid CloudEvents 1.0 event (legacy flat envelope, bad
		// JSON, missing required attribute): deterministic, so never
		// retried — dead-lettered once and committed past (ADR 0021).
		recordSpanError(span, err)
		c.log(msgCtx, "invalid cloudevent, sending to dead-letter topic",
			"topic", topic, "partition", msg.Partition, "offset", msg.Offset, "dlq_topic", topic+dlqTopicSuffix, "error", errdesc.Safe(err))
		if dlqErr := c.dlqPublish(msgCtx, msg, err); dlqErr != nil {
			return fmt.Errorf("kafka: publish to dead-letter topic: %w", dlqErr)
		}
		return c.commit(ctx, msg)
	}

	span.SetAttributes(
		attribute.String("messaging.message.id", evt.ID()),
		attribute.String("cloudevents.event_type", evt.Type()),
		attribute.String("cloudevents.event_source", evt.Source()),
	)

	handleErr := c.handleWithRetry(msgCtx, evt)
	if handleErr == nil {
		return c.commit(ctx, msg)
	}
	if ctx.Err() != nil {
		// Shutting down: never dead-letter a message only cancellation
		// interrupted. The offset stays uncommitted, so it is redelivered
		// and the processed-events claim absorbs the replay.
		return ctx.Err()
	}

	recordSpanError(span, handleErr)
	c.log(msgCtx, "exhausted retries, sending to dead-letter topic",
		"topic", topic, "dlq_topic", topic+dlqTopicSuffix,
		"id", evt.ID(), "type", evt.Type(), "attempts", maxHandlerAttempts, "error", safeerr.Describe(handleErr))
	if dlqErr := c.dlqPublish(msgCtx, msg, handleErr); dlqErr != nil {
		return fmt.Errorf("kafka: publish to dead-letter topic: %w", dlqErr)
	}
	return c.commit(ctx, msg)
}

// handleWithRetry retries handleFulfillmentEvent up to maxHandlerAttempts
// times with jittered exponential backoff (ADR-0017 §DLQ), bounded by
// ctx's own deadline/cancellation.
func (c *Consumer) handleWithRetry(ctx context.Context, evt ce.Event) error {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(retryInitialInterval),
		backoff.WithMaxInterval(retryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxHandlerAttempts-1), ctx)

	return backoff.Retry(func() error {
		return c.handleFulfillmentEvent(ctx, evt)
	}, bounded)
}

// dlqPublish writes the raw, unmodified message payload plus error
// context (as headers, so the raw body stays byte-identical for a
// manual replay tool) to the dead-letter topic. A nil dlqWriter (the
// zero-value Consumer several unit tests construct directly, which
// never exercises this path) is a documented no-op rather than a
// nil-pointer panic.
func (c *Consumer) dlqPublish(ctx context.Context, msg kafkago.Message, cause error) error {
	if c.dlqWriter == nil {
		return nil
	}
	headers := append([]kafkago.Header{}, msg.Headers...)
	headers = append(headers,
		kafkago.Header{Key: "x-dlq-source-topic", Value: []byte(c.activeReader().Config().Topic)},
		kafkago.Header{Key: "x-dlq-error", Value: []byte(safeerr.Describe(cause))},
		kafkago.Header{Key: "x-dlq-failed-at", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
	)
	// The dead-letter write is a published message too: its own producer span
	// under the failed consume span, whose context replaces the original one.
	ctx, span := otelkafka.StartPublishSpan(ctx, c.activeReader().Config().Topic+dlqTopicSuffix)
	defer span.End()
	otelkafka.Inject(ctx, &headers)

	if err := writeDLQ(ctx, c.dlqWriter, kafkago.Message{
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: headers,
	}); err != nil {
		recordSpanError(span, err)
		return err
	}
	return nil
}

// commit acknowledges msg so it is never redelivered. Only a commit
// failure itself aborts the consume loop.
func (c *Consumer) commit(ctx context.Context, msg kafkago.Message) error {
	return c.activeReader().CommitMessages(ctx, msg)
}

// handleFulfillmentEvent filters on the full CloudEvents type
// com.warehouse.wes.fulfillment-execution.task.TaskCompleted and feeds it
// into the existing RecordTaskPerformance use case, deduping on the
// CloudEvents `id` and taking the completion instant from `time`. Every
// other event type on this shared topic is silently skipped, not an error.
func (c *Consumer) handleFulfillmentEvent(ctx context.Context, evt ce.Event) error {
	if evt.Type() != cloudevents.TypeFulfillmentTaskCompleted {
		return nil
	}

	var data taskCompletedData
	if err := evt.DataAs(&data); err != nil {
		// Never wrap err: it embeds the whole payload, associate id included.
		return safeerr.Data[taskCompletedData](evt.Data())
	}

	// TaskType now arrives on the wire as of fulfillment-execution's
	// ADR-0023 (this service's own gap was tracked in ADR-0014, since
	// closed). ParseTaskTypeLenient handles every case identically to
	// before: a recognized PICK/PACK/SLAM passes through, and an
	// unrecognized value (e.g. REBIN, which this service does not model
	// as an engineered-labor-standard task type) or an absent field
	// (an older fulfillment-execution payload, or the lookup-miss
	// degrade case that ADR documents) both still resolve to ""
	// (unclassified) — never a reason to reject a real completion.
	_, err := c.recordTaskPerformance.Execute(ctx, usecases.RecordTaskPerformanceRequest{
		KafkaEventId:  evt.ID(),
		TaskId:        data.TaskId,
		AssociateId:   shared.AssociateId(data.AssociateId),
		TaskType:      shared.ParseTaskTypeLenient(data.TaskType),
		HandlingUnit:  handlingUnitFrom(data.HandlingUnit),
		WeightG:       weightGFrom(data.WeightG),
		ActualSeconds: data.DurationSeconds,
		CompletedAt:   evt.Time(),
	})
	return err
}

// recordSpanError marks span as failed without changing any control flow.
func recordSpanError(span trace.Span, err error) {
	text := safeerr.Describe(err)
	span.RecordError(errors.New(text))
	span.SetStatus(codes.Error, text)
}

// log emits a structured record through the configured logger, carrying
// the consume span's trace_id/span_id via ctx. A nil logger silences
// output, as the tests rely on.
func (c *Consumer) log(ctx context.Context, msg string, args ...any) {
	if c.logger != nil {
		c.logger.WarnContext(ctx, msg, sanitizeArgs(args)...)
	}
}

// dlqTopicReadyAttempts / dlqTopicReadyBackoff bound how long a DLQ publish
// waits for an auto-created "<topic>.dlq" to become writable.
const (
	dlqTopicReadyAttempts = 40
	dlqTopicReadyBackoff  = 250 * time.Millisecond
)

// dlqMessageWriter is the slice of *kafkago.Writer writeDLQ needs.
type dlqMessageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
}

// writeDLQ publishes msg to the dead-letter topic, retrying (bounded) while
// the topic is still being auto-created. AllowAutoTopicCreation alone is not
// enough: the first write races partition leader election and the broker
// answers UnknownTopicOrPartition / LeaderNotAvailable for a few hundred
// milliseconds. Any other error -- or exhausting the budget -- is returned,
// so the caller still refuses to commit the offset (no message loss).
func writeDLQ(ctx context.Context, w dlqMessageWriter, msg kafkago.Message) error {
	var err error
	for attempt := 0; attempt < dlqTopicReadyAttempts; attempt++ {
		if err = w.WriteMessages(ctx, msg); err == nil || !isTopicNotReady(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(dlqTopicReadyBackoff):
		}
	}
	return err
}

// isTopicNotReady reports whether err only means the (auto-created) topic
// has no leader yet.
func isTopicNotReady(err error) bool {
	var werrs kafkago.WriteErrors
	if errors.As(err, &werrs) {
		for _, e := range werrs {
			if e != nil && !isTopicNotReady(e) {
				return false
			}
		}
		return werrs.Count() > 0
	}
	return errors.Is(err, kafkago.UnknownTopicOrPartition) || errors.Is(err, kafkago.LeaderNotAvailable)
}

// dlqBatchTimeout flushes a dead-letter write almost immediately.
const dlqBatchTimeout = 10 * time.Millisecond

// dlqRequiredAcks makes the DLQ write wait for the broker's
// acknowledgement, matching every outbound Kafka writer in this fleet
// (see internal/adapters/outbound/kafka's syncWriterRequiredAcks).
const dlqRequiredAcks = kafkago.RequireAll

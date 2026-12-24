---
id: 0041-consumers-wait-for-their-topic-before-joining
slug: /adr/0041-consumers-wait-for-their-topic-before-joining
title: "41. Both Kafka consumers wait for their topic before joining their group"
sidebar_label: "41. Consumers wait for their topic"
description: "ADR 0041 — kafka-go joins the consumer group inside NewReader; a topic missing at that moment gets an empty assignment and is never picked up. Both consumers (cmd/labor on warehouse.fulfillment.events, cmd/labor-projector on warehouse.labor-performance.analytics) now poll topic metadata until their topic exists, then build their reader, with no upper bound, a clean cancel and no topic creation. /readyz is unchanged."
---

# 41. Both Kafka consumers wait for their topic before joining their group

## Status

**Accepted** (2026-12-13). Changes no contract: the topics, the groups, the CloudEvents envelope
([ADR 0021](./0021-cloudevents-mandatory-event-envelope.md)), the DLQ and graceful shutdown
([ADR 0017](./0017-kafka-dlq-and-graceful-shutdown.md)) and the environment contract are as they were. It refines
decision 5 of [ADR 0034](./0034-postgres-and-kafka-are-the-only-runtime.md) (readiness checks the broker, not the
topics), which stays true. No earlier ADR in this repository recorded the limit below, so there is no status note on an
older record.

## Context

This repository has two Kafka group consumers, in two binaries:

| Consumer | Binary | Topic | Group |
|---|---|---|---|
| `Consumer` (OLTP write path) | `cmd/labor` | `warehouse.fulfillment.events` | `KAFKA_CONSUMER_GROUP` |
| `AnalyticsConsumer` (read model) | `cmd/labor-projector` | `warehouse.labor-performance.analytics` | `labor-performance-analytics` (constant) |

Both topics are created by their producer's first write (fleet convention: the writer creates it, this service never
does). On a fresh cluster either consumer can therefore start before its topic exists.

Verified for this decision on kafka-go v0.4.51 and `confluentinc/confluent-local:7.6.1` with
`auto.create.topics.enable=false`:

- `kafkago.NewReader` starts the consumer group join at **construction**, not at the first fetch.
- kafka-go's group leader tolerates a missing topic and returns a generation with **empty assignments**.
- `WatchPartitionChanges` is off by default (and on both readers), so nothing triggers a rebalance when the topic later
  appears: the heartbeat keeps the empty generation alive and the consumer stays silent until the process restarts.
  Scorecards or the report never move although the topic fills up.

## Red-first evidence

`TestConsumerPicksUpTopicCreatedAfterStart` and `TestAnalyticsConsumerPicksUpTopicCreatedAfterStart`
(`internal/adapters/inbound/kafka/topic_wait_integration_test.go`) reproduce it on unmodified `develop`: the consumer
starts before its topic exists, the topic is created and one valid event published 3 s later, and the consumer never
picks it up:

```text
--- FAIL: TestConsumerPicksUpTopicCreatedAfterStart (93.91s)
    topic_wait_integration_test.go:162: the consumer picked the topic up after it appeared: not reached within 1m0s
--- FAIL: TestAnalyticsConsumerPicksUpTopicCreatedAfterStart (123.56s)
    topic_wait_integration_test.go:195: the analytics consumer picked the topic up after it appeared: not reached within 1m0s
```

Two near-misses hide the defect on other setups:

- On a broker with `auto.create.topics.enable=true` the consumer's own offset/metadata round trips create the topic, so
  the missing-topic window never exists.
- On a fresh cluster the FIRST group join fails for several seconds with `Group Coordinator Not Available` while the
  internal offsets topic bootstraps; a topic appearing inside that window beats the first successful join. The tests
  therefore bootstrap the group coordinator with a throwaway group first.

## Decision

1. `Consumer.Run` and `AnalyticsConsumer.Run` wait before the group joins: a `topicWait` polls the broker metadata
   (`kafkago.Client.Metadata` with the explicit topic) until the topic exists with a leader.
2. The reader is built **after** the wait (`lazyReader`), once. The constructors no longer call `kafkago.NewReader`;
   each keeps its own reader config inline (`FirstOffset` stays on the analytics reader). A reader injected on the
   struct (unit tests) is used as-is. `Close` before `Run`, or during the wait, releases nothing and returns nil
   (the DLQ writer is still closed).
3. Wait semantics: capped exponential backoff (250 ms doubling to 5 s), **no upper bound**, one INFO log per ~10 s naming
   the missing topic, and a cancelled context ends the wait; `Run` then returns `nil` like every other clean stop. A
   probe error (broker down at boot) is retried exactly like a missing topic.
4. Topics stay **out of `/readyz`** ([ADR 0034](./0034-postgres-and-kafka-are-the-only-runtime.md), decision 5). The
   wait lives in the consumer startup path only.
5. The probe never creates a topic. Each poll uses a FRESH `kafkago.Transport` (a shared transport serves metadata from
   its cached cluster layout and keeps answering "does not exist" after the topic appeared); the transport's cache is
   populated only by its own all-topics discovery request, so the probe observes the cluster without creating anything.
6. No new environment variable, no chart change, no contract change.

## Consequences

- A fresh cluster converges on its own: the first event creates the topic, the wait ends, the group joins (analytics:
  from the earliest offset, unchanged) and the work flows. No pod restart.
- A Kafka outage at boot no longer ends `cmd/labor` or `cmd/labor-projector` with dial errors: the wait retries (logging
  at most every ~10 s) while `/readyz` reports the broker down. A broker going away AFTER a successful boot is
  unchanged: the reader's error still returns from `Run`.
- The same gap exists on every other kafka-go group consumer in the fleet; each repository carries its own local copy of
  this wait (no shared module).

## Out of scope

- Any `/readyz` change (rejected: ADR 0034, decision 5).
- kafka-go's `WatchPartitionChanges` as the alternative: it triggers rebalances for every partition event, a broader
  behavioural change than waiting once at startup, and it was not verified against this defect.
- Topic creation by the service.

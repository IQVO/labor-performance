---
id: 0042-fleet-observability-standard-v2
slug: /adr/0042-fleet-observability-standard-v2
title: "42. Fleet observability standard v2, with no employee data in telemetry"
sidebar_label: "42. Observability standard v2"
description: "ADR 0042 — one HTTP observability chain for every listener, otelpgx on every pool, a producer span per published Kafka message, one span per MCP tool call and A2A skill, and no associate id in logs, spans or the x-dlq-error header."
---

# 42. Fleet observability standard v2, with no employee data in telemetry

## Status

**Accepted** (2026-12-25). Extends [ADR 0008](./0008-standard-metrics-convention.md). No API or event contract,
schema, migration or auth change.

## Context

Traces and metrics existed, with gaps: queries were invisible, the outbox relay recorded one span per send without
continuing the stored trace, dead-letter writes had none, and MCP, A2A and projector listeners had no request log.
This context holds employee data, and several paths copied associate ids into telemetry: raw URL paths on spans and
404 log lines, the CloudEvents subject on consume spans, the Kafka key in the attempt-cap log, and decode errors
that embed the whole payload.

## Decision

1. `internal/adapters/httpobs` is the only HTTP chain: RequestID, otelchi, request metrics, request log, Recoverer.
   `/healthz` and `/readyz` are excluded. Spans and logs carry the route pattern, or `unmatched`, never the path.
2. Every `pgxpool` uses `otelpgx` (statement text, no argument values) and reports pool statistics.
3. The relay starts one producer span per message under the context stored in the outbox row and sends that span's
   context. Dead-letter writes do the same under the failed consume span.
4. Every MCP tool call, including one the SDK refuses, and every A2A skill has one span. Client-chosen names are
   replaced by `unknown`; error statuses are fixed text.
5. `internal/adapters/safeerr` describes errors for logs, spans and `x-dlq-error` without quoting input: decode
   failures name the field, type or offset; Postgres errors keep only SQLSTATE and constraint.

## Consequences

- A dead-lettered message still carries the raw payload in its value; only the error header is redacted.
- A request log line or span no longer shows which path returned 404.
- `traceparent` on the wire now names the publish span, not the request span that wrote the outbox row.
- The frontend is static nginx and has no browser telemetry.

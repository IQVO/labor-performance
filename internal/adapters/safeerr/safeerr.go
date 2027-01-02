// Package safeerr describes errors for logs, spans and the x-dlq-error header
// without quoting the data that caused them: this context handles employee data
// (associate ids), and CloudEvents, encoding/json, time and Postgres errors all
// quote the offending input.
package safeerr

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/claudioed/labor-performance/internal/application/errdesc"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"
)

// Describe returns err's text, CR/LF stripped. A Postgres error is reduced to
// its SQLSTATE (and constraint name): its message can quote a column value.
func Describe(err error) string {
	if err == nil {
		return ""
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return strings.TrimSpace("postgres error SQLSTATE " + pg.Code + " " + pg.ConstraintName)
	}
	return strings.NewReplacer("\r", "", "\n", "").Replace(errdesc.Safe(err))
}

// Data replaces the error of evt.DataAs, which embeds the whole payload, by
// one naming only the kind of failure, the field and the offset. T is the type
// the payload was being decoded into.
func Data[T any](raw []byte) error {
	var dst T
	return fmt.Errorf("undecodable event data: %s", reason(json.Unmarshal(raw, &dst)))
}

// Envelope replaces a CloudEvents decode error: it wraps sentinel and names at
// most the invalid attributes.
func Envelope(sentinel, err error) error {
	var invalid ce.ValidationError
	if errors.As(err, &invalid) {
		names := make([]string, 0, len(invalid))
		for name := range invalid {
			names = append(names, name)
		}
		slices.Sort(names)
		return fmt.Errorf("%w: invalid attributes: %s", sentinel, strings.Join(names, ","))
	}
	return fmt.Errorf("%w: %s", sentinel, reason(err))
}

func reason(err error) string {
	var typ *json.UnmarshalTypeError
	var syntax *json.SyntaxError
	var parse *time.ParseError
	switch {
	case errors.As(err, &typ):
		// Value is "number 12.5" for numbers: keep the JSON kind only.
		kind, _, _ := strings.Cut(typ.Value, " ")
		return fmt.Sprintf("field %q: cannot decode %s into %s", typ.Field, kind, typ.Type)
	case errors.As(err, &syntax):
		return fmt.Sprintf("invalid JSON at offset %d", syntax.Offset)
	case errors.As(err, &parse):
		return "invalid timestamp"
	default:
		return "unexpected shape or content type"
	}
}

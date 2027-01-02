package safeerr

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type payload struct {
	AssociateId string    `json:"associate_id"`
	Seconds     int64     `json:"seconds"`
	At          time.Time `json:"at"`
}

func TestDescriptionsNeverQuoteTheInput(t *testing.T) {
	for _, raw := range []string{
		`{"associate_id":"emp-4711","seconds":"emp-4711"}`,
		`{"associate_id":"emp-4711","seconds":4711.5}`,
		`{"associate_id":"emp-4711","at":"emp-4711"}`,
		`{"associate_id":"emp-4711",`,
		`"emp-4711"`,
	} {
		if got := Data[payload]([]byte(raw)).Error(); strings.Contains(got, "4711") {
			t.Errorf("%s -> %s", raw, got)
		}
	}
	pg := fmt.Errorf("save: %w", &pgconn.PgError{Code: "22P02", Message: `invalid input "emp-4711"`})
	if got := Describe(pg); got != "postgres error SQLSTATE 22P02" {
		t.Errorf("Describe = %q", got)
	}
	sentinel := errors.New("not a cloudevent")
	got := Envelope(sentinel, errors.New(`bad "emp-4711"`))
	if !errors.Is(got, sentinel) || strings.Contains(got.Error(), "4711") {
		t.Errorf("Envelope = %v", got)
	}
}

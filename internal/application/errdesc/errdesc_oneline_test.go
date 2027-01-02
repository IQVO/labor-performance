package errdesc_test

import (
	"errors"
	"testing"

	"github.com/claudioed/labor-performance/internal/application/errdesc"
)

func TestSafeIsOneLine(t *testing.T) {
	if got := errdesc.Safe(errors.New("a\r\nforged")); got != "a  forged" {
		t.Fatalf("got %q", got)
	}
}

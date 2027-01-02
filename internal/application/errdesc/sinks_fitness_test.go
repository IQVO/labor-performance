package errdesc_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestNoRawErrorTextInLogs scans cmd and internal: no log call may record an
// error without errdesc (or a helper built on it), whatever sink it is: HTTP
// 500, MCP, A2A, outbox relay, sweeper, background job or readiness.
func TestNoRawErrorTextInLogs(t *testing.T) {
	raw := regexp.MustCompile(`"(error|err|reason|panic|cause)", [a-zA-Z]*(err|Err|cause)[),]|(sanitizeLog|sanitizeForLog|logReplacer\.Replace|logSafe\.Replace)\([a-zA-Z]*[eE]rr\.Error\(\)\)|"(error|err|reason)", [a-zA-Z.]*[eE]rr\.Error\(\)`)
	for _, root := range []string{"../../../cmd", "../.."} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for i, line := range strings.Split(string(src), "\n") {
				if raw.MatchString(line) {
					t.Errorf("%s:%d logs raw error text: %s", path, i+1, strings.TrimSpace(line))
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

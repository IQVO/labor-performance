// Agentic Standard v2 (AS-1, ADR 0040): every MCP tool declares exactly one
// authority level. A tool that forgets, or that mutates state while claiming
// a read level, fails the build.
package mcp_test

import (
	"fmt"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// authorityKey is the pinned tools/list _meta key (fleet rule agent-authority).
const authorityKey = "com.warehouse/authority"

// wantAuthority is the per-tool level table of ADR 0040. Registration is
// unconditional in this context, so the default-deps registry is the whole
// surface.
var wantAuthority = map[string]string{
	"get_associate_scorecard":   "L1",
	"get_labor_standard":        "L1",
	"get_task_type_performance": "L1",
	"get_task_type_utilization": "L1",
}

// authorityOf returns the level a tool declares and whether it is a valid
// level string (L1..L4).
func authorityOf(tool *sdk.Tool) (string, bool) {
	level, ok := tool.Meta[authorityKey].(string)
	if !ok {
		return "", false
	}
	valid := level == "L1" || level == "L2" || level == "L3" || level == "L4"
	return level, valid
}

// authorityViolation returns why tool breaks the authority rule, or "": a
// tool whose ReadOnlyHint is false must be L3 (no ADR grants L4 here) and a
// read-only tool must be L1 or L2.
func authorityViolation(tool *sdk.Tool) string {
	level, ok := authorityOf(tool)
	if !ok {
		return fmt.Sprintf("must declare exactly one authority level L1..L4 in Meta[%q], got %v", authorityKey, tool.Meta[authorityKey])
	}
	readOnly := tool.Annotations != nil && tool.Annotations.ReadOnlyHint
	if !readOnly && level != "L3" {
		return fmt.Sprintf("has ReadOnlyHint=false so it must be L3 (L4 is forbidden here), got %s", level)
	}
	if readOnly && level != "L1" && level != "L2" {
		return fmt.Sprintf("is read-only so it must be L1 or L2, got %s", level)
	}
	return ""
}

// TestEveryAgentToolDeclaresAuthority (MCP half; the A2A half lives in the
// a2a package under the same name) lists every registered tool over the real
// Streamable HTTP handler and asserts exactly one valid level per tool,
// write => L3, read => L1/L2, and the exact level of ADR 0040 per tool.
func TestEveryAgentToolDeclaresAuthority(t *testing.T) {
	tools := wireTools(t)
	if len(tools) == 0 {
		t.Fatal("no tools registered; the sensor is looking at nothing")
	}
	seen := map[string]bool{}
	for _, tool := range tools {
		checkToolAuthority(t, tool)
		seen[tool.Name] = true
	}
	for name := range wantAuthority {
		if !seen[name] {
			t.Errorf("tool %q missing from the registry", name)
		}
	}
}

func checkToolAuthority(t *testing.T, tool *sdk.Tool) {
	t.Helper()
	if v := authorityViolation(tool); v != "" {
		t.Errorf("tool %q %s", tool.Name, v)
	}
	wantLevel, known := wantAuthority[tool.Name]
	if !known {
		t.Errorf("unexpected tool %q on the registry: add it to ADR 0040's table", tool.Name)
		return
	}
	if level, _ := authorityOf(tool); level != wantLevel {
		t.Errorf("tool %q authority = %q, want %q", tool.Name, level, wantLevel)
	}
}

// TestToolAuthoritySensorFailsOnBadTools proves the sensor can fail.
func TestToolAuthoritySensorFailsOnBadTools(t *testing.T) {
	cases := []struct {
		name     string
		readOnly bool
		meta     sdk.Meta
		bad      bool
	}{
		{"read L1", true, sdk.Meta{authorityKey: "L1"}, false},
		{"read L2", true, sdk.Meta{authorityKey: "L2"}, false},
		{"write L3", false, sdk.Meta{authorityKey: "L3"}, false},
		{"missing", true, nil, true},
		{"not a string", true, sdk.Meta{authorityKey: 1}, true},
		{"unknown level", true, sdk.Meta{authorityKey: "L5"}, true},
		{"write L4", false, sdk.Meta{authorityKey: "L4"}, true},
		{"write L1", false, sdk.Meta{authorityKey: "L1"}, true},
		{"read L3", true, sdk.Meta{authorityKey: "L3"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tool := &sdk.Tool{Name: "probe", Meta: tc.meta, Annotations: &sdk.ToolAnnotations{ReadOnlyHint: tc.readOnly}}
			if got := authorityViolation(tool) != ""; got != tc.bad {
				t.Fatalf("violation=%v, want %v", got, tc.bad)
			}
		})
	}
}

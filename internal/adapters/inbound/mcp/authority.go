package mcp

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Agentic Standard v2 (AS-1, ADR 0040): every tool this server registers
// declares exactly one authority level in its Meta under authorityMetaKey;
// the fleet rule is agent-authority (.claude/rules/fleet/agent-authority.md).
// The levels are the strings L1..L4: L1 reads facts, L2 is a pure
// recommendation, L3 mutates state, L4 is an autonomous write with no human
// gate. This context's MCP charter is read-only (ADR 0009) and every tool
// returns facts (the scorecard's coaching flag is a deterministic threshold
// fact, not a proposal), so only L1 is in use and declared as a constant —
// the repo's unused checker fails on dead ones.
const (
	// authorityMetaKey is the tools/list _meta key carrying a tool's level.
	authorityMetaKey = "com.warehouse/authority"
	// authorityL1 reads facts and changes nothing.
	authorityL1 = "L1"
)

// authorityMeta is the Meta a tool registers to declare its authority level.
// The level is a declaration for callers and reviewers, not access control:
// the surface stays unauthenticated like REST (ADR 0012).
func authorityMeta(level string) mcp.Meta { return mcp.Meta{authorityMetaKey: level} }

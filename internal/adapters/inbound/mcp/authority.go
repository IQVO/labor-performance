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

// authorityL1Meta is the Meta a read tool registers to declare L1. It takes
// no level argument because L1 is the only level in use (unparam rejects a
// parameter that always receives the same constant); a future L2/L3 tool
// adds its own constant and helper. The level is a declaration for callers
// and reviewers, not access control: the surface stays unauthenticated like
// REST (ADR 0012).
func authorityL1Meta() mcp.Meta { return mcp.Meta{authorityMetaKey: authorityL1} }

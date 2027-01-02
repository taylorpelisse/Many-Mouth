package trae

import (
	"testing"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
)

func TestMergeUndeclaredCommitPendingClosesMixedCalls(t *testing.T) {
	session := &upstream.NativeSession{
		Pending: []map[string]any{
			{"id": "call_client", "name": "run_mcp"},
			{"id": "call_builtin", "name": "Shell"},
		},
	}
	matched := []map[string]any{{"id": "call_client", "name": "run_mcp"}}
	contents := map[string]string{"call_client": "ok"}
	failed := map[string]bool{}

	commitPending := mergeUndeclaredCommitPendingFor(session, matched, contents, failed, nil, nil)
	if len(commitPending) != 2 {
		t.Fatalf("expected 2 pending items in commit, got %d", len(commitPending))
	}
	if failed["call_client"] {
		t.Fatal("client call must not be marked failed")
	}
	if !failed["call_builtin"] || contents["call_builtin"] != upstream.UnsupportedToolResult {
		t.Fatalf("undeclared call must get unsupported failure: failed=%v contents=%q", failed["call_builtin"], contents["call_builtin"])
	}
}

func TestFilterUndeclaredToolTail(t *testing.T) {
	tail := []map[string]any{
		{"event": "tool_call", "data": map[string]any{"tool_calls": []map[string]any{
			{"id": "call_client", "function": map[string]any{"name": "Bash", "arguments": "{}"}},
			{"id": "call_builtin", "function": map[string]any{"name": "Shell", "arguments": "{}"}},
		}}},
		{"event": "tool_call_start", "data": map[string]any{"tool_call": map[string]any{"id": "call_builtin", "name": "Shell"}}},
		{"event": "tool_call_start", "data": map[string]any{"tool_call": map[string]any{"id": "call_client", "name": "Bash"}}},
	}
	filtered := filterUndeclaredToolTail(tail, map[string]bool{"call_client": true})
	if len(filtered) != 2 {
		t.Fatalf("expected 2 filtered events, got %d", len(filtered))
	}
	tcs := filtered[0]["data"].(map[string]any)["tool_calls"].([]map[string]any)
	if len(tcs) != 1 || tcs[0]["id"] != "call_client" {
		t.Fatalf("undeclared tool leaked in tool_call: %v", tcs)
	}
}

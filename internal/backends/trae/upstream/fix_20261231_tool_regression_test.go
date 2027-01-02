package upstream

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestPendingPrefixSigBlocksSystemPrefixInterjection(t *testing.T) {
	pending := []map[string]any{{"id": "call_a", "name": "mcp_local_get_weather", "arguments": `{"city":"北京"}`}}
	baseReq := []model.Message{
		{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "查北京天气"}}},
	}
	session := &NativeSession{Pending: pending, ChainSig: PendingSessionBaseSig(baseReq, pending)}
	anchor := model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "call_a", Type: "function", Function: model.ToolFunction{Name: "get_weather", Arguments: `{"city":"北京"}`}}}}
	toolRes := model.Message{Role: model.RoleTool, ToolCallID: "call_a", Content: []model.ContentPart{{Type: "text", Text: "-3"}}}
	backMap := map[string]string{"mcp_local_get_weather": "get_weather"}

	if HasFollowupInstruction(session, []model.Message{baseReq[0], anchor, toolRes}, backMap) {
		t.Fatal("pure matching tool result should allow commit")
	}
	sysInter := model.Message{Role: model.RoleSystem, Content: []model.ContentPart{{Type: "text", Text: "插话：改成查上海"}}}
	if !HasFollowupInstruction(session, []model.Message{baseReq[0], sysInter, anchor, toolRes}, backMap) {
		t.Fatal("system/developer message inserted before anchor must block pure commit")
	}
	editedPrefix := model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "查北京天气，插话顺便报时间"}}}
	if !HasFollowupInstruction(session, []model.Message{editedPrefix, anchor, toolRes}, backMap) {
		t.Fatal("edited user prefix must block pure commit")
	}
}

func TestPendingToolResultMessagesSingleSourceForDuplicates(t *testing.T) {
	session := &NativeSession{Pending: []map[string]any{{"id": "call_a", "name": "mcp_local_Read"}}}
	anchor := model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{{ID: "call_a", Function: model.ToolFunction{Name: "Read"}}}}
	m1 := model.Message{Role: model.RoleTool, ToolCallID: "call_a", Content: []model.ContentPart{{Type: "text", Text: "first content"}}}
	m2 := model.Message{Role: model.RoleTool, ToolCallID: "call_a", Content: []model.ContentPart{{Type: "text", Text: "error: second failed"}}}
	msgs := []model.Message{{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: "q"}}}, anchor, m1, m2}
	picked := PendingToolResultMessages(session, msgs)
	_, contents := PendingForMessages(session, msgs)
	if len(picked) != 1 || nativeTextOfMessage(picked["call_a"]) != "first content" || contents["call_a"] != "first content" {
		t.Fatalf("inconsistent duplicate selection: picked=%v contents=%v", picked, contents)
	}
}

func TestMapClientToolMcpLocalPrefixExactMatch(t *testing.T) {
	tools := []model.Tool{
		{Type: "function", Function: model.ToolFunctionDefinition{Name: "Read", Parameters: []byte(`{"type":"object"}`)}},
		{Type: "function", Function: model.ToolFunctionDefinition{Name: "mcp_local_Read", Parameters: []byte(`{"type":"object"}`)}},
	}
	_, backMap := ToolPayload(tools, nil)
	if got, ok := mapClientTool("mcp_local_Read", backMap); !ok || got != "mcp_local_Read" {
		t.Fatalf("mapClientTool mcp_local_Read = (%q,%v), want mcp_local_Read,true", got, ok)
	}
	if got, ok := mapClientTool("Read", backMap); !ok || got != "Read" {
		t.Fatalf("mapClientTool Read = (%q,%v)", got, ok)
	}
	if got, _ := NativeClientCall("mcp_local_Read", `{}`, backMap); got != "mcp_local_Read" {
		t.Fatalf("NativeClientCall mcp_local_Read = %q", got)
	}
}

func TestV5AdaptInternalViewImageAutoAnswered(t *testing.T) {
	hits := 0
	var secondBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if hits == 2 {
			b, err := readV5WireBody(r)
			if err == nil {
				secondBody = string(b)
			}
		} else {
			_, _ = io.Copy(io.Discard, r.Body)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-1\"}\n\n")
		if hits == 1 {
			fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\",\"arguments_delta\":\"{\\\"toolName\\\":\\\"view_image\\\",\\\"params\\\":{\\\"index\\\":0}}\"}\n\n")
			fmt.Fprint(w, "event: tool_call_done\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\"}\n\n")
			fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"tool_calls\"}\n\n")
			return
		}
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-1", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	opts := V5AdaptOptions{
		InternalTools: map[string]bool{"view_image": true},
		AutoTool: func(item map[string]any, arguments string) map[string]any {
			return V5ToolResultEntry(strValue(item["id"]), V5DeferTool, "已查看历史图片 #0", false)
		},
	}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, map[string]string{}, 0, opts)
	var clientStarts, finishReasons []string
	for ev := range ch {
		switch ev["event"] {
		case "tool_call_start":
			clientStarts = append(clientStarts, "start")
		case "done":
			data, _ := ev["data"].(map[string]any)
			finishReasons = append(finishReasons, strValue(data["finish_reason"]))
		}
	}
	if hits != 2 || !strings.Contains(secondBody, "已查看历史图片 #0") {
		t.Fatalf("internal view_image was not auto-answered upstream: hits=%d secondBodyHasImg=%v", hits, strings.Contains(secondBody, "已查看历史图片"))
	}
	if len(clientStarts) != 0 || len(turn.Pending) != 0 || len(finishReasons) != 1 || finishReasons[0] != "stop" {
		t.Fatalf("unexpected client-visible events: starts=%d pending=%+v finishes=%v", len(clientStarts), turn.Pending, finishReasons)
	}
}

func TestV5AdaptUnfinishedExternalCallNotSavedAsPending(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-1\"}\n\n")
		fmt.Fprint(w, "event: tool_call_delta\ndata: {\"tool_call_id\":\"t1\",\"tool_name\":\"DeferExecuteTool\",\"arguments_delta\":\"{\\\"toolName\\\":\\\"Read\\\",\\\"params\\\":{\\\"path\\\":\\\"a.txt\"}\n\n")
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"length\"}\n\n")
	}))
	defer server.Close()

	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-1", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	backMap := map[string]string{NativeMcpToolPrefix + "Read": "Read"}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, backMap, 0, V5AdaptOptions{})
	var finish string
	for ev := range ch {
		if ev["event"] == "done" {
			data, _ := ev["data"].(map[string]any)
			finish = strValue(data["finish_reason"])
		}
	}
	if len(turn.Pending) != 0 || finish != "length" {
		t.Fatalf("unfinished call should not produce tool_calls pending: pending=%+v finish=%q", turn.Pending, finish)
	}
}

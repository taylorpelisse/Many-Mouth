package trae

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/model"
)

func replayPolicyText(role model.Role, text string) model.Message {
	return model.Message{Role: role, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

func replayPolicyCall(id, name, extraArgs string) model.Message {
	args := fmt.Sprintf(`{"id":%q`, id)
	if extraArgs != "" {
		args += "," + extraArgs
	}
	args += "}"
	call := model.ToolCall{ID: id, Type: "function", Function: model.ToolFunction{Name: name, Arguments: args}}
	return model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{call}}
}

func replayPolicyTool(id, text string) model.Message {
	return model.Message{Role: model.RoleTool, ToolCallID: id, Content: []model.ContentPart{{Type: "text", Text: text}}}
}

func replayPolicyJSONMeasure(finalPrompt string) int {
	payload := struct {
		Query string `json:"query"`
	}{Query: finalPrompt}
	raw, _ := json.Marshal(payload)
	return len(raw)
}

var replayPolicyArgIDRe = regexp.MustCompile(`"id":"([^"]+)"`)

func replayPolicyAssertToolPairing(t *testing.T, prompt string) {
	t.Helper()
	declared := make(map[string]bool)
	toolResults := 0
	for _, block := range strings.Split(prompt, "\n\n") {
		trimmed := strings.TrimSpace(block)
		if strings.HasPrefix(trimmed, "[assistant tool calls]") {
			for _, m := range replayPolicyArgIDRe.FindAllStringSubmatch(trimmed, -1) {
				declared[m[1]] = true
			}
			continue
		}
		if strings.HasPrefix(trimmed, "[tool result for ") {
			toolResults++
			rest := strings.TrimPrefix(trimmed, "[tool result for ")
			id, _, ok := strings.Cut(rest, " |")
			if !ok || id == "" || id == "unknown" {
				t.Fatalf("malformed tool result block: %q", trimmed[:min(80, len(trimmed))])
			}
			if !declared[id] {
				t.Fatalf("tool result %q has no preceding assistant ToolCall %q in prompt", id, id)
			}
		}
	}
	if toolResults == 0 {
		t.Fatal("expected at least one tool result in replay prompt")
	}
}

func TestIsToolLoopTailScenarios(t *testing.T) {
	userQ := replayPolicyText(model.RoleUser, "问题")
	userInterject := replayPolicyText(model.RoleUser, "插话：先看这里")
	asstText := replayPolicyText(model.RoleAssistant, "好的")
	asstCall := replayPolicyCall("call_1", "Read", `"path":"a.go"`)
	toolRes := replayPolicyTool("call_1", "file body")
	imageOnlyUser := model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "image_url", ImageURL: "https://img.example/a.png"}}}
	emptyToolCallsAsst := model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{}}

	cases := []struct {
		name string
		msgs []model.Message
		want bool
	}{
		{name: "empty", msgs: nil, want: false},
		{name: "plain user tail", msgs: []model.Message{userQ, asstText, replayPolicyText(model.RoleUser, "下一个问题")}, want: false},
		{name: "tool tail", msgs: []model.Message{userQ, asstCall, toolRes}, want: true},
		{name: "tool then interjection user is user turn", msgs: []model.Message{userQ, asstCall, toolRes, userInterject}, want: false},
		{name: "tool then image-only user is user turn", msgs: []model.Message{userQ, toolRes, imageOnlyUser}, want: false},
		{name: "user interjection then new tool", msgs: []model.Message{userQ, toolRes, userInterject, toolRes}, want: true},
		{name: "user interjection then assistant toolcalls", msgs: []model.Message{userQ, toolRes, userInterject, replayPolicyCall("call_2", "Bash", "")}, want: true},
		{name: "assistant toolcalls at end without later user", msgs: []model.Message{asstText, userQ, asstCall}, want: true},
		{name: "empty non-nil toolcalls is not tool activity", msgs: []model.Message{userQ, emptyToolCallsAsst}, want: false},
		{name: "no user pure tool tail", msgs: []model.Message{asstCall, toolRes}, want: true},
		{name: "no user assistant toolcalls tail", msgs: []model.Message{asstText, asstCall}, want: true},
		{name: "no user plain text tail", msgs: []model.Message{asstCall, toolRes, asstText}, want: false},
		{name: "whitespace user after tool keeps earlier user anchor", msgs: []model.Message{userQ, toolRes, replayPolicyText(model.RoleUser, "   ")}, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isToolLoopTail(tc.msgs); got != tc.want {
				t.Fatalf("isToolLoopTail = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCloseDanglingToolCallsPairing(t *testing.T) {
	input := []model.Message{
		replayPolicyText(model.RoleUser, "run three"),
		{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{
			{ID: "c1", Type: "function", Function: model.ToolFunction{Name: "Read", Arguments: `{"p":1}`}},
			{ID: "c2", Type: "function", Function: model.ToolFunction{Name: "Bash", Arguments: `{"p":2}`}},
			{ID: "c3", Type: "function", Function: model.ToolFunction{Name: "Grep", Arguments: `{"p":3}`}},
			{ID: "", Type: "function", Function: model.ToolFunction{Name: "SkipEmptyID"}},
			{ID: "c2", Type: "function", Function: model.ToolFunction{Name: "DuplicateDecl"}},
		}},
		replayPolicyTool("c1", "REAL-RESULT-C1"),
		replayPolicyText(model.RoleUser, "interjection between calls"),
		{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{
			{ID: "c4", Function: model.ToolFunction{Name: "Edit"}},
			{ID: "c5", Function: model.ToolFunction{Name: "Glob"}},
		}},
		replayPolicyTool("c5", "REAL-RESULT-C5"),
		replayPolicyText(model.RoleUser, "later user"),
		replayPolicyTool("c4", "LATE-C4-RESULT"),
	}
	before, _ := json.Marshal(input)
	got := closeDanglingToolCalls(input)
	after, _ := json.Marshal(input)
	if string(before) != string(after) {
		t.Fatal("closeDanglingToolCalls mutated input slice contents")
	}
	if len(got) != len(input)+3 {
		t.Fatalf("len(got) = %d, want %d", len(got), len(input)+3)
	}
	if got[2].Role != model.RoleTool || got[2].ToolCallID != "c1" || upstreamTextOfMessage(got[2]) != "REAL-RESULT-C1" {
		t.Fatalf("existing c1 result changed or moved: %+v", got[2])
	}
	wantPlaceholders := []struct {
		idx  int
		id   string
		name string
	}{
		{3, "c2", "Bash"},
		{4, "c3", "Grep"},
		{8, "c4", "Edit"},
	}
	const wantPlaceholderText = "[tool call cancelled or unfinished by user; no result returned / 该工具调用已被用户取消或未完成，未返回结果]"
	for _, wp := range wantPlaceholders {
		m := got[wp.idx]
		if m.Role != model.RoleTool || m.ToolCallID != wp.id || m.Name != wp.name {
			t.Fatalf("placeholder at %d mismatch: %+v", wp.idx, m)
		}
		if len(m.Content) != 1 || m.Content[0].Type != "text" || m.Content[0].Text != wantPlaceholderText {
			t.Fatalf("placeholder content mismatch at %d: %+v", wp.idx, m.Content)
		}
	}
	if got[5].Role != model.RoleUser {
		t.Fatalf("c2/c3 placeholders not adjacent after c1 tool segment: index 5 = %+v", got[5])
	}
	if got[7].ToolCallID != "c5" || upstreamTextOfMessage(got[7]) != "REAL-RESULT-C5" {
		t.Fatalf("existing c5 result changed: %+v", got[7])
	}
	if got[9].Role != model.RoleUser || got[10].ToolCallID != "c4" || upstreamTextOfMessage(got[10]) != "LATE-C4-RESULT" {
		t.Fatalf("non-contiguous late c4 result changed or placeholder misplaced: %+v", got[9:])
	}
	countID := func(id string) int {
		n := 0
		for _, m := range got {
			if m.Role == model.RoleTool && m.ToolCallID == id {
				n++
			}
		}
		return n
	}
	if countID("c1") != 1 || countID("c2") != 1 || countID("c3") != 1 || countID("c5") != 1 || countID("c4") != 2 {
		t.Fatal("placeholder count mismatch (duplicate fill or missing fill)")
	}
	if again := closeDanglingToolCalls(got); len(again) != len(got) {
		t.Fatalf("closeDanglingToolCalls is not idempotent: %d != %d", len(again), len(got))
	}
	paired := []model.Message{input[1], input[2], replayPolicyTool("c2", "ok"), replayPolicyTool("c3", "ok")}
	if unchanged := closeDanglingToolCalls(paired); !reflect.DeepEqual(unchanged, paired) {
		t.Fatal("fully paired input must stay unchanged")
	}
}

func TestPrepareUnifiedReplayUntouchedWithinBudget(t *testing.T) {
	msgs := []model.Message{
		replayPolicyText(model.RoleSystem, "sys"),
		replayPolicyText(model.RoleUser, "hello"),
		replayPolicyCall("u1", "Read", `"path":"x"`),
		replayPolicyTool("u1", "tool output"),
		replayPolicyText(model.RoleAssistant, "answer"),
		replayPolicyText(model.RoleUser, "next question"),
	}
	buildPrompt := func(joined string) string { return "RULES<>&\n" + joined + "\nEND-RULES" }
	attachedIdx, _ := upstream.LastUserImage(msgs)
	blocks := upstream.RenderMessageBlocks(msgs, nil, attachedIdx)
	joined := upstream.JoinNativeBlocks(blocks, 0)
	want := buildPrompt(joined)
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		Limit:       utf8.RuneCountInString(joined) + 10,
		BudgetBytes: replayPolicyJSONMeasure(want) + 100,
		BuildPrompt: buildPrompt,
		Measure:     replayPolicyJSONMeasure,
	})
	if res.Prompt != want || res.Partial || res.Compacted {
		t.Fatalf("under-budget replay must be verbatim: partial=%v compacted=%v match=%v", res.Partial, res.Compacted, res.Prompt == want)
	}

	var longMsgs []model.Message
	longMsgs = append(longMsgs, replayPolicyText(model.RoleSystem, "sys"))
	for i := 0; i < 20; i++ {
		q := fmt.Sprintf("Q%d-", i) + strings.Repeat("长", 1000)
		a := fmt.Sprintf("A%d-", i) + strings.Repeat("答", 1000)
		longMsgs = append(longMsgs, replayPolicyText(model.RoleUser, q), replayPolicyText(model.RoleAssistant, a))
	}
	limitOnly := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    longMsgs,
		Limit:       20_000,
		BudgetBytes: NativeV5ReplayMaxBytes,
		BuildPrompt: func(s string) string { return s },
		Measure:     replayPolicyJSONMeasure,
	})
	limitOrig := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(longMsgs, nil, -1), 0)
	if limitOnly.Prompt == limitOrig {
		t.Fatal("Limit exceed must trigger replay reduction even when byte budget is large")
	}
	if utf8.RuneCountInString(limitOnly.Prompt) > 20_000 {
		t.Fatalf("prompt runes = %d exceeds Limit 20000", utf8.RuneCountInString(limitOnly.Prompt))
	}
	if !limitOnly.Partial && !limitOnly.Compacted {
		t.Fatal("Limit-driven reduction must report Partial or Compacted")
	}
}

// Raw 模式（服务端续聊关闭）必须原样透传：不补悬空工具占位、不折叠、不总结、不裁剪。
func TestPrepareUnifiedReplayRawPassthrough(t *testing.T) {
	var msgs []model.Message
	msgs = append(msgs, replayPolicyText(model.RoleSystem, "sys"))
	msgs = append(msgs, replayPolicyCall("dangling", "Read", `"path":"x"`))
	for i := 0; i < 30; i++ {
		q := fmt.Sprintf("Q%d-", i) + strings.Repeat("长", 2000)
		a := fmt.Sprintf("A%d-", i) + strings.Repeat("答", 2000)
		msgs = append(msgs, replayPolicyText(model.RoleUser, q), replayPolicyText(model.RoleAssistant, a))
	}
	msgs = append(msgs, replayPolicyText(model.RoleUser, "当前问题"))
	buildPrompt := func(joined string) string { return "RULES\n" + joined }
	want := buildPrompt(upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(msgs, nil, -1), 0))
	summarized := false
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		Limit:       5000,
		BudgetBytes: 4096,
		SummarizeOld: func(string) (string, bool) {
			summarized = true
			return "SUMMARY", true
		},
		BuildPrompt: buildPrompt,
		Measure:     replayPolicyJSONMeasure,
		Raw:         true,
	})
	if summarized {
		t.Fatal("raw replay must not call model summarizer")
	}
	if res.Prompt != want || res.Partial || res.Compacted {
		t.Fatalf("raw replay must be verbatim: partial=%v compacted=%v match=%v", res.Partial, res.Compacted, res.Prompt == want)
	}
	for _, marker := range []string{"history truncated", "[folded ", "cancelled or unfinished"} {
		if strings.Contains(res.Prompt, marker) {
			t.Fatalf("raw replay must not inject %q", marker)
		}
	}
}

func TestPrepareUnifiedReplayWorkLoopAtomicCut(t *testing.T) {
	var msgs []model.Message
	msgs = append(msgs,
		replayPolicyText(model.RoleSystem, "MSEQ0000 SYS-KEEP-ROOT"),
		replayPolicyText(model.RoleDeveloper, "MSEQ0001 DEV-KEEP-ROOT"),
		replayPolicyText(model.RoleUser, "MSEQ0002 EARLIEST-REQ-"+strings.Repeat("需", 500)),
	)
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("call_mid_%02d", i)
		asstIdx := len(msgs)
		callMsg := replayPolicyCall(id, "fn_mid", fmt.Sprintf(`"mseq":"MSEQ%04d"`, asstIdx))
		msgs = append(msgs, callMsg)
		body := fmt.Sprintf("MSEQ%04d BODY-%02d-", len(msgs), i) + strings.Repeat(fmt.Sprintf("old%02d", i), 650)
		msgs = append(msgs, replayPolicyTool(id, body))
	}
	lastUserIdx := len(msgs)
	msgs = append(msgs, replayPolicyText(model.RoleUser, fmt.Sprintf("MSEQ%04d CURRENT-USER-BODY 请继续改代码", lastUserIdx)))
	curAsstIdx := len(msgs)
	curCalls := model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{
		{ID: "call_cur_a", Type: "function", Function: model.ToolFunction{Name: "Edit", Arguments: fmt.Sprintf(`{"id":"call_cur_a","mseq":"MSEQ%04d"}`, curAsstIdx)}},
		{ID: "call_cur_b", Type: "function", Function: model.ToolFunction{Name: "Bash", Arguments: `{"id":"call_cur_b"}`}},
		{ID: "call_cur_miss", Type: "function", Function: model.ToolFunction{Name: "Read", Arguments: `{"id":"call_cur_miss"}`}},
	}}
	msgs = append(msgs, curCalls)
	msgs = append(msgs, replayPolicyTool("call_cur_a", fmt.Sprintf("MSEQ%04d CUR-RES-A ", len(msgs))+strings.Repeat("当", 1000)))
	msgs = append(msgs, replayPolicyTool("call_cur_b", fmt.Sprintf("MSEQ%04d CUR-RES-B ", len(msgs))+strings.Repeat("尾", 1000)))

	if !isToolLoopTail(msgs) {
		t.Fatal("fixture must be tool loop tail")
	}
	const budget = 48 * 1024
	origJoined := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(msgs, nil, -1), 0)
	if replayPolicyJSONMeasure(origJoined) <= budget {
		t.Fatal("fixture must exceed budget before replay")
	}
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: budget,
		BuildPrompt: func(s string) string { return s },
		Measure:     replayPolicyJSONMeasure,
	})
	if res.Compacted || !res.Partial {
		t.Fatalf("work loop cut flags: Compacted=%v Partial=%v, want false/true", res.Compacted, res.Partial)
	}
	if strings.Contains(res.Prompt, "[folded") {
		t.Fatal("work loop replay must not contain [folded text markers")
	}
	if !strings.Contains(res.Prompt, "history truncated") {
		t.Fatal("work loop omitted middle must contain history truncated marker")
	}
	if got := replayPolicyJSONMeasure(res.Prompt); got > budget {
		t.Fatalf("work loop Measure = %d > budget %d", got, budget)
	}
	for _, want := range []string{"SYS-KEEP-ROOT", "DEV-KEEP-ROOT", "CURRENT-USER-BODY", "CUR-RES-A", "CUR-RES-B", "call_cur_miss", "取消"} {
		if !strings.Contains(res.Prompt, want) {
			t.Fatalf("expected current workset/system content %q in prompt", want)
		}
	}
	if n := strings.Count(res.Prompt, "[assistant tool calls]"); n >= 31 || n < 1 {
		t.Fatalf("expected middle tool groups omitted, retained assistant tool blocks = %d, want 1..30", n)
	}
	replayPolicyAssertToolPairing(t, res.Prompt)

	prevPos := -1
	seenMsgs := 0
	for i := range msgs {
		token := fmt.Sprintf("MSEQ%04d", i)
		pos := strings.Index(res.Prompt, token)
		if pos < 0 {
			continue
		}
		if strings.Count(res.Prompt, token) != 1 {
			t.Fatalf("token %s appeared more than once", token)
		}
		if pos <= prevPos {
			t.Fatalf("retained message order violated at %s: pos=%d prev=%d", token, pos, prevPos)
		}
		prevPos = pos
		seenMsgs++
	}
	if seenMsgs < 5 {
		t.Fatalf("expected retained original messages to verify order, got %d", seenMsgs)
	}
}

func TestPrepareUnifiedReplayUserTurnFoldFirst(t *testing.T) {
	msgs := []model.Message{replayPolicyText(model.RoleSystem, "FOLD-SYS-KEEP")}
	var rawTools []string
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("call_fold_%02d", i)
		msgs = append(msgs, replayPolicyCall(id, "fn_fold", fmt.Sprintf(`"keep":"ARG-KEEP-%02d"`, i)))
		text := fmt.Sprintf("RAW-HEAD-%02d ", i) + strings.Repeat("x", 7900) + fmt.Sprintf(" RAW-TAIL-%02d", i)
		msgs = append(msgs, replayPolicyTool(id, text))
		rawTools = append(rawTools, text)
	}
	msgs = append(msgs, replayPolicyText(model.RoleUser, "LAST-USER-QUESTION-原样保留"))
	lastTool := rawTools[15]

	snapshot, _ := json.Marshal(msgs)
	attachedIdx, _ := upstream.LastUserImage(msgs)
	origJoined := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(msgs, nil, attachedIdx), 0)
	const foldBudget = 110 * 1024
	if replayPolicyJSONMeasure(origJoined) <= foldBudget {
		t.Fatalf("precondition: original measure %d must exceed %d", replayPolicyJSONMeasure(origJoined), foldBudget)
	}
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: foldBudget,
		BuildPrompt: func(s string) string { return s },
		Measure:     replayPolicyJSONMeasure,
	})
	if !res.Compacted || res.Partial {
		t.Fatalf("fold alone fits: want Compacted=true Partial=false, got %v/%v", res.Compacted, res.Partial)
	}
	if got := replayPolicyJSONMeasure(res.Prompt); got > foldBudget {
		t.Fatalf("folded prompt measure = %d > budget %d", got, foldBudget)
	}
	if got := strings.Count(res.Prompt, "[assistant tool calls]"); got != 16 {
		t.Fatalf("fold-fits case dropped whole assistant groups: got %d assistant tool blocks, want 16", got)
	}
	if got := strings.Count(res.Prompt, "[tool result for "); got != 16 {
		t.Fatalf("fold-fits case dropped tool results: got %d tool results, want 16", got)
	}
	for i := 0; i < 16; i++ {
		for _, token := range []string{fmt.Sprintf("ARG-KEEP-%02d", i), fmt.Sprintf("[tool result for call_fold_%02d |", i)} {
			if !strings.Contains(res.Prompt, token) {
				t.Fatalf("missing %q: ToolCalls/ToolCallID changed during fold", token)
			}
		}
	}
	if !strings.Contains(res.Prompt, "[folded ") || !strings.Contains(res.Prompt, "RAW-HEAD-00") || !strings.Contains(res.Prompt, "RAW-TAIL-00") {
		t.Fatal("old large tool output must be head+tail folded with [folded marker")
	}
	if !strings.Contains(res.Prompt, lastTool) {
		t.Fatal("recent window tool result must stay verbatim (unfolded)")
	}
	if !strings.Contains(res.Prompt, "FOLD-SYS-KEEP") || !strings.Contains(res.Prompt, "LAST-USER-QUESTION-原样保留") {
		t.Fatal("system or last user was modified during fold")
	}
	if after, _ := json.Marshal(msgs); string(after) != string(snapshot) {
		t.Fatal("fold mutated caller's original messages")
	}
	replayPolicyAssertToolPairing(t, res.Prompt)

	foldedOnly, didFoldOnly := foldReplayOldMessages(msgs)
	if !didFoldOnly {
		t.Fatal("fixture must fold")
	}
	foldedJoined := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(foldedOnly, nil, -1), 0)
	tightBudget := replayPolicyJSONMeasure(foldedJoined) * 3 / 4
	res2 := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: tightBudget,
		BuildPrompt: func(s string) string { return s },
		Measure:     replayPolicyJSONMeasure,
	})
	if !res2.Compacted || !res2.Partial {
		t.Fatalf("fold-then-atomic-cut want Compacted=true Partial=true, got %v/%v", res2.Compacted, res2.Partial)
	}
	if got := replayPolicyJSONMeasure(res2.Prompt); got > tightBudget {
		t.Fatalf("fold-then-cut measure = %d > %d", got, tightBudget)
	}
	if got := strings.Count(res2.Prompt, "[assistant tool calls]"); got == 0 || got >= 16 {
		t.Fatalf("expected partial group omission after fold, retained assistant tool blocks = %d", got)
	}
	if !strings.Contains(res2.Prompt, "history truncated") {
		t.Fatal("fold-then-cut prompt must include omission marker")
	}
	replayPolicyAssertToolPairing(t, res2.Prompt)
}

func TestHistoryChainSigFullChainPrefix(t *testing.T) {
	base := []model.Message{
		replayPolicyText(model.RoleSystem, "sys prompt"),
		replayPolicyText(model.RoleDeveloper, "dev prompt"),
		replayPolicyText(model.RoleUser, "first user"),
		replayPolicyCall("tc1", "Bash", `"cmd":"ls"`),
		replayPolicyTool("tc1", "tool output"),
		replayPolicyText(model.RoleUser, "second user"),
		replayPolicyText(model.RoleAssistant, "answer two"),
	}
	baseSig := historyChainSig(base)
	if len(baseSig) != 64 {
		t.Fatalf("chain sig must be sha256 hex (64 chars), got %q", baseSig)
	}
	if baseSig != historyChainSig(append([]model.Message(nil), base...)) {
		t.Fatal("chain sig is not deterministic")
	}

	h := sha256.New()
	_, _ = h.Write([]byte("c4\x00"))
	var nonSys []model.Message
	for _, m := range base {
		if m.Role != model.RoleSystem && m.Role != model.RoleDeveloper {
			nonSys = append(nonSys, m)
		}
	}
	for i, m := range nonSys {
		if i > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(chainSigMessageHash(m)))
	}
	if want := hex.EncodeToString(h.Sum(nil)); baseSig != want {
		t.Fatalf("chain sig = %s, want c4-prefixed rolling hash %s", baseSig, want)
	}

	for i := range base {
		if base[i].Role == model.RoleSystem || base[i].Role == model.RoleDeveloper {
			continue
		}
		edited := append([]model.Message(nil), base...)
		edited[i] = replayPolicyText(edited[i].Role, "EDITED-CONTENT")
		if historyChainSig(edited) == baseSig {
			t.Fatalf("editing message %d did not change chain signature", i)
		}
		inserted := make([]model.Message, 0, len(base)+1)
		inserted = append(inserted, base[:i]...)
		inserted = append(inserted, replayPolicyText(model.RoleUser, "INSERTED-MIDDLE-USER"))
		inserted = append(inserted, base[i:]...)
		if historyChainSig(inserted) == baseSig {
			t.Fatalf("inserting before message %d did not change chain signature", i)
		}
	}
	for i := range base {
		if base[i].Role == model.RoleSystem || base[i].Role == model.RoleDeveloper {
			continue
		}
		deleted := make([]model.Message, 0, len(base)-1)
		deleted = append(deleted, base[:i]...)
		deleted = append(deleted, base[i+1:]...)
		if historyChainSig(deleted) == baseSig {
			t.Fatalf("deleting message %d did not change chain signature", i)
		}
	}
	changedArgs := append([]model.Message(nil), base...)
	changedArgs[3].ToolCalls = append([]model.ToolCall(nil), base[3].ToolCalls...)
	changedArgs[3].ToolCalls[0].Function.Arguments = `{"cmd":"pwd"}`
	if historyChainSig(changedArgs) == baseSig {
		t.Fatal("ToolCall arguments change must alter chain sig")
	}
	changedToolID := append([]model.Message(nil), base...)
	changedToolID[4].ToolCallID = "tc-other"
	if historyChainSig(changedToolID) == baseSig {
		t.Fatal("ToolCallID change must alter chain sig")
	}

	anchor := 5
	prefixSig := historyChainSig(base[:anchor+1])
	extended := append(append([]model.Message(nil), base...), replayPolicyText(model.RoleUser, "brand new user turn"), replayPolicyText(model.RoleAssistant, "new answer"))
	if got := historyChainSig(extended[:anchor+1]); got != prefixSig {
		t.Fatalf("prefix chain sig changed after appending tail: %s != %s", got, prefixSig)
	}

	turn1 := []model.Message{
		replayPolicyText(model.RoleSystem, "sys-fixed"),
		replayPolicyText(model.RoleUser, "q1"),
		replayPolicyCall("t0call", "Bash", `"cmd":"pwd"`),
		replayPolicyTool("t0call", "r0"),
	}
	reply := "reply-text"
	savedChain := historyChainSigWithReply(turn1, reply)
	contSig := assistantTextSig(reply)
	turn2 := append(append([]model.Message(nil), turn1...),
		replayPolicyText(model.RoleAssistant, reply),
		replayPolicyText(model.RoleUser, "q2 pure text followup"),
	)
	if tail, ok := continuationTail(turn2, contSig, savedChain); !ok || len(tail) != 1 || upstreamTextOfMessage(tail[0]) != "q2 pure text followup" {
		t.Fatalf("continuationTail on matching full chain = (%v, %v), want tail q2", tail, ok)
	}
	forked := append([]model.Message(nil), turn2...)
	forked[3] = replayPolicyTool("t0call", "modified middle tool result")
	if _, ok := continuationTail(forked, contSig, savedChain); ok {
		t.Fatal("continuationTail must reject forked middle tool history")
	}
	forkedSys := append([]model.Message(nil), turn2...)
	forkedSys[0] = replayPolicyText(model.RoleSystem, "changed system")
	if _, ok := continuationTail(forkedSys, contSig, savedChain); !ok {
		t.Fatal("continuationTail must allow changed system in prefix")
	}
}

func TestFoldReplayOldMessagesPreservesStructureAndImages(t *testing.T) {
	var msgs []model.Message
	msgs = append(msgs, replayPolicyText(model.RoleSystem, "sys"))
	imgPart := model.ContentPart{Type: "image_url", ImageURL: "https://img.example/old.png"}
	imgUser := model.Message{Role: model.RoleUser, Content: []model.ContentPart{{Type: "text", Text: strings.Repeat("长工具正文", 800)}, imgPart}}
	msgs = append(msgs, imgUser)
	msgs = append(msgs, replayPolicyText(model.RoleAssistant, "short old answer"))
	for i := 0; i < 14; i++ {
		id := fmt.Sprintf("fc%d", i)
		callMsg := replayPolicyCall(id, "Read", `"path":"x"`)
		callMsg.Reasoning = "old reasoning"
		msgs = append(msgs, callMsg, replayPolicyTool(id, strings.Repeat("old tool output ", 200)))
	}
	msgs = append(msgs, replayPolicyText(model.RoleUser, "final question"))

	snapshot, _ := json.Marshal(msgs)
	folded, didFold := foldReplayOldMessages(msgs)
	if !didFold || len(folded) != len(msgs) {
		t.Fatalf("foldReplayOldMessages didFold=%v len=%d, want true/%d", didFold, len(folded), len(msgs))
	}
	if after, _ := json.Marshal(msgs); string(after) != string(snapshot) {
		t.Fatal("foldReplayOldMessages mutated input messages")
	}
	for i, m := range folded {
		orig := msgs[i]
		if m.Role != orig.Role || m.ToolCallID != orig.ToolCallID || !reflect.DeepEqual(m.ToolCalls, orig.ToolCalls) {
			t.Fatalf("message %d structural fields changed", i)
		}
	}
	foundImage := false
	foundFold := false
	for _, p := range folded[1].Content {
		if p.ImageURL == imgPart.ImageURL {
			foundImage = true
		}
		if strings.Contains(p.Text, "[folded ") {
			foundFold = true
		}
	}
	if !foundImage || !foundFold {
		t.Fatalf("folded old message missing image (%v) or fold marker (%v): %+v", foundImage, foundFold, folded[1].Content)
	}
	if !reflect.DeepEqual(folded[0], msgs[0]) {
		t.Fatal("system message must stay untouched in fold")
	}
	if !reflect.DeepEqual(folded[2], msgs[2]) {
		t.Fatal("short old message must stay completely untouched in fold")
	}
}

func TestPrepareUnifiedReplayCurrentWorkSetHugeToolOutput(t *testing.T) {
	bigText := "BIG-HEAD-SENTINEL\n" + strings.Repeat("中a<>&\"", 90_000) + "\nBIG-TAIL-SENTINEL"
	msgs := []model.Message{
		replayPolicyText(model.RoleSystem, "HUGE-SYS-UNCHANGED-系统提示"),
		replayPolicyText(model.RoleUser, "EARLY-USER-OLD"),
		replayPolicyText(model.RoleAssistant, "EARLY-ASSISTANT-OLD"),
		replayPolicyText(model.RoleUser, "LAST-USER-主体完整保留-请基于文件修改"),
		replayPolicyCall("call_big", "Read", `"path":"huge.txt"`),
		replayPolicyTool("call_big", bigText),
	}
	const budget = NativeV3ReplayMaxBytes
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: budget,
		BuildPrompt: func(s string) string { return s + "\n\n[rules] keep going" },
		Measure:     replayPolicyJSONMeasure,
	})
	if got := replayPolicyJSONMeasure(res.Prompt); got > budget {
		t.Fatalf("huge current tool output measure = %d > budget %d", got, budget)
	}
	if !res.Partial || res.Compacted {
		t.Fatalf("work-loop internal truncation want Partial=true Compacted=false, got %v/%v", res.Partial, res.Compacted)
	}
	if strings.Contains(res.Prompt, "[folded") {
		t.Fatal("work-loop huge tool shrink must not use folding")
	}
	for _, want := range []string{"HUGE-SYS-UNCHANGED-系统提示", "LAST-USER-主体完整保留-请基于文件修改", "BIG-HEAD-SENTINEL", "BIG-TAIL-SENTINEL", "[truncated ", "[tool result for call_big |"} {
		if !strings.Contains(res.Prompt, want) {
			t.Fatalf("missing expected content %q after huge tool truncation", want)
		}
	}
	replayPolicyAssertToolPairing(t, res.Prompt)
}

func TestPrepareUnifiedReplayJSONEscapeBudget(t *testing.T) {
	esc := strings.Repeat(`<>&"'`, 3_000)
	var msgs []model.Message
	msgs = append(msgs, replayPolicyText(model.RoleSystem, "ESC-SYS"))
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("esc_%02d", i)
		body := fmt.Sprintf("ESC-TURN-%02d ", i) + esc + fmt.Sprintf(" 中文结尾%d", i)
		msgs = append(msgs, replayPolicyCall(id, "Run", ""), replayPolicyTool(id, body))
	}
	msgs = append(msgs,
		replayPolicyText(model.RoleUser, "最后一轮指令"),
		replayPolicyCall("esc_tail", "Run", ""),
		replayPolicyTool("esc_tail", "tail tool "+esc),
	)

	attachedIdx, _ := upstream.LastUserImage(msgs)
	origJoined := upstream.JoinNativeBlocks(upstream.RenderMessageBlocks(msgs, nil, attachedIdx), 0)
	const budget = NativeV3ReplayMaxBytes
	if len(origJoined) >= budget {
		t.Fatalf("precondition: raw joined %d should be below byte budget %d", len(origJoined), budget)
	}
	buildPrompt := func(s string) string { return "PREFIX-RULES\n" + s + "\nSUFFIX" }
	if replayPolicyJSONMeasure(buildPrompt(origJoined)) <= budget {
		t.Fatalf("precondition: escaped JSON measure %d should exceed budget %d", replayPolicyJSONMeasure(buildPrompt(origJoined)), budget)
	}
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: budget,
		BuildPrompt: buildPrompt,
		Measure:     replayPolicyJSONMeasure,
	})
	if got := replayPolicyJSONMeasure(res.Prompt); got > budget {
		t.Fatalf("escape-inflated prompt measure = %d > budget %d", got, budget)
	}
	if !res.Partial && !res.Compacted {
		t.Fatal("escape-driven over-budget replay must report Partial or Compacted")
	}

	limit := 50_000
	dual := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		Limit:       limit,
		BudgetBytes: budget,
		BuildPrompt: func(s string) string { return s },
		Measure:     replayPolicyJSONMeasure,
	})
	if got := replayPolicyJSONMeasure(dual.Prompt); got > budget {
		t.Fatalf("dual limit measure = %d > %d", got, budget)
	}
	if got := utf8.RuneCountInString(dual.Prompt); got > limit {
		t.Fatalf("dual limit runes = %d > %d", got, limit)
	}
}

func TestPrepareUnifiedReplayContiguousRecentGroups(t *testing.T) {
	var msgs []model.Message
	msgs = append(msgs,
		replayPolicyText(model.RoleSystem, "SYS-CONTIG"),
		replayPolicyText(model.RoleUser, "EARLIEST-ANCHOR"),
		replayPolicyText(model.RoleAssistant, "OLD-MID "+strings.Repeat("o", 15*1024)),
		replayPolicyText(model.RoleUser, "BAIT-TINY "+strings.Repeat("b", 200)),
		replayPolicyText(model.RoleAssistant, "NEAR2-HUGE-BLOCK "+strings.Repeat("H", 60*1024)),
		replayPolicyText(model.RoleUser, "NEAR1-MID "+strings.Repeat("m", 4*1024)),
	)
	nearCall := replayPolicyCall("near_a", "fn_a", `"tag":"NEAR0-CALL"`)
	nearCall.ToolCalls = append(nearCall.ToolCalls, model.ToolCall{
		ID: "near_b", Type: "function", Function: model.ToolFunction{Name: "fn_b", Arguments: `{"id":"near_b"}`},
	})
	msgs = append(msgs,
		nearCall,
		replayPolicyTool("near_a", "NEAR0-RES-A "+strings.Repeat("a", 1200)),
		replayPolicyTool("near_b", "NEAR0-RES-B "+strings.Repeat("b", 1200)),
		replayPolicyText(model.RoleUser, "CURRENT-WORK-USER"),
		replayPolicyCall("call_tail", "fn_tail", `"tag":"TAIL-CALL"`),
		replayPolicyTool("call_tail", "TAIL-TOOL-RESULT"),
	)

	const budget = 12 * 1024
	res := prepareUnifiedReplay(UnifiedReplayInput{
		Messages:    msgs,
		BudgetBytes: budget,
		BuildPrompt: func(s string) string { return s },
		Measure:     replayPolicyJSONMeasure,
	})
	if got := replayPolicyJSONMeasure(res.Prompt); got > budget {
		t.Fatalf("measure = %d > budget %d", got, budget)
	}
	for _, want := range []string{"NEAR1-MID", "NEAR0-CALL", "NEAR0-RES-A", "NEAR0-RES-B", "CURRENT-WORK-USER", "TAIL-TOOL-RESULT", "history truncated"} {
		if !strings.Contains(res.Prompt, want) {
			t.Fatalf("expected retained recent contiguous content %q missing", want)
		}
	}
	for _, absent := range []string{"NEAR2-HUGE-BLOCK", "BAIT-TINY", "OLD-MID"} {
		if strings.Contains(res.Prompt, absent) {
			t.Fatalf("found %q which must be omitted (no jumping over a large group to steal smaller older ones)", absent)
		}
	}
	posAnchor := strings.Index(res.Prompt, "EARLIEST-ANCHOR")
	posMarker := strings.Index(res.Prompt, "history truncated")
	posNear1 := strings.Index(res.Prompt, "NEAR1-MID")
	posNear0 := strings.Index(res.Prompt, "NEAR0-CALL")
	posCur := strings.Index(res.Prompt, "CURRENT-WORK-USER")
	if !(posAnchor >= 0 && posAnchor < posMarker && posMarker < posNear1 && posNear1 < posNear0 && posNear0 < posCur) {
		t.Fatalf("time position/order violated: anchor=%d marker=%d near1=%d near0=%d cur=%d", posAnchor, posMarker, posNear1, posNear0, posCur)
	}
	replayPolicyAssertToolPairing(t, res.Prompt)
}

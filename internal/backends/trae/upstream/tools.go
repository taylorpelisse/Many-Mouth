package upstream

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

const (
	ToolStartMarker  = "<trae_mouth_tool_call>"
	ToolEndMarker    = "</trae_mouth_tool_call>"
	LegacyCallPrefix = "[client tool call]"
)

// ParsedToolCall 是从模型输出中解析出的工具调用。
type ParsedToolCall struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

func decodeJSONUseNumber(raw []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}

var reJSONInteger = regexp.MustCompile(`^[+-]?\d+$`)

func formatToolFloat(f float64) string {
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

var (
	reDSMLTag     = regexp.MustCompile(`(?is)<\s*/?\s*(?:\|\s*\|?\s*DSML\s*\|\s*\|?)\s*(tool_calls|function_calls|calls|invoke|parameter)\b([^>]*)>`)
	reToolCall    = regexp.MustCompile(`(?is)<tool_call>\s*(.*?)\s*</(?:\w+:)?tool_call>`)
	reDoubaoCall  = regexp.MustCompile(`(?is)<\|FunctionCallBegin\|>\s*(.*?)\s*<\|FunctionCallEnd\|>`)
	reXMLFuncOpen = regexp.MustCompile(`(?i)<?\s*function\s*=\s*"?([^"\s<>]+)"?\s*(?:>|<)|<invoke\s+name\s*=\s*"([^"]+)"[^>]*>`)
	reXMLParam    = regexp.MustCompile(`(?is)<parameter\s*=\s*"?([^"\s<>]+)"?\s*[^>]*>(.*?)</parameter>|<parameter\s+name\s*=\s*"([^"]+)"[^>]*>(.*?)</parameter>`)
	reBareParam   = regexp.MustCompile(`(?is)<([A-Za-z_][\w.\-]*)\s*>(.*?)</parameter>`)
	reBareKV      = regexp.MustCompile(`(?i)([A-Za-z_][\w.\-]*)\s*=\s*("[^"]*"|'[^']*'|[^\s,;<>"')\]]+)`)
	reToolNameTag = regexp.MustCompile(`(?i)<name>\s*([^<>]+?)\s*</name>`)
	reArgsTag     = regexp.MustCompile(`(?is)<args>\s*(.*?)\s*</args>`)
	reTagParam    = regexp.MustCompile(`(?is)<([A-Za-z_][\w.\-]*)>\s*(.*?)\s*</([A-Za-z_][\w.\-]*)>`)
	reLegacyCall  = regexp.MustCompile(`^\[client tool call\]\s+id=(\S*)\s+name=(\S+)\s+arguments=(.*)$`)
	reFencedTail  = regexp.MustCompile("(?s)```[A-Za-z0-9_+.\\-]*[ \\t]*\\r?\\n?(.*?)```[ \\t\\r\\n]*\\z")
	reDSMLHint    = regexp.MustCompile(`(?i)dsml`)
)

func parseLegacyClientCall(line string) *ParsedToolCall {
	text := strings.TrimSpace(line)
	if !strings.HasPrefix(text, LegacyCallPrefix) {
		return nil
	}
	m := reLegacyCall.FindStringSubmatch(text)
	if len(m) != 4 {
		return nil
	}
	name := strings.TrimSpace(m[2])
	if name == "" {
		return nil
	}
	var args map[string]any
	if err := decodeJSONUseNumber([]byte(strings.TrimSpace(m[3])), &args); err != nil {
		return nil
	}
	if args == nil {
		args = map[string]any{}
	}
	return &ParsedToolCall{Name: name, Arguments: args}
}

func splitLegacyCalls(text string) (string, []ParsedToolCall) {
	lines := strings.SplitAfter(text, "\n")
	var clean strings.Builder
	var calls []ParsedToolCall
	for _, line := range lines {
		if call := parseLegacyClientCall(line); call != nil {
			calls = append(calls, *call)
			continue
		}
		clean.WriteString(line)
	}
	return clean.String(), calls
}

// codeRange 表示正文中一段 Markdown 代码区域（行内代码或围栏代码块）。
type codeRange struct {
	start int
	end   int
}

// markdownCodeRanges 返回按出现顺序排列的 Markdown 代码区域 [start, end)。
// 行内反引号未闭合时不视为代码；未闭合的围栏延伸到正文末尾（流式输出中途按代码处理）。
func markdownCodeRanges(text string) []codeRange {
	if text == "" {
		return nil
	}
	var ranges []codeRange
	var fenceChar byte
	var fenceLen int
	fenceStart := -1
	for lineStart := 0; lineStart <= len(text); {
		lineEnd := strings.IndexByte(text[lineStart:], '\n')
		if lineEnd < 0 {
			lineEnd = len(text)
		} else {
			lineEnd += lineStart
		}
		line := text[lineStart:lineEnd]
		trimmed := strings.TrimLeft(line, " \t")
		indent := len(line) - len(trimmed)
		if fenceLen > 0 {
			if indent <= 3 && fenceClose(trimmed, fenceChar, fenceLen) {
				ranges = append(ranges, codeRange{start: fenceStart, end: lineEnd})
				fenceChar, fenceLen, fenceStart = 0, 0, -1
			}
		} else if indent <= 3 {
			if ch, n, rest, ok := fenceOpen(trimmed); ok {
				// 围栏信息串不能包含反引号。
				if ch != '`' || !strings.ContainsRune(rest, '`') {
					fenceChar, fenceLen = ch, n
					fenceStart = lineStart
				}
			}
		}
		if lineEnd >= len(text) {
			break
		}
		lineStart = lineEnd + 1
	}
	if fenceLen > 0 && fenceStart >= 0 {
		ranges = append(ranges, codeRange{start: fenceStart, end: len(text)})
	}
	ranges = append(ranges, inlineCodeRanges(text)...)
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].start == ranges[j].start {
			return ranges[i].end > ranges[j].end
		}
		return ranges[i].start < ranges[j].start
	})
	return mergeCodeRanges(ranges)
}

func fenceOpen(trimmed string) (byte, int, string, bool) {
	if len(trimmed) < 3 || (trimmed[0] != '`' && trimmed[0] != '~') {
		return 0, 0, "", false
	}
	ch := trimmed[0]
	n := 0
	for n < len(trimmed) && trimmed[n] == ch {
		n++
	}
	if n < 3 {
		return 0, 0, "", false
	}
	return ch, n, trimmed[n:], true
}

func fenceClose(trimmed string, ch byte, minLen int) bool {
	n := 0
	for n < len(trimmed) && trimmed[n] == ch {
		n++
	}
	if n < minLen {
		return false
	}
	return strings.TrimSpace(trimmed[n:]) == ""
}

func inlineCodeRanges(text string) []codeRange {
	var ranges []codeRange
	for i := 0; i < len(text); {
		if text[i] != '`' {
			i++
			continue
		}
		n := 0
		for i+n < len(text) && text[i+n] == '`' {
			n++
		}
		// 在同一行内寻找等长反引号串作为闭合标记。
		closeAt := -1
		for j := i + n; j < len(text); {
			if text[j] == '\n' {
				break
			}
			if text[j] != '`' {
				j++
				continue
			}
			m := 0
			for j+m < len(text) && text[j+m] == '`' {
				m++
			}
			if m == n {
				closeAt = j
				break
			}
			j += m
		}
		if closeAt < 0 {
			i += n
			continue
		}
		ranges = append(ranges, codeRange{start: i, end: closeAt + n})
		i = closeAt + n
	}
	return ranges
}

func mergeCodeRanges(ranges []codeRange) []codeRange {
	if len(ranges) == 0 {
		return nil
	}
	out := make([]codeRange, 0, len(ranges))
	for _, r := range ranges {
		if len(out) > 0 && r.start <= out[len(out)-1].end {
			if r.end > out[len(out)-1].end {
				out[len(out)-1].end = r.end
			}
			continue
		}
		out = append(out, r)
	}
	return out
}

// inCodeRange 判断 index 是否落在任意代码区域内。
func inCodeRange(ranges []codeRange, index int) bool {
	for _, r := range ranges {
		if index >= r.start && index < r.end {
			return true
		}
	}
	return false
}

// indexInCodeRanges 在 text 中寻找 pattern 并忽略代码区域内的命中。
func indexInCodeRanges(text, pattern string, ranges []codeRange) int {
	if pattern == "" || len(ranges) == 0 {
		return strings.Index(text, pattern)
	}
	offset := 0
	for {
		idx := strings.Index(text[offset:], pattern)
		if idx < 0 {
			return -1
		}
		idx += offset
		if !inCodeRange(ranges, idx) {
			return idx
		}
		offset = idx + len(pattern)
	}
}

// indexInCodeRangesFold 同 indexInCodeRanges，忽略大小写。
func indexInCodeRangesFold(text, pattern string, ranges []codeRange) int {
	if pattern == "" || len(ranges) == 0 {
		return strings.Index(strings.ToLower(text), strings.ToLower(pattern))
	}
	lowerText := strings.ToLower(text)
	lowerPattern := strings.ToLower(pattern)
	offset := 0
	for {
		idx := strings.Index(lowerText[offset:], lowerPattern)
		if idx < 0 {
			return -1
		}
		idx += offset
		if !inCodeRange(ranges, idx) {
			return idx
		}
		offset = idx + len(lowerPattern)
	}
}

func nativeCallArguments(raw any) map[string]any {
	if m, ok := raw.(map[string]any); ok {
		return m
	}
	if s, ok := raw.(string); ok {
		var parsed any
		if decodeJSONUseNumber([]byte(s), &parsed) == nil {
			if m, ok := parsed.(map[string]any); ok {
				return m
			}
			return map[string]any{"value": parsed}
		}
		return map[string]any{"value": s}
	}
	return map[string]any{"value": raw}
}

func callFieldName(item, function map[string]any) string {
	for _, src := range []map[string]any{function, item} {
		for _, key := range []string{"name", "tool_name", "tool_call_name"} {
			if v := strings.TrimSpace(stringField(src, key)); v != "" {
				return v
			}
		}
	}
	return ""
}

func callFieldArguments(item, function map[string]any) any {
	for _, src := range []map[string]any{function, item} {
		for _, key := range []string{"arguments", "input", "args", "parameters"} {
			if v, ok := src[key]; ok && v != nil {
				return v
			}
		}
	}
	return map[string]any{}
}

func parseJSONToolCalls(block string) []ParsedToolCall {
	var data any
	if err := decodeJSONUseNumber([]byte(block), &data); err != nil {
		start := strings.Index(block, "{")
		end := strings.LastIndex(block, "}")
		if start < 0 || end <= start {
			return nil
		}
		if decodeJSONUseNumber([]byte(block[start:end+1]), &data) != nil {
			return nil
		}
	}
	var items []any
	switch v := data.(type) {
	case map[string]any:
		if arr, ok := v["tool_calls"].([]any); ok {
			items = arr
		} else {
			items = []any{v}
		}
	case []any:
		items = v
	}
	var calls []ParsedToolCall
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		function, ok := item["function"].(map[string]any)
		if !ok {
			function = item
		}
		name := callFieldName(item, function)
		if name == "" {
			continue
		}
		calls = append(calls, ParsedToolCall{Name: name, Arguments: nativeCallArguments(callFieldArguments(item, function))})
	}
	return calls
}

func parseXMLToolCalls(block string) []ParsedToolCall {
	block = regexp.MustCompile(`(?i)<\s*(?:\|\s*\|?\s*DSML\s*\|\s*\|?)\s*`).ReplaceAllString(block, "<")
	openings := reXMLFuncOpen.FindAllStringSubmatchIndex(block, -1)
	var calls []ParsedToolCall
	for i, idx := range openings {
		match := reXMLFuncOpen.FindStringSubmatch(block[idx[0]:idx[1]])
		if match == nil {
			continue
		}
		name := strings.TrimSpace(firstNonEmpty(match[1], match[2]))
		if name == "" {
			continue
		}
		start := idx[1]
		end := len(block)
		if i+1 < len(openings) {
			end = openings[i+1][0]
		}
		body := block[start:end]
		args := map[string]any{}
		for _, pm := range reXMLParam.FindAllStringSubmatch(body, -1) {
			key := strings.TrimSpace(firstNonEmpty(pm[1], pm[3]))
			if key == "" {
				continue
			}
			value := pm[2]
			if pm[1] == "" {
				value = pm[4]
			}
			args[key] = strings.Trim(value, "\n")
		}
		calls = append(calls, ParsedToolCall{Name: name, Arguments: args})
	}
	if len(calls) > 0 {
		return calls
	}
	if named := parseNameArgsCalls(block); len(named) > 0 {
		return named
	}
	for _, segment := range regexp.MustCompile(`(?i)</function\s*>`).Split(block, -1) {
		nameMatch := regexp.MustCompile(`(?i)^\s*(?:<tool_call>\s*)?([A-Za-z_][\w.\-]*)`).FindStringSubmatch(segment)
		if nameMatch == nil {
			continue
		}
		args := map[string]any{}
		for _, pm := range reXMLParam.FindAllStringSubmatch(segment, -1) {
			key := strings.TrimSpace(firstNonEmpty(pm[1], pm[3]))
			if key == "" {
				continue
			}
			value := pm[2]
			if pm[1] == "" {
				value = pm[4]
			}
			if _, exists := args[key]; !exists {
				args[key] = strings.Trim(value, "\n")
			}
		}
		for _, pm := range reBareParam.FindAllStringSubmatch(segment, -1) {
			key := pm[1]
			switch strings.ToLower(key) {
			case "tool_call", "function", "parameter", "arg_value", "function_calls":
				continue
			}
			if _, exists := args[key]; !exists {
				args[key] = strings.Trim(pm[2], "\n")
			}
		}
		if len(args) == 0 && strings.Contains(strings.ToLower(segment), "<tool_call") {
			for _, pm := range reBareKV.FindAllStringSubmatch(segment, -1) {
				if _, exists := args[pm[1]]; !exists {
					args[pm[1]] = strings.Trim(pm[2], "\"'")
				}
			}
		}
		if len(args) == 0 {
			continue
		}
		calls = append(calls, ParsedToolCall{Name: strings.TrimSpace(nameMatch[1]), Arguments: args})
	}
	return calls
}

func parseNameArgsCalls(block string) []ParsedToolCall {
	nameMatch := reToolNameTag.FindStringSubmatch(block)
	if nameMatch == nil {
		return nil
	}
	name := strings.TrimSpace(nameMatch[1])
	if name == "" {
		return nil
	}
	rest := block[strings.Index(block, nameMatch[0])+len(nameMatch[0]):]
	argsMatch := reArgsTag.FindStringSubmatch(rest)
	if strings.Contains(strings.ToLower(rest), "<args") && argsMatch == nil {
		return nil
	}
	body := rest
	if argsMatch != nil {
		body = argsMatch[1]
	}
	args := map[string]any{}
	stripped := strings.TrimSpace(body)
	if strings.HasPrefix(stripped, "{") {
		var parsed map[string]any
		if decodeJSONUseNumber([]byte(stripped), &parsed) != nil {
			return nil
		}
		args = parsed
	}
	if len(args) == 0 {
		for _, pm := range reXMLParam.FindAllStringSubmatch(body, -1) {
			key := strings.TrimSpace(firstNonEmpty(pm[1], pm[3]))
			if key == "" {
				continue
			}
			value := pm[2]
			if pm[1] == "" {
				value = pm[4]
			}
			args[key] = strings.Trim(value, "\n")
		}
	}
	if len(args) == 0 {
		for _, pm := range reTagParam.FindAllStringSubmatch(body, -1) {
			if strings.EqualFold(pm[1], pm[3]) {
				args[pm[1]] = strings.Trim(pm[2], "\n")
			}
		}
	}
	if len(args) == 0 && argsMatch != nil {
		return nil
	}
	return []ParsedToolCall{{Name: name, Arguments: args}}
}

func parseToolBlock(block string) []ParsedToolCall {
	block = strings.TrimSpace(block)
	if block == "" {
		return nil
	}
	if calls := parseJSONToolCalls(block); len(calls) > 0 {
		return calls
	}
	return parseXMLToolCalls(block)
}

// extractNativeToolCalls 从正文中提取原生工具标记，返回可见文本、调用、未闭合尾部。
// Markdown 行内代码与围栏代码块中的标记只作为正文，不参与提取。
func extractNativeToolCalls(text string, final bool) (string, []ParsedToolCall, string, bool) {
	var calls []ParsedToolCall
	visible, dsmlCalls, dsmlTail, truncated := scanDSML(text, final)
	calls = append(calls, dsmlCalls...)
	visible = replaceRegexOutsideCode(visible, reToolCall, func(match string) string {
		sub := reToolCall.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		parsed := parseJSONToolCalls(sub[1])
		if len(parsed) == 0 {
			parsed = parseXMLToolCalls(sub[1])
		}
		calls = append(calls, parsed...)
		return ""
	})
	visible = replaceRegexOutsideCode(visible, reDoubaoCall, func(match string) string {
		sub := reDoubaoCall.FindStringSubmatch(match)
		if len(sub) == 2 {
			calls = append(calls, parseJSONToolCalls(sub[1])...)
		}
		return ""
	})
	codeRanges := markdownCodeRanges(visible)
	if reDSMLHint.MatchString(visible) {
		start := 0
		if pos, _, outside := firstOutsideCode(reDSMLOpenCheck, visible, codeRanges); pos >= 0 {
			start = pos
		} else if !outside {
			// 文本里有 DSML 字样，但代码区域外没有 DSML 起始标记：按普通正文保留。
			start = -1
		}
		if start >= 0 {
			hybrid := salvageNativeXML(visible[start:])
			if len(hybrid) > 0 {
				for _, call := range hybrid {
					found := false
					for _, existing := range calls {
						if existing.Name == call.Name && fmt.Sprint(existing.Arguments) == fmt.Sprint(call.Arguments) {
							found = true
							break
						}
					}
					if !found {
						calls = append(calls, call)
					}
				}
				visible = visible[:start]
			}
		}
	}
	openings := []int{}
	for _, pat := range []string{"<tool_call>", "<|functioncallbegin|>"} {
		if idx := indexInCodeRangesFold(visible, pat, codeRanges); idx >= 0 {
			openings = append(openings, idx)
		}
	}
	if len(openings) > 0 {
		start := openings[0]
		for _, idx := range openings[1:] {
			if idx < start {
				start = idx
			}
		}
		tail := visible[start:] + dsmlTail
		if final {
			xmlCalls := salvageNativeXML(tail)
			if len(xmlCalls) > 0 {
				calls = append(calls, xmlCalls...)
				return visible[:start], calls, "", truncated
			}
		}
		return visible[:start], calls, tail, truncated
	}
	return visible, calls, dsmlTail, truncated
}

// replaceRegexOutsideCode 按正则替换文本，但跳过起点落在 Markdown 代码区域内的匹配。
func replaceRegexOutsideCode(text string, re *regexp.Regexp, fn func(match string) string) string {
	if text == "" {
		return text
	}
	ranges := markdownCodeRanges(text)
	if len(ranges) == 0 {
		return re.ReplaceAllStringFunc(text, fn)
	}
	matches := re.FindAllStringIndex(text, -1)
	if len(matches) == 0 {
		return text
	}
	var b strings.Builder
	last := 0
	changed := false
	for _, m := range matches {
		if inCodeRange(ranges, m[0]) {
			continue
		}
		b.WriteString(text[last:m[0]])
		b.WriteString(fn(text[m[0]:m[1]]))
		last = m[1]
		changed = true
	}
	if !changed {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// firstOutsideCode 返回正则首个不在代码区域内的匹配起点；第二项表示是否存在命中但全在代码内。
func firstOutsideCode(re *regexp.Regexp, text string, ranges []codeRange) (int, int, bool) {
	matches := re.FindAllStringIndex(text, -1)
	if len(matches) == 0 {
		return -1, -1, false
	}
	for _, m := range matches {
		if !inCodeRange(ranges, m[0]) {
			return m[0], m[1], false
		}
	}
	return -1, -1, true
}

func partialMarkerSuffix(text, marker string) int {
	limit := len(text)
	if len(marker)-1 < limit {
		limit = len(marker) - 1
	}
	for size := limit; size > 0; size-- {
		if strings.HasSuffix(text, marker[:size]) {
			return size
		}
	}
	return 0
}

var nativeMarkers = []string{
	"<||dsml||tool_calls>", "<||dsml||function_calls>", "<||dsml||calls>",
	"<tool_call>", "<|functioncallbegin|>",
}

func partialNativeSuffix(text string) int {
	index := strings.LastIndex(text, "<")
	if index < 0 {
		return 0
	}
	fragment := text[index:]
	compact := strings.ToLower(strings.ReplaceAll(fragment, "｜", "|"))
	compact = regexp.MustCompile(`\s+`).ReplaceAllString(compact, "")
	compact = regexp.MustCompile(`\|+`).ReplaceAllString(compact, "||")
	if compact == "" {
		return 0
	}
	for _, marker := range nativeMarkers {
		if strings.HasPrefix(marker, compact) {
			return len(fragment)
		}
	}
	return 0
}

// schemaMatches 判断参数键与工具 schema 完全吻合：无未知键、必填项齐备。
func schemaMatches(arguments, schema map[string]any) bool {
	properties, ok := schema["properties"].(map[string]any)
	if !ok || len(properties) == 0 {
		return false
	}
	for key := range arguments {
		if _, exists := properties[key]; !exists {
			return false
		}
	}
	if required, ok := schema["required"].([]any); ok {
		for _, item := range required {
			if key, ok := item.(string); ok {
				if _, exists := arguments[key]; !exists {
					return false
				}
			}
		}
	}
	return true
}

func callArgumentsMapping(arguments any) (map[string]any, bool) {
	if s, ok := arguments.(string); ok {
		var parsed any
		if decodeJSONUseNumber([]byte(s), &parsed) != nil {
			return nil, false
		}
		arguments = parsed
	}
	if m, ok := arguments.(map[string]any); ok {
		return m, true
	}
	return nil, false
}

// RecoverFencedJSONCalls 把模型写在 ```json 围栏里的裸参数对象还原成工具调用，
// 参考 ide_chat.py recover_fenced_json_calls。
func RecoverFencedJSONCalls(text string, toolSchemas map[string]map[string]any) (string, []ParsedToolCall, bool) {
	if text == "" || len(toolSchemas) == 0 {
		return text, nil, false
	}
	loc := reFencedTail.FindStringSubmatchIndex(text)
	if loc == nil {
		return text, nil, false
	}
	body := strings.TrimSpace(text[loc[2]:loc[3]])
	if body == "" {
		return text, nil, false
	}
	var data any
	if decodeJSONUseNumber([]byte(body), &data) != nil {
		return text, nil, false
	}
	var items []any
	if arr, ok := data.([]any); ok {
		items = arr
	} else {
		items = []any{data}
	}
	if len(items) == 0 {
		return text, nil, false
	}
	for _, item := range items {
		if _, ok := item.(map[string]any); !ok {
			return text, nil, false
		}
	}
	var calls []ParsedToolCall
	ambiguous := false
	for _, raw := range items {
		item := raw.(map[string]any)
		function, _ := item["function"].(map[string]any)
		if function == nil {
			function = map[string]any{}
		}
		name := callFieldName(item, function)
		if name != "" {
			arguments, ok := callArgumentsMapping(callFieldArguments(item, function))
			_, declared := toolSchemas[name]
			if !ok || !declared {
				return text, nil, true
			}
			calls = append(calls, ParsedToolCall{Name: name, Arguments: arguments})
			continue
		}
		var candidates []string
		for key, schema := range toolSchemas {
			if schemaMatches(item, schema) {
				candidates = append(candidates, key)
			}
		}
		if len(candidates) == 1 {
			calls = append(calls, ParsedToolCall{Name: candidates[0], Arguments: item})
		} else if len(candidates) > 1 {
			ambiguous = true
		} else {
			return text, nil, false
		}
	}
	if ambiguous || len(calls) == 0 {
		return text, nil, true
	}
	return strings.TrimRight(text[:loc[0]], " \t\r\n"), calls, false
}

// ParseToolBlock 从 <trae_mouth_tool_call> 块中解析 JSON 调用（导出供收尾回收）。
func ParseToolBlock(block string) []ParsedToolCall { return parseToolBlock(block) }

// ParseJSONToolCalls 解析裸 JSON 调用（导出供收尾回收）。
func ParseJSONToolCalls(block string) []ParsedToolCall { return parseJSONToolCalls(block) }

// SalvageNativeXML 回收漏在正文里的 XML 调用。
func SalvageNativeXML(text string) []ParsedToolCall { return salvageNativeXML(text) }

// LooksLikeCallAttempt 判断整段是否像一次（可能截断的）工具调用。
func LooksLikeCallAttempt(text string) bool { return looksLikeCallAttempt(text) }

// ToolSchemaMap 返回客户端工具名到参数 schema 的映射。
func ToolSchemaMap(tools []model.Tool) map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, tool := range tools {
		name := strings.TrimSpace(tool.Function.Name)
		if name == "" {
			continue
		}
		schema := map[string]any{}
		if len(tool.Function.Parameters) > 0 {
			var parsed any
			if json.Unmarshal(tool.Function.Parameters, &parsed) == nil {
				if m, ok := parsed.(map[string]any); ok {
					schema = m
				}
			}
		}
		out[name] = schema
	}
	return out
}

// ToolBlockFilter 过滤模型输出里的工具调用标记并解析调用。
type ToolBlockFilter struct {
	seen             map[string]bool
	Incomplete       string
	NativeIncomplete string
	NativeTruncated  bool
	AllowToolCalls   bool
}

func NewToolBlockFilter(allow bool) *ToolBlockFilter {
	return &ToolBlockFilter{seen: map[string]bool{}, AllowToolCalls: allow}
}

func (f *ToolBlockFilter) Feed(text string, final bool) (string, []ParsedToolCall) {
	if f == nil || !f.AllowToolCalls {
		return text, nil
	}
	if f.seen == nil {
		f.seen = map[string]bool{}
	}
	var visible strings.Builder
	var calls []ParsedToolCall
	position := 0
	f.Incomplete = ""
	f.NativeIncomplete = ""
	codeRanges := markdownCodeRanges(text)
	for {
		start := indexInCodeRanges(text[position:], ToolStartMarker, shiftedCodeRanges(codeRanges, position))
		if start < 0 {
			tail := text[position:]
			hold := partialMarkerSuffix(tail, ToolStartMarker)
			if hold > 0 && inCodeRange(codeRanges, len(text)-hold) {
				hold = 0
			}
			if hold > 0 {
				f.Incomplete = tail[len(tail)-hold:]
				tail = tail[:len(tail)-hold]
			}
			visible.WriteString(tail)
			break
		}
		start += position
		visible.WriteString(text[position:start])
		endStart := indexInCodeRanges(text[start+len(ToolStartMarker):], ToolEndMarker, shiftedCodeRanges(codeRanges, start+len(ToolStartMarker)))
		if endStart < 0 {
			f.Incomplete = text[start+len(ToolStartMarker):]
			break
		}
		end := start + len(ToolStartMarker) + endStart
		block := text[start+len(ToolStartMarker) : end]
		calls = append(calls, parseToolBlock(block)...)
		position = end + len(ToolEndMarker)
	}
	visibleText, legacyCalls := splitLegacyCallsOutsideCode(visible.String())
	calls = append(calls, legacyCalls...)
	visibleText, nativeCalls, nativeIncomplete, truncated := extractNativeToolCalls(visibleText, final)
	calls = append(calls, nativeCalls...)
	f.NativeIncomplete = nativeIncomplete
	f.NativeTruncated = truncated
	hold := 0
	if !final && nativeIncomplete == "" {
		hold = partialNativeSuffixOutsideCode(visibleText)
	}
	if hold > 0 {
		visibleText = visibleText[:len(visibleText)-hold]
	}
	var fresh []ParsedToolCall
	for _, call := range calls {
		keyBytes, _ := json.Marshal(call)
		key := string(keyBytes)
		if f.seen[key] {
			continue
		}
		f.seen[key] = true
		fresh = append(fresh, call)
	}
	return visibleText, fresh
}

// shiftedCodeRanges 把代码区域按基准偏移平移，便于在 text[offset:] 子串上复用。
func shiftedCodeRanges(ranges []codeRange, offset int) []codeRange {
	if offset == 0 || len(ranges) == 0 {
		return ranges
	}
	out := make([]codeRange, 0, len(ranges))
	for _, r := range ranges {
		if r.end <= offset {
			continue
		}
		start := r.start - offset
		if start < 0 {
			start = 0
		}
		out = append(out, codeRange{start: start, end: r.end - offset})
	}
	return out
}

// splitLegacyCallsOutsideCode 同 splitLegacyCalls，但跳过 Markdown 代码区域内的行。
func splitLegacyCallsOutsideCode(text string) (string, []ParsedToolCall) {
	ranges := markdownCodeRanges(text)
	if len(ranges) == 0 {
		return splitLegacyCalls(text)
	}
	lines := strings.SplitAfter(text, "\n")
	var clean strings.Builder
	var calls []ParsedToolCall
	offset := 0
	for _, line := range lines {
		if !inCodeRange(ranges, offset) {
			if call := parseLegacyClientCall(line); call != nil {
				calls = append(calls, *call)
				offset += len(line)
				continue
			}
		}
		clean.WriteString(line)
		offset += len(line)
	}
	return clean.String(), calls
}

// partialNativeSuffixOutsideCode 只认代码区域之外的不完整标记前缀。
func partialNativeSuffixOutsideCode(text string) int {
	hold := partialNativeSuffix(text)
	if hold == 0 {
		return 0
	}
	ranges := markdownCodeRanges(text)
	if inCodeRange(ranges, len(text)-hold) {
		return 0
	}
	return hold
}

// TextAccumulator 处理累计快照或增量文本。
type TextAccumulator struct{ Text string }

func (a *TextAccumulator) Add(fragment string) string {
	if fragment == "" {
		return ""
	}
	if strings.HasPrefix(fragment, a.Text) {
		delta := fragment[len(a.Text):]
		a.Text = fragment
		return delta
	}
	if strings.HasPrefix(a.Text, fragment) {
		return ""
	}
	common := 0
	limit := len(a.Text)
	if len(fragment) < limit {
		limit = len(fragment)
	}
	for common < limit && a.Text[common] == fragment[common] {
		common++
	}
	delta := fragment[common:]
	a.Text += delta
	return delta
}

func (a *TextAccumulator) AddDelta(fragment string) string {
	if fragment == "" {
		return ""
	}
	a.Text += fragment
	return fragment
}

// NormalizeToolArguments 修复常见工具参数错误，参考 ide_chat.py normalize_tool_arguments。
func NormalizeToolArguments(name string, arguments any, schema map[string]any, strict bool) (map[string]any, error) {
	args := map[string]any{}
	switch v := arguments.(type) {
	case nil:
	case map[string]any:
		args = v
	case string:
		var parsed any
		if err := decodeJSONUseNumber([]byte(v), &parsed); err != nil {
			if strict {
				return nil, fmt.Errorf("tool %q arguments are not valid JSON", name)
			}
			return map[string]any{"value": v}, nil
		}
		if m, ok := parsed.(map[string]any); ok {
			args = m
		} else {
			if strict {
				return nil, fmt.Errorf("tool %q arguments must be a JSON object", name)
			}
			return map[string]any{"value": parsed}, nil
		}
	default:
		if strict {
			return nil, fmt.Errorf("tool %q arguments must be a JSON object", name)
		}
		return map[string]any{"value": arguments}, nil
	}
	if schema == nil {
		return args, nil
	}
	properties, _ := schema["properties"].(map[string]any)
	required := map[string]bool{}
	if list, ok := schema["required"].([]any); ok {
		for _, item := range list {
			if s, ok := item.(string); ok {
				required[s] = true
			}
		}
	}
	for key, rawProp := range properties {
		prop, ok := rawProp.(map[string]any)
		if !ok {
			continue
		}
		if _, exists := args[key]; !exists {
			if def, ok := prop["default"]; ok {
				args[key] = def
			}
		}
	}
	for key, value := range args {
		prop, ok := properties[key].(map[string]any)
		if !ok || value == nil {
			continue
		}
		if s, ok := value.(string); ok && strings.TrimSpace(s) == "" {
			expected := prop["type"]
			if arr, ok := expected.([]any); ok {
				for _, item := range arr {
					if item != "null" {
						expected = item
						break
					}
				}
			}
			if expected != nil && expected != "string" && !required[key] {
				delete(args, key)
				continue
			}
		}
		if coerced, err := coerceToolValue(value, prop, name); err == nil {
			args[key] = coerced
		}
	}
	return args, nil
}

func coerceToolValue(value any, schema map[string]any, name string) (any, error) {
	expected := schema["type"]
	if arr, ok := expected.([]any); ok {
		for _, item := range arr {
			if item != "null" {
				expected = item
				break
			}
		}
	}
	switch expected {
	case "integer":
		if b, ok := value.(bool); ok {
			if b {
				return 1, nil
			}
			return 0, nil
		}
		if jn, ok := value.(json.Number); ok {
			if i, err := jn.Int64(); err == nil {
				return int(i), nil
			}
			if reJSONInteger.MatchString(strings.TrimSpace(jn.String())) {
				return jn, nil
			}
		}
		if n, ok := toInt(value); ok {
			return n, nil
		}
		return nil, fmt.Errorf("tool %q field expects integer", name)
	case "number":
		if b, ok := value.(bool); ok {
			if b {
				return 1, nil
			}
			return 0, nil
		}
		switch v := value.(type) {
		case json.Number:
			if _, err := strconv.ParseFloat(v.String(), 64); err == nil {
				return v, nil
			}
		case int:
			return v, nil
		case int64:
			return v, nil
		case float64:
			return v, nil
		case string:
			if s := strings.TrimSpace(v); s != "" {
				if f, err := strconv.ParseFloat(s, 64); err == nil {
					return f, nil
				}
			}
		}
		return nil, fmt.Errorf("tool %q field expects number", name)
	case "boolean":
		switch v := value.(type) {
		case bool:
			return v, nil
		case float64:
			if v == 0 || v == 1 {
				return v == 1, nil
			}
		case json.Number:
			if f, err := v.Float64(); err == nil && (f == 0 || f == 1) {
				return f == 1, nil
			}
		case string:
			lower := strings.ToLower(strings.TrimSpace(v))
			if lower == "true" || lower == "1" || lower == "yes" {
				return true, nil
			}
			if lower == "false" || lower == "0" || lower == "no" {
				return false, nil
			}
		}
		return nil, fmt.Errorf("tool %q field expects boolean", name)
	case "array":
		if _, ok := value.([]any); ok {
			return value, nil
		}
		if s, ok := value.(string); ok {
			var parsed []any
			if decodeJSONUseNumber([]byte(s), &parsed) == nil {
				return parsed, nil
			}
		}
		return nil, fmt.Errorf("tool %q field expects array", name)
	case "object":
		if _, ok := value.(map[string]any); ok {
			return value, nil
		}
		if s, ok := value.(string); ok {
			var parsed map[string]any
			if decodeJSONUseNumber([]byte(s), &parsed) == nil {
				return parsed, nil
			}
		}
		return nil, fmt.Errorf("tool %q field expects object", name)
	case "string":
		if _, ok := value.(string); !ok {
			switch v := value.(type) {
			case bool:
				if v {
					return "True", nil
				}
				return "False", nil
			case json.Number:
				return v.String(), nil
			case int:
				return strconv.Itoa(v), nil
			case int64:
				return strconv.FormatInt(v, 10), nil
			case float64:
				return formatToolFloat(v), nil
			}
		}
	}
	if enum, ok := schema["enum"].([]any); ok {
		if s, ok := value.(string); ok {
			for _, candidate := range enum {
				if cs, ok := candidate.(string); ok && strings.EqualFold(cs, s) {
					return cs, nil
				}
			}
		}
	}
	return value, nil
}

// ClipToolResult 按字节截断并保留头尾（用于原生 commit 回灌）。
func ClipToolResult(text, callID string) (string, bool) {
	if len(text) <= 15000 {
		return text, false
	}
	head := cutUTF8Bytes(text, 10000)
	tail := reverseString(cutUTF8Bytes(reverseString(text), 4000))
	omitted := utf8.RuneCountInString(text) - utf8.RuneCountInString(head) - utf8.RuneCountInString(tail)
	target := "（tool_call_id 用当前工具调用 id）"
	if callID != "" {
		target = fmt.Sprintf("（tool_call_id=%s）", callID)
	}
	marker := fmt.Sprintf("\n\n...[工具结果过长，中间已省略 %d 字符（原文共 %d 字符）。上面是开头，下面是结尾；需要中间内容时请调用 %s 工具%s，配合 offset/limit 分段读取，不要假设上面就是全部]...\n\n",
		omitted, utf8.RuneCountInString(text), ReadToolResultName, target)
	return head + marker + tail, true
}

func cutUTF8Bytes(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	raw := []byte(text)[:limit]
	for len(raw) > 0 && !utf8.Valid(raw) {
		raw = raw[:len(raw)-1]
	}
	return string(raw)
}

func reverseString(s string) string {
	r := []rune(s)
	for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
		r[i], r[j] = r[j], r[i]
	}
	return string(r)
}

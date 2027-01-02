package trae

import (
	"strings"
	"unicode/utf8"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func isImageContentType(typ string) bool {
	switch strings.ToLower(typ) {
	case "image_url", "image", "input_image":
		return true
	}
	return false
}

func truncateRunes(s string, limit int) string {
	if limit <= 0 || utf8.RuneCountInString(s) <= limit {
		return s
	}
	return string([]rune(s)[:limit])
}

// messageRunes 估算一条消息占用的字符量；非文本块（图片等）按等效字符计，
// 避免带图消息被当成小消息留在最近窗口里。
func messageRunes(msg model.Message) int {
	n := utf8.RuneCountInString(msg.Text()) + utf8.RuneCountInString(msg.Reasoning)
	for _, call := range msg.ToolCalls {
		n += utf8.RuneCountInString(call.Function.Name) + utf8.RuneCountInString(call.Function.Arguments)
	}
	for _, part := range msg.Content {
		typ := strings.ToLower(part.Type)
		if typ != "text" && typ != "input_text" && typ != "output_text" && typ != "" {
			n += 4000
		}
	}
	return n
}

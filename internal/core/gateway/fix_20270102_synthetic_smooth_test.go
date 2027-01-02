package gateway

import (
	"testing"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

func TestStreamSmoothPassesSyntheticIndependently(t *testing.T) {
	s := &streamSmoother{}
	_ = s.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "思考正文", Synthetic: false}, time.Now())
	out2 := s.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "压缩中…1/2", Synthetic: true}, time.Now())
	out3 := s.push(model.ChatEvent{Type: model.EventReasoningDelta, Reasoning: "等待回复", Synthetic: true}, time.Now())
	all := append(append([]model.ChatEvent{}, out2...), out3...)
	found1, found2 := false, false
	for _, ev := range all {
		if ev.Reasoning == "压缩中…1/2" {
			if !ev.Synthetic {
				t.Fatal("Synthetic flag lost on notice 1")
			}
			found1 = true
		}
		if ev.Reasoning == "等待回复" {
			if !ev.Synthetic {
				t.Fatal("Synthetic flag lost on notice 2")
			}
			found2 = true
		}
	}
	if !found1 || !found2 {
		t.Fatalf("synthetic notices not emitted independently: %+v", all)
	}
}

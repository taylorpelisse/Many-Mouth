package account

import (
	"reflect"
	"testing"
)

func idsOf(records []AccountRecord) []string {
	out := make([]string, 0, len(records))
	for _, rec := range records {
		out = append(out, rec.ID)
	}
	return out
}

func TestFilterCandidatesStatusAndCooldown(t *testing.T) {
	now := int64(1000)
	records := []AccountRecord{
		{ID: "a1", Status: StatusActive, ModelRequestsEnabled: true},
		{ID: "a2", Status: StatusActive, ModelRequestsEnabled: false},
		{ID: "a3", Status: StatusCooldown, CooldownUntil: 999, ModelRequestsEnabled: true},
		{ID: "a4", Status: StatusCooldown, CooldownUntil: 1001, ModelRequestsEnabled: true},
		{ID: "a5", Status: StatusCooldown, CooldownUntil: 999, ModelRequestsEnabled: false},
		{ID: "a6", Status: StatusDisabled, ModelRequestsEnabled: true},
		{ID: "a7", Status: StatusRelogin, ModelRequestsEnabled: true},
	}
	got, reactivated := FilterCandidates(records, nil, nil, now)
	if want := []string{"a1", "a3"}; !reflect.DeepEqual(idsOf(got), want) {
		t.Fatalf("candidates = %v, want %v", idsOf(got), want)
	}
	if want := []string{"a3", "a5"}; !reflect.DeepEqual(reactivated, want) {
		t.Fatalf("reactivated = %v, want %v", reactivated, want)
	}
}

func TestFilterCandidatesAllowedAndExcluded(t *testing.T) {
	records := []AccountRecord{
		{ID: "a1", Status: StatusActive, ModelRequestsEnabled: true},
		{ID: "a2", Status: StatusActive, ModelRequestsEnabled: true},
		{ID: "a3", Status: StatusActive, ModelRequestsEnabled: true},
	}
	allowed := map[string]struct{}{"a1": {}, "a2": {}}
	excluded := map[string]struct{}{"a2": {}}
	got, _ := FilterCandidates(records, allowed, excluded, 1000)
	if want := []string{"a1"}; !reflect.DeepEqual(idsOf(got), want) {
		t.Fatalf("candidates = %v, want %v", idsOf(got), want)
	}
	// 空白名单（非 nil）表示池内没有账号，不回落全部账号。
	got, _ = FilterCandidates(records, map[string]struct{}{}, nil, 1000)
	if len(got) != 0 {
		t.Fatalf("empty whitelist should yield no candidate, got %v", idsOf(got))
	}
}

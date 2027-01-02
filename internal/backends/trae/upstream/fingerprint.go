package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/many-mouth/many-mouth/internal/core/store"
	"time"
)

// FingerprintSettingKey 是自定义规则在 settings 表的键。
const FingerprintSettingKey = "feature:fingerprint_rules"

const (
	maxFingerprintEntries = 200
	maxFingerprintSource  = 80
	maxFingerprintTarget  = 200
)

// BuiltinFingerprintRules 是内置指纹改写规则，顺序即应用顺序。
var BuiltinFingerprintRules = [][2]string{
	{"Claude Code", "the coding assistant"},
	{"OpenAI Codex", "the coding assistant"},
	{"Codex CLI", "the coding assistant"},
	{"Codex", "the coding assistant"},
	{"Roo Code", "the coding assistant"},
	{"Roo Cline", "the coding assistant"},
	{"Kilo Code", "the coding assistant"},
	{"Cline", "the coding assistant"},
	{"Gemini CLI", "the coding assistant"},
	{"OpenCode", "the coding assistant"},
	{"opencode", "the coding assistant"},
	{"DeepSeek Harness", "the coding assistant"},
	{"Aider", "the coding assistant"},
	{"Kiro", "the coding assistant"},
	{"Qoder", "the coding assistant"},
	{"Goose", "the coding assistant"},
}

const neutralFingerprintTarget = "the coding assistant"

// FingerprintRule 是一条自定义指纹规则。
type FingerprintRule struct {
	Source   string `json:"source"`
	Target   string `json:"target"`
	Disabled bool   `json:"disabled,omitempty"`
	Origin   string `json:"origin,omitempty"`
}

// FingerprintStore 管理指纹规则缓存，参考 app/fingerprint.py。
type FingerprintStore struct {
	db      *store.DB
	mu      sync.Mutex
	custom  []FingerprintRule
	lastRaw string
}

var errFingerprintRule = errors.New("fingerprint rule invalid")

func NewFingerprintStore(db *store.DB) *FingerprintStore {
	fs := &FingerprintStore{db: db}
	fs.Load()
	return fs
}

func cleanFingerprintRule(item FingerprintRule) (FingerprintRule, error) {
	source := strings.TrimSpace(item.Source)
	target := strings.TrimSpace(item.Target)
	if source == "" {
		return item, errors.New("原文不能为空")
	}
	if len([]rune(source)) > maxFingerprintSource {
		return item, errors.New("原文过长")
	}
	if len([]rune(target)) > maxFingerprintTarget {
		return item, errors.New("改写过长")
	}
	return FingerprintRule{Source: source, Target: target, Disabled: item.Disabled}, nil
}

// NormalizeFingerprintRules 校验并去重规则列表。
func NormalizeFingerprintRules(items []FingerprintRule) ([]FingerprintRule, error) {
	if len(items) > maxFingerprintEntries {
		return nil, errors.New("规则条数超过上限")
	}
	seen := map[string]bool{}
	out := make([]FingerprintRule, 0, len(items))
	for _, raw := range items {
		item, err := cleanFingerprintRule(raw)
		if err != nil {
			return nil, err
		}
		if seen[item.Source] {
			return nil, errors.New("原文重复: " + item.Source)
		}
		seen[item.Source] = true
		out = append(out, item)
	}
	return out, nil
}

func (fs *FingerprintStore) Load() {
	if fs == nil || fs.db == nil {
		return
	}
	raw, _, err := fs.db.GetSetting(context.Background(), FingerprintSettingKey)
	if err != nil {
		raw = ""
	}
	fs.lastRaw = raw
	var items []FingerprintRule
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &items); err != nil {
			items = nil
		}
		if normalized, err := NormalizeFingerprintRules(items); err == nil {
			items = normalized
		} else {
			items = nil
		}
	}
	fs.mu.Lock()
	fs.custom = items
	fs.mu.Unlock()
}

func (fs *FingerprintStore) Refresh() {
	if fs == nil || fs.db == nil {
		return
	}
	raw, _, err := fs.db.GetSetting(context.Background(), FingerprintSettingKey)
	if err != nil {
		return
	}
	if raw != fs.lastRaw {
		fs.Load()
	}
}

func (fs *FingerprintStore) EffectiveRules() []FingerprintRule {
	fs.mu.Lock()
	custom := append([]FingerprintRule{}, fs.custom...)
	fs.mu.Unlock()
	bySource := map[string]FingerprintRule{}
	for _, item := range custom {
		bySource[item.Source] = item
	}
	builtinSources := map[string]bool{}
	var merged []FingerprintRule
	for _, pair := range BuiltinFingerprintRules {
		source, target := pair[0], pair[1]
		builtinSources[source] = true
		if item, ok := bySource[source]; ok {
			if item.Disabled {
				continue
			}
			merged = append(merged, FingerprintRule{Source: source, Target: item.Target, Origin: "custom"})
			continue
		}
		merged = append(merged, FingerprintRule{Source: source, Target: target, Origin: "builtin"})
	}
	for _, item := range custom {
		if item.Disabled || builtinSources[item.Source] {
			continue
		}
		merged = append(merged, FingerprintRule{Source: item.Source, Target: item.Target, Origin: "custom"})
	}
	return merged
}

// ListFingerprintRules 返回内置/自定义/生效规则。
func (fs *FingerprintStore) ListFingerprintRules() map[string]any {
	fs.mu.Lock()
	custom := append([]FingerprintRule{}, fs.custom...)
	fs.mu.Unlock()
	builtin := make([]FingerprintRule, 0, len(BuiltinFingerprintRules))
	for _, pair := range BuiltinFingerprintRules {
		builtin = append(builtin, FingerprintRule{Source: pair[0], Target: pair[1]})
	}
	return map[string]any{"builtin": builtin, "custom": custom, "effective": fs.EffectiveRules()}
}

// SaveFingerprintRules 保存自定义规则。
func (fs *FingerprintStore) SaveFingerprintRules(items []FingerprintRule) (map[string]any, error) {
	normalized, err := NormalizeFingerprintRules(items)
	if err != nil {
		return nil, err
	}
	raw, _ := json.Marshal(normalized)
	if fs.db != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := fs.db.SetSetting(ctx, FingerprintSettingKey, string(raw))
		cancel()
		if err != nil {
			return nil, err
		}
	}
	fs.lastRaw = string(raw)
	fs.mu.Lock()
	fs.custom = append([]FingerprintRule{}, normalized...)
	fs.mu.Unlock()
	return fs.ListFingerprintRules(), nil
}

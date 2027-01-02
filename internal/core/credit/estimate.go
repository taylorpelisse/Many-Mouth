package credit

import (
	"context"
	"database/sql"
	"math"
	"strings"
)

const (
	// CachedInferDefaultMinRatio / CachedInferDefaultMaxRatio 是反推缓存占比默认接受区间：
	// 越界说明全未命中价模型或积分增量与该轮对不上，截断后的 0/1 不再进缓存率先验池。
	CachedInferDefaultMinRatio = 0.0
	CachedInferDefaultMaxRatio = 1.0
)

// EstimateCoef 是积分估算线性公式 credits = cost*(a*uncached + b*cached + c*completion)*1e-6 的系数。
type EstimateCoef struct {
	A float64
	B float64
	C float64
}

// DefaultEstimateCoef 返回默认估算系数。
func DefaultEstimateCoef() EstimateCoef {
	return EstimateCoef{A: 570.0, B: 14.0, C: 1600.0}
}

// InferCached 按「全未命中价 - 真实积分」反推单轮缓存 token 数；ratio 未截断，供调用方判断样本可信度。
func InferCached(cost float64, coef EstimateCoef, prompt, completion int, credits float64) (cached int, ratio float64, ok bool) {
	if cost <= 0 || coef.A <= coef.B || prompt <= 0 {
		return 0, 0, false
	}
	if completion < 0 {
		completion = 0
	}
	full := cost * (coef.A*float64(prompt) + coef.C*float64(completion)) * 1e-6
	perToken := cost * (coef.A - coef.B) * float64(prompt) * 1e-6
	if perToken <= 0 {
		return 0, 0, false
	}
	ratio = (full - credits) / perToken
	cached = int(math.Round(float64(prompt) * ratio))
	if cached < 0 {
		cached = 0
	}
	if cached > prompt {
		cached = prompt
	}
	return cached, ratio, true
}

// EmpiricalCacheRatio 查询账号最近 200 条干净账单（billing_type='bill' 且 cached_inferred 为 0 或 2）
// 的缓存命中占比，避免把反推值再当成先验喂回去。
func EmpiricalCacheRatio(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, accountID string) float64 {
	if q == nil || accountID == "" {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var cached, prompt float64
	err := q.QueryRowContext(ctx,
		"SELECT COALESCE(SUM(cached_tokens), 0), COALESCE(SUM(prompt_tokens), 0) FROM ("+
			"SELECT cached_tokens, prompt_tokens FROM usage_events "+
			"WHERE account_id = ? AND billing_ok = 1 AND billing_type = 'bill' AND cached_inferred IN (0, 2) "+
			"AND prompt_tokens > 0 ORDER BY id DESC LIMIT 200)", accountID).Scan(&cached, &prompt)
	if err != nil || prompt <= 0 {
		return 0
	}
	return min(max(cached/prompt, 0), 1)
}

// EmpiricalModelUnitPrice 查询账号最近 200 条真实积分账单（billing_type='bill'，含反推缓存行，
// 因为积分增量来自上游真实扣费）中匹配模型的平均「积分/prompt」单价；无同模型样本时回退账号均价。
func EmpiricalModelUnitPrice(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, accountID, modelName string) float64 {
	if q == nil || accountID == "" {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	models := ModelKeyCandidates(modelName)
	if len(models) > 0 {
		var credits, prompt float64
		err := q.QueryRowContext(ctx,
			"SELECT COALESCE(SUM(credits), 0), COALESCE(SUM(prompt_tokens), 0) FROM ("+
				"SELECT credits, prompt_tokens FROM usage_events "+
				"WHERE account_id = ? AND billing_ok = 1 AND billing_type = 'bill' "+
				"AND LOWER(model) IN ("+placeholders(len(models))+") AND prompt_tokens > 0 "+
				"ORDER BY id DESC LIMIT 200)", append([]any{accountID}, toAnySlice(models)...)...).Scan(&credits, &prompt)
		if err == nil && prompt > 0 && credits > 0 {
			return credits / prompt
		}
	}
	var credits, prompt float64
	err := q.QueryRowContext(ctx,
		"SELECT COALESCE(SUM(credits), 0), COALESCE(SUM(prompt_tokens), 0) FROM ("+
			"SELECT credits, prompt_tokens FROM usage_events "+
			"WHERE account_id = ? AND billing_ok = 1 AND billing_type = 'bill' AND prompt_tokens > 0 "+
			"ORDER BY id DESC LIMIT 200)", accountID).Scan(&credits, &prompt)
	if err != nil || prompt <= 0 || credits <= 0 {
		return 0
	}
	return credits / prompt
}

// ModelKeyCandidates 归一化模型名并生成候选 config_name（小写），兼容 ide-/solo- 等前缀与档位后缀。
func ModelKeyCandidates(model string) []string {
	key := strings.ToLower(strings.TrimSpace(model))
	if key == "" {
		return nil
	}
	candidates := []string{key}
	seen := map[string]bool{key: true}
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			return
		}
		seen[v] = true
		candidates = append(candidates, v)
	}
	for _, prefix := range []string{"ide-", "solo-", "remote-", "work-"} {
		if strings.HasPrefix(key, prefix) {
			add(strings.TrimPrefix(key, prefix))
		}
	}
	base := append([]string(nil), candidates...)
	for _, suffix := range []string{"__max", ":1m", "-1m"} {
		for _, item := range base {
			if strings.HasSuffix(item, suffix) {
				add(strings.TrimSuffix(item, suffix))
			}
		}
	}
	return candidates
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func toAnySlice(in []string) []any {
	out := make([]any, len(in))
	for i, v := range in {
		out[i] = v
	}
	return out
}

package provider

import (
	"context"

	"github.com/many-mouth/many-mouth/internal/core/model"
)

// 以下接口均为可选能力：后端按需实现，网关通过类型断言调用，
// 未实现时按能力不可用处理，避免 core 反向依赖具体后端包。

// CatalogProvider 是可选能力：后端提供模型目录快照与模型解析。
type CatalogProvider interface {
	// Catalog 返回当前模型目录快照；没有快照时返回 nil。
	Catalog(ctx context.Context) map[string]any
	// RefreshCatalog 强制刷新模型目录快照。
	RefreshCatalog(ctx context.Context, force bool) (map[string]any, error)
	// ResolveModel 在给定目录快照中解析模型（通道前缀、别名、档位后缀）。
	ResolveModel(catalog map[string]any, name string, preferMax bool) *model.ResolvedModel
	// ActiveAccountAvailable 判断在账号过滤条件下是否存在可用账号。
	ActiveAccountAvailable(ctx context.Context, allowed map[string]bool, minCredits float64) bool
}

// AccountBinding 是可选能力：把 API Key 的扁平账号绑定解析到本后端。
type AccountBinding interface {
	// FilterBoundAccounts 保留属于本后端的账号 ID；返回 nil 表示本后端未绑定。
	FilterBoundAccounts(ctx context.Context, ids []string) []string
	// PoolAccountIDs 返回指定账号池内的账号 ID 集合。
	PoolAccountIDs(ctx context.Context, poolID string) (map[string]bool, error)
	// AccountExists 判断账号 ID 是否属于本后端。
	AccountExists(ctx context.Context, accountID string) bool
}

// TokenRefresher 是可选能力：强制刷新账号访问令牌。
type TokenRefresher interface {
	ForceRefreshToken(ctx context.Context, accountID string, force bool) (ok bool, err error)
}

// MediaProvider 是可选能力：图片/视频生成与媒体任务管理。
type MediaProvider interface {
	ValidateImage(size string, watermark bool, refCount int) (normalizedSize string, apiErr *model.APIError)
	ValidateVideo(resolution, ratio string, duration, refCount int) *model.APIError
	DefaultImageSize() string
	DefaultImageModel() string
	DefaultVideoModel() string
	GenerateImageRequest(ctx context.Context, req model.MediaImageInput) (map[string]any, error)
	GenerateVideoRequest(ctx context.Context, req model.MediaVideoInput) (map[string]any, error)
	MediaUpload(kind string, raw []byte) (map[string]any, error)
	MediaFindIdempotent(ctx context.Context, kind, key, apiKeyID string) map[string]any
	MediaJob(ctx context.Context, jobID string) map[string]any
	MediaFile(ctx context.Context, jobID string, poster bool) string
	MediaCancel(ctx context.Context, jobID string) map[string]any
	MediaRetry(ctx context.Context, jobID string) (map[string]any, error)
}

// SessionProvider 是可选能力：原生会话查询、停止与压缩。
type SessionProvider interface {
	// ResolveSessionKey 把外部会话 ID 解析成内部会话键（含 namespace 作用域与已有记录探测）。
	ResolveSessionKey(ctx context.Context, externalID, namespace string) string
	// ListSessions 返回内部会话键下的原生会话摘要。
	ListSessions(ctx context.Context, conversationKey string) ([]model.NativeSessionInfo, error)
	// ClearSessions 删除内部会话键下的原生会话，返回删除条数。
	ClearSessions(ctx context.Context, conversationKey string) (int, error)
	// StopSession 对指定分支（空表示全部分支）执行 cancel/finish，返回每条分支的结果。
	StopSession(ctx context.Context, conversationKey, branchID, action string) ([]map[string]any, error)
	// CompactSession 压缩指定会话的历史，返回含 branch_id/context_id/history_ids/updated/after_compaction 的结果。
	CompactSession(ctx context.Context, conversationKey, branchID, prompt string) (map[string]any, error)
}

// CreditExhaustionMarker 是可选能力：积分快照可用余额归零或上游刷新余额为 0 时，
// 把账号置为积分耗尽停用（保留签到/积分刷新，按积分耗尽冷却设置到期恢复）。
type CreditExhaustionMarker interface {
	MarkSnapshotCreditExhausted(ctx context.Context, accountID string)
}

// MarkSnapshotCreditExhausted 在 backend 实现了 CreditExhaustionMarker 时触发快照积分耗尽停用。
func MarkSnapshotCreditExhausted(ctx context.Context, p Provider, accountID string) {
	if p == nil || accountID == "" {
		return
	}
	if m, ok := p.(CreditExhaustionMarker); ok {
		m.MarkSnapshotCreditExhausted(ctx, accountID)
	}
}

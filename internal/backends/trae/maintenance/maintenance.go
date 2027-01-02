package maintenance

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/egress"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

const (
	MaintenanceStateKey = "maintenance_state"
	CatalogStateKey     = "catalog:rotate"
	ExpiringWindow      = 7 * config.SecondsPerDay
	ExpiringLimit       = 12
	TokenSpreadSeconds  = 6 * 3600
	TokenRetrySeconds   = 15 * 60
	SafetyWindow        = 6 * 3600
	MaxSlots            = 12
)

// JobActions 定义每个任务对单账号依次执行的动作。
var JobActions = map[string][]string{
	"token":     {"token"},
	"keepalive": {"profile"},
	"credits":   {"credits"},
	"sync":      {"token", "profile", "credits"},
	"login":     {"login"},
}

var JobLabels = map[string]string{
	"token": "令牌刷新", "keepalive": "账号保活", "credits": "积分刷新", "sync": "全部刷新",
	"catalogs": "模型目录", "login": "登录态巡检",
}

var ScheduledJobs = []string{"keepalive", "credits", "catalogs", "login"}

var actionFailureEvents = map[string]string{
	"profile": "keepalive_failed", "credits": "credit_refresh_failed",
}

// NormalizeTimes 把多个时刻字符串拆成去重排序后的列表。
func NormalizeTimes(value string) []string {
	value = strings.NewReplacer(";", ",", "，", ",").Replace(value)
	var slots []string
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		text := NormalizeTime(part)
		if text == "" {
			return nil
		}
		found := false
		for _, s := range slots {
			if s == text {
				found = true
				break
			}
		}
		if !found {
			slots = append(slots, text)
		}
	}
	sort.Strings(slots)
	if len(slots) > MaxSlots {
		slots = slots[:MaxSlots]
	}
	return slots
}

// MaintState 是维护任务持久化状态。
type MaintState struct {
	Day       string              `json:"day"`
	Done      map[string][]string `json:"done"`
	Safety    string              `json:"safety"`
	Last      map[string]any      `json:"last"`
	TokenPlan map[string]int64    `json:"token_plan"`
}

// AccountMaintenance 给全部账号做定时与手动操作，统一错峰。
type AccountMaintenance struct {
	Config         *config.Config
	DB             *store.DB
	Accounts       *account.Store
	Refresher      *account.Refresher
	HTTPClient     *http.Client
	Shared         bool
	CatalogRefresh func(ctx context.Context, record *account.AccountRecord, force bool) (map[string]any, error)

	mu       sync.Mutex
	running  map[string]bool
	manual   map[string]bool
	progress map[string]int
	current  map[string]string
}

func NewAccountMaintenance(cfg *config.Config, db *store.DB, accounts *account.Store, refresher *account.Refresher, client *http.Client) *AccountMaintenance {
	if client == nil {
		client = egress.NewHTTPClient(60 * time.Second)
	}
	return &AccountMaintenance{
		Config: cfg, DB: db, Accounts: accounts, Refresher: refresher, HTTPClient: client,
		Shared:  cfg != nil && cfg.Workers > 1,
		running: map[string]bool{}, manual: map[string]bool{}, progress: map[string]int{}, current: map[string]string{},
	}
}

func (m *AccountMaintenance) setProgress(job string, done int) {
	m.mu.Lock()
	if m.progress == nil {
		m.progress = map[string]int{}
	}
	m.progress[job] = done
	m.mu.Unlock()
}

// setCurrent 记录任务当前正在处理的账号，供前端按账号显示刷新状态。
func (m *AccountMaintenance) setCurrent(job, accountID string) {
	m.mu.Lock()
	if m.current == nil {
		m.current = map[string]string{}
	}
	m.current[job] = accountID
	m.mu.Unlock()
}

func (m *AccountMaintenance) setting(ctx context.Context, key string) string {
	if m.DB == nil {
		return ""
	}
	v, _, _ := m.DB.GetSetting(ctx, key)
	return v
}

func (m *AccountMaintenance) setSetting(ctx context.Context, key, value string) {
	if m.DB != nil {
		_ = m.DB.SetSetting(ctx, key, value)
	}
}

func (m *AccountMaintenance) staggerSeconds() int {
	if m.Config == nil {
		return 0
	}
	return max(0, m.Config.AccountStaggerSeconds)
}

func (m *AccountMaintenance) jitterSeconds() int {
	if m.Config == nil {
		return 0
	}
	return max(0, m.Config.AccountJitterSeconds)
}

// scheduleJitterSeconds 是定时任务到点后随机延迟启动的上限（秒），避免整天卡在整点打上游。
func (m *AccountMaintenance) scheduleJitterSeconds() int {
	if m.Config == nil {
		return 0
	}
	return max(0, m.Config.ScheduleJitterMinutes) * 60
}

func (m *AccountMaintenance) scheduleJitterMinutes() int {
	if m.Config == nil {
		return 0
	}
	return max(0, m.Config.ScheduleJitterMinutes)
}

func (m *AccountMaintenance) marginSeconds() int64 {
	hours := 24
	if m.Config != nil && m.Config.TokenRefreshMarginHours > 0 {
		hours = m.Config.TokenRefreshMarginHours
	}
	if hours > 24*14 {
		hours = 24 * 14
	}
	if hours < 1 {
		hours = 1
	}
	return int64(hours) * 3600
}

// Slots 返回任务每日时刻列表。
func (m *AccountMaintenance) Slots(ctx context.Context, job string) []string {
	cfg := m.Config
	switch job {
	case "keepalive":
		text := "10:30"
		if cfg != nil && cfg.KeepaliveTime != "" {
			text = cfg.KeepaliveTime
		}
		if t := NormalizeTime(text); t != "" {
			return []string{t}
		}
	case "credits":
		text := "08:30,14:30,20:30"
		if cfg != nil && cfg.CreditRefreshTimes != "" {
			text = cfg.CreditRefreshTimes
		}
		return NormalizeTimes(text)
	case "catalogs":
		text := "10:00"
		if cfg != nil && cfg.CatalogRefreshTime != "" {
			text = cfg.CatalogRefreshTime
		}
		if t := NormalizeTime(text); t != "" {
			return []string{t}
		}
	case "login":
		return []string{"09:30"}
	}
	return nil
}

func (m *AccountMaintenance) active(ctx context.Context) []account.AccountRecord {
	records, _ := m.Accounts.List(ctx)
	out := make([]account.AccountRecord, 0, len(records))
	for _, rec := range records {
		if rec.Status == account.StatusActive {
			out = append(out, rec)
		}
	}
	return out
}

// CreditExhausted 判断账号是否为积分用尽停用（disabled 且带冷却到期时间）。
// 面板显示为「用尽·仅签到」：停用模型请求，但仍照常签到、刷新积分。
func CreditExhausted(rec account.AccountRecord) bool {
	return rec.Status == account.StatusDisabled && rec.CooldownUntil > 0
}

// creditTargets 返回积分刷新任务的账号：active 账号加上积分用尽停用账号，
// 让「用尽·仅签到」账号在签到后也能刷新余额并在超过阈值时自动恢复。
func (m *AccountMaintenance) creditTargets(ctx context.Context) []account.AccountRecord {
	records, _ := m.Accounts.List(ctx)
	out := make([]account.AccountRecord, 0, len(records))
	for _, rec := range records {
		if rec.Status == account.StatusActive || CreditExhausted(rec) {
			out = append(out, rec)
		}
	}
	return out
}

func (m *AccountMaintenance) loadState(ctx context.Context) MaintState {
	state := MaintState{Done: map[string][]string{}, Last: map[string]any{}, TokenPlan: map[string]int64{}}
	if raw := m.setting(ctx, MaintenanceStateKey); raw != "" {
		_ = json.Unmarshal([]byte(raw), &state)
		if state.Done == nil {
			state.Done = map[string][]string{}
		}
		if state.Last == nil {
			state.Last = map[string]any{}
		}
		if state.TokenPlan == nil {
			state.TokenPlan = map[string]int64{}
		}
	}
	return state
}

func (m *AccountMaintenance) saveState(ctx context.Context, state MaintState) {
	raw, _ := json.Marshal(state)
	m.setSetting(ctx, MaintenanceStateKey, string(raw))
}

func (m *AccountMaintenance) todayState(ctx context.Context, now time.Time) MaintState {
	state := m.loadState(ctx)
	today := now.Format("2006-01-02")
	if state.Day != today {
		state = MaintState{
			Day: today, Done: map[string][]string{}, Safety: "",
			Last: state.Last, TokenPlan: state.TokenPlan,
		}
	}
	return state
}

func atTime(day time.Time, text string) int64 {
	var h, m int
	if head, tail, ok := strings.Cut(text, ":"); ok {
		h, _ = strconv.Atoi(strings.TrimSpace(head))
		m, _ = strconv.Atoi(strings.TrimSpace(tail))
	} else {
		h, _ = strconv.Atoi(strings.TrimSpace(text))
	}
	y, mo, d := day.Date()
	return time.Date(y, mo, d, h, m, 0, 0, day.Location()).Unix()
}

// NextRun 返回任务下次开始时间。
func (m *AccountMaintenance) NextRun(ctx context.Context, job string, now time.Time) *int64 {
	slots := m.Slots(ctx, job)
	if len(slots) == 0 {
		return nil
	}
	state := m.todayState(ctx, now)
	done := state.Done[job]
	for _, slot := range slots {
		if slices.Contains(done, slot) {
			continue
		}
		start := atTime(now, slot)
		if start < now.Unix() {
			start = now.Unix()
		}
		return &start
	}
	v := atTime(now.AddDate(0, 0, 1), slots[0])
	return &v
}

// NextSafety 返回下次兜底检查时间。
func (m *AccountMaintenance) NextSafety(ctx context.Context, now time.Time) int64 {
	state := m.todayState(ctx, now)
	mark := fmt.Sprintf("%s %d", state.Day, now.Hour())
	if state.Safety != mark {
		return now.Unix()
	}
	y, mo, d := now.Date()
	next := time.Date(y, mo, d, now.Hour(), 0, 0, 0, now.Location()).Add(time.Hour)
	return next.Unix()
}

func tokenDelay(rec account.AccountRecord) int64 {
	seed := fmt.Sprintf("%s|%d", rec.ID, rec.TokenExpiresAt)
	sum := account.Blake2sSum8([]byte(seed))
	v := binary.BigEndian.Uint64(sum[:8])
	return int64(v % TokenSpreadSeconds)
}

// tokenScheduleDelay 把设置里的定时随机延迟应用到令牌续期计划。
func tokenScheduleDelay(rec account.AccountRecord, jitterMinutes int) int64 {
	if jitterMinutes <= 0 {
		return 0
	}
	seed := fmt.Sprintf("%s|%d|schedule", rec.ID, rec.TokenExpiresAt)
	sum := account.Blake2sSum8([]byte(seed))
	v := binary.BigEndian.Uint64(sum[:8])
	return int64(v % uint64(jitterMinutes*60))
}

func (m *AccountMaintenance) tokenQueue(ctx context.Context, now time.Time) map[string]int64 {
	if m.Refresher == nil || !m.Refresher.Enabled() {
		return map[string]int64{}
	}
	state := m.todayState(ctx, now)
	plan := map[string]int64{}
	for k, v := range state.TokenPlan {
		plan[k] = v
	}
	stamp := now.Unix()
	margin := m.marginSeconds()
	active := map[string]account.AccountRecord{}
	for _, rec := range m.active(ctx) {
		active[rec.ID] = rec
	}
	for id := range plan {
		rec, ok := active[id]
		if !ok || !rec.HasRefreshToken || rec.TokenExpiresAt == 0 || rec.TokenExpiresAt-stamp > margin {
			delete(plan, id)
		}
	}
	changed := false
	for id, rec := range active {
		if _, ok := plan[id]; ok {
			continue
		}
		if !rec.HasRefreshToken || rec.TokenExpiresAt == 0 {
			continue
		}
		remaining := rec.TokenExpiresAt - stamp
		if remaining > margin {
			continue
		}
		if remaining <= SafetyWindow {
			plan[id] = stamp
		} else {
			plan[id] = rec.TokenExpiresAt - margin + tokenDelay(rec) + tokenScheduleDelay(rec, m.scheduleJitterMinutes())
		}
		changed = true
	}
	if changed {
		state.TokenPlan = plan
		m.saveState(ctx, state)
	}
	return plan
}

// Run 执行一个维护任务，返回汇总。
func (m *AccountMaintenance) Run(ctx context.Context, job, trigger string, only map[string]bool) map[string]any {
	if m.Shared && m.DB != nil {
		owner := account.RuntimeOwnerID("maint-" + job + ":")
		name := "maintenance:" + job
		if !acquireRuntimeLock(ctx, m.DB, name, owner, 1800*time.Second, 0) {
			now := time.Now().Unix()
			label := JobLabels[job]
			if label == "" {
				label = job
			}
			return map[string]any{
				"job": job, "trigger": trigger, "label": label,
				"at": now, "finished": now, "total": 0, "ok": 0,
				"failed": 0, "skipped": 1, "items": []any{}, "busy": true,
			}
		}
		defer releaseRuntimeLock(context.Background(), m.DB, name, owner)
	}
	if job == "catalogs" {
		m.mu.Lock()
		if m.running == nil {
			m.running = map[string]bool{}
		}
		if m.progress == nil {
			m.progress = map[string]int{}
		}
		m.running[job] = true
		m.progress[job] = 0
		m.mu.Unlock()
		defer func() {
			m.mu.Lock()
			delete(m.running, job)
			delete(m.progress, job)
			m.mu.Unlock()
		}()
		return m.runCatalogs(ctx, trigger)
	}
	actions, ok := JobActions[job]
	if !ok {
		return map[string]any{"job": job, "trigger": trigger, "error": "unknown job"}
	}
	m.mu.Lock()
	if m.running == nil {
		m.running = map[string]bool{}
	}
	if m.progress == nil {
		m.progress = map[string]int{}
	}
	if m.running[job] {
		m.mu.Unlock()
		now := time.Now().Unix()
		return map[string]any{"job": job, "trigger": trigger, "label": JobLabels[job], "at": now, "finished": now, "busy": true, "total": 0, "ok": 0, "failed": 0, "skipped": 1, "items": []any{}}
	}
	m.running[job] = true
	m.progress[job] = 0
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.running, job)
		delete(m.progress, job)
		delete(m.current, job)
		m.mu.Unlock()
	}()
	started := time.Now().Unix()
	records := m.active(ctx)
	if slices.Contains(actions, "credits") {
		records = m.creditTargets(ctx)
	}
	if only != nil {
		filtered := records[:0]
		for _, rec := range records {
			if only[rec.ID] {
				filtered = append(filtered, rec)
			}
		}
		records = filtered
	}
	rand.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
	var items []map[string]any
	previous := false
	for _, rec := range records {
		m.setProgress(job, len(items))
		if actions[0] == "token" {
			if reason := m.tokenSkipReason(ctx, rec, trigger); reason != "" {
				items = append(items, m.item(rec, "skipped", reason))
				continue
			}
		}
		if previous {
			gap := float64(m.staggerSeconds())
			if j := m.jitterSeconds(); j > 0 {
				gap += rand.Float64() * float64(j)
			}
			if gap > 0 {
				select {
				case <-ctx.Done():
					return map[string]any{"job": job, "trigger": trigger, "error": ctx.Err().Error()}
				case <-time.After(time.Duration(gap * float64(time.Second))):
				}
			}
		}
		previous = true
		m.setCurrent(job, rec.ID)
		status := "ok"
		var details []string
		for _, action := range actions {
			aStatus, detail := m.act(ctx, action, rec, trigger)
			status = worseStatus(status, aStatus)
			if detail != "" {
				details = append(details, detail)
			}
		}
		// 该账号处理完立刻清掉当前账号标记，避免错峰等待期间它一直显示刷新中、
		// 新余额要等到轮到下一个账号才显示出来。
		m.setCurrent(job, "")
		items = append(items, m.item(rec, status, strings.Join(details, "；")))
	}
	okCount, failCount, skipCount := 0, 0, 0
	for _, it := range items {
		switch it["status"] {
		case "ok":
			okCount++
		case "failed":
			failCount++
		default:
			skipCount++
		}
	}
	summary := map[string]any{
		"job": job, "trigger": trigger, "label": JobLabels[job], "at": started,
		"finished": time.Now().Unix(), "total": len(items), "ok": okCount, "failed": failCount,
		"skipped": skipCount, "items": items,
	}
	state := m.loadState(ctx)
	if state.Last == nil {
		state.Last = map[string]any{}
	}
	resultKey := job
	if trigger == "safety" {
		resultKey = "safety"
	}
	state.Last[resultKey] = summary
	m.saveState(ctx, state)
	return summary
}

func worseStatus(left, right string) string {
	rank := map[string]int{"ok": 0, "skipped": 1, "failed": 2}
	if rank[right] > rank[left] {
		return right
	}
	return left
}

func (m *AccountMaintenance) item(rec account.AccountRecord, status, detail string) map[string]any {
	label := rec.Username
	if label == "" {
		label = rec.ID
	}
	return map[string]any{"account_id": rec.ID, "label": label, "status": status, "detail": detail}
}

func (m *AccountMaintenance) tokenSkipReason(ctx context.Context, rec account.AccountRecord, trigger string) string {
	if !rec.HasRefreshToken {
		return "no refresh token"
	}
	if rec.TokenExpiresAt == 0 {
		return "no token expiry"
	}
	if trigger == "force" {
		return ""
	}
	now := time.Now().Unix()
	if trigger == "safety" {
		if rec.TokenExpiresAt-now > SafetyWindow {
			return "token not expiring"
		}
		return ""
	}
	if rec.TokenExpiresAt-now > m.marginSeconds() {
		return "not due"
	}
	return ""
}

func (m *AccountMaintenance) act(ctx context.Context, action string, rec account.AccountRecord, trigger string) (string, string) {
	ctx = egress.WithAccount(ctx, "trae", rec.ID)
	switch action {
	case "token":
		if m.Refresher == nil {
			return "skipped", "refresher unavailable"
		}
		res, err := m.Refresher.Refresh(ctx, rec.ID, trigger == "force")
		if err != nil {
			return "failed", err.Error()
		}
		if res.Skipped {
			return "skipped", res.Message
		}
		if !res.OK {
			return "failed", res.Message
		}
		return "ok", "token refreshed"
	case "login":
		secrets, err := m.Accounts.Secrets(ctx, rec.ID)
		if err != nil || secrets.Token == "" {
			return "skipped", "no token"
		}
		profile := m.Config.TraeProfile()
		host := rec.Host
		if host == "" {
			host = profile.AuthHost
		}
		ideVersion := profile.IDEVersion
		res, err := account.CheckLogin(ctx, secrets.Token, account.LoginCheckOptions{
			Host: host, IDEVersion: ideVersion, HTTPClient: m.HTTPClient,
		})
		if err != nil {
			return "failed", err.Error()
		}
		if !res.Valid {
			reason := "login invalid"
			if res.ErrorCode != "" {
				reason += ": " + res.ErrorCode
			}
			_ = m.Accounts.SetStatus(ctx, rec.ID, account.StatusRelogin, reason, 0)
			_ = m.Accounts.LogEvent(ctx, rec.ID, "login_check_failed", reason)
			return "failed", reason
		}
		_ = m.Accounts.LogEvent(ctx, rec.ID, "login_check_ok", "login valid")
		return "ok", "login valid"
	case "profile":
		secrets, err := m.Accounts.Secrets(ctx, rec.ID)
		if err != nil || secrets.Token == "" {
			return "skipped", "no token"
		}
		opts := m.activityOptions()
		res := upstream.UserInfo(ctx, m.HTTPClient, opts, secrets.Token)
		if !res.OK {
			_ = m.Accounts.LogEvent(ctx, rec.ID, "keepalive_failed", res.Message)
			return "failed", res.Message
		}
		username := firstStr(res.Data, "ScreenName", "screenName", "NickName", "nickName", "Name")
		avatar := firstStr(res.Data, "AvatarUrl", "avatarUrl", "avatar_url", "Avatar")
		plan := account.ExtractPlan(res.Data, rec.Plan)
		_ = m.Accounts.UpdateProfile(ctx, rec.ID, username, avatar, plan)
		_ = m.Accounts.LogEvent(ctx, rec.ID, "keepalive_ok", "profile updated")
		return "ok", "profile updated"
	case "credits":
		secrets, err := m.Accounts.Secrets(ctx, rec.ID)
		if err != nil || secrets.Token == "" {
			return "skipped", "no token"
		}
		device, _ := m.Accounts.Device(ctx, rec.ID)
		var devPtr *account.DeviceProfile
		if device != nil {
			devPtr = device
		}
		opts := m.activityOptions()
		res := upstream.CreditUsage(ctx, m.HTTPClient, opts, secrets.Token, devPtr)
		if !res.OK || res.Data == nil {
			_ = m.Accounts.LogEvent(ctx, rec.ID, "credit_refresh_failed", res.Message)
			return "failed", res.Message
		}
		balance, used, err := m.Accounts.ApplyCreditUsage(ctx, rec.ID, res.Data)
		if err != nil {
			return "failed", err.Error()
		}
		// 积分刷新后按余额同步账号状态：0 积分立刻进入「用尽·仅签到」停用（与 4008 同一冷却，默认 7 天），
		// 停用模型请求但继续自动签到；只有刷新余额大于 500 才自动解除。
		if balance != nil {
			_ = m.Accounts.MarkCreditsExhaustedIfZero(ctx, rec.ID, *balance, m.creditCooldownSeconds())
		}
		plan := account.ExtractPlan(res.Data, rec.Plan)
		if plan != "" && plan != rec.Plan {
			_ = m.Accounts.UpdateProfile(ctx, rec.ID, "", "", plan)
		}
		detail := "credits refreshed"
		if balance != nil {
			detail = fmt.Sprintf("balance=%.2f", *balance)
		}
		if used != nil {
			detail += fmt.Sprintf(" used_today=%.2f", *used)
		}
		_ = m.Accounts.LogEvent(ctx, rec.ID, "credit_refresh_ok", detail)
		return "ok", detail
	}
	return "ok", ""
}

func (m *AccountMaintenance) activityOptions() upstream.ActivityOptions {
	opts := upstream.ActivityOptions{}
	if m.Config != nil {
		opts.AuthHost = m.Config.TraeAuthHost
		opts.UsageAPIHost = m.Config.UsageAPIHost
		opts.IDEVersion = m.Config.IDEVersion
	}
	return opts
}

// creditCooldownSeconds 返回积分耗尽停用的冷却秒数，与 Router.MarkFailure 的 4008 分支同一配置。
func (m *AccountMaintenance) creditCooldownSeconds() int64 {
	if m == nil || m.Config == nil {
		return int64(config.DefaultCreditExhaustedCooldownSeconds)
	}
	return int64(m.Config.CreditExhaustedCooldownFor("trae"))
}

// Tick 定时调用：到点的任务跑一轮，返回启动的任务名。
func (m *AccountMaintenance) Tick(ctx context.Context, now time.Time) []string {
	if m.Refresher != nil {
		_ = m.Refresher.ClearExpiredCooldowns(ctx)
	}
	state := m.todayState(ctx, now)
	started := []string{}
	for _, job := range ScheduledJobs {
		m.mu.Lock()
		busy := m.running[job]
		m.mu.Unlock()
		if busy {
			continue
		}
		done := state.Done[job]
		var slot string
		for _, text := range m.Slots(ctx, job) {
			if !slices.Contains(done, text) && atTime(now, text) <= now.Unix() {
				slot = text
				break
			}
		}
		if slot == "" {
			continue
		}
		// 先记下该时段已完成，再按定时抖动随机延迟启动任务；抖动窗口内不会重复触发。
		state.Done[job] = append(state.Done[job], slot)
		m.saveState(ctx, state)
		m.startAutoAfter(job, m.scheduleJitterSeconds())
		started = append(started, job)
	}
	if m.Refresher != nil && m.Refresher.Enabled() {
		plan := m.tokenQueue(ctx, now)
		due := map[string]bool{}
		stamp := now.Unix()
		for id, at := range plan {
			if at <= stamp {
				due[id] = true
			}
		}
		m.mu.Lock()
		tokenBusy := m.running["token"]
		m.mu.Unlock()
		if len(due) > 0 && !tokenBusy {
			m.Run(ctx, "token", "auto", due)
			started = append(started, "token")
			state = m.todayState(ctx, now)
			retryAt := now.Unix() + TokenRetrySeconds
			for id, at := range plan {
				if due[id] {
					plan[id] = retryAt
				} else {
					plan[id] = at
				}
			}
			state.TokenPlan = plan
			m.saveState(ctx, state)
		}
		state = m.todayState(ctx, now)
		mark := fmt.Sprintf("%s %d", state.Day, now.Hour())
		m.mu.Lock()
		tokenBusy = m.running["token"]
		m.mu.Unlock()
		if !tokenBusy && state.Safety != mark {
			m.Run(ctx, "token", "safety", nil)
			state = m.todayState(ctx, now)
			state.Safety = mark
			m.saveState(ctx, state)
			started = append(started, "safety")
		}
	}
	return started
}

// startAutoAfter 按随机延迟启动一轮定时任务；delaySeconds 为 0 时立即在后台执行。
// 先占住 manual 标记，避免抖动窗口内重复调度同一任务。
func (m *AccountMaintenance) startAutoAfter(job string, delaySeconds int) {
	m.mu.Lock()
	if m.manual == nil {
		m.manual = map[string]bool{}
	}
	if m.running[job] || m.manual[job] {
		m.mu.Unlock()
		return
	}
	m.manual[job] = true
	m.mu.Unlock()
	delay := 0
	if delaySeconds > 0 {
		delay = rand.Intn(delaySeconds + 1)
	}
	go func() {
		defer func() {
			m.mu.Lock()
			delete(m.manual, job)
			m.mu.Unlock()
		}()
		if delay > 0 {
			timer := time.NewTimer(time.Duration(delay) * time.Second)
			<-timer.C
		}
		m.Run(context.Background(), job, "auto", nil)
	}()
}

// StartManual 后台启动一轮手动任务。
func (m *AccountMaintenance) StartManual(ctx context.Context, job string, force bool, only map[string]bool) bool {
	if _, ok := JobActions[job]; !ok && job != "catalogs" {
		return false
	}
	m.mu.Lock()
	if m.running == nil {
		m.running = map[string]bool{}
	}
	if m.manual == nil {
		m.manual = map[string]bool{}
	}
	if m.running[job] || m.manual[job] {
		m.mu.Unlock()
		return false
	}
	m.manual[job] = true
	m.mu.Unlock()
	trigger := "manual"
	if force {
		trigger = "force"
	}
	go func() {
		defer func() {
			m.mu.Lock()
			delete(m.manual, job)
			m.mu.Unlock()
		}()
		m.Run(context.Background(), job, trigger, only)
	}()
	return true
}

// CatalogOrder 读取目录轮询状态。
func (m *AccountMaintenance) CatalogOrder(ctx context.Context) ([]string, int) {
	raw := m.setting(ctx, CatalogStateKey)
	var state struct {
		Order  []string `json:"order"`
		Cursor int      `json:"cursor"`
	}
	_ = json.Unmarshal([]byte(raw), &state)
	if state.Cursor < 0 {
		state.Cursor = 0
	}
	return state.Order, state.Cursor
}

func (m *AccountMaintenance) saveCatalogOrder(ctx context.Context, order []string, cursor int) {
	raw, _ := json.Marshal(map[string]any{"order": order, "cursor": cursor})
	m.setSetting(ctx, CatalogStateKey, string(raw))
}

// CatalogAccount 返回轮询里轮到的账号。
func (m *AccountMaintenance) CatalogAccount(ctx context.Context, save bool) *account.AccountRecord {
	records := m.active(ctx)
	if len(records) == 0 {
		return nil
	}
	byID := map[string]account.AccountRecord{}
	for _, rec := range records {
		byID[rec.ID] = rec
	}
	order, cursor := m.CatalogOrder(ctx)
	kept := make([]string, 0, len(order))
	for _, id := range order {
		if _, ok := byID[id]; ok {
			kept = append(kept, id)
		}
	}
	for _, rec := range records {
		if !slices.Contains(kept, rec.ID) {
			kept = append(kept, rec.ID)
		}
	}
	if len(order) == 0 {
		rand.Shuffle(len(kept), func(i, j int) { kept[i], kept[j] = kept[j], kept[i] })
	}
	if len(kept) == 0 {
		return nil
	}
	cursor = cursor % len(kept)
	if save {
		m.saveCatalogOrder(ctx, kept, cursor)
	}
	rec := byID[kept[cursor]]
	return &rec
}

// AdvanceCatalog 游标前进一位。
func (m *AccountMaintenance) AdvanceCatalog(ctx context.Context) {
	order, cursor := m.CatalogOrder(ctx)
	if len(order) == 0 {
		return
	}
	m.saveCatalogOrder(ctx, order, (cursor+1)%len(order))
}

func (m *AccountMaintenance) runCatalogs(ctx context.Context, trigger string) map[string]any {
	started := time.Now().Unix()
	rec := m.CatalogAccount(ctx, true)
	if rec == nil {
		return map[string]any{"job": "catalogs", "trigger": trigger, "label": JobLabels["catalogs"], "at": started, "finished": time.Now().Unix(), "total": 0, "ok": 0, "failed": 0, "skipped": 1, "items": []any{}}
	}
	if m.CatalogRefresh == nil {
		return map[string]any{"job": "catalogs", "trigger": trigger, "label": JobLabels["catalogs"], "at": started, "finished": time.Now().Unix(), "total": 1, "ok": 0, "failed": 1, "skipped": 0, "items": []map[string]any{m.item(*rec, "failed", "catalog refresh unavailable")}}
	}
	ctx = egress.WithAccount(ctx, "trae", rec.ID)
	result, err := m.CatalogRefresh(ctx, rec, trigger == "force")
	status, detail := "ok", "catalog refreshed"
	count := 0
	if result != nil {
		count = intValueAny(result["model_count"])
	}
	if err != nil {
		status, detail = "failed", err.Error()
		if m.Accounts != nil {
			_ = m.Accounts.LogEvent(ctx, rec.ID, "catalog_refresh_failed", detail)
		}
	} else if count <= 0 {
		status, detail = "failed", "没有取到模型目录"
		if m.Accounts != nil {
			_ = m.Accounts.LogEvent(ctx, rec.ID, "catalog_refresh_failed", detail)
		}
	} else if m.Accounts != nil {
		_ = m.Accounts.LogEvent(ctx, rec.ID, "catalog_refresh_ok", fmt.Sprintf("目录已更新（%d 个条目）", count))
	}
	m.AdvanceCatalog(ctx)
	m.mu.Lock()
	if m.progress != nil {
		m.progress["catalogs"] = 1
	}
	m.mu.Unlock()
	items := []map[string]any{m.item(*rec, status, detail)}
	okCount, failCount, skipCount := 0, 0, 0
	switch status {
	case "ok":
		okCount = 1
	case "failed":
		failCount = 1
	default:
		skipCount = 1
	}
	summary := map[string]any{"job": "catalogs", "trigger": trigger, "label": JobLabels["catalogs"], "at": started, "finished": time.Now().Unix(), "total": 1, "ok": okCount, "failed": failCount, "skipped": skipCount, "items": items}
	state := m.loadState(ctx)
	if state.Last == nil {
		state.Last = map[string]any{}
	}
	state.Last["catalogs"] = summary
	m.saveState(ctx, state)
	return summary
}

// Status 返回维护状态摘要。
func (m *AccountMaintenance) Status(ctx context.Context) map[string]any {
	now := time.Now()
	running := map[string]bool{}
	progress := map[string]int{}
	current := map[string]string{}
	// 先取运行状态再读持久化结果：任务完成时先落库再解除「进行中」，
	// 反过来读会短暂出现 running=false 但 last 仍是旧值。
	m.mu.Lock()
	for k, v := range m.running {
		if v {
			running[k] = true
		}
	}
	for k, v := range m.manual {
		if v {
			running[k] = true
		}
	}
	for k, v := range m.progress {
		progress[k] = v
	}
	for k, v := range m.current {
		if v != "" {
			current[k] = v
		}
	}
	for k := range running {
		if _, ok := progress[k]; !ok {
			progress[k] = 0
		}
	}
	m.mu.Unlock()
	state := m.loadState(ctx)
	return map[string]any{
		"state": state, "running": running, "progress": progress, "current": current,
		"next": map[string]any{
			"keepalive": m.NextRun(ctx, "keepalive", now),
			"credits":   m.NextRun(ctx, "credits", now),
			"catalogs":  m.NextRun(ctx, "catalogs", now),
			"login":     m.NextRun(ctx, "login", now),
			"safety":    m.NextSafety(ctx, now),
		},
	}
}

func firstStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

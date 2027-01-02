package media

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/backends/trae/upstream"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/credit"
	"github.com/many-mouth/many-mouth/internal/core/model"
	"github.com/many-mouth/many-mouth/internal/core/store"
)

const (
	Salt              = "D39&a9..f0+c2-b5e.@"
	ImageModel        = "seedream_5"
	VideoModel        = "doubao-seedance-2-0-mini"
	ImageEndpoint     = "/v1/images/generations"
	VideoEndpoint     = "/v1/videos/generations"
	StatusQueued      = "queued"
	StatusRunning     = "running"
	StatusSucceeded   = "succeeded"
	StatusFailed      = "failed"
	StatusCancelled   = "cancelled"
	BillBill          = "bill"
	BillObserved      = "observed"
	BillUnmetered     = "unmetered"
	BillUnknown       = "unknown"
	ImageStandardSize = "1024x1024"
	ImageAutoSize     = "auto"
	ImageMinArea      = 2560 * 1440
	ImageMaxSide      = 4096
)

var (
	ImageRatios       = []string{"1:1", "16:9", "9:16", "3:2", "4:3", "21:9"}
	ImageSizes        = []string{ImageStandardSize, "2048x2048", "2560x1440", "3840x2160", "4096x4096"}
	VideoResolutions  = []string{"480p", "720p"}
	VideoRatios       = []string{"adaptive", "16:9", "9:16", "1:1", "4:3", "3:4", "21:9"}
	VideoDurations    = []int{5, 10, 15, 20}
	UploadLimits      = map[string]int64{"image": 15 * 1024 * 1024, "video": 100 * 1024 * 1024}
	MaxImageRefs      = 2
	MaxVideoRefs      = 2
	retryHostStatuses = map[int]bool{
		http.StatusNotFound: true, http.StatusMethodNotAllowed: true, http.StatusRequestTimeout: true,
		http.StatusGone: true, http.StatusTooManyRequests: true, http.StatusInternalServerError: true,
		http.StatusNotImplemented: true, http.StatusBadGateway: true, http.StatusServiceUnavailable: true,
		http.StatusGatewayTimeout: true,
	}
)

// ImageSign 计算 text_to_image 请求签名。
func ImageSign(prompt, size string) string {
	sum := md5.Sum([]byte(strings.ToLower(prompt) + size + Salt))
	return hex.EncodeToString(sum[:])
}

// NormalizeImageSize 统一尺寸写法。
func NormalizeImageSize(value string) string {
	return strings.ToLower(strings.ReplaceAll(strings.Join(strings.Fields(value), ""), "×", "x"))
}

func ParseImageSize(value string) (int, int, bool) {
	parts := strings.Split(NormalizeImageSize(value), "x")
	if len(parts) != 2 {
		return 0, 0, false
	}
	w, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, false
	}
	h, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, false
	}
	if w <= 0 || h <= 0 {
		return 0, 0, false
	}
	return w, h, true
}

// ImageSizeError 校验生图尺寸，合法返回空串。
func ImageSizeError(value string) string {
	text := NormalizeImageSize(value)
	if text == "" || text == ImageAutoSize || text == ImageStandardSize {
		return ""
	}
	w, h, ok := ParseImageSize(text)
	if !ok {
		return "尺寸格式应为 宽x高（如 2560x1440），也可以填 auto"
	}
	if w > ImageMaxSide || h > ImageMaxSide {
		return fmt.Sprintf("单边不能超过 %d 像素，当前 %d×%d", ImageMaxSide, w, h)
	}
	if w*h < ImageMinArea {
		return fmt.Sprintf("高分辨率尺寸面积至少 3,686,400 像素（约 2560×1440），当前 %d×%d 只有 %d 像素", w, h, w*h)
	}
	return ""
}

func uploadMeta(kind string, raw []byte) (string, string, error) {
	if kind == "image" {
		if !(bytes.HasPrefix(raw, []byte{0x89, 'P', 'N', 'G'}) || (len(raw) >= 2 && raw[0] == 0xff && raw[1] == 0xd8) ||
			(len(raw) >= 12 && bytes.Equal(raw[:4], []byte("RIFF")) && bytes.Equal(raw[8:12], []byte("WEBP"))) ||
			bytes.HasPrefix(raw, []byte("GIF87a")) || bytes.HasPrefix(raw, []byte("GIF89a"))) {
			return "", "", errors.New("参考图只支持 PNG/JPEG/WebP/GIF")
		}
		mime := imageMime(raw)
		suffix := ".jpg"
		switch mime {
		case "image/png":
			suffix = ".png"
		case "image/webp":
			suffix = ".webp"
		case "image/gif":
			suffix = ".gif"
		}
		return mime, suffix, nil
	}
	if kind == "video" {
		if len(raw) >= 12 && string(raw[4:8]) == "ftyp" {
			return "video/mp4", ".mp4", nil
		}
		return "", "", errors.New("参考视频只支持 MP4")
	}
	return "", "", errors.New("不支持的参考文件类型")
}

func imageMime(raw []byte) string {
	if bytes.HasPrefix(raw, []byte{0x89, 'P', 'N', 'G'}) {
		return "image/png"
	}
	if len(raw) >= 12 && bytes.Equal(raw[:4], []byte("RIFF")) && bytes.Equal(raw[8:12], []byte("WEBP")) {
		return "image/webp"
	}
	if bytes.HasPrefix(raw, []byte("GIF87a")) || bytes.HasPrefix(raw, []byte("GIF89a")) {
		return "image/gif"
	}
	return "image/jpeg"
}

func imageExt(body []byte) string {
	if bytes.HasPrefix(body, []byte{0x89, 'P', 'N', 'G'}) {
		return ".png"
	}
	return ".jpg"
}

func findURI(node any) string {
	switch v := node.(type) {
	case map[string]any:
		if s, ok := v["uri"].(string); ok {
			return s
		}
		for _, child := range v {
			if found := findURI(child); found != "" {
				return found
			}
		}
	case []any:
		for _, child := range v {
			if found := findURI(child); found != "" {
				return found
			}
		}
	}
	return ""
}

func mp4DurationMS(raw []byte) int {
	type atom struct {
		kind       string
		start, end int
	}
	var atoms func(start, end int, visit func(atom) bool)
	atoms = func(start, end int, visit func(atom) bool) {
		pos := start
		for pos+8 <= end {
			size := int(binary.BigEndian.Uint32(raw[pos : pos+4]))
			kind := string(raw[pos+4 : pos+8])
			header := 8
			if size == 1 {
				if pos+16 > end {
					break
				}
				size64 := binary.BigEndian.Uint64(raw[pos+8 : pos+16])
				if size64 > uint64(1<<31) {
					break
				}
				size = int(size64)
				header = 16
			} else if size == 0 {
				size = end - pos
			}
			if size < header || pos+size > end {
				break
			}
			if visit(atom{kind: kind, start: pos + header, end: pos + size}) {
				return
			}
			pos += size
		}
	}
	var find func(start, end int, wanted string) (int, int, bool)
	find = func(start, end int, wanted string) (int, int, bool) {
		var foundStart, foundEnd int
		found := false
		atoms(start, end, func(a atom) bool {
			if a.kind == wanted {
				foundStart, foundEnd, found = a.start, a.end, true
				return true
			}
			if a.kind == "moov" || a.kind == "trak" || a.kind == "mdia" {
				if s, e, ok := find(a.start, a.end, wanted); ok {
					foundStart, foundEnd, found = s, e, true
					return true
				}
			}
			return false
		})
		return foundStart, foundEnd, found
	}
	start, end, ok := find(0, len(raw), "mvhd")
	if !ok {
		return 0
	}
	version := byte(0)
	if start < end {
		version = raw[start]
	}
	var timescale, duration uint64
	if version == 1 {
		if start+32 > end {
			return 0
		}
		timescale = uint64(binary.BigEndian.Uint32(raw[start+20 : start+24]))
		duration = binary.BigEndian.Uint64(raw[start+24 : start+32])
	} else {
		if start+20 > end {
			return 0
		}
		timescale = uint64(binary.BigEndian.Uint32(raw[start+12 : start+16]))
		duration = uint64(binary.BigEndian.Uint32(raw[start+16 : start+20]))
	}
	if timescale == 0 || duration == 0 {
		return 0
	}
	return int(float64(duration) * 1000 / float64(timescale))
}

func payloadBalance(payload map[string]any) (float64, bool) {
	if payload == nil {
		return 0, false
	}
	data, _ := payload["data"].(map[string]any)
	if data == nil {
		return 0, false
	}
	val, ok := data["total_balance"]
	if !ok {
		if nested, ok := data["data"].(map[string]any); ok {
			val, ok = nested["total_balance"]
		}
	}
	if !ok {
		return 0, false
	}
	switch n := val.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	}
	return 0, false
}

// MediaStore 封装 media_jobs 表读写。
type MediaStore struct{ DB *store.DB }

func NewMediaStore(db *store.DB) *MediaStore { return &MediaStore{DB: db} }

func (s *MediaStore) Create(ctx context.Context, kind, prompt string, params map[string]any, accountID, apiKeyID, idempotencyKey string) (map[string]any, error) {
	jobID := randomHex(16)
	now := time.Now().Unix()
	raw, _ := json.Marshal(params)
	_, err := s.DB.Write().ExecContext(ctx, `
INSERT INTO media_jobs(id, kind, prompt, params, status, account_id, api_key_id, idempotency_key, created_at)
VALUES(?,?,?,?,?,?,?,?,?)`, jobID, kind, prompt, string(raw), StatusQueued, accountID, apiKeyID, idempotencyKey, now)
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, jobID), nil
}

const mediaCols = "id, kind, prompt, params, status, progress, file_path, poster_path, upstream_uri, account_id, api_key_id, idempotency_key, model, credits, billing_type, error, created_at, finished_at"

func scanMedia(row interface{ Scan(...any) error }) (map[string]any, error) {
	var id, kind, prompt, params, status, progress, filePath, posterPath, upstreamURI, accountID, apiKeyID, idempotencyKey, model, billingType, errText string
	var credits float64
	var createdAt, finishedAt int64
	err := row.Scan(&id, &kind, &prompt, &params, &status, &progress, &filePath, &posterPath, &upstreamURI,
		&accountID, &apiKeyID, &idempotencyKey, &model, &credits, &billingType, &errText, &createdAt, &finishedAt)
	if err != nil {
		return nil, err
	}
	var parsedParams map[string]any
	_ = json.Unmarshal([]byte(params), &parsedParams)
	if parsedParams == nil {
		parsedParams = map[string]any{}
	}
	return map[string]any{
		"id": id, "kind": kind, "prompt": prompt, "params": parsedParams, "status": status,
		"progress": progress, "file_path": filePath, "poster_path": posterPath, "upstream_uri": upstreamURI,
		"account_id": accountID, "api_key_id": apiKeyID, "idempotency_key": idempotencyKey, "model": model,
		"credits": math.Round(credits*10000) / 10000, "billing_type": billingType, "error": errText,
		"created_at": createdAt, "finished_at": finishedAt,
	}, nil
}

func (s *MediaStore) Get(ctx context.Context, jobID string) map[string]any {
	if s == nil || s.DB == nil {
		return nil
	}
	row := s.DB.Read().QueryRowContext(ctx, "SELECT "+mediaCols+" FROM media_jobs WHERE id = ?", jobID)
	job, err := scanMedia(row)
	if err != nil {
		return nil
	}
	return job
}

func (s *MediaStore) FindIdempotent(ctx context.Context, kind, key, apiKeyID string) map[string]any {
	if key == "" || s == nil || s.DB == nil {
		return nil
	}
	row := s.DB.Read().QueryRowContext(ctx,
		"SELECT "+mediaCols+" FROM media_jobs WHERE kind = ? AND idempotency_key = ? AND api_key_id = ? ORDER BY created_at DESC LIMIT 1",
		kind, key, apiKeyID)
	job, err := scanMedia(row)
	if err != nil {
		return nil
	}
	return job
}

func (s *MediaStore) List(ctx context.Context, kind string, limit, offset int, query, status string) []map[string]any {
	if s == nil || s.DB == nil {
		return nil
	}
	where := []string{"kind = ?"}
	args := []any{kind}
	if strings.TrimSpace(query) != "" {
		where = append(where, "prompt LIKE ?")
		args = append(args, "%"+strings.TrimSpace(query)+"%")
	}
	if strings.TrimSpace(status) != "" {
		where = append(where, "status = ?")
		args = append(args, strings.TrimSpace(status))
	}
	if limit < 1 {
		limit = 200
	}
	if limit > 500 {
		limit = 500
	}
	if offset < 0 {
		offset = 0
	}
	args = append(args, limit, offset)
	rows, err := s.DB.Read().QueryContext(ctx, "SELECT "+mediaCols+" FROM media_jobs WHERE "+strings.Join(where, " AND ")+" ORDER BY created_at DESC LIMIT ? OFFSET ?", args...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		if job, err := scanMedia(rows); err == nil {
			out = append(out, job)
		}
	}
	return out
}

func (s *MediaStore) Count(ctx context.Context, kind, query, status string) int {
	if s == nil || s.DB == nil {
		return 0
	}
	where := []string{"kind = ?"}
	args := []any{kind}
	if strings.TrimSpace(query) != "" {
		where = append(where, "prompt LIKE ?")
		args = append(args, "%"+strings.TrimSpace(query)+"%")
	}
	if strings.TrimSpace(status) != "" {
		where = append(where, "status = ?")
		args = append(args, strings.TrimSpace(status))
	}
	var n int
	_ = s.DB.Read().QueryRowContext(ctx, "SELECT COUNT(*) FROM media_jobs WHERE "+strings.Join(where, " AND "), args...).Scan(&n)
	return n
}

func (s *MediaStore) Stats(ctx context.Context) map[string]map[string]int {
	out := map[string]map[string]int{}
	if s == nil || s.DB == nil {
		return out
	}
	rows, err := s.DB.Read().QueryContext(ctx, "SELECT kind, status, file_path, poster_path FROM media_jobs")
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var kind, status, filePath, posterPath string
		if rows.Scan(&kind, &status, &filePath, &posterPath) != nil {
			continue
		}
		item := out[kind]
		if item == nil {
			item = map[string]int{"count": 0, "succeeded": 0, "failed": 0, "bytes": 0}
			out[kind] = item
		}
		item["count"]++
		if status == StatusSucceeded {
			item["succeeded"]++
		} else if status == StatusFailed {
			item["failed"]++
		}
		for _, p := range []string{filePath, posterPath} {
			if p != "" {
				if info, err := os.Stat(p); err == nil {
					item["bytes"] += int(info.Size())
				}
			}
		}
	}
	return out
}

var mediaFields = map[string]bool{
	"status": true, "progress": true, "file_path": true, "poster_path": true, "upstream_uri": true,
	"account_id": true, "model": true, "credits": true, "billing_type": true, "error": true, "finished_at": true,
}

func (s *MediaStore) Update(ctx context.Context, jobID string, fields map[string]any) {
	if s == nil || s.DB == nil {
		return
	}
	var sets []string
	var args []any
	for k, v := range fields {
		if mediaFields[k] {
			sets = append(sets, k+" = ?")
			args = append(args, v)
		}
	}
	if len(sets) == 0 {
		return
	}
	args = append(args, jobID)
	_, _ = s.DB.Write().ExecContext(ctx, "UPDATE media_jobs SET "+strings.Join(sets, ", ")+" WHERE id = ?", args...)
}

func (s *MediaStore) Delete(ctx context.Context, jobID string) map[string]any {
	job := s.Get(ctx, jobID)
	if job == nil {
		return nil
	}
	_, _ = s.DB.Write().ExecContext(ctx, "DELETE FROM media_jobs WHERE id = ?", jobID)
	return job
}

func (s *MediaStore) FailStale(ctx context.Context) int {
	if s == nil || s.DB == nil {
		return 0
	}
	res, err := s.DB.Write().ExecContext(ctx,
		"UPDATE media_jobs SET status = ?, error = ?, billing_type = ?, finished_at = ? WHERE status IN (?, ?)",
		StatusFailed, "服务重启，任务中断", BillUnknown, time.Now().Unix(), StatusQueued, StatusRunning)
	if err != nil {
		return 0
	}
	n, _ := res.RowsAffected()
	return int(n)
}

const (
	mediaConnectTimeout  = 30 * time.Second
	mediaReadIdleTimeout = 300 * time.Second
	mediaImageTimeout    = 120 * time.Second
)

// newImageHTTPClient 复用基础 client 的 Transport（保持既有连接池/代理语义），
// 仅覆盖图片请求总超时。
func newImageHTTPClient(base *http.Client) *http.Client {
	client := &http.Client{Timeout: mediaImageTimeout}
	if base != nil {
		client.Transport = base.Transport
	}
	return client
}

// newVideoHTTPClient 对齐 httpx.Timeout(30, read=300)：连接与响应头 30s，
// 读空闲 300s，避免长视频流被总超时截断。
func newVideoHTTPClient(base *http.Client) *http.Client {
	var baseTransport http.RoundTripper
	if base != nil {
		baseTransport = base.Transport
	}
	transport, ok := baseTransport.(*http.Transport)
	if ok && transport != nil {
		transport = transport.Clone()
	} else if baseTransport == nil {
		if def, ok := http.DefaultTransport.(*http.Transport); ok {
			transport = def.Clone()
		} else {
			transport = &http.Transport{Proxy: http.ProxyFromEnvironment}
		}
	} else {
		// 自定义 RoundTripper 原样保留，只套读空闲超时。
		return &http.Client{Transport: &idleTimeoutTransport{base: baseTransport, idle: mediaReadIdleTimeout}}
	}
	transport.DialContext = (&net.Dialer{Timeout: mediaConnectTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = mediaConnectTimeout
	transport.ResponseHeaderTimeout = mediaConnectTimeout
	return &http.Client{Transport: &idleTimeoutTransport{base: transport, idle: mediaReadIdleTimeout}}
}

type idleTimeoutTransport struct {
	base http.RoundTripper
	idle time.Duration
}

func (t *idleTimeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	timer := time.AfterFunc(t.idle, cancel)
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		timer.Stop()
		cancel()
		return nil, err
	}
	resp.Body = &idleTimeoutBody{ReadCloser: resp.Body, timer: timer, cancel: cancel, idle: t.idle}
	return resp, nil
}

type idleTimeoutBody struct {
	io.ReadCloser
	timer  *time.Timer
	cancel context.CancelFunc
	idle   time.Duration
	once   sync.Once
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 && b.timer != nil {
		b.timer.Reset(b.idle)
	}
	return n, err
}

func (b *idleTimeoutBody) Close() error {
	b.once.Do(func() {
		if b.timer != nil {
			b.timer.Stop()
		}
		if b.cancel != nil {
			b.cancel()
		}
	})
	return b.ReadCloser.Close()
}

// MediaService 后台媒体生成服务。
type MediaService struct {
	Config     *config.Config
	DB         *store.DB
	Accounts   *account.Store
	Store      *MediaStore
	Root       string
	Uploads    string
	HTTPClient *http.Client
	Ep         upstream.Endpoints

	mu       sync.Mutex
	busy     map[string]bool
	jobTasks map[string]context.CancelFunc
}

// UpdateConfig 热更新媒体服务运行配置。
func (s *MediaService) UpdateConfig(cfg *config.Config) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.Config = cfg
	s.Ep = upstream.EndpointsFromConfig(cfg)
	s.mu.Unlock()
}

func NewMediaService(cfg *config.Config, db *store.DB, accounts *account.Store, client *http.Client) *MediaService {
	if client == nil {
		client = upstream.NewHTTPClient()
	}
	root := "data/media"
	if cfg != nil && cfg.DataDir != "" {
		root = filepath.Join(cfg.DataDir, "media")
	}
	uploads := filepath.Join(root, "uploads")
	_ = os.MkdirAll(uploads, 0o755)
	svc := &MediaService{
		Config: cfg, DB: db, Accounts: accounts, Store: NewMediaStore(db),
		Root: root, Uploads: uploads, HTTPClient: client, Ep: upstream.EndpointsFromConfig(cfg),
		busy: map[string]bool{}, jobTasks: map[string]context.CancelFunc{},
	}
	svc.cleanupUploads(6 * 3600)
	failCtx, failCancel := context.WithTimeout(context.Background(), 3*time.Second)
	svc.Store.FailStale(failCtx)
	failCancel()
	return svc
}

// recordUsageEvent 写入媒体任务终态用量事件（对齐 Python media_gen 的 api_keys.add_event）。
func (s *MediaService) recordUsageEvent(ctx context.Context, jobID, apiKeyID, accountID, modelName, endpoint string, status int, credits float64, billingType string, billingOK bool, latencyMS int, errText string) {
	if s == nil || s.DB == nil || s.DB.Write() == nil || jobID == "" {
		return
	}
	db := s.DB.Write()
	var exists int
	if err := db.QueryRowContext(ctx, "SELECT 1 FROM usage_events WHERE request_id = ? LIMIT 1", jobID).Scan(&exists); err == nil {
		return
	}
	if len(errText) > 1000 {
		errText = errText[:1000]
	}
	if billingType == "" {
		billingType = BillUnknown
	}
	billingOKInt := 0
	if billingOK {
		billingOKInt = 1
	}
	now := time.Now().Unix()
	_, err := db.ExecContext(ctx,
		"INSERT INTO usage_events(request_id, api_key_id, account_id, model, endpoint, status, "+
			"prompt_tokens, completion_tokens, total_tokens, first_token_ms, latency_ms, error, "+
			"source_ip, client, reasoning_effort, context_window, cached_tokens, credits, "+
			"conversation_key, tools_used, tool_calls, transport, truncated, billing_ok, billing_type, created_at) "+
			"VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		jobID, apiKeyID, accountID, modelName, endpoint, status,
		0, 0, 0, 0, latencyMS, errText,
		"", "", "", 0, 0, credits,
		"", 0, 0, "", 0, billingOKInt, billingType, now)
	if err != nil {
		return
	}
	day := time.Unix(now, 0).Format("2006-01-02")
	_, _ = db.ExecContext(ctx, "INSERT OR IGNORE INTO usage_daily(day, provider, updated_at) VALUES(?, ?, ?)", day, credit.ProviderTrae, now)
	errCount := 0
	if status >= http.StatusBadRequest {
		errCount = 1
	}
	_, _ = db.ExecContext(ctx,
		"UPDATE usage_daily SET requests = requests + 1, errors = errors + ?, credits = credits + ?, updated_at = ? WHERE day = ? AND provider = ?",
		errCount, credits, now, day, credit.ProviderTrae)
	if credits > 0 && accountID != "" {
		// 媒体任务消耗同步扣减统一积分快照，避免余额在下一次上游校准前偏高。
		_ = credit.Debit(ctx, s.DB, credit.ProviderTrae, accountID, credits, jobID)
	}
}

func (s *MediaService) cleanupUploads(maxAge int64) {
	entries, err := os.ReadDir(s.Uploads)
	if err != nil {
		return
	}
	cutoff := time.Now().Unix() - maxAge
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if info, err := e.Info(); err == nil && info.ModTime().Unix() < cutoff {
			_ = os.Remove(filepath.Join(s.Uploads, e.Name()))
		}
	}
}

// SaveUpload 保存参考素材上传文件。
func (s *MediaService) SaveUpload(kind string, raw []byte) (map[string]any, error) {
	limit, ok := UploadLimits[kind]
	if !ok {
		return nil, errors.New("不支持的参考文件类型")
	}
	if len(raw) == 0 {
		return nil, errors.New("参考文件为空")
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("参考文件不能超过 %d MB", limit/(1024*1024))
	}
	_, suffix, err := uploadMeta(kind, raw)
	if err != nil {
		return nil, err
	}
	uploadID := randomHex(16)
	if err := os.MkdirAll(s.Uploads, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(s.Uploads, uploadID+suffix), raw, 0o644); err != nil {
		return nil, err
	}
	return map[string]any{"id": uploadID, "kind": kind, "size": len(raw)}, nil
}

func (s *MediaService) uploadPath(uploadID string) string {
	if len(uploadID) != 32 {
		return ""
	}
	for _, ch := range uploadID {
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return ""
		}
	}
	for _, suffix := range []string{".png", ".jpg", ".jpeg", ".webp", ".gif", ".mp4", ".mov"} {
		p := filepath.Join(s.Uploads, uploadID+suffix)
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

func (s *MediaService) resolveUploads(uploadIDs []string, kind string) ([]string, error) {
	limit := MaxImageRefs
	if kind == "video" {
		limit = MaxVideoRefs
	}
	if len(uploadIDs) > limit {
		return nil, fmt.Errorf("最多上传 %d 个参考文件", limit)
	}
	var paths []string
	for _, id := range uploadIDs {
		p := s.uploadPath(id)
		if p == "" {
			return nil, errors.New("参考文件已失效，请重新上传")
		}
		paths = append(paths, p)
	}
	return paths, nil
}

func (s *MediaService) dropUploads(paths []string) {
	for _, p := range paths {
		_ = os.Remove(p)
	}
}

func (s *MediaService) pickAccount(ctx context.Context) (*account.AccountRecord, error) {
	records, err := s.Accounts.List(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var best *account.AccountRecord
	for i := range records {
		rec := records[i]
		if rec.Status != account.StatusActive || !rec.ModelRequestsEnabled || s.busy[rec.ID] {
			continue
		}
		if best == nil || rec.LastUsedAt < best.LastUsedAt {
			best = &rec
		}
	}
	if best == nil {
		return nil, errors.New("没有可用的账号")
	}
	return best, nil
}

func (s *MediaService) markBusy(id string, busy bool) {
	s.mu.Lock()
	if busy {
		s.busy[id] = true
	} else {
		delete(s.busy, id)
	}
	s.mu.Unlock()
}

func (s *MediaService) activityOptions() upstream.ActivityOptions {
	opts := upstream.ActivityOptions{}
	profile := s.Config.TraeProfile()
	opts.AuthHost = profile.AuthHost
	opts.UsageAPIHost = profile.UsageAPIHost
	opts.IDEVersion = profile.IDEVersion
	return opts
}

func (s *MediaService) hosts(preferGateway bool) []string {
	var order []string
	if s.Config != nil {
		if preferGateway {
			order = []string{s.Config.ModelGateway, s.Config.UsageAPIHost}
		} else {
			order = []string{s.Config.UsageAPIHost, s.Config.ModelGateway}
		}
	}
	var out []string
	for _, h := range order {
		base := strings.TrimRight(h, "/")
		if base != "" && !slices.Contains(out, base) {
			out = append(out, base)
		}
	}
	return out
}

// StartImage 创建图片生成任务并后台执行。
type ImageRequest struct {
	Prompt         string
	Size           string
	Watermark      bool
	ReferenceIDs   []string
	APIKeyID       string
	IdempotencyKey string
}

func (s *MediaService) StartImage(ctx context.Context, req ImageRequest) (map[string]any, error) {
	if errMsg := ImageSizeError(req.Size); errMsg != "" {
		return nil, errors.New(errMsg)
	}
	if req.IdempotencyKey != "" {
		if existing := s.Store.FindIdempotent(ctx, "image", req.IdempotencyKey, req.APIKeyID); existing != nil {
			return existing, nil
		}
	}
	refs, err := s.resolveUploads(req.ReferenceIDs, "image")
	if err != nil {
		return nil, err
	}
	acct, err := s.pickAccount(ctx)
	if err != nil {
		s.dropUploads(refs)
		return nil, err
	}
	s.markBusy(acct.ID, true)
	size := NormalizeImageSize(req.Size)
	if size == "" {
		size = ImageStandardSize
	}
	job, err := s.Store.Create(ctx, "image", req.Prompt, map[string]any{
		"size": size, "watermark": req.Watermark, "ref_count": len(refs),
	}, acct.ID, req.APIKeyID, req.IdempotencyKey)
	if err != nil {
		s.markBusy(acct.ID, false)
		s.dropUploads(refs)
		return nil, err
	}
	s.spawn(job["id"].(string), func(tctx context.Context) {
		s.runImage(tctx, job["id"].(string), acct, req.Prompt, size, req.Watermark, refs, req.APIKeyID)
	})
	return job, nil
}

// VideoRequest 是视频生成请求。
type VideoRequest struct {
	Prompt         string
	Resolution     string
	Ratio          string
	Duration       int
	Watermark      bool
	ImageIDs       []string
	VideoID        string
	APIKeyID       string
	IdempotencyKey string
}

func (s *MediaService) StartVideo(ctx context.Context, req VideoRequest) (map[string]any, error) {
	if req.IdempotencyKey != "" {
		if existing := s.Store.FindIdempotent(ctx, "video", req.IdempotencyKey, req.APIKeyID); existing != nil {
			return existing, nil
		}
	}
	images, err := s.resolveUploads(req.ImageIDs, "image")
	if err != nil {
		return nil, err
	}
	var videos []string
	if req.VideoID != "" {
		videos, err = s.resolveUploads([]string{req.VideoID}, "video")
		if err != nil {
			s.dropUploads(images)
			return nil, err
		}
	}
	videoRef := ""
	if len(videos) > 0 {
		videoRef = videos[0]
	}
	acct, err := s.pickAccount(ctx)
	if err != nil {
		s.dropUploads(append(images, videos...))
		return nil, err
	}
	s.markBusy(acct.ID, true)
	if req.Resolution == "" {
		req.Resolution = "720p"
	}
	if req.Ratio == "" {
		req.Ratio = "adaptive"
	}
	if req.Duration <= 0 {
		req.Duration = 5
	}
	job, err := s.Store.Create(ctx, "video", req.Prompt, map[string]any{
		"resolution": req.Resolution, "ratio": req.Ratio, "duration": req.Duration,
		"watermark": req.Watermark, "ref_count": len(images), "video_ref": videoRef != "",
	}, acct.ID, req.APIKeyID, req.IdempotencyKey)
	if err != nil {
		s.markBusy(acct.ID, false)
		s.dropUploads(append(images, videos...))
		return nil, err
	}
	s.spawn(job["id"].(string), func(tctx context.Context) {
		s.runVideo(tctx, job["id"].(string), acct, req.Prompt, req.Resolution, req.Ratio, req.Duration, req.Watermark, images, videoRef, req.APIKeyID)
	})
	return job, nil
}

func (s *MediaService) spawn(jobID string, fn func(context.Context)) {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.jobTasks[jobID] = cancel
	s.mu.Unlock()
	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.jobTasks, jobID)
			s.mu.Unlock()
			cancel()
		}()
		fn(ctx)
	}()
}

func (s *MediaService) accountHeaders(ctx context.Context, acct *account.AccountRecord, accept string) (map[string]string, account.DeviceProfile, string, error) {
	secrets, err := s.Accounts.Secrets(ctx, acct.ID)
	if err != nil || secrets.Token == "" {
		return nil, account.DeviceProfile{}, "", errors.New("account has no token")
	}
	device, _ := s.Accounts.Device(ctx, acct.ID)
	var dev account.DeviceProfile
	if device != nil {
		dev = *device
	} else {
		profile := s.Config.TraeProfile()
		dev = account.BuildDevice(profile.LoginAppVersion, profile.IDEVersion, profile.IDEVersionCode, acct.UserID, "")
	}
	marker := s.Accounts.GetSetting(ctx, "device:mode:"+acct.ID)
	registered := s.Accounts.GetSetting(ctx, "device:registered:"+acct.ID)
	if marker == "" || (marker == "simulate" && registered != "1") {
		d, deviceErr := s.Accounts.Device(ctx, acct.ID)
		if deviceErr != nil || d == nil || d.PublicKey == "" {
			if dev.PublicKey == "" || dev.PrivateKeyPEM == "" {
				dev.PublicKey, dev.PrivateKeyPEM = account.GenerateKeypair()
			}
		}
		if id, regErr := account.RegisterDevice(ctx, dev, s.HTTPClient); regErr == nil && id != "" {
			dev.DeviceID = id
			_ = s.Accounts.SetDevice(ctx, acct.ID, dev)
			_ = s.Accounts.SetSetting(ctx, "device:mode:"+acct.ID, "simulate")
			_ = s.Accounts.SetSetting(ctx, "device:registered:"+acct.ID, "1")
		} else if marker == "" {
			_ = s.Accounts.SetSetting(ctx, "device:mode:"+acct.ID, "simulate")
			_ = s.Accounts.SetSetting(ctx, "device:registered:"+acct.ID, "0")
		}
	}
	headers := upstream.IDEHeaders(s.Ep, secrets.Token, acct.UserID, dev, "chat_v3", "", "")
	headers["Accept"] = accept
	return headers, dev, secrets.Token, nil
}

func (s *MediaService) creditSnapshot(ctx context.Context, token string, dev account.DeviceProfile) (float64, bool) {
	res := upstream.CreditUsage(ctx, s.HTTPClient, s.activityOptions(), token, &dev)
	if !res.OK {
		return 0, false
	}
	return payloadBalance(res.Raw)
}

func (s *MediaService) runImage(ctx context.Context, jobID string, acct *account.AccountRecord, prompt, size string, watermark bool, refs []string, apiKeyID string) {
	started := time.Now()
	s.Store.Update(ctx, jobID, map[string]any{"status": StatusRunning, "model": ImageModel})
	highRes := size != ImageStandardSize
	var beforeBalance float64
	hasBefore := false
	upstreamURI := ""
	defer s.markBusy(acct.ID, false)
	defer s.dropUploads(refs)
	fail := func(err error) {
		msg := err.Error()
		if len(msg) > 500 {
			msg = msg[:500]
		}
		s.Store.Update(ctx, jobID, map[string]any{
			"status": StatusFailed, "error": msg, "billing_type": BillUnknown,
			"finished_at": time.Now().Unix(), "progress": "",
		})
		s.recordUsageEvent(ctx, jobID, apiKeyID, acct.ID, ImageModel, ImageEndpoint, 500, 0, BillUnknown, false, int(time.Since(started).Milliseconds()), msg)
	}
	if size == ImageStandardSize && (watermark || len(refs) > 0) {
		fail(errors.New("标准尺寸不支持参考图或水印"))
		return
	}
	headers, dev, token, err := s.accountHeaders(ctx, acct, "image/avif,image/webp,image/png,image/*,*/*;q=0.8")
	if err != nil {
		fail(err)
		return
	}
	var resourceIDs []string
	for _, path := range refs {
		raw, err := os.ReadFile(path)
		if err != nil {
			fail(err)
			return
		}
		mime, _, err := uploadMeta("image", raw)
		if err != nil {
			fail(err)
			return
		}
		dataURL := "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(raw)
		rid := upstream.UploadImage(ctx, s.Ep, token, acct.UserID, dev, dataURL, upstream.UploadOptions{AccountID: acct.ID, Client: s.HTTPClient})
		if rid == "" {
			fail(errors.New("参考图上传失败"))
			return
		}
		resourceIDs = append(resourceIDs, rid)
	}
	if highRes {
		beforeBalance, hasBefore = s.creditSnapshot(ctx, token, dev)
	}
	client := newImageHTTPClient(s.HTTPClient)
	var body []byte
	contentType := ""
	lastError := ""
	hosts := s.hosts(false)
	if highRes {
		hosts = s.hosts(true)
	}
	for _, base := range hosts {
		if highRes {
			payload := map[string]any{"prompt": prompt, "watermark": watermark}
			if size != "" && size != ImageAutoSize {
				payload["image_size"] = size
			}
			if len(resourceIDs) > 0 {
				payload["image_urls"] = resourceIDs
			}
			raw, _ := json.Marshal(payload)
			jsonHeaders := map[string]string{}
			for k, v := range headers {
				jsonHeaders[k] = v
			}
			jsonHeaders["Content-Type"] = "application/json"
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/ide/v1/tool_text_to_image", bytes.NewReader(raw))
			for k, v := range jsonHeaders {
				req.Header.Set(k, v)
			}
			resp, err := client.Do(req)
			if err != nil {
				lastError = base + " " + err.Error()
				continue
			}
			data, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
			resp.Body.Close()
			if retryHostStatuses[resp.StatusCode] {
				lastError = fmt.Sprintf("%s HTTP %d", base, resp.StatusCode)
				continue
			}
			if resp.StatusCode != http.StatusOK {
				fail(fmt.Errorf("HTTP %d %s", resp.StatusCode, truncateBytesStr(data, 200)))
				return
			}
			var respPayload map[string]any
			if err := json.Unmarshal(data, &respPayload); err != nil {
				fail(errors.New(truncateBytesStr(data, 200)))
				return
			}
			if code, ok := respPayload["code"]; ok && code != nil {
				if n, isNum := toIntAny(code); !isNum || n != 0 {
					fail(errors.New(fmt.Sprint(firstNonEmptyAny(respPayload["message"], code))))
					return
				}
			}
			upstreamURI = findURI(respPayload)
			if upstreamURI == "" {
				fail(errors.New("image response missing uri"))
				return
			}
			resRaw, _ := json.Marshal(map[string]any{"uri_list": []string{upstreamURI}})
			resReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/ide/v1/get_resource_url", bytes.NewReader(resRaw))
			for k, v := range jsonHeaders {
				resReq.Header.Set(k, v)
			}
			resResp, err := client.Do(resReq)
			if err != nil {
				fail(err)
				return
			}
			resData, _ := io.ReadAll(io.LimitReader(resResp.Body, 4<<20))
			resResp.Body.Close()
			if resResp.StatusCode != http.StatusOK {
				fail(fmt.Errorf("HTTP %d", resResp.StatusCode))
				return
			}
			var resourceData map[string]any
			_ = json.Unmarshal(resData, &resourceData)
			urlMap := map[string]any{}
			if m, ok := resourceData["url_map"].(map[string]any); ok {
				urlMap = m
			} else if nested, ok := resourceData["data"].(map[string]any); ok {
				if m, ok := nested["url_map"].(map[string]any); ok {
					urlMap = m
				}
			}
			imageURL := stringFieldAny(urlMap, upstreamURI)
			if imageURL == "" {
				fail(errors.New("empty image url"))
				return
			}
			dlReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, imageURL, nil)
			dlResp, err := client.Do(dlReq)
			if err != nil {
				fail(err)
				return
			}
			body, _ = io.ReadAll(io.LimitReader(dlResp.Body, 64<<20))
			contentType = dlResp.Header.Get("Content-Type")
			dlResp.Body.Close()
			if dlResp.StatusCode != http.StatusOK || len(body) == 0 {
				fail(fmt.Errorf("HTTP %d", dlResp.StatusCode))
				return
			}
			break
		}
		getHeaders := map[string]string{}
		for k, v := range headers {
			if strings.EqualFold(k, "Content-Type") {
				continue
			}
			getHeaders[k] = v
		}
		getHeaders["x-ide-sign"] = ImageSign(prompt, size)
		u := base + "/api/ide/v1/text_to_image?prompt=" + urlQueryEscape(prompt) + "&image_size=" + urlQueryEscape(size)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		for k, v := range getHeaders {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastError = base + " " + err.Error()
			continue
		}
		body, _ = io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		contentType = resp.Header.Get("Content-Type")
		resp.Body.Close()
		if retryHostStatuses[resp.StatusCode] {
			lastError = fmt.Sprintf("%s HTTP %d", base, resp.StatusCode)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			fail(fmt.Errorf("HTTP %d %s", resp.StatusCode, truncateBytesStr(body, 200)))
			return
		}
		break
	}
	if len(body) == 0 {
		fail(errors.New(firstNonEmptyStr(lastError, "empty response")))
		return
	}
	if !(bytes.HasPrefix(body, []byte{0x89, 'P', 'N', 'G'}) || bytes.HasPrefix(body, []byte{0xff, 0xd8, 0xff}) || strings.HasPrefix(contentType, "image/")) {
		fail(errors.New(firstNonEmptyStr(truncateBytesStr(body, 200), "response is not an image")))
		return
	}
	folder := filepath.Join(s.Root, "images")
	_ = os.MkdirAll(folder, 0o755)
	path := filepath.Join(folder, jobID+imageExt(body))
	if err := os.WriteFile(path, body, 0o644); err != nil {
		fail(err)
		return
	}
	credits := 0.0
	billing := BillUnmetered
	if highRes {
		after, hasAfter := s.creditSnapshot(ctx, token, dev)
		if hasBefore && hasAfter && beforeBalance-after > 0 {
			credits = math.Round((beforeBalance-after)*10000) / 10000
		}
		billing = BillUnknown
		if credits > 0 {
			billing = BillObserved
		}
	}
	s.Store.Update(ctx, jobID, map[string]any{
		"status": StatusSucceeded, "file_path": path, "upstream_uri": upstreamURI,
		"credits": credits, "billing_type": billing, "finished_at": time.Now().Unix(), "progress": "",
	})
	s.recordUsageEvent(ctx, jobID, apiKeyID, acct.ID, ImageModel, ImageEndpoint, 200, credits, billing, credits > 0 && billing == BillObserved, int(time.Since(started).Milliseconds()), "")
}

func (s *MediaService) runVideo(ctx context.Context, jobID string, acct *account.AccountRecord, prompt, resolution, ratio string, duration int, watermark bool, imageRefs []string, videoRef, apiKeyID string) {
	started := time.Now()
	s.Store.Update(ctx, jobID, map[string]any{"status": StatusRunning, "model": VideoModel})
	defer s.markBusy(acct.ID, false)
	defer s.dropUploads(append(append([]string{}, imageRefs...), map[bool]string{true: videoRef, false: ""}[videoRef != ""]))
	fail := func(err error) {
		msg := err.Error()
		if len(msg) > 500 {
			msg = msg[:500]
		}
		s.Store.Update(ctx, jobID, map[string]any{
			"status": StatusFailed, "error": msg, "billing_type": BillUnknown,
			"finished_at": time.Now().Unix(), "progress": "",
		})
		s.recordUsageEvent(ctx, jobID, apiKeyID, acct.ID, VideoModel, VideoEndpoint, 500, 0, BillUnknown, false, int(time.Since(started).Milliseconds()), msg)
	}
	headers, dev, token, err := s.accountHeaders(ctx, acct, "text/event-stream")
	if err != nil {
		fail(err)
		return
	}
	beforeBalance, hasBefore := s.creditSnapshot(ctx, token, dev)
	var imageIDs []string
	for _, path := range imageRefs {
		raw, err := os.ReadFile(path)
		if err != nil {
			fail(err)
			return
		}
		mime, _, err := uploadMeta("image", raw)
		if err != nil {
			fail(err)
			return
		}
		dataURL := "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(raw)
		rid := upstream.UploadImage(ctx, s.Ep, token, acct.UserID, dev, dataURL, upstream.UploadOptions{AccountID: acct.ID, Client: s.HTTPClient})
		if rid == "" {
			fail(errors.New("参考图上传失败"))
			return
		}
		imageIDs = append(imageIDs, rid)
	}
	videoID := ""
	videoDurationMS := 0
	if videoRef != "" {
		raw, err := os.ReadFile(videoRef)
		if err != nil {
			fail(err)
			return
		}
		mime, _, err := uploadMeta("video", raw)
		if err != nil {
			fail(err)
			return
		}
		videoID = upstream.UploadVideo(ctx, s.Ep, token, acct.UserID, dev, raw, mime, upstream.UploadOptions{AccountID: acct.ID, Client: s.HTTPClient})
		if videoID == "" {
			fail(errors.New("参考视频上传失败"))
			return
		}
		videoDurationMS = mp4DurationMS(raw)
	}
	body := map[string]any{"prompt": prompt, "resolution": resolution, "ratio": ratio, "duration": duration, "watermark": watermark}
	if len(imageIDs) > 0 {
		body["image_urls"] = imageIDs
	}
	if videoID != "" {
		body["video_urls"] = []string{videoID}
		if videoDurationMS > 0 {
			body["total_input_video_duration_ms"] = videoDurationMS
		}
	}
	client := newVideoHTTPClient(s.HTTPClient)
	var result map[string]any
	lastError := ""
	baseUsed := ""
	for _, base := range s.hosts(false) {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/ide/v1/tool_text_to_video_stream", bytes.NewReader(raw))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastError = base + " " + err.Error()
			continue
		}
		if retryHostStatuses[resp.StatusCode] {
			lastError = fmt.Sprintf("%s HTTP %d", base, resp.StatusCode)
			resp.Body.Close()
			continue
		}
		if resp.StatusCode != http.StatusOK {
			detail, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
			resp.Body.Close()
			fail(fmt.Errorf("HTTP %d %s", resp.StatusCode, string(detail)))
			return
		}
		baseUsed = base
		reader := upstream.NewSSEReader(resp.Body)
		var readErr error
		for {
			ev, err := reader.Next()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					readErr = err
				}
				break
			}
			if ev.Name == "heartbeat" {
				s.Store.Update(ctx, jobID, map[string]any{"progress": fmt.Sprintf("processing %ds", int(time.Since(started).Seconds()))})
				continue
			}
			var data map[string]any
			if json.Unmarshal([]byte(ev.Data), &data) != nil {
				continue
			}
			switch ev.Name {
			case "error":
				msg := firstNonEmptyAny(data["message"], data["error"], "upstream error event")
				resp.Body.Close()
				fail(errors.New(fmt.Sprint(msg)))
				return
			case "result":
				result = data
			case "done":
				resp.Body.Close()
				goto done
			}
		}
		resp.Body.Close()
		if readErr != nil {
			if result != nil {
				fail(readErr)
				return
			}
			lastError = base + " " + readErr.Error()
			baseUsed = ""
			continue
		}
		break
	}
done:
	if result == nil || stringFieldAny(result, "uri") == "" {
		fail(errors.New(firstNonEmptyStr(lastError, "empty result")))
		return
	}
	uri := stringFieldAny(result, "uri")
	frameURI := stringFieldAny(result, "last_frame_url")
	uris := []string{uri}
	if frameURI != "" {
		uris = append(uris, frameURI)
	}
	resourceBase := baseUsed
	if resourceBase == "" {
		hosts := s.hosts(false)
		if len(hosts) > 0 {
			resourceBase = hosts[0]
		}
	}
	if resourceBase == "" {
		fail(errors.New("no upstream host available"))
		return
	}
	rawBody, _ := json.Marshal(map[string]any{"uri_list": uris})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, resourceBase+"/api/ide/v1/get_resource_url", bytes.NewReader(rawBody))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		fail(err)
		return
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fail(fmt.Errorf("HTTP %d", resp.StatusCode))
		return
	}
	var payload map[string]any
	_ = json.Unmarshal(data, &payload)
	urlMap := map[string]any{}
	if m, ok := payload["url_map"].(map[string]any); ok {
		urlMap = m
	} else if nested, ok := payload["data"].(map[string]any); ok {
		if m, ok := nested["url_map"].(map[string]any); ok {
			urlMap = m
		}
	}
	videoURL := stringFieldAny(urlMap, uri)
	frameURL := stringFieldAny(urlMap, frameURI)
	if videoURL == "" {
		fail(errors.New("empty video url"))
		return
	}
	folder := filepath.Join(s.Root, "videos")
	_ = os.MkdirAll(folder, 0o755)
	videoPath := filepath.Join(folder, jobID+".mp4")
	dlReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, videoURL, nil)
	dlResp, err := client.Do(dlReq)
	if err != nil {
		fail(err)
		return
	}
	videoBytes, _ := io.ReadAll(io.LimitReader(dlResp.Body, 512<<20))
	dlResp.Body.Close()
	if dlResp.StatusCode != http.StatusOK || len(videoBytes) == 0 {
		fail(fmt.Errorf("HTTP %d", dlResp.StatusCode))
		return
	}
	if err := os.WriteFile(videoPath, videoBytes, 0o644); err != nil {
		fail(err)
		return
	}
	posterPath := ""
	if frameURL != "" {
		frameReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, frameURL, nil)
		if frameResp, err := client.Do(frameReq); err == nil {
			frameBytes, _ := io.ReadAll(io.LimitReader(frameResp.Body, 32<<20))
			frameResp.Body.Close()
			if frameResp.StatusCode == http.StatusOK && len(frameBytes) > 0 {
				candidate := filepath.Join(folder, jobID+"_poster.jpg")
				if os.WriteFile(candidate, frameBytes, 0o644) == nil {
					posterPath = candidate
				}
			}
		}
	}
	credits := 0.0
	if hasBefore {
		if after, ok := s.creditSnapshot(ctx, token, dev); ok && beforeBalance-after > 0 {
			credits = math.Round((beforeBalance-after)*10000) / 10000
		}
	}
	billing := BillUnknown
	if credits > 0 {
		billing = BillObserved
	}
	s.Store.Update(ctx, jobID, map[string]any{
		"status": StatusSucceeded, "file_path": videoPath, "poster_path": posterPath,
		"upstream_uri": uri, "credits": credits, "billing_type": billing,
		"finished_at": time.Now().Unix(), "progress": "",
	})
	s.recordUsageEvent(ctx, jobID, apiKeyID, acct.ID, VideoModel, VideoEndpoint, 200, credits, billing, credits > 0 && billing == BillObserved, int(time.Since(started).Milliseconds()), "")
}

// Cancel 取消任务。
func (s *MediaService) Cancel(ctx context.Context, jobID string) map[string]any {
	job := s.Store.Get(ctx, jobID)
	if job == nil {
		return nil
	}
	status := fmt.Sprint(job["status"])
	if status != StatusQueued && status != StatusRunning {
		return job
	}
	s.Store.Update(ctx, jobID, map[string]any{
		"status": StatusCancelled, "error": "已取消", "billing_type": BillUnknown,
		"finished_at": time.Now().Unix(), "progress": "",
	})
	kind, _ := job["kind"].(string)
	modelName, endpoint := ImageModel, ImageEndpoint
	if kind == "video" {
		modelName, endpoint = VideoModel, VideoEndpoint
	}
	apiKeyID, _ := job["api_key_id"].(string)
	accountID, _ := job["account_id"].(string)
	s.recordUsageEvent(ctx, jobID, apiKeyID, accountID, modelName, endpoint, model.StatusClientClosedRequest, 0, BillUnknown, false, 0, "cancelled")
	s.mu.Lock()
	cancel := s.jobTasks[jobID]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if id, _ := job["account_id"].(string); id != "" {
		s.markBusy(id, false)
	}
	return s.Store.Get(ctx, jobID)
}

// Retry 重试失败/取消任务（带参考素材的任务不能重试）。
func (s *MediaService) Retry(ctx context.Context, jobID string) (map[string]any, error) {
	job := s.Store.Get(ctx, jobID)
	if job == nil {
		return nil, errors.New("任务不存在")
	}
	status := fmt.Sprint(job["status"])
	if status != StatusFailed && status != StatusCancelled {
		return nil, errors.New("只有失败或已取消的任务可以重试")
	}
	params, _ := job["params"].(map[string]any)
	if refCount, ok := toIntAny(params["ref_count"]); ok && refCount > 0 {
		return nil, errors.New("带参考素材的任务不能一键重试")
	}
	if v, _ := params["video_ref"].(bool); v {
		return nil, errors.New("带参考素材的任务不能一键重试")
	}
	apiKeyID, _ := job["api_key_id"].(string)
	if fmt.Sprint(job["kind"]) == "image" {
		size := fmt.Sprint(params["size"])
		if size == "" || size == "<nil>" {
			size = ImageStandardSize
		}
		wm, _ := params["watermark"].(bool)
		return s.StartImage(ctx, ImageRequest{Prompt: fmt.Sprint(job["prompt"]), Size: size, Watermark: wm, APIKeyID: apiKeyID})
	}
	res := fmt.Sprint(params["resolution"])
	if res == "" || res == "<nil>" {
		res = "720p"
	}
	ratio := fmt.Sprint(params["ratio"])
	if ratio == "" || ratio == "<nil>" {
		ratio = "adaptive"
	}
	dur, _ := toIntAny(params["duration"])
	if dur <= 0 {
		dur = 5
	}
	wm, _ := params["watermark"].(bool)
	return s.StartVideo(ctx, VideoRequest{Prompt: fmt.Sprint(job["prompt"]), Resolution: res, Ratio: ratio, Duration: dur, Watermark: wm, APIKeyID: apiKeyID})
}

// Public 返回对外展示的任务结构（隐藏本地路径）。
func (s *MediaService) Public(job map[string]any) map[string]any {
	item := map[string]any{}
	for k, v := range job {
		item[k] = v
	}
	id := fmt.Sprint(job["id"])
	if fp, _ := job["file_path"].(string); fp != "" {
		item["file_url"] = "/admin/api/trae/features/media/" + id
	} else {
		item["file_url"] = ""
	}
	if pp, _ := job["poster_path"].(string); pp != "" {
		item["poster_url"] = "/admin/api/trae/features/media/" + id + "/poster"
	} else {
		item["poster_url"] = ""
	}
	delete(item, "file_path")
	delete(item, "poster_path")
	delete(item, "upstream_uri")
	delete(item, "api_key_id")
	created, _ := job["created_at"].(int64)
	finished, _ := job["finished_at"].(int64)
	if created > 0 && finished > 0 {
		item["latency_ms"] = max(0, int(finished-created)) * 1000
	} else {
		item["latency_ms"] = 0
	}
	return item
}

// MediaPath 返回任务媒体文件路径（限制在 root 内）。
func (s *MediaService) MediaPath(ctx context.Context, jobID string, poster bool) string {
	job := s.Store.Get(ctx, jobID)
	if job == nil {
		return ""
	}
	key := "file_path"
	if poster {
		key = "poster_path"
	}
	raw, _ := job[key].(string)
	if raw == "" {
		return ""
	}
	absRoot, _ := filepath.Abs(s.Root)
	absPath, _ := filepath.Abs(raw)
	rel, err := filepath.Rel(absRoot, absPath)
	if err != nil || strings.HasPrefix(rel, "..") {
		return ""
	}
	if _, err := os.Stat(absPath); err != nil {
		return ""
	}
	return absPath
}

func (s *MediaService) Delete(ctx context.Context, jobID string) bool {
	job := s.Store.Delete(ctx, jobID)
	if job == nil {
		return false
	}
	for _, key := range []string{"file_path", "poster_path"} {
		if p, _ := job[key].(string); p != "" {
			_ = os.Remove(p)
		}
	}
	return true
}

func (s *MediaService) CleanupExpired(ctx context.Context, days int) int {
	if days <= 0 || s.DB == nil {
		return 0
	}
	cutoff := time.Now().Unix() - int64(days)*config.SecondsPerDay
	rows, err := s.DB.Read().QueryContext(ctx,
		"SELECT id FROM media_jobs WHERE created_at < ? AND status IN (?, ?, ?)",
		cutoff, StatusSucceeded, StatusFailed, StatusCancelled)
	if err != nil {
		return 0
	}
	var ids []string
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	removed := 0
	for _, id := range ids {
		if s.Delete(ctx, id) {
			removed++
		}
	}
	return removed
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func truncateBytesStr(b []byte, limit int) string {
	if len(b) <= limit {
		return string(b)
	}
	return string(b[:limit])
}

func urlQueryEscape(s string) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func stringFieldAny(m map[string]any, key string) string {
	if s, ok := m[key].(string); ok {
		return s
	}
	return ""
}

func firstNonEmptyStr(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func firstNonEmptyAny(values ...any) any {
	for _, v := range values {
		if v == nil {
			continue
		}
		if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
			continue
		}
		return v
	}
	return ""
}

func toIntAny(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil
	case string:
		if i, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return i, true
		}
	}
	return 0, false
}

var _ = sql.ErrNoRows

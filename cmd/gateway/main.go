package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/many-mouth/many-mouth/internal/backends"
	"github.com/many-mouth/many-mouth/internal/backends/trae"
	"github.com/many-mouth/many-mouth/internal/backends/xhx"
	"github.com/many-mouth/many-mouth/internal/core/admin"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/httpserver"
	"github.com/many-mouth/many-mouth/internal/core/restart"
	"github.com/many-mouth/many-mouth/internal/core/runtime"
	"github.com/many-mouth/many-mouth/internal/core/store"
	"github.com/many-mouth/many-mouth/internal/core/update"
)

func main() {
	// 启动最前面处理重启/更新辅助进程：旧发布包未携带独立 updater 时会回退到主程序，需保留兼容
	if code, ok := restart.RunHelperFromEnv(); ok {
		os.Exit(code)
	}
	if code, ok := update.RunApplyFromEnv(); ok {
		os.Exit(code)
	}

	rootFlag := flag.String("root", ".", "项目根目录（包含 .env 与 data）")
	configFlag := flag.String("config", "", "配置文件路径，默认读取 root 下的 .env")
	precheckFlag := flag.Bool("precheck", false, "仅检查新版本能否加载后退出（更新回滚守护使用）")
	exportAccountsFlag := flag.String("export-accounts", "", "把全部账号导出到指定 zip 文件后退出（没有账号时不创建）")
	openFlag := flag.Bool("open", false, "启动后用默认浏览器打开管理面板（若已在运行则直接打开）")
	flag.Parse()

	root := *rootFlag
	if *configFlag != "" {
		root = filepath.Dir(*configFlag)
	}
	absRoot, err := filepath.Abs(root)
	if err == nil {
		root = absRoot
	}
	runtime.Version = runtime.LoadVersion(root)
	if *precheckFlag || os.Getenv("MANY_MOUTH_PRECHECK") == "1" {
		return
	}
	if msg, rolledBack := update.GuardPendingUpdate(root); rolledBack {
		if msg != "" {
			log.Printf("[update] %s", msg)
		}
		logPath := filepath.Join(root, "data", "update", "update.log")
		if err := update.StartServer(root, restoredExecutable(root), logPath, os.Getpid()); err != nil {
			log.Printf("[update] 回滚后重启旧版本失败：%v", err)
		}
		return
	} else if msg != "" {
		log.Printf("[update] %s", msg)
	}

	cfg, err := config.Load(root)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if cfg == nil {
		log.Fatalf("load config: empty config")
	}
	if cfg.Root == "" {
		cfg.Root = root
	}
	if cfg.DataDir == "" {
		cfg.DataDir = filepath.Join(root, "data")
	}
	if cfg.DBPath == "" {
		cfg.DBPath = filepath.Join(cfg.DataDir, "trae_mouth.db")
	}

	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		log.Fatalf("create data dir: %v", err)
	}
	lock, err := runtime.AcquireLock(filepath.Join(cfg.DataDir, "trae_mouth.lock"))
	if err != nil {
		if *openFlag {
			// 已有实例在运行：直接用浏览器打开管理面板后退出。
			_ = runtime.OpenBrowser(adminBrowserURL(cfg))
			return
		}
		log.Fatalf("acquire instance lock: %v", err)
	}
	defer func() { _ = lock.Release() }()

	db, err := store.Open(cfg.DBPath)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer func() { _ = db.Close() }()

	migrateCtx, migrateCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := db.Migrate(migrateCtx); err != nil {
		migrateCancel()
		log.Fatalf("migrate database: %v", err)
	}
	migrateCancel()

	// 启动清理与更新状态核对
	pruneStartup(db, cfg)
	update.Reconcile(cfg, runtime.Version)
	// 在构造 provider 之前应用持久化设置，保证 provider 初始化读到最新配置。
	admin.ApplyPersistedSettings(context.Background(), cfg, db)

	// 卸载备份：只导出账号到 zip 后退出，不启动 HTTP 服务与后台循环。
	if *exportAccountsFlag != "" {
		if _, err := exportAccountsZip(context.Background(), cfg, db, *exportAccountsFlag); err != nil {
			log.Printf("[backup] export accounts failed: %v", err)
		}
		return
	}

	reg, err := backends.Build(cfg, db)
	if err != nil {
		log.Fatalf("build providers: %v", err)
	}

	info := runtime.NewInfo()
	srv, err := httpserver.New(httpserver.Options{
		Config:   cfg,
		DB:       db,
		Registry: reg,
		Runtime:  info,
	})
	if err != nil {
		log.Fatalf("create http server: %v", err)
	}

	listener, err := srv.Listen()
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(listener)
	}()
	// 拉起安装器的托盘宿主，让托盘图标随网关运行而出现。
	spawnTrayHelper(root)
	if *openFlag {
		_ = runtime.OpenBrowser(adminBrowserURL(cfg))
	}

	// 启动后台循环（单进程/leader）
	loopCtx, loopCancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var traeProv *trae.Provider
	var xhxProv *xhx.Provider
	if p, ok := reg.Get("trae"); ok {
		if tp, ok := p.(*trae.Provider); ok {
			traeProv = tp
		}
	}
	if p, ok := reg.Get("xhx"); ok {
		if xp, ok := p.(*xhx.Provider); ok {
			xhxProv = xp
		}
	}
	if cfg.Workers > 1 {
		log.Printf("workers=%d configured; Go gateway runs single-process multi-core with shared lease mode enabled", cfg.Workers)
	}
	startLoops(loopCtx, &wg, cfg, db, traeProv, srv)

	// 新版本已正常启动：确认更新并清理旧备份
	update.CommitPending(cfg, runtime.Version)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down", sig)
	case err := <-errCh:
		if err != nil {
			log.Printf("http server exited: %v", err)
		}
	}

	loopCancel()
	wg.Wait()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}
	// 必须在 HTTP/网关刷新完成之后、db.Close（defer）之前关闭 provider 后台资源。
	if traeProv != nil {
		traeProv.Close()
	}
	if xhxProv != nil {
		xhxProv.Close()
	}
}

// adminBrowserURL 返回本机浏览器访问管理面板的地址。
func adminBrowserURL(cfg *config.Config) string {
	host := strings.TrimSpace(cfg.Host)
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("http://%s:%d/admin", host, cfg.Port)
}

// restoredExecutable 返回回滚后应启动的可执行文件路径。
func restoredExecutable(root string) string {
	for _, name := range []string{"gateway.exe", "gateway"} {
		path := filepath.Join(root, name)
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			return path
		}
	}
	if exe, err := os.Executable(); err == nil {
		return exe
	}
	return ""
}

func pruneStartup(db *store.DB, cfg *config.Config) {
	if db == nil || db.Write() == nil {
		return
	}
	now := time.Now().Unix()
	_, _ = db.Write().Exec("DELETE FROM billing_state WHERE updated_at < ?", now-7*86400)
	affinityTTL := int64(24 * 3600)
	if cfg != nil && cfg.ConversationAffinityTTL > 0 {
		affinityTTL = int64(cfg.ConversationAffinityTTL)
	}
	nativeTTL := int64(24 * 3600)
	if cfg != nil && cfg.NativeHistoryTTL > 0 {
		nativeTTL = int64(cfg.NativeHistoryTTL)
	}
	// 服务端续聊开启时粘性需覆盖服务端历史保留期（与 trae.routerAffinityTTL 同口径），避免重启时提前清掉粘性。
	if cfg != nil && cfg.NativeContinuation {
		affinityTTL = nativeTTL
	}
	_, _ = db.Write().Exec("DELETE FROM conversation_accounts WHERE updated_at < ?", now-affinityTTL)
	_, _ = db.Write().Exec("DELETE FROM native_sessions WHERE updated_at < ?", now-nativeTTL)
}

func startLoops(ctx context.Context, wg *sync.WaitGroup, cfg *config.Config, db *store.DB, p *trae.Provider, srv *httpserver.Server) {
	spawn := func(fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn()
		}()
	}
	// 启动预拉模型目录：目录缺失或过期时后台触发一次 RefreshCatalog。
	if cfg != nil && cfg.PrewarmCatalogs && p != nil {
		spawn(func() {
			if _, err := p.RefreshCatalog(ctx, false); err != nil {
				log.Printf("catalog prewarm failed: %v", err)
			}
		})
	}
	// 多 worker 配置同步：每秒检查 config:__revision，变化后重新应用持久化设置
	spawn(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if srv != nil {
					srv.SyncSettings(ctx)
				}
			}
		}
	})
	// 维护任务（令牌/保活/积分/目录/模型健康）每 20 秒 tick
	spawn(func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if p != nil {
					p.MaintenanceTick(ctx)
				}
			}
		}
	})
	// 自动签到调度每 20 秒 tick
	spawn(func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if p != nil {
					p.CheckinAutoTick(ctx)
				}
			}
		}
	})
	// 原生会话过期清理：启动即跑一次，之后每小时按 NativeHistoryTTL 清理过期会话与历史图片。
	spawn(func() {
		run := func() {
			if p == nil {
				return
			}
			if err := p.PruneExpiredNativeSessions(ctx); err != nil {
				log.Printf("native session prune failed: %v", err)
			}
		}
		run()
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				run()
			}
		}
	})

	// 自动更新检查：启动 60 秒后开始，每小时一次
	spawn(func() {
		if cfg == nil || cfg.DisableSelfUpdate {
			return
		}
		timer := time.NewTimer(60 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		for {
			delay := time.Hour
			if cfg.AutoUpdate && db != nil {
				status, idle, latest := update.AutoUpdateOnce(ctx, cfg, db, runtime.Version)
				if status == "postponed" {
					delay = 5 * time.Minute
				}
				if status != "none" {
					log.Printf("auto update %s: target=%s idle_seconds=%.0f", status, latest, idle)
				}
			} else {
				update.CheckUpdate(ctx, runtime.Version, update.CheckOptions{})
			}
			t := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
	})
}

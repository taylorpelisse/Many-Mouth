package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/many-mouth/many-mouth/internal/core/config"
)

func TestNativeSummaryParallelSettingDefaultAndEnvOverride(t *testing.T) {
	t.Setenv("TRAE_MOUTH_NATIVE_SUMMARY_PARALLEL", "")
	cfg, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NativeSummaryParallel {
		t.Fatal("NativeSummaryParallel must default to false")
	}

	t.Setenv("TRAE_MOUTH_NATIVE_SUMMARY_PARALLEL", "true")
	cfgOn, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !cfgOn.NativeSummaryParallel {
		t.Fatal("TRAE_MOUTH_NATIVE_SUMMARY_PARALLEL=true must override default false to true")
	}
}

func TestNativeSummaryParallelSettingsPatchAndPersist(t *testing.T) {
	if !settingsAllowed["native_summary_parallel"] || !settingsPersistKeys["native_summary_parallel"] {
		t.Fatal("native_summary_parallel must be in settingsAllowed and settingsPersistKeys")
	}
	found := false
	for _, k := range persistedSettingKeys {
		if k == "native_summary_parallel" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("native_summary_parallel missing from persistedSettingKeys")
	}

	t.Setenv("TRAE_MOUTH_NATIVE_SUMMARY_PARALLEL", "")
	db := adminTestDB(t)
	cfg, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := &Admin{cfg: cfg, db: db}

	if got := a.settingsPayload()["native_summary_parallel"]; got != false {
		t.Fatalf("settingsPayload[native_summary_parallel] = %#v, want false", got)
	}
	getSettings := func() map[string]any {
		resp := a.settingsResponse(httptest.NewRequest(http.MethodGet, "/admin/api/common/settings", nil))
		settings, ok := resp["settings"].(map[string]any)
		if !ok {
			t.Fatalf("missing settings map: %#v", resp)
		}
		return settings
	}
	if got := getSettings()["native_summary_parallel"]; got != false {
		t.Fatalf("GET settings[native_summary_parallel] = %#v, want false", got)
	}

	patch := func(v bool) {
		t.Helper()
		body, err := json.Marshal(map[string]any{"values": map[string]any{"native_summary_parallel": v}})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPatch, "/admin/api/common/settings", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		a.patchSettings(rec, req, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("PATCH native_summary_parallel=%v status=%d body=%s", v, rec.Code, rec.Body.String())
		}
		if cfg.NativeSummaryParallel != v {
			t.Fatalf("after PATCH %v, cfg.NativeSummaryParallel = %v", v, cfg.NativeSummaryParallel)
		}
		if got := getSettings()["native_summary_parallel"]; got != v {
			t.Fatalf("GET after PATCH = %#v, want %v", got, v)
		}
	}
	patch(true)
	patch(false)
	patch(true)

	fresh, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ApplyPersistedSettings(context.Background(), fresh, db)
	if !fresh.NativeSummaryParallel {
		t.Fatal("persisted native_summary_parallel=true was not restored at startup")
	}
}

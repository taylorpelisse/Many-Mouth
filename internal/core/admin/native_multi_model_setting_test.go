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

func TestNativeMultiModelContinuationDefaultAndEnvOverride(t *testing.T) {
	t.Setenv("TRAE_MOUTH_NATIVE_MULTI_MODEL_CONTINUATION", "")
	cfg, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.NativeMultiModelContinuation {
		t.Fatal("NativeMultiModelContinuation must default to true")
	}

	t.Setenv("TRAE_MOUTH_NATIVE_MULTI_MODEL_CONTINUATION", "false")
	cfgOff, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if cfgOff.NativeMultiModelContinuation {
		t.Fatal("TRAE_MOUTH_NATIVE_MULTI_MODEL_CONTINUATION=false must override default true to false")
	}
}

func TestNativeMultiModelContinuationSettingsPatchAndPersist(t *testing.T) {
	t.Setenv("TRAE_MOUTH_NATIVE_MULTI_MODEL_CONTINUATION", "")
	db := adminTestDB(t)
	cfg, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.NativeMultiModelContinuation {
		t.Fatal("cfg.NativeMultiModelContinuation should default to true")
	}
	a := &Admin{cfg: cfg, db: db}

	if got := a.settingsPayload()["native_multi_model_continuation"]; got != true {
		t.Fatalf("settingsPayload[native_multi_model_continuation] = %#v, want true", got)
	}
	getSettings := func() map[string]any {
		resp := a.settingsResponse(httptest.NewRequest(http.MethodGet, "/admin/api/common/settings", nil))
		settings, ok := resp["settings"].(map[string]any)
		if !ok {
			t.Fatalf("missing settings map: %#v", resp)
		}
		return settings
	}
	if got := getSettings()["native_multi_model_continuation"]; got != true {
		t.Fatalf("GET settings[native_multi_model_continuation] = %#v, want true", got)
	}

	patch := func(v bool) {
		t.Helper()
		body, err := json.Marshal(map[string]any{"values": map[string]any{"native_multi_model_continuation": v}})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPatch, "/admin/api/common/settings", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		a.patchSettings(rec, req, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("PATCH native_multi_model_continuation=%v status=%d body=%s", v, rec.Code, rec.Body.String())
		}
		if cfg.NativeMultiModelContinuation != v {
			t.Fatalf("after PATCH %v, cfg.NativeMultiModelContinuation = %v", v, cfg.NativeMultiModelContinuation)
		}
		var out struct {
			Settings map[string]any `json:"settings"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if out.Settings["native_multi_model_continuation"] != v {
			t.Fatalf("PATCH response settings[native_multi_model_continuation] = %#v, want %v", out.Settings["native_multi_model_continuation"], v)
		}
		if got := getSettings()["native_multi_model_continuation"]; got != v {
			t.Fatalf("GET settings[native_multi_model_continuation] after PATCH = %#v, want %v", got, v)
		}
	}

	patch(false)
	patch(true)
	patch(false)

	fresh, err := config.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !fresh.NativeMultiModelContinuation {
		t.Fatal("fresh default should be true before ApplyPersistedSettings")
	}
	ApplyPersistedSettings(context.Background(), fresh, db)
	if fresh.NativeMultiModelContinuation {
		t.Fatal("persisted native_multi_model_continuation=false was not restored at startup")
	}
}

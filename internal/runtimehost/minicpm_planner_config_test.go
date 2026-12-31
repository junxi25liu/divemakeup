package runtimehost

import (
	"path/filepath"
	"testing"

	"github.com/web-casa/divemakeup/internal/config"
)

func TestMiniCPMClassicPlannerNativeAndL3OverrideCompatibility(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	store, err := config.NewStore(cfgPath)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// 1. Default MiniCPM-o with independent L3 disabled -> auto-resolves native MiniCPM semantic-v5 planner!
	cfg := config.DefaultConfig()
	cfg.Provider.Active = config.ProviderMiniCPM
	cfg.Provider.MiniCPMEndpoint = "ws://127.0.0.1:8066/v1/realtime"
	cfg.Provider.MiniCPMModel = "MiniCPM-o-5.5"
	cfg.Planner.Enabled = false
	if err := store.Save(cfg); err != nil {
		t.Fatalf("store.Save: %v", err)
	}

	res, loadedCfg, err := resolveClassicPlannerSettings(classicPlannerResolveOpts{
		ConfigPath: cfgPath,
		Secrets:    config.NewMemorySecretStore(),
	})
	if err != nil {
		t.Fatalf("resolveClassicPlannerSettings native minicpm: %v", err)
	}
	if res.Source != "minicpm_native" || res.Endpoint != "ws://127.0.0.1:8066/v1/realtime" || res.Model != "MiniCPM-o-5.5" {
		t.Fatalf("unexpected native minicpm resolved planner: %+v", res)
	}
	if !shouldSendPlannerImages(loadedCfg, res, string(config.GroundingModeVLMOnly)) {
		t.Fatal("expected minicpm_native to send screen images in vlm_only grounding mode")
	}
	if shouldSendPlannerImages(loadedCfg, res, string(config.GroundingModeAXOnly)) {
		t.Fatal("expected ax_only grounding mode to disable screenshots even for minicpm_native")
	}

	// 2. Switching to MiniCPM-o-4.5 propagates the new model version into resolvedClassicPlanner.
	cfg.Provider.MiniCPMModel = "MiniCPM-o-4.5"
	if err := store.Save(cfg); err != nil {
		t.Fatalf("store.Save 4.5: %v", err)
	}
	res45, _, err := resolveClassicPlannerSettings(classicPlannerResolveOpts{
		ConfigPath: cfgPath,
		Secrets:    config.NewMemorySecretStore(),
	})
	if err != nil || res45.Model != "MiniCPM-o-4.5" {
		t.Fatalf("expected MiniCPM-o-4.5, got (%+v, %v)", res45, err)
	}

	// 3. Independent L3 Planner enabled -> overrides minicpm_native seamlessly (both modes compatible!).
	cfg.Planner.Enabled = true
	cfg.Planner.Protocol = config.CustomProtocolOpenAI
	cfg.Planner.BaseURL = "http://127.0.0.1:11434/v1"
	cfg.Planner.Model = "qwen3-vl:4b"
	if err := store.Save(cfg); err != nil {
		t.Fatalf("store.Save L3 override: %v", err)
	}
	resL3, _, err := resolveClassicPlannerSettings(classicPlannerResolveOpts{
		ConfigPath: cfgPath,
		Secrets:    config.NewMemorySecretStore(),
	})
	if err != nil {
		t.Fatalf("resolveClassicPlannerSettings L3 override: %v", err)
	}
	if resL3.Source != "config.planner" || resL3.Model != "qwen3-vl:4b" {
		t.Fatalf("expected independent L3 Planner to override minicpm_native, got %+v", resL3)
	}
}

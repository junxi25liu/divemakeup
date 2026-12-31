package ui

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	mygoui "github.com/egoist/mygo/ui"

	"github.com/web-casa/divemakeup/internal/config"
)

func TestMiniCPMProviderBuilderProbeAndLocalConsentExemption(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(8 * 1024 * 1024)
		defer conn.CloseNow()
		ctx := r.Context()

		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.queue_done"}`))
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			switch msg["type"] {
			case "session.init":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"probe-ok"}`))
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime"

	cfg := config.DefaultConfig()
	cfg.Provider.Active = config.ProviderMiniCPM
	cfg.Provider.MiniCPMEndpoint = wsURL
	cfg.Provider.MiniCPMModel = config.DefaultMiniCPMModel

	// 1. Local loopback MiniCPM-o MUST be exempt from third-party cloud consent.
	if req := RequiredThirdPartyAIProviders(cfg); len(req) != 0 {
		t.Fatalf("expected local loopback MiniCPM-o to require 0 third-party consents, got %+v", req)
	}

	// 2. Remote wss:// MiniCPM-o MUST require third-party consent under "minicpm".
	remoteCfg := cfg.Clone()
	remoteCfg.Provider.MiniCPMEndpoint = "wss://platform.modelbest.cn/v1/realtime"
	remoteReqs := RequiredThirdPartyAIProviders(remoteCfg)
	if len(remoteReqs) != 1 || remoteReqs[0].ID != "minicpm" {
		t.Fatalf("expected remote MiniCPM-o consent for id=minicpm, got %+v", remoteReqs)
	}

	// 3. SettingsState round-trip for MiniCPM endpoint + model.
	st := NewSettingsState(mygoui.NewSignal(LangZH), cfg, false, nil)
	if st.MiniCPMEndpoint == nil || st.MiniCPMEndpoint.Get() != wsURL {
		t.Fatalf("expected MiniCPMEndpoint signal=%q, got %v", wsURL, signalStr(st.MiniCPMEndpoint))
	}
	if st.MiniCPMModel == nil || st.MiniCPMModel.Get() != config.DefaultMiniCPMModel {
		t.Fatalf("expected MiniCPMModel signal=%q, got %v", config.DefaultMiniCPMModel, signalStr(st.MiniCPMModel))
	}
	built, err := st.BuildConfig()
	if err != nil {
		t.Fatalf("SettingsState.BuildConfig: %v", err)
	}
	if built.Provider.Active != config.ProviderMiniCPM || built.Provider.MiniCPMEndpoint != wsURL {
		t.Fatalf("unexpected built config: %+v", built.Provider)
	}
	if !isProviderReadyForConfig(built, false) {
		t.Fatal("expected keyless loopback MiniCPM-o to report ready without API key")
	}

	// 4. SessionCore.TestProviderConnection MUST succeed against local semantic-v5 without an API key.
	core := NewSessionCore(SessionCoreOptions{
		Secrets: config.NewMemorySecretStore(),
	})
	defer core.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := core.TestProviderConnection(ctx, cfg, nil); err != nil {
		t.Fatalf("TestProviderConnection on keyless local MiniCPM-o failed: %v", err)
	}
}

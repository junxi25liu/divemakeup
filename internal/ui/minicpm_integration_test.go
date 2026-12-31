package ui

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	mygoui "github.com/egoist/mygo/ui"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/domain"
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

func TestMiniCPMHandsFreeStreamsBeforeSpeechEnds(t *testing.T) {
	testMiniCPMHandsFree(t, false, false)
}

func TestMiniCPMHandsFreeRestartAfterSystemLock(t *testing.T) {
	testMiniCPMHandsFree(t, true, false)
}

func TestMiniCPMHandsFreeWakePreservesPCM(t *testing.T) {
	testMiniCPMHandsFree(t, false, true)
}

func testMiniCPMHandsFree(t *testing.T, restart, wake bool) {
	unitCh := make(chan int, 32)
	prefix := make(chan int, 1)
	var unitCount int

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
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"hf-duplex-1"}`))
			case "input.append":
				inp, _ := msg["input"].(map[string]any)
				inID, _ := inp["input_id"].(string)
				unitCount++
				idx := unitCount
				if idx == 1 {
					audio, _ := inp["audio_base64"].(string)
					raw, err := base64.StdEncoding.DecodeString(audio)
					if err != nil || len(raw) != 16000*4 {
						t.Error("invalid audio unit")
						return
					}
					leading := 0
					for len(raw) >= 4 && binary.LittleEndian.Uint32(raw) == 0 {
						leading++
						raw = raw[4:]
					}
					prefix <- leading
				}
				started, _ := json.Marshal(map[string]any{"type": "response.unit.started", "unit_index": idx, "input_id": inID})
				_ = conn.Write(ctx, websocket.MessageText, started)
				committed, _ := json.Marshal(map[string]any{"type": "response.unit.committed", "unit_index": idx})
				_ = conn.Write(ctx, websocket.MessageText, committed)
				unitCh <- idx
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
	cfg.Share.DefaultShareMode = 0 // ShareDisabled for pure audio streaming test
	cfg.Audio.MicEnabled = true
	cfg.Audio.HandsFreeEnabled = true

	dir := t.TempDir()
	cfgStore, err := config.NewStore(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := cfgStore.Save(cfg); err != nil {
		t.Fatalf("Save config: %v", err)
	}
	onbStore, err := config.NewOnboardingStore(filepath.Join(dir, "onboarding.json"))
	if err != nil {
		t.Fatalf("NewOnboardingStore: %v", err)
	}

	core := NewSessionCore(SessionCoreOptions{
		Mic:             &fakeHandsFreeMic{},
		ConfigStore:     cfgStore,
		OnboardingStore: onbStore,
		Secrets:         config.NewMemorySecretStore(),
		Permissions:     fakePermInspector{snap: control.PermissionSnapshot{ScreenRecording: "granted", Microphone: "granted"}},
	})
	defer core.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := core.StartLiveSession(ctx); err != nil {
		t.Fatalf("StartLiveSession: %v", err)
	}
	ep := core.epochs.Current()
	if restart {
		if !core.HandleSystemLockOrSleep() {
			t.Fatal("no live mic to pause")
		}
		if err := core.StartHandsFreeAtomic(); err != nil {
			t.Fatal(err)
		}
		if !core.PTTLeaseSnapshot().Active {
			t.Fatal("mic lease not restored")
		}
	}
	if wake && !core.sleepWake.EnterSleep(time.Now()) {
		t.Fatal("failed to enter sleep")
	}

	// Feed 65 loud 20ms frames (1.3s continuous speech, NO silence/VADSpeechEnded yet!).
	// Full-duplex streaming MUST emit unit #1 mid-utterance without waiting for silence.
	loud20ms := make([]byte, 640) // 320 samples @ 16kHz PCM16LE
	for i := 0; i < 320; i++ {
		s := int16(12000)
		if i%2 == 1 {
			s = -12000
		}
		loud20ms[i*2] = byte(s)
		loud20ms[i*2+1] = byte(s >> 8)
	}
	for i := 0; i < 65; i++ {
		dec, _, err := core.FeedHandsFreeFrame(ctx, ep, loud20ms)
		if err != nil {
			t.Fatalf("FeedHandsFreeFrame(%d): %v", i, err)
		}
		if dec.Suppressed && (!wake || i >= 6) {
			t.Fatalf("unexpected suppression on frame %d", i)
		}
	}

	select {
	case idx := <-unitCh:
		if n := <-prefix; n != 0 {
			t.Fatalf("unexpected %d silent samples at start of loud input", n)
		}
		if idx != 1 {
			t.Fatalf("expected streamed unit 1 mid-speech, got %d", idx)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected MiniCPM hands-free to stream 1.0s unit BEFORE speech ends")
	}

	// Verify privacy pause silences subsequent streaming cleanly (Astra P0 #2)
	// and short noise does not wedge activeTurnID (Astra P1 #8).
	core.SetPrivacyPaused(true)
	if dec, _, _ := core.FeedHandsFreeFrame(ctx, ep, loud20ms); !dec.Suppressed {
		t.Fatal("expected FeedHandsFreeFrame suppressed during privacy pause")
	}
	core.SetPrivacyPaused(false)
	// After AbortDuplexTurn from privacy pause, a text turn MUST NOT fail with ErrTurnInProgress!
	if _, err := core.SubmitTextTurn(ctx, "暂停恢复后的文字提问", domain.Point{}); err != nil {
		t.Fatalf("SubmitTextTurn after privacy pause failed (stuck activeTurnID?): %v", err)
	}
}

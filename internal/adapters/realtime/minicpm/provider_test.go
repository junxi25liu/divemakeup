package minicpm

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/dsl"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
)

func makeTestPolicy(t *testing.T, endpoint string, allowLAN bool) config.SessionPolicy {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Provider.Active = config.ProviderMiniCPM
	cfg.Provider.MiniCPMEndpoint = endpoint
	cfg.Provider.MiniCPMModel = config.DefaultMiniCPMModel
	cfg.Privacy.AllowLANPlaintextHTTP = allowLAN
	cfg.Share = config.ShareConfig{
		DefaultShareMode:     domain.SharePinnedDisplay,
		AuthorizedDisplayIDs: []string{"disp-1"},
	}
	pol, err := config.BuildSessionPolicy(config.SessionPolicyInput{
		Config:          cfg,
		SessionID:       "sess-minicpm-1",
		Epoch:           1,
		PinnedDisplayID: "disp-1",
		MicAllowed:      true,
		CreatedAt:       time.Now(),
	})
	if err != nil {
		t.Fatalf("BuildSessionPolicy: %v", err)
	}
	return pol
}

func makeTestJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetRGBA(x, y, color.RGBA{R: 32, G: 128, B: 220, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 80}); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func makeTestPCM16(samples int, amp int16) []byte {
	out := make([]byte, samples*2)
	for i := 0; i < samples; i++ {
		binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(amp))
	}
	return out
}

func makeFloat32LEBase64(samples []float32) string {
	raw := make([]byte, len(samples)*4)
	for i, s := range samples {
		binary.LittleEndian.PutUint32(raw[i*4:i*4+4], math.Float32bits(s))
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func TestPCM16Float32RoundTripAndEdgeCases(t *testing.T) {
	// Test PCM16 -> Float32LE conversion.
	in := make([]byte, 6)
	binary.LittleEndian.PutUint16(in[0:2], uint16(int16(0)))
	binary.LittleEndian.PutUint16(in[2:4], uint16(int16(16384)))
	minI16 := int16(-32768)
	binary.LittleEndian.PutUint16(in[4:6], uint16(minI16))

	f32 := PCM16ToFloat32LE(in)
	if len(f32) != 12 {
		t.Fatalf("expected 12 float32 bytes, got %d", len(f32))
	}
	v0 := math.Float32frombits(binary.LittleEndian.Uint32(f32[0:4]))
	v1 := math.Float32frombits(binary.LittleEndian.Uint32(f32[4:8]))
	v2 := math.Float32frombits(binary.LittleEndian.Uint32(f32[8:12]))
	if v0 != 0 || math.Abs(float64(v1-0.5)) > 1e-6 || math.Abs(float64(v2+1.0)) > 1e-6 {
		t.Fatalf("unexpected float32 values: %v, %v, %v", v0, v1, v2)
	}

	// Test Float32LE -> PCM16 clamping + NaN/Inf sanitization.
	edge := make([]byte, 20)
	binary.LittleEndian.PutUint32(edge[0:4], math.Float32bits(float32(math.NaN())))
	binary.LittleEndian.PutUint32(edge[4:8], math.Float32bits(float32(math.Inf(1))))
	binary.LittleEndian.PutUint32(edge[8:12], math.Float32bits(2.5))
	binary.LittleEndian.PutUint32(edge[12:16], math.Float32bits(-2.5))
	binary.LittleEndian.PutUint32(edge[16:20], math.Float32bits(0.5))

	pcm := Float32LEToPCM16(edge)
	got := make([]int16, 5)
	for i := range got {
		got[i] = int16(binary.LittleEndian.Uint16(pcm[i*2 : i*2+2]))
	}
	if got[0] != 0 || got[1] != 0 || got[2] != 32767 || got[3] != -32767 || got[4] != 16384 {
		t.Fatalf("unexpected clamped PCM16: %v", got)
	}
}

func TestUnitFramerExact1sUnitsPlaceholderAndStickyForceListen(t *testing.T) {
	framer := NewUnitFramer()
	framer.SetForceListen()

	// Push 0.5s (8,000 samples): no full unit yet, force_listen must remain latched.
	half := makeTestPCM16(8000, 1000)
	if units := framer.PushPCM16(half, nil); len(units) != 0 {
		t.Fatalf("expected 0 units for 0.5s audio, got %d", len(units))
	}

	// Push another 1.0s (16,000 samples): 1 full unit emitted with sticky force_listen=true
	// and valid 1x1 black placeholder JPEG, leaving 0.5s buffered.
	oneSec := makeTestPCM16(16000, 2000)
	units := framer.PushPCM16(oneSec, nil)
	if len(units) != 1 {
		t.Fatalf("expected 1 full unit, got %d", len(units))
	}
	u0 := units[0]
	if !u0.ForceListen {
		t.Fatal("expected sticky force_listen=true on first emitted unit")
	}
	if len(u0.VideoFrames) != 1 || u0.VideoFrames[0] == "" {
		t.Fatalf("expected 1 placeholder JPEG frame, got %d", len(u0.VideoFrames))
	}
	decodedImg, err := base64.StdEncoding.DecodeString(u0.VideoFrames[0])
	if err != nil {
		t.Fatalf("placeholder base64 decode: %v", err)
	}
	if _, err := jpeg.Decode(bytes.NewReader(decodedImg)); err != nil {
		t.Fatalf("placeholder is not valid JPEG: %v", err)
	}
	decodedF32, err := base64.StdEncoding.DecodeString(u0.AudioBase64)
	if err != nil {
		t.Fatalf("audio base64 decode: %v", err)
	}
	if len(decodedF32) != UnitFloat32Bytes {
		t.Fatalf("expected exact %d float32 bytes per 1s unit, got %d", UnitFloat32Bytes, len(decodedF32))
	}

	// Flush remaining 0.5s -> zero-padded to exact 1.0s, force_listen now false.
	screenJPG := makeTestJPEG(t, 4, 4)
	tail := framer.Flush(screenJPG, false)
	if tail == nil {
		t.Fatal("expected padded tail unit")
	}
	if tail.ForceListen {
		t.Fatal("expected force_listen=false after latch consumed")
	}
	tailF32, _ := base64.StdEncoding.DecodeString(tail.AudioBase64)
	if len(tailF32) != UnitFloat32Bytes {
		t.Fatalf("expected padded tail to be %d bytes, got %d", UnitFloat32Bytes, len(tailF32))
	}
	if tail.VideoFrames[0] != base64.StdEncoding.EncodeToString(screenJPG) {
		t.Fatal("expected tail unit to carry provided screen JPEG")
	}
}

func TestGatewayFullDuplexLifecycleAudioToolsAndBargeIn(t *testing.T) {
	var (
		srvMu           sync.Mutex
		receivedTypes   []string
		gotInitPayload  map[string]any
		gotToolResults  []map[string]any
		gotForceListen  bool
		gotAuthHeader   string
		gotSessionClose bool
		unitCounter     int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srvMu.Lock()
		gotAuthHeader = r.Header.Get("Authorization")
		srvMu.Unlock()

		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(DefaultReadLimitBytes)
		defer conn.CloseNow()
		ctx := r.Context()

		// Gateway emits session.queued -> session.queue_done on open.
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.queued","position":1}`))
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.queue_done"}`))

		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			if err := json.Unmarshal(data, &msg); err != nil {
				continue
			}
			typ, _ := msg["type"].(string)
			srvMu.Lock()
			receivedTypes = append(receivedTypes, typ)
			srvMu.Unlock()

			switch typ {
			case "session.init":
				srvMu.Lock()
				gotInitPayload, _ = msg["payload"].(map[string]any)
				srvMu.Unlock()
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"minicpm-srv-1"}`))

			case "input.append":
				inp, _ := msg["input"].(map[string]any)
				inputID, _ := inp["input_id"].(string)
				fl, _ := inp["force_listen"].(bool)
				srvMu.Lock()
				unitCounter++
				idx := unitCounter
				if fl {
					gotForceListen = true
				}
				srvMu.Unlock()

				// Real server sends input_id on unit.started, and OMITS input_id on unit.committed!
				started, _ := json.Marshal(map[string]any{
					"type":       "response.unit.started",
					"unit_index": idx,
					"input_id":   inputID,
				})
				_ = conn.Write(ctx, websocket.MessageText, started)

				if !fl && idx == 1 {
					// Emit a spoken delta with text + 24kHz float32 audio.
					audioB64 := makeFloat32LEBase64([]float32{0.25, -0.25, 0.5, -0.5})
					delta, _ := json.Marshal(map[string]any{
						"type": "response.spoken.delta",
						"steps": []map[string]any{
							{"kind": "text", "text": "点击右上角按钮"},
						},
						"audio": audioB64,
					})
					_ = conn.Write(ctx, websocket.MessageText, delta)

					// Emit per-slot boundary (slot_eos) - MUST NOT finish turn!
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"slot_eos"}`))

					// Emit annotate_screen tool call.
					toolDone, _ := json.Marshal(map[string]any{
						"type":         "response.tool_call.done",
						"tool_call_id": "tc_1",
						"call": map[string]any{
							"name": AnnotateScreenToolName,
							"arguments": map[string]any{
								"observation_id": "obs-1",
								"space":          "frame_px",
								"tile_id":        "disp-1",
								"annotations": []map[string]any{
									{
										"op":     "circle",
										"id":     "c1",
										"points": []map[string]any{{"x": 120, "y": 80}},
										"radius": 24,
									},
								},
							},
						},
					})
					_ = conn.Write(ctx, websocket.MessageText, toolDone)

					// Emit disallowed tool call - must be rejected with ok:false.
					badTool, _ := json.Marshal(map[string]any{
						"type":         "response.tool_call.done",
						"tool_call_id": "tc_bad",
						"call": map[string]any{
							"name":      "click_mouse",
							"arguments": `{"x":10,"y":10}`,
						},
					})
					_ = conn.Write(ctx, websocket.MessageText, badTool)

					// Emit final turn_eos.
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"turn_eos"}`))
				}

				// Omitting input_id on unit.committed tests unit_index correlation!
				committed, _ := json.Marshal(map[string]any{
					"type":       "response.unit.committed",
					"unit_index": idx,
				})
				_ = conn.Write(ctx, websocket.MessageText, committed)

			case "input.tool_result":
				srvMu.Lock()
				gotToolResults = append(gotToolResults, msg)
				srvMu.Unlock()

			case "session.close":
				srvMu.Lock()
				gotSessionClose = true
				srvMu.Unlock()
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime"
	pol := makeTestPolicy(t, wsURL, false)
	prov, err := NewProvider(Options{
		Secrets:        config.NewMemorySecretStore(), // Empty store: keyless loopback MUST succeed!
		ToolAckTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := prov.Connect(ctx, pol); err != nil {
		t.Fatalf("Connect on keyless loopback failed: %v", err)
	}

	// Drain EventSessionReady.
	ev := <-prov.Events()
	if ev.Kind != realtime.EventSessionReady {
		t.Fatalf("expected EventSessionReady, got %v", ev.Kind)
	}

	// Submit a turn with screen observation + 0.5s audio + text.
	obs := &domain.ObservationSnapshot{
		ObservationID:   "obs-1",
		DisplayRevision: 2,
		TargetRevision:  3,
		EncodedJPEG:     makeTestJPEG(t, 8, 8),
		Layout: domain.CompositionLayout{
			EncodedSize: domain.Size{Width: 1280, Height: 720},
			Tiles:       []domain.DisplayTransform{{DisplayID: "disp-1"}},
		},
	}
	if err := prov.SubmitTurn(ctx, realtime.TurnInput{
		Epoch:       1,
		TurnID:      "turn-1",
		Text:        "怎么打开设置？",
		AudioPCM16:  [][]byte{makeTestPCM16(8000, 1200)},
		Observation: obs,
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	var gotDelta, gotAudio, gotBatch, gotDone, gotComplete bool
	deadline := time.After(3 * time.Second)
	for !gotComplete {
		select {
		case e := <-prov.Events():
			switch e.Kind {
			case realtime.EventTranscriptDelta:
				if e.Text == "点击右上角按钮" {
					gotDelta = true
				}
			case realtime.EventAudioDelta:
				if len(e.AudioPCM16) == 8 { // 4 float32 samples -> 4 int16 samples = 8 bytes
					gotAudio = true
				}
			case realtime.EventAnnotationBatch:
				gotBatch = true
				if e.ToolCallID != "tc_1" || len(e.Annotations) != 1 || e.Annotations[0].Op != dsl.AnnotCircle {
					t.Fatalf("unexpected annotation batch: %+v", e)
				}
				if e.ApplyResultCh == nil {
					t.Fatal("expected non-nil ApplyResultCh")
				}
				e.ApplyResultCh <- realtime.AnnotationApplyResult{Applied: true, Count: 1}
			case realtime.EventTranscriptDone:
				gotDone = true
			case realtime.EventTurnComplete:
				gotComplete = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for turn events (delta=%v audio=%v batch=%v done=%v)", gotDelta, gotAudio, gotBatch, gotDone)
		}
	}
	if !gotDelta || !gotAudio || !gotBatch || !gotDone {
		t.Fatalf("missing expected events: delta=%v audio=%v batch=%v done=%v", gotDelta, gotAudio, gotBatch, gotDone)
	}

	// Test MuteHint (mute -> unmute) + active Barge-in CancelTurn (must send force_listen: true).
	if err := prov.SendMuteHint(ctx, true); err != nil {
		t.Fatalf("SendMuteHint(true): %v", err)
	}
	if err := prov.SendMuteHint(ctx, false); err != nil {
		t.Fatalf("SendMuteHint(false): %v", err)
	}
	if err := prov.CancelTurn(ctx, 1, 2); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}

	// Wait briefly for async tool_result & cancel unit to reach server before Close.
	time.Sleep(100 * time.Millisecond)
	if err := prov.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	srvMu.Lock()
	defer srvMu.Unlock()
	if gotAuthHeader != "" {
		t.Fatalf("expected no Authorization header on keyless loopback, got %q", gotAuthHeader)
	}
	if gotInitPayload == nil || gotInitPayload["protocol_version"] != "5" || gotInitPayload["mode"] != "full_duplex" || gotInitPayload["input_mode"] != "omni" {
		t.Fatalf("unexpected session.init payload: %+v", gotInitPayload)
	}
	if !gotForceListen {
		t.Fatal("expected CancelTurn to transmit force_listen:true input.append unit")
	}
	if !gotSessionClose {
		t.Fatal("expected Close to transmit session.close")
	}
	if len(gotToolResults) < 2 {
		t.Fatalf("expected 2 input.tool_result messages (ok + disallowed), got %d: %+v", len(gotToolResults), gotToolResults)
	}
	seenOK := false
	seenDisallowed := false
	for _, tr := range gotToolResults {
		c, _ := tr["content"].(string)
		if tr["tool_call_id"] == "tc_1" && strings.Contains(c, `"ok":true`) {
			seenOK = true
		}
		if tr["tool_call_id"] == "tc_bad" && strings.Contains(c, `"disallowed_tool"`) {
			seenDisallowed = true
		}
	}
	if !seenOK || !seenDisallowed {
		t.Fatalf("unexpected tool results: %+v", gotToolResults)
	}
}

func TestDirectBackendModeSkipsQueueDoneAndStripsInputPrefix(t *testing.T) {
	var (
		mu             sync.Mutex
		seenStandalone bool
		seenToolResult bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(DefaultReadLimitBytes)
		defer conn.CloseNow()
		ctx := r.Context()

		// Direct /backend does NOT emit session.queue_done!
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
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"direct-1"}`))
			case "standalone_event":
				mu.Lock()
				seenStandalone = true
				mu.Unlock()
			case "input.append":
				inp, _ := msg["input"].(map[string]any)
				inID, _ := inp["input_id"].(string)
				started, _ := json.Marshal(map[string]any{"type": "response.unit.started", "unit_index": 1, "input_id": inID})
				_ = conn.Write(ctx, websocket.MessageText, started)
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.tool_call.done","tool_call_id":"tc_d1","call":{"name":"forbidden_exec","arguments":"{}"}}`))
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.delta","steps":[{"kind":"text","text":"直接后端收到"}]}`))
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"turn_eos"}`))
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.unit.committed","unit_index":1}`))
			case "tool_result":
				mu.Lock()
				seenToolResult = true
				mu.Unlock()
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/backend"
	pol := makeTestPolicy(t, wsURL, false)
	prov, err := NewProvider(Options{})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := prov.Connect(ctx, pol); err != nil {
		t.Fatalf("Connect direct /backend: %v", err)
	}
	<-prov.Events() // EventSessionReady

	// Text-only turn MUST send standalone_event + 1s silence clock unit.
	if err := prov.SubmitTurn(ctx, realtime.TurnInput{
		Epoch:  1,
		TurnID: "turn-direct-1",
		Text:   "你好",
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	gotComplete := false
	deadline := time.After(3 * time.Second)
	for !gotComplete {
		select {
		case e := <-prov.Events():
			if e.Kind == realtime.EventTurnComplete {
				gotComplete = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for direct backend turn complete")
		}
	}
	time.Sleep(50 * time.Millisecond)
	_ = prov.Close()

	mu.Lock()
	defer mu.Unlock()
	if !seenStandalone {
		t.Fatal("expected direct /backend to send standalone_event without input. prefix")
	}
	if !seenToolResult {
		t.Fatal("expected direct /backend to send tool_result without input. prefix")
	}
}

func TestSecurityRejectsRemotePlaintextWSAndRequiresKeyOnRemoteWSS(t *testing.T) {
	if _, err := config.VerifyMiniCPMWSEndpoint("ws://example.com:8066/v1/realtime"); !errors.Is(err, config.ErrDisallowedEndpoint) {
		t.Fatalf("expected remote ws:// to be rejected, got %v", err)
	}
	if _, err := config.VerifyMiniCPMWSEndpoint("ws://127.0.0.1:8066/v1/realtime"); err != nil {
		t.Fatalf("expected loopback ws:// to be allowed, got %v", err)
	}
	if _, err := config.VerifyMiniCPMWSEndpoint("wss://platform.modelbest.cn/v1/realtime"); err != nil {
		t.Fatalf("expected remote wss:// to be allowed, got %v", err)
	}

	// Remote wss:// without key must fail closed with ErrInvalidCredentials.
	pol := makeTestPolicy(t, "wss://platform.modelbest.cn/v1/realtime", false)
	prov, err := NewProvider(Options{
		Secrets: config.NewMemorySecretStore(),
	})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	err = prov.Connect(context.Background(), pol)
	if !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials for keyless remote wss://, got %v", err)
	}
}

func TestModelVersionPropagatedToHandshakeAndSessionInit(t *testing.T) {
	type capturedReq struct {
		path        string
		queryModel  string
		headerModel string
		initModel   string
	}
	var (
		mu       sync.Mutex
		captured []capturedReq
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := capturedReq{
			path:        r.URL.Path,
			queryModel:  r.URL.Query().Get("model"),
			headerModel: r.Header.Get("X-MiniCPM-Model"),
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(DefaultReadLimitBytes)
		defer conn.CloseNow()
		ctx := r.Context()

		if !strings.HasSuffix(r.URL.Path, "/backend") {
			_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.queue_done"}`))
		}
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
				payload, _ := msg["payload"].(map[string]any)
				rec.initModel, _ = payload["model"].(string)
				mu.Lock()
				captured = append(captured, rec)
				mu.Unlock()
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"s-ver"}`))
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	baseWS := "ws" + strings.TrimPrefix(srv.URL, "http")
	cases := []struct {
		endpoint  string
		model     string
		wantQuery string
	}{
		{endpoint: baseWS + "/v1/realtime", model: "MiniCPM-o-4.5", wantQuery: "MiniCPM-o-4.5"},
		{endpoint: baseWS + "/v1/realtime", model: "MiniCPM-o-5.5", wantQuery: "MiniCPM-o-5.5"},
		{endpoint: baseWS + "/backend", model: "MiniCPM-o-4.5", wantQuery: ""},
	}

	for _, tc := range cases {
		cfg := config.DefaultConfig()
		cfg.Provider.Active = config.ProviderMiniCPM
		cfg.Provider.MiniCPMEndpoint = tc.endpoint
		cfg.Provider.MiniCPMModel = tc.model
		cfg.Share = config.ShareConfig{
			DefaultShareMode:     domain.SharePinnedDisplay,
			AuthorizedDisplayIDs: []string{"disp-1"},
		}
		pol, err := config.BuildSessionPolicy(config.SessionPolicyInput{
			Config:          cfg,
			SessionID:       "sess-ver-" + tc.model,
			Epoch:           1,
			PinnedDisplayID: "disp-1",
			MicAllowed:      true,
			CreatedAt:       time.Now(),
		})
		if err != nil {
			t.Fatalf("BuildSessionPolicy(%s): %v", tc.model, err)
		}
		prov, err := NewProvider(Options{})
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := prov.Connect(ctx, pol); err != nil {
			cancel()
			t.Fatalf("Connect(%s, %s): %v", tc.endpoint, tc.model, err)
		}
		<-prov.Events()
		_ = prov.Close()
		cancel()
	}

	mu.Lock()
	defer mu.Unlock()
	if len(captured) != 3 {
		t.Fatalf("expected 3 captured handshakes, got %d", len(captured))
	}
	for i, tc := range cases {
		got := captured[i]
		if got.initModel != tc.model || got.headerModel != tc.model || got.queryModel != tc.wantQuery {
			t.Fatalf("case %d (%s @ %s): got %+v, want init=%q header=%q query=%q", i, tc.model, tc.endpoint, got, tc.model, tc.model, tc.wantQuery)
		}
	}
}

func TestStreamingFullDuplexAudioShipsBeforeFlushAndReceivesLiveReply(t *testing.T) {
	unitReceivedCh := make(chan int, 8)
	var (
		mu        sync.Mutex
		unitCount int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(DefaultReadLimitBytes)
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
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"duplex-1"}`))
			case "input.append":
				inp, _ := msg["input"].(map[string]any)
				inID, _ := inp["input_id"].(string)
				mu.Lock()
				unitCount++
				idx := unitCount
				mu.Unlock()
				started, _ := json.Marshal(map[string]any{"type": "response.unit.started", "unit_index": idx, "input_id": inID})
				_ = conn.Write(ctx, websocket.MessageText, started)
				if idx == 1 {
					// Model responds immediately upon receiving the first 1.0s streamed unit (before Flush!).
					delta, _ := json.Marshal(map[string]any{
						"type":  "response.spoken.delta",
						"steps": []map[string]any{{"kind": "text", "text": "边听边答"}},
						"audio": makeFloat32LEBase64([]float32{0.1, -0.1}),
					})
					_ = conn.Write(ctx, websocket.MessageText, delta)
				}
				committed, _ := json.Marshal(map[string]any{"type": "response.unit.committed", "unit_index": idx})
				_ = conn.Write(ctx, websocket.MessageText, committed)
				unitReceivedCh <- idx
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime"
	pol := makeTestPolicy(t, wsURL, false)
	prov, err := NewProvider(Options{})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	if !prov.Capabilities().SupportsContinuousAudioStream {
		t.Fatal("expected SupportsContinuousAudioStream=true")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := prov.Connect(ctx, pol); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = prov.Close() }()
	<-prov.Events() // EventSessionReady

	obs := &domain.ObservationSnapshot{
		ObservationID: "obs-stream-1",
		EncodedJPEG:   makeTestJPEG(t, 8, 8),
		Layout: domain.CompositionLayout{
			EncodedSize: domain.Size{Width: 1280, Height: 720},
			Tiles:       []domain.DisplayTransform{{DisplayID: "disp-1"}},
		},
	}

	// Stream 50 chunks of 20ms (320 samples each = 1.0s total) WITHOUT calling FlushDuplexAudio!
	chunk20ms := makeTestPCM16(320, 1500)
	for i := 0; i < 50; i++ {
		var frameObs *domain.ObservationSnapshot
		if i == 0 {
			frameObs = obs
		}
		if err := prov.StreamDuplexAudio(ctx, 1, "turn-duplex-1", chunk20ms, frameObs); err != nil {
			t.Fatalf("StreamDuplexAudio(%d): %v", i, err)
		}
	}

	// Server MUST receive unit #1 BEFORE FlushDuplexAudio is ever called!
	select {
	case idx := <-unitReceivedCh:
		if idx != 1 {
			t.Fatalf("expected unit 1, got %d", idx)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for streamed 1s unit before flush")
	}

	// Live reply delta must arrive while user is still speaking (no Flush yet).
	gotText, gotAudio := false, false
	deadline := time.After(2 * time.Second)
	for !gotText || !gotAudio {
		select {
		case ev := <-prov.Events():
			if ev.Kind == realtime.EventTranscriptDelta && ev.Text == "边听边答" {
				gotText = true
			}
			if ev.Kind == realtime.EventAudioDelta && len(ev.AudioPCM16) == 4 {
				gotAudio = true
			}
		case <-deadline:
			t.Fatalf("expected live transcript+audio before flush (text=%v audio=%v)", gotText, gotAudio)
		}
	}

	// Stream 10 more 20ms chunks (200ms tail) and flush -> unit #2 ships immediately!
	for i := 0; i < 10; i++ {
		if err := prov.StreamDuplexAudio(ctx, 1, "turn-duplex-1", chunk20ms, nil); err != nil {
			t.Fatalf("StreamDuplexAudio tail: %v", err)
		}
	}
	if err := prov.FlushDuplexAudio(ctx, 1, "turn-duplex-1", nil); err != nil {
		t.Fatalf("FlushDuplexAudio: %v", err)
	}
	select {
	case idx := <-unitReceivedCh:
		if idx != 2 {
			t.Fatalf("expected flushed tail unit 2, got %d", idx)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for flushed tail unit 2")
	}
}

func TestOfficialNoQueueDoneHandshakeLoopbackKeyIsolationAndCrossUnitClocking(t *testing.T) {
	var (
		mu              sync.Mutex
		gotAuthHeader   string
		gotInterruptImg string
		unitsSeen       int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuthHeader = r.Header.Get("Authorization")
		mu.Unlock()

		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(DefaultReadLimitBytes)
		defer conn.CloseNow()
		ctx := r.Context()

		// Official /v1/realtime sends NO session.queue_done; immediately expects session.init!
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
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"official-no-queue"}`))
			case "input.append":
				inp, _ := msg["input"].(map[string]any)
				inID, _ := inp["input_id"].(string)
				fl, _ := inp["force_listen"].(bool)
				vf, _ := inp["video_frames"].([]any)
				mu.Lock()
				unitsSeen++
				idx := unitsSeen
				if fl && len(vf) > 0 {
					gotInterruptImg, _ = vf[0].(string)
				}
				mu.Unlock()

				started, _ := json.Marshal(map[string]any{"type": "response.unit.started", "unit_index": idx, "input_id": inID})
				_ = conn.Write(ctx, websocket.MessageText, started)
				if !fl {
					if idx == 1 {
						// First unit emits partial text + slot_eos (NOT turn_eos yet!)
						_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.delta","steps":[{"kind":"text","text":"第一段"}]}`))
						_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"slot_eos"}`))
					} else if idx == 2 {
						// Second auto-clocked silence unit finishes the multi-unit reply!
						_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.delta","steps":[{"kind":"text","text":"第二段"}]}`))
						_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"turn_eos"}`))
					}
				}
				committed, _ := json.Marshal(map[string]any{"type": "response.unit.committed", "unit_index": idx})
				_ = conn.Write(ctx, websocket.MessageText, committed)
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	// Seed a stored cloud API key in Secrets: loopback endpoint MUST NEVER send it!
	secrets := config.NewMemorySecretStore()
	if err := secrets.Set(config.SecretKeyMiniCPMAPIKey, []byte("sk-cloud-secret-must-never-leak")); err != nil {
		t.Fatalf("secrets.Set: %v", err)
	}

	// Pass a stale ?model=old-model in endpoint URL; buildDialURLWithModel must overwrite it cleanly.
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime?model=stale-model"
	pol := makeTestPolicy(t, wsURL, false)
	prov, err := NewProvider(Options{Secrets: secrets})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := prov.Connect(ctx, pol); err != nil {
		t.Fatalf("Connect without session.queue_done failed: %v", err)
	}
	<-prov.Events() // EventSessionReady

	// Submit 1 text turn with real screenshot -> must auto-clock unit #2 after slot_eos to reach turn_eos!
	screenJPG := makeTestJPEG(t, 8, 8)
	if err := prov.SubmitTurn(ctx, realtime.TurnInput{
		Epoch:  1,
		TurnID: "turn-multi-1",
		Text:   "跨单元回复测试",
		Observation: &domain.ObservationSnapshot{
			ObservationID: "obs-secret-screen",
			EncodedJPEG:   screenJPG,
			Layout: domain.CompositionLayout{
				EncodedSize: domain.Size{Width: 1280, Height: 720},
				Tiles:       []domain.DisplayTransform{{DisplayID: "disp-1"}},
			},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	var fullText string
	gotComplete := false
	deadline := time.After(3 * time.Second)
	for !gotComplete {
		select {
		case ev := <-prov.Events():
			if ev.Kind == realtime.EventTranscriptDone {
				fullText = ev.Text
			}
			if ev.Kind == realtime.EventTurnComplete {
				gotComplete = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for cross-unit auto-clocked turn_eos")
		}
	}
	if fullText != "第一段第二段" {
		t.Fatalf("expected combined cross-unit transcript '第一段第二段', got %q", fullText)
	}

	// CancelTurn MUST NOT leak the previously cached desktop screenshot!
	if err := prov.CancelTurn(ctx, 1, 2); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	_ = prov.Close()

	mu.Lock()
	defer mu.Unlock()
	if gotAuthHeader != "" {
		t.Fatalf("P0 VIOLATION: stored cloud API key leaked to loopback endpoint: %q", gotAuthHeader)
	}
	if gotInterruptImg == base64.StdEncoding.EncodeToString(screenJPG) {
		t.Fatal("P0 VIOLATION: CancelTurn leaked cached desktop screenshot instead of placeholder JPEG")
	}
	if gotInterruptImg != VideoSlotPlaceholderJPEGBase64() {
		t.Fatalf("expected CancelTurn to carry placeholder JPEG, got len=%d", len(gotInterruptImg))
	}
}

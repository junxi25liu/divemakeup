package classic

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/domain"
)

func TestMiniCPMClassicPlannerEndToEndCrossUnitAndKeyIsolation(t *testing.T) {
	var (
		mu             sync.Mutex
		gotAuthHeader  string
		gotQueryModel  string
		gotHeaderModel string
		gotInitModel   string
		gotFCDuplex    bool
		gotGenAudio    bool
		gotPromptText  string
		gotFrameCount  int
		unitsSeen      int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuthHeader = r.Header.Get("Authorization")
		gotQueryModel = r.URL.Query().Get("model")
		gotHeaderModel = r.Header.Get("X-MiniCPM-Model")
		mu.Unlock()

		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(8 * 1024 * 1024)
		defer conn.CloseNow()
		ctx := r.Context()

		// Official /v1/realtime sends NO session.queue_done!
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
				p, _ := msg["payload"].(map[string]any)
				mu.Lock()
				gotInitModel, _ = p["model"].(string)
				gotFCDuplex, _ = p["fc_duplex"].(bool)
				gotGenAudio, _ = p["generate_audio"].(bool)
				mu.Unlock()
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session_id":"plan-1"}`))
			case "input.standalone_event":
				mu.Lock()
				gotPromptText, _ = msg["content"].(string)
				mu.Unlock()
			case "input.append":
				inp, _ := msg["input"].(map[string]any)
				vf, _ := inp["video_frames"].([]any)
				mu.Lock()
				gotFrameCount = len(vf)
				unitsSeen++
				idx := unitsSeen
				mu.Unlock()

				if idx == 1 {
					// Unit 1: model emits first half + slot_eos + committed (forces planner to clock unit 2!)
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.delta","steps":[{"kind":"text","text":"{\"done\":false,\"summary\":\"Click Submit\","}]}`))
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"slot_eos"}`))
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.unit.committed","unit_index":1}`))
				} else {
					// Unit 2: finishes JSON with pixel coordinates (MUST NOT be rescaled as 0..1000!)
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.delta","steps":[{"kind":"text","text":"\"action\":{\"kind\":\"click\",\"x\":720,\"y\":450}}"}]}`))
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"turn_eos"}`))
					_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.unit.committed","unit_index":2}`))
				}
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			}
		}
	}))
	defer srv.Close()

	// Stale ?model=old MUST be overwritten, and cloud API key MUST NOT be sent to loopback!
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime?model=old-version"
	planner, err := NewMiniCPMPlanner(MiniCPMPlannerConfig{
		Endpoint:    wsURL,
		Model:       "MiniCPM-o-5.5",
		APIKeyBytes: []byte("sk-cloud-must-never-leak-to-loopback"),
		SendImage:   true,
	})
	if err != nil {
		t.Fatalf("NewMiniCPMPlanner: %v", err)
	}
	defer planner.Close()

	dec, err := planner.Plan(context.Background(), PlanRequest{
		TaskID:  "task-1",
		Prompt:  "点击提交按钮",
		StepSeq: 1,
		Observation: domain.ObservationSnapshot{
			ObservationID: "obs-1",
			Layout: domain.CompositionLayout{
				EncodedSize: domain.Size{Width: 1440, Height: 900},
			},
		},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if dec.Done || dec.Action == nil || dec.Action.Kind != domain.ActionClick {
		t.Fatalf("unexpected PlanDecision: %+v", dec)
	}
	if dec.Action.TargetPoint.X != 720 || dec.Action.TargetPoint.Y != 450 {
		t.Fatalf("expected raw pixel coordinates (720,450) preserved without 0..1000 rescaling, got (%.1f,%.1f)", dec.Action.TargetPoint.X, dec.Action.TargetPoint.Y)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotAuthHeader != "" {
		t.Fatalf("P0 VIOLATION: API key leaked to loopback planner endpoint: %q", gotAuthHeader)
	}
	if gotQueryModel != "MiniCPM-o-5.5" || gotHeaderModel != "MiniCPM-o-5.5" || gotInitModel != "MiniCPM-o-5.5" {
		t.Fatalf("model version mismatch: query=%q header=%q init=%q", gotQueryModel, gotHeaderModel, gotInitModel)
	}
	if !gotFCDuplex {
		t.Fatal("expected fc_duplex=true for semantic-v5 standalone_event + response.spoken.* mode")
	}
	if gotGenAudio {
		t.Fatal("classic planning mode must set generate_audio=false")
	}
	if unitsSeen != 2 {
		t.Fatalf("expected 2 clocked units for cross-unit response, got %d", unitsSeen)
	}
	if !strings.Contains(gotPromptText, "点击提交按钮") {
		t.Fatalf("expected prompt text to include goal, got %q", gotPromptText)
	}
	if gotFrameCount != 1 {
		t.Fatalf("expected exactly 1 omni video frame, got %d", gotFrameCount)
	}
}

func TestMiniCPMPlannerStopsBeforePromptOnModelMismatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx := r.Context()
		if _, _, err := c.Read(ctx); err != nil {
			return
		}
		if err := c.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created","session":{"model":"MiniCPM-o-4.5"}}`)); err != nil {
			return
		}
		_, b, err := c.Read(ctx)
		if err == nil && !strings.Contains(string(b), "session.close") {
			t.Error("planner sent input despite model mismatch")
		}
	}))
	defer srv.Close()
	planner, err := NewMiniCPMPlanner(MiniCPMPlannerConfig{Endpoint: "ws" + strings.TrimPrefix(srv.URL, "http") + "/backend", Model: "MiniCPM-o-5.5"})
	if err != nil {
		t.Fatal(err)
	}
	defer planner.Close()
	if _, err := planner.Plan(t.Context(), PlanRequest{}); !errors.Is(err, config.ErrMiniCPMModelMismatch) {
		t.Fatalf("expected model mismatch, got %v", err)
	}
}

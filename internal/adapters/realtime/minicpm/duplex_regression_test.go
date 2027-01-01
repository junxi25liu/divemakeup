package minicpm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
)

func isolatedDuplex(t *testing.T) *Provider {
	t.Helper()
	p, err := NewProvider(Options{})
	if err != nil {
		t.Fatal(err)
	}
	p.connected = true
	p.policy = makeTestPolicy(t, "ws://127.0.0.1:8066/v1/realtime", false)
	return p
}

func TestDuplexObservationStaysWithPixels(t *testing.T) {
	for _, chunks := range []int{10, 50} {
		p := isolatedDuplex(t)
		img := makeTestJPEG(t, 3, 2)
		for i := 0; i < chunks; i++ {
			var obs *domain.ObservationSnapshot
			if i == 0 {
				obs = &domain.ObservationSnapshot{ObservationID: "A", DisplayRevision: 1, TargetRevision: 2, EncodedJPEG: img}
			}
			if err := p.StreamDuplexAudio(t.Context(), 1, "stream", makeTestPCM16(320, 512), obs); err != nil {
				t.Fatal(err)
			}
		}
		if chunks < 50 {
			if err := p.FlushDuplexAudio(t.Context(), 1, "stream", nil); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case job := <-p.sendQueue:
			if job.obs == nil || job.obs.obsID != "A" || job.obs.displayRev != 1 || job.obs.targetRev != 2 || len(job.unit.VideoFrames) != 1 || job.unit.VideoFrames[0] != base64.StdEncoding.EncodeToString(img) {
				t.Fatal("missing or mismatched observation on audio unit")
			}
		default:
			t.Fatal("no unit queued")
		}
	}
}

func TestDuplexLateFramesCannotCompleteNewTurn(t *testing.T) {
	p := isolatedDuplex(t)
	chunk := makeTestPCM16(UnitSamples, 512)
	if err := p.StreamDuplexAudio(t.Context(), 1, "old", chunk, nil); err != nil {
		t.Fatal(err)
	}
	old := <-p.sendQueue
	old.turn.sentInputs[old.unit.InputID] = nil
	p.RevokeEpochSync(1, 2)
	if err := p.StreamDuplexAudio(t.Context(), 2, "new", chunk, nil); err != nil {
		t.Fatal(err)
	}
	next := <-p.sendQueue
	next.turn.sentInputs[next.unit.InputID] = nil
	p.inFlight = &inFlightUnit{inputID: next.unit.InputID, turn: next.turn, epoch: 2, doneCh: make(chan struct{})}
	before, after := 10, 11
	p.handleSpokenEnd(serverFrame{Reason: "turn_eos"})
	start, _ := json.Marshal(map[string]any{"type": "response.unit.started", "input_id": next.unit.InputID, "unit_index": after})
	p.handleServerFrame(t.Context(), start)
	p.handleUnitCommitted(serverFrame{UnitIndex: &before})
	p.handleServerError(serverFrame{InputID: old.unit.InputID, Code: "stale"})
	p.handleSpokenDelta(serverFrame{InputID: old.unit.InputID, Text: "old"})
	p.handleSpokenEnd(serverFrame{UnitIndex: &before, Reason: "turn_eos"})
	p.handleSpokenEnd(serverFrame{InputID: old.unit.InputID, Reason: "turn_eos"})
	p.handleToolCallBegin(serverFrame{InputID: old.unit.InputID, ToolCallID: "old-call"})
	p.handleSpokenDelta(serverFrame{UnitIndex: &after, Text: "new"})
	if p.inFlight == nil || next.turn.completed || next.turn.transcript.String() != "new" || len(next.turn.toolArgBufs) != 0 {
		t.Fatal("stale response crossed the turn boundary")
	}
	p.handleSpokenEnd(serverFrame{Reason: "turn_eos"})
	if !next.turn.completed {
		t.Fatal("untagged response after valid unit.started rejected")
	}
}

func TestDuplexDelayedCancelKeepsNewAudio(t *testing.T) {
	p := isolatedDuplex(t)
	p.RevokeEpochSync(1, 2)
	if err := p.StreamDuplexAudio(t.Context(), 2, "new", makeTestPCM16(320, 512), nil); err != nil {
		t.Fatal(err)
	}
	if err := p.CancelTurn(t.Context(), 1, 2); err != nil {
		t.Fatal(err)
	}
	if len(p.framer.bufPCM16) != 640 {
		t.Fatal("delayed cancel discarded newer audio")
	}
}

// All media is synthetic. Capture message types only, never log media.
func duplexSocket(t *testing.T, hello string) (*Provider, <-chan string, error) {
	t.Helper()
	out := make(chan string, 32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(DefaultReadLimitBytes)
		ctx := r.Context()
		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var m struct {
				Type  string `json:"type"`
				Input struct {
					ID    string `json:"input_id"`
					Audio string `json:"audio_base64"`
				} `json:"input"`
			}
			if json.Unmarshal(raw, &m) != nil {
				return
			}
			switch m.Type {
			case "session.init":
				_ = conn.Write(ctx, websocket.MessageText, []byte(hello))
			case "session.close":
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"session.closed"}`))
				return
			case "input.append":
				if m.Input.Audio == silenceFloat32Base64() {
					out <- "silence"
				} else {
					out <- "media"
				}
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"response.spoken.end","reason":"turn_eos"}`))
				ack, _ := json.Marshal(map[string]string{"type": "response.unit.committed", "input_id": m.Input.ID})
				_ = conn.Write(ctx, websocket.MessageText, ack)
			default:
				out <- m.Type
			}
		}
	}))
	t.Cleanup(srv.Close)
	p, err := NewProvider(Options{UnitAckTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err = p.Connect(ctx, makeTestPolicy(t, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/realtime", false))
	return p, out, err
}

func TestMutedMicStillClocksText(t *testing.T) {
	p, out, err := duplexSocket(t, `{"type":"session.created"}`)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.SendMuteHint(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	in := realtime.TurnInput{TurnID: "text", Epoch: 1, Text: "test"}
	if err := p.SubmitTurn(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"input.standalone_event", "silence"} {
		select {
		case got := <-out:
			if got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("missing %s", want)
		}
	}
	p.SetPrivacyPaused(true)
	if err := p.SubmitTurn(t.Context(), in); !errors.Is(err, ErrEpochRevoked) {
		t.Fatal("privacy pause allowed typed input")
	}
}

func TestDuplexBlockedWriteRevokedBeforeSocket(t *testing.T) {
	for _, mode := range []string{"privacy", "epoch", "mute"} {
		t.Run(mode, func(t *testing.T) {
			p, out, err := duplexSocket(t, `{"type":"session.created"}`)
			if err != nil {
				t.Fatal(err)
			}
			p.writeMu.Lock()
			func() {
				defer p.writeMu.Unlock()
				err := p.StreamDuplexAudio(t.Context(), 1, "a", makeTestPCM16(UnitSamples, 512), &domain.ObservationSnapshot{ObservationID: "A", EncodedJPEG: makeTestJPEG(t, 4, 4)})
				if err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(time.Second)
				for {
					p.mu.Lock()
					started := p.inFlight != nil
					p.mu.Unlock()
					if started {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("send never started")
					}
					time.Sleep(time.Millisecond)
				}
				switch mode {
				case "epoch":
					p.RevokeEpochSync(1, 2)
				case "privacy":
					p.SetPrivacyPaused(true)
					p.SetPrivacyPaused(false)
				case "mute":
					_ = p.SendMuteHint(t.Context(), true)
					_ = p.SendMuteHint(t.Context(), false)
				}
			}()
			// A subsequent typed request is a deterministic barrier on the same send worker.
			if err := p.SubmitTurn(t.Context(), realtime.TurnInput{TurnID: "clean", Epoch: 2, Text: "continue"}); err != nil {
				t.Fatal(err)
			}
			if len(out) != 2 || <-out != "input.standalone_event" || <-out != "silence" {
				t.Fatal("revoked metadata or media escaped")
			}
		})
	}
}

func TestMiniCPMRejectMismatchedSession(t *testing.T) {
	_, _, err := duplexSocket(t, `{"type":"session.created","payload":{"model":"MiniCPM-o-4.5"}}`)
	if !errors.Is(err, config.ErrMiniCPMModelMismatch) {
		t.Fatalf("mismatched server model: %v", err)
	}
}

func TestDuplexDelayedAnnotationUsesOriginalObservation(t *testing.T) {
	p := isolatedDuplex(t)
	if err := p.StreamDuplexAudio(t.Context(), 1, "turn", makeTestPCM16(320, 512), nil); err != nil {
		t.Fatal(err)
	}
	turn := p.activeTurn
	turn.sentInputs["prior"] = &obsMeta{obsID: "prior-screen", displayRev: 2, targetRev: 3, defaultTileID: "disp-1"}
	turn.lastSentObs = &obsMeta{obsID: "latest-screen", displayRev: 4, targetRev: 5, defaultTileID: "disp-2"}
	p.handleServerFrame(t.Context(), []byte(`{"type":"response.tool_call.done","input_id":"prior","tool_call_id":"c1","call":{"name":"annotate_screen","arguments":{"annotations":[{"op":"circle","id":"mark","points":[{"x":120,"y":80}],"radius":24}]}}}`))
	select {
	case ev := <-p.Events():
		env := ev.AnnotationEnv
		if ev.Kind != realtime.EventAnnotationBatch || env.ObservationID != "prior-screen" || env.DisplayRevision != 2 || env.TargetRevision != 3 || env.TileID != "disp-1" {
			t.Fatal("delayed annotation used the wrong observation")
		}
		ev.ApplyResultCh <- realtime.AnnotationApplyResult{Applied: true, Count: 1}
	case <-time.After(time.Second):
		t.Fatal("annotation missing")
	}
	p.wg.Wait()
}

func TestEmptyClockRequiresSilenceAndNoDesktopPixels(t *testing.T) {
	silence := silenceFloat32Base64()
	placeholder := VideoSlotPlaceholderJPEGBase64()
	frame := base64.StdEncoding.EncodeToString(makeTestJPEG(t, 8, 8))
	for _, tc := range []struct {
		name   string
		audio  string
		frames []string
		want   bool
	}{
		{"no-video", silence, nil, true},
		{"placeholder", silence, []string{placeholder}, true},
		{"desktop", silence, []string{frame}, false},
		{"mixed", silence, []string{placeholder, frame}, false},
		{"speech", "AQID", nil, false},
		{"missing", "", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := framedUnit{AudioBase64: tc.audio, VideoFrames: tc.frames}
			if u.isEmptyClock() != tc.want {
				t.Fatal("incorrect interruption policy")
			}
		})
	}
}

func TestDuplexInterruptPrecedesReplacementQuestion(t *testing.T) {
	p, out, err := duplexSocket(t, `{"type":"session.created"}`)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := p.CancelTurn(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := p.SubmitTurn(ctx, realtime.TurnInput{Epoch: 2, TurnID: "next", Text: "next question"}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"silence", "input.standalone_event", "silence"} {
		select {
		case got := <-out:
			if got != want {
				t.Fatalf("got %s before %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal("missing outbound message")
		}
	}
}

func TestCancelledQuestionDoesNotEscapeQueue(t *testing.T) {
	p := isolatedDuplex(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.SubmitTurn(ctx, realtime.TurnInput{Epoch: 1, TurnID: "old", Text: "cancelled"}) }()
	select {
	case job := <-p.sendQueue:
		if len(job.standalone) == 0 {
			t.Fatal("missing queued question")
		}
		cancel()
		if !errors.Is(<-done, context.Canceled) {
			t.Fatal("missing cancellation")
		}
		if !errors.Is(p.executeSendJob(t.Context(), job), ErrEpochRevoked) {
			t.Fatal("stale question not discarded")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for question")
	}
}

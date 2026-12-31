package classic

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/web-casa/divemakeup/internal/config"
)

const (
	minicpmPlannerName       = "minicpm_semantic_v5"
	minicpmUnitFloat32Bytes  = 16000 * 4 // 1.0s @ 16 kHz mono float32 LE
	minicpmMaxReadLimitBytes = int64(8 * 1024 * 1024)
	minicpmMaxClockUnits     = 12
)

var (
	minicpmSilenceOnce   sync.Once
	minicpmSilenceB64    string
	minicpmBlankJPEGOnce sync.Once
	minicpmBlankJPEGB64  string
)

func minicpmSilenceAudioBase64() string {
	minicpmSilenceOnce.Do(func() {
		minicpmSilenceB64 = base64.StdEncoding.EncodeToString(make([]byte, minicpmUnitFloat32Bytes))
	})
	return minicpmSilenceB64
}

func minicpmBlankJPEGBase64() string {
	minicpmBlankJPEGOnce.Do(func() {
		img := image.NewRGBA(image.Rect(0, 0, 1, 1))
		img.SetRGBA(0, 0, color.RGBA{R: 0, G: 0, B: 0, A: 255})
		var buf bytes.Buffer
		_ = jpeg.Encode(&buf, img, &jpeg.Options{Quality: 75})
		minicpmBlankJPEGB64 = base64.StdEncoding.EncodeToString(buf.Bytes())
	})
	return minicpmBlankJPEGB64
}

func isMiniCPMDirectBackend(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	p := strings.TrimRight(strings.ToLower(u.Path), "/")
	return p == "/backend" || strings.HasSuffix(p, "/backend")
}

func isMiniCPMAudioOnlyURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(u.Query().Get("mode")), "audio")
}

// buildMiniCPMDialURL overwrites/sets ?model=<model> on gateway/cloud URLs so URL query,
// X-MiniCPM-Model header, and session.init.payload.model never conflict (Astra P2 #12).
func buildMiniCPMDialURL(rawURL, model string) string {
	trimmed := strings.TrimSpace(rawURL)
	m := strings.TrimSpace(model)
	if trimmed == "" || m == "" || isMiniCPMDirectBackend(trimmed) {
		return trimmed
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return trimmed
	}
	q := u.Query()
	q.Set("model", m)
	u.RawQuery = q.Encode()
	return u.String()
}

// MiniCPMPlannerConfig configures a pure-Go Classic desktop planner talking directly to a
// MiniCPM-o 5.5 semantic-v5 WebSocket server (local gateway :8066/v1/realtime, direct /backend,
// or remote wss://) in fc_duplex text-only JSON planning mode (generate_audio=false).
type MiniCPMPlannerConfig struct {
	Endpoint              string
	AllowLANPlaintextHTTP bool
	Model                 string
	APIKeyBytes           []byte
	SendImage             bool
	UserInstructions      string
	Timeout               time.Duration
}

// MiniCPMPlanner implements classic.Planner over MiniCPM-o's semantic-v5 WebSocket protocol so
// users running MiniCPM-o can execute multi-step controlled desktop tasks without configuring a
// separate L3 HTTP planner (while still allowing independent L3 planners to override).
type MiniCPMPlanner struct {
	endpoint         string
	allowLAN         bool
	model            string
	apiKey           []byte
	sendImage        bool
	userInstructions string
	timeout          time.Duration
	httpClient       *http.Client
	seq              atomic.Uint64
	mu               sync.Mutex
	closed           bool
}

// NewMiniCPMPlanner constructs a validated native MiniCPM-o Classic desktop planner.
// Enforces strict loopback/LAN credential isolation: never retains or sends API keys to local/LAN endpoints.
func NewMiniCPMPlanner(cfg MiniCPMPlannerConfig) (*MiniCPMPlanner, error) {
	ep := strings.TrimSpace(cfg.Endpoint)
	if ep == "" {
		ep = config.DefaultMiniCPMEndpoint
	}
	verified, err := config.VerifyMiniCPMWSEndpointWithPolicy(ep, cfg.AllowLANPlaintextHTTP)
	if err != nil {
		return nil, fmt.Errorf("classic minicpm: %w", err)
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		model = config.DefaultMiniCPMModel
	}
	keylessLocal := config.IsKeylessMiniCPMEndpoint(verified, cfg.AllowLANPlaintextHTTP)
	var keyCopy []byte
	if !keylessLocal {
		trimmedKey := bytes.TrimSpace(cfg.APIKeyBytes)
		if len(trimmedKey) == 0 {
			return nil, errors.New("classic minicpm: API key is required for remote wss:// endpoint")
		}
		if bytes.ContainsAny(trimmedKey, "\r\n") {
			return nil, errors.New("classic minicpm: API key contains invalid header characters")
		}
		keyCopy = bytes.Clone(trimmedKey)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultClassicHTTPTimeout
	}
	return &MiniCPMPlanner{
		endpoint:         verified,
		allowLAN:         cfg.AllowLANPlaintextHTTP,
		model:            model,
		apiKey:           keyCopy,
		sendImage:        cfg.SendImage,
		userInstructions: strings.TrimSpace(cfg.UserInstructions),
		timeout:          timeout,
		httpClient:       newHardenedHTTPClient(timeout),
	}, nil
}

func (p *MiniCPMPlanner) Name() string { return minicpmPlannerName }

func (p *MiniCPMPlanner) Close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		config.ZeroBytes(p.apiKey)
		p.apiKey = nil
	}
	p.mu.Unlock()
	if p.httpClient != nil {
		p.httpClient.CloseIdleConnections()
	}
}

func (p *MiniCPMPlanner) Plan(ctx context.Context, req PlanRequest) (PlanDecision, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return PlanDecision{}, errors.New("classic minicpm: planner is closed")
	}
	keyCopy := bytes.Clone(p.apiKey)
	p.mu.Unlock()
	defer config.ZeroBytes(keyCopy)

	planCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	dialURL := buildMiniCPMDialURL(p.endpoint, p.model)
	direct := isMiniCPMDirectBackend(dialURL)
	audioOnly := isMiniCPMAudioOnlyURL(dialURL)

	hdr := make(http.Header, 2)
	hdr.Set("X-MiniCPM-Model", p.model)
	if len(keyCopy) > 0 {
		hdr.Set("Authorization", "Bearer "+string(keyCopy))
	}

	conn, resp, err := websocket.Dial(planCtx, dialURL, &websocket.DialOptions{
		HTTPClient: p.httpClient,
		HTTPHeader: hdr,
	})
	if err != nil {
		if resp != nil {
			return PlanDecision{}, fmt.Errorf("classic minicpm: handshake rejected (%d)", resp.StatusCode)
		}
		return PlanDecision{}, sanitizeClassicTransportErr("minicpm", err)
	}
	conn.SetReadLimit(minicpmMaxReadLimitBytes)
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_ = conn.Write(closeCtx, websocket.MessageText, []byte(`{"type":"session.close"}`))
		closeCancel()
		_ = conn.Close(websocket.StatusNormalClosure, "plan_done")
	}()

	// 1. Official semantic-v5 handshake: send session.init immediately on open and wait for session.created
	// (ignoring any optional legacy session.queued / session.queue_done frames; Astra P1 #3).
	// Use fc_duplex=true + generate_audio=false (omitting tools) so system.segments, standalone_event,
	// audio_base64, and response.spoken.* strictly match the negotiated mode (Astra P1 #4).
	sysPrompt := classicSystemPrompt
	if p.userInstructions != "" {
		sysPrompt += "\n\n" + p.userInstructions
	}

	// Select screenshot via canonical selectPlannerImageJPEG (handles RecalledJPEG & InspectJPEG; Astra P2 #13).
	var activeImg []byte
	if p.sendImage && !req.OmitScreenshot && !audioOnly {
		activeImg = selectPlannerImageJPEG(req)
	}
	inputMode := "omni"
	if audioOnly || (!p.sendImage && len(activeImg) == 0) {
		inputMode = "audio"
	}

	initPayload, err := json.Marshal(map[string]any{
		"type": "session.init",
		"payload": map[string]any{
			"protocol_version": "5",
			"mode":             "full_duplex",
			"input_mode":       inputMode,
			"fc_duplex":        true,
			"generate_audio":   false,
			"model":            p.model,
			"system": map[string]any{
				"segments": []map[string]any{
					{"kind": "text", "text": sysPrompt},
				},
			},
		},
	})
	if err != nil {
		return PlanDecision{}, err
	}
	if err := conn.Write(planCtx, websocket.MessageText, initPayload); err != nil {
		return PlanDecision{}, sanitizeClassicTransportErr("minicpm", err)
	}
	if err := waitMiniCPMSession(planCtx, conn, p.model); err != nil {
		return PlanDecision{}, fmt.Errorf("classic minicpm: wait session.created: %w", err)
	}

	// 2. Send sanitized step prompt via standalone_event.
	promptText := buildUserPromptText(req)
	evType := "input.standalone_event"
	if direct {
		evType = "standalone_event"
	}
	evPayload, err := json.Marshal(map[string]any{
		"type":     evType,
		"event_id": fmt.Sprintf("plan_%d", p.seq.Add(1)),
		"content":  promptText,
	})
	if err != nil {
		return PlanDecision{}, err
	}
	if err := conn.Write(planCtx, websocket.MessageText, evPayload); err != nil {
		return PlanDecision{}, sanitizeClassicTransportErr("minicpm", err)
	}

	var frameB64 string
	if inputMode == "omni" {
		if len(activeImg) > 0 {
			frameB64 = base64.StdEncoding.EncodeToString(activeImg)
		} else {
			frameB64 = minicpmBlankJPEGBase64()
		}
	}

	sendClockUnit := func() error {
		inputObj := map[string]any{
			"input_id":     fmt.Sprintf("plan_unit_%d", p.seq.Add(1)),
			"audio_base64": minicpmSilenceAudioBase64(),
			"force_listen": false,
		}
		if inputMode == "omni" {
			inputObj["video_frames"] = []string{frameB64}
		}
		payload, mErr := json.Marshal(map[string]any{
			"type":  "input.append",
			"input": inputObj,
		})
		if mErr != nil {
			return mErr
		}
		return conn.Write(planCtx, websocket.MessageText, payload)
	}

	unitsSent := 1
	if err := sendClockUnit(); err != nil {
		return PlanDecision{}, sanitizeClassicTransportErr("minicpm", err)
	}

	// 3. Collect streamed spoken text deltas across units until explicit turn_eos (Astra P1 #5 & P2 #13).
	// Whenever response.unit.committed arrives without turn_eos, clock the model with another silence unit
	// up to minicpmMaxClockUnits so multi-unit thinking/generation never stalls.
	var textBuf strings.Builder
	turnFinished := false
	for !turnFinished {
		_, data, err := conn.Read(planCtx)
		if err != nil {
			return PlanDecision{}, sanitizeClassicTransportErr("minicpm", err)
		}
		var frame struct {
			Type   string `json:"type"`
			Reason string `json:"reason"`
			Steps  []struct {
				Kind string `json:"kind"`
				Text string `json:"text"`
			} `json:"steps"`
			Text  string          `json:"text"`
			Delta string          `json:"delta"`
			Error json.RawMessage `json:"error"`
		}
		if json.Unmarshal(data, &frame) != nil {
			continue
		}
		switch frame.Type {
		case "response.spoken.delta":
			var piece strings.Builder
			for _, st := range frame.Steps {
				k := strings.ToLower(strings.TrimSpace(st.Kind))
				if (k == "" || k == "text") && st.Text != "" {
					piece.WriteString(st.Text)
				}
			}
			if piece.Len() > 0 {
				if textBuf.Len()+piece.Len() <= maxClassicResponseBytes {
					textBuf.WriteString(piece.String())
				}
			} else if frame.Text != "" && textBuf.Len()+len(frame.Text) <= maxClassicResponseBytes {
				textBuf.WriteString(frame.Text)
			} else if frame.Delta != "" && textBuf.Len()+len(frame.Delta) <= maxClassicResponseBytes {
				textBuf.WriteString(frame.Delta)
			}
		case "response.unit.committed":
			if !turnFinished {
				if unitsSent >= minicpmMaxClockUnits {
					return PlanDecision{}, errors.New("classic minicpm: exceeded maximum planning clock units without turn_eos")
				}
				unitsSent++
				if err := sendClockUnit(); err != nil {
					return PlanDecision{}, sanitizeClassicTransportErr("minicpm", err)
				}
			}
		case "response.spoken.end":
			if strings.EqualFold(strings.TrimSpace(frame.Reason), "turn_eos") {
				turnFinished = true
			}
		case "session.closed":
			return PlanDecision{}, errors.New("classic minicpm: session closed before turn_eos")
		case "error":
			return PlanDecision{}, errors.New("classic minicpm: upstream server returned error")
		}
	}

	raw := strings.TrimSpace(config.StripThinkBlocksOutsideQuotes(textBuf.String()))
	if raw == "" {
		return PlanDecision{}, errors.New("classic minicpm: empty planning response")
	}
	dec, err := ParsePlanJSON(raw)
	if err != nil {
		return PlanDecision{}, fmt.Errorf("classic minicpm: parse plan JSON: %w", err)
	}
	// Coordinate safety (Astra P1 #9): only rescale when the model is explicitly known to emit
	// 0..1000 normalized coordinates, and fail closed on any conversion error.
	if len(activeImg) > 0 && isNormalized1000PlannerModel(p.endpoint, p.model) {
		if err := rescaleNormalized1000Decision(&dec, req, activeImg); err != nil {
			return PlanDecision{}, fmt.Errorf("classic minicpm: %w", err)
		}
	}
	dec.ActualModel = p.model
	dec.ActualTarget = PlannerTargetKey{
		Protocol: minicpmPlannerName,
		Endpoint: p.endpoint,
		Model:    p.model,
	}
	return dec, nil
}

func waitMiniCPMSession(ctx context.Context, conn *websocket.Conn, model string) error {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var env struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		switch env.Type {
		case "session.created":
			return config.VerifyMiniCPMSessionModel(model, data)
		case "error", "session.closed":
			return errors.New("server rejected MiniCPM session")
		}
	}
}

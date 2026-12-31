// Package minicpm implements Dive Makeup's pure-Go, zero-MyGo, read-only real-time multimodal
// full-duplex Tutor provider for OpenBMB MiniCPM-o 5.5 (semantic-v5 WebSocket protocol).
//
// Wire protocol invariants (verified against ModelBest official semantic-v5 docs & CPM-o-Desktop):
//   - Handshake: sends session.init immediately on open and waits for session.created
//     (gracefully ignoring optional legacy session.queued/session.queue_done frames).
//   - Input framing: 16 kHz mono float32 LE base64 audio in exact 1.0s units (16,000 samples = 64,000 bytes).
//   - Input mode: "omni" when screen sharing is active (every input.append carries video_frames of length 1),
//     or "audio" when screen sharing is disabled or URL specifies ?mode=audio (omitting video_frames).
//   - Output audio: 24 kHz mono float32 LE base64 in response.spoken.delta.audio, converted to PCM16LE.
//   - Barge-in: sticky force_listen: true flag on the next emitted input.append unit (never carrying cached screenshots).
//   - Security: keyless loopback/LAN isolation (stored cloud API key is NEVER read or sent to local/LAN endpoints).
//   - Read-only M1 tool allowlist: annotate_screen ONLY.
package minicpm

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"math"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/dsl"
)

const (
	ProviderName           = string(config.ProviderMiniCPM)
	ProtocolVersion        = "5"
	AnnotateScreenToolName = "annotate_screen"
	DefaultModel           = config.DefaultMiniCPMModel

	InputSampleRateHz  = 16000
	OutputSampleRateHz = 24000
	UnitSamples        = 16000 // Exact 1.0 second @ 16 kHz mono per semantic-v5 unit.
	UnitPCM16Bytes     = UnitSamples * 2
	UnitFloat32Bytes   = UnitSamples * 4

	MaxImageBase64Bytes      = 512 * 1024
	DefaultReadLimitBytes    = int64(8 * 1024 * 1024)
	MaxToolArgsBytes         = 64 * 1024
	MaxToolCallsPerTurn      = 16
	maxAutoClockUnitsPerTurn = 16

	defaultDialTimeout      = 15 * time.Second
	defaultHandshakeTimeout = 15 * time.Second
	defaultWriteTimeout     = 10 * time.Second
	defaultUnitAckTimeout   = 15 * time.Second
	defaultToolAckTimeout   = 2 * time.Second
	defaultCloseWait        = 300 * time.Millisecond
	eventChannelSize        = 128
)

const defaultTutorInstructions = "You are Dive Makeup, a read-only real-time visual desktop tutor powered by MiniCPM-o. " +
	"You see privacy-filtered desktop screenshots and hear or read the user's question in full duplex. " +
	"Explain clearly, concisely, and naturally, and guide the user solely via speech/text and read-only screen overlays using the annotate_screen tool. " +
	"Never claim you clicked, typed, pressed shortcuts, opened apps, scrolled, or modified the user's computer. " +
	"If the user asks you to directly operate the computer while in Read-Only Tutor Mode, explain that Read-Only Tutor Mode is active and guide them to switch to Controlled Execution Mode via the floating bar ••• menu. " +
	"Never claim that a red box, circle, arrow, or highlight is shown on screen unless you called annotate_screen in the current turn AND it returned ok: true. " +
	"When calling annotate_screen, always pass the exact observation_id provided in the user context and coordinates in frame_px or tile_norm_1000."

var (
	ErrImageTooLarge      = errors.New("minicpm: image exceeds the video slot limit")
	ErrProviderClosed     = errors.New("minicpm: provider is closed")
	ErrNotConnected       = errors.New("minicpm: provider is not connected")
	ErrAlreadyUsed        = errors.New("minicpm: provider is single-use; create a fresh instance to reconnect")
	ErrInvalidPolicy      = errors.New("minicpm: invalid or non-minicpm session policy")
	ErrDisallowedEndpoint = errors.New("minicpm: endpoint failed security verification")
	ErrRedirectDisallowed = errors.New("minicpm: HTTP redirects are forbidden on WebSocket endpoints")
	ErrInvalidCredentials = errors.New("minicpm: missing or invalid Bearer API key for remote endpoint")
	ErrEpochRevoked       = errors.New("minicpm: turn epoch already revoked")
	ErrDisallowedTool     = errors.New("minicpm: disallowed tool call rejected")
	ErrInvalidToolArgs    = errors.New("minicpm: invalid annotate_screen arguments")
	ErrUnitAckTimeout     = errors.New("minicpm: timed out waiting for response.unit.committed")
)

var (
	placeholderJPEGOnce sync.Once
	placeholderJPEGB64  string
	silenceAudioOnce    sync.Once
	silenceAudioB64     string
)

// VideoSlotPlaceholderJPEGBase64 returns a valid 1x1 pure-black JPEG (raw base64, no data: prefix)
// used strictly as a privacy-safe empty frame when omni mode requires video_frames of length 1.
func VideoSlotPlaceholderJPEGBase64() string {
	placeholderJPEGOnce.Do(func() {
		img := image.NewRGBA(image.Rect(0, 0, 1, 1))
		img.SetRGBA(0, 0, color.RGBA{R: 0, G: 0, B: 0, A: 255})
		var buf bytes.Buffer
		_ = jpeg.Encode(&buf, img, &jpeg.Options{Quality: 75})
		placeholderJPEGB64 = base64.StdEncoding.EncodeToString(buf.Bytes())
	})
	return placeholderJPEGB64
}

func silenceFloat32Base64() string {
	silenceAudioOnce.Do(func() {
		silenceAudioB64 = base64.StdEncoding.EncodeToString(make([]byte, UnitFloat32Bytes))
	})
	return silenceAudioB64
}

// isDirectBackendURL reports whether rawURL targets llama-omni-server's direct /backend WebSocket
// (which omits the "input." prefix on tool_result / standalone_event).
func isDirectBackendURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	p := strings.TrimRight(strings.ToLower(u.Path), "/")
	return p == "/backend" || strings.HasSuffix(p, "/backend")
}

// isAudioOnlyURL reports whether rawURL explicitly requests ?mode=audio.
func isAudioOnlyURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(u.Query().Get("mode")), "audio")
}

// buildDialURLWithModel sets ?model=<model> on gateway/cloud WebSocket URLs (overwriting any
// stale ?model= so URL query, X-MiniCPM-Model header, and session.init.payload.model never
// conflict), while leaving direct /backend paths unmodified.
func buildDialURLWithModel(rawURL, model string) string {
	trimmedURL := strings.TrimSpace(rawURL)
	trimmedModel := strings.TrimSpace(model)
	if trimmedURL == "" || trimmedModel == "" || isDirectBackendURL(trimmedURL) {
		return trimmedURL
	}
	u, err := url.Parse(trimmedURL)
	if err != nil {
		return trimmedURL
	}
	q := u.Query()
	q.Set("model", trimmedModel)
	u.RawQuery = q.Encode()
	return u.String()
}

// PCM16ToFloat32LE converts little-endian signed 16-bit PCM bytes into little-endian IEEE-754 float32
// bytes normalized to [-1.0, 1.0) using sample / 32768.0 (exact semantic-v5 wire format).
func PCM16ToFloat32LE(pcm16 []byte) []byte {
	nSamples := len(pcm16) / 2
	out := make([]byte, nSamples*4)
	for i := 0; i < nSamples; i++ {
		s := int16(binary.LittleEndian.Uint16(pcm16[i*2 : i*2+2]))
		f := float32(s) / 32768.0
		binary.LittleEndian.PutUint32(out[i*4:i*4+4], math.Float32bits(f))
	}
	return out
}

// Float32LEToPCM16 converts little-endian IEEE-754 float32 bytes into little-endian signed 16-bit PCM,
// zeroing non-finite values (NaN/Inf) and clamping finite samples into [-1.0, 1.0].
func Float32LEToPCM16(f32 []byte) []byte {
	nSamples := len(f32) / 4
	out := make([]byte, nSamples*2)
	for i := 0; i < nSamples; i++ {
		v := float64(math.Float32frombits(binary.LittleEndian.Uint32(f32[i*4 : i*4+4])))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			v = 0
		} else if v > 1.0 {
			v = 1.0
		} else if v < -1.0 {
			v = -1.0
		}
		scaled := math.Round(v * 32767.0)
		if scaled > 32767 {
			scaled = 32767
		} else if scaled < -32768 {
			scaled = -32768
		}
		binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(int16(scaled)))
	}
	return out
}

// DecodeAudioPayloadToPCM16 decodes a base64 audio payload from response.spoken.delta into PCM16LE.
// semantic-v5 transmits 24 kHz float32 LE by default; explicit "pcm16"/"s16le" hints pass through directly.
func DecodeAudioPayloadToPCM16(b64, formatHint string) ([]byte, error) {
	b64 = strings.TrimSpace(b64)
	if b64 == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	switch strings.ToLower(strings.TrimSpace(formatHint)) {
	case "pcm16", "s16le", "int16":
		if len(raw)%2 == 1 {
			raw = raw[:len(raw)-1]
		}
		return raw, nil
	default:
		if len(raw) < 4 {
			return nil, nil
		}
		return Float32LEToPCM16(raw), nil
	}
}

// framedUnit represents one complete 1.0-second semantic-v5 input.append unit.
type framedUnit struct {
	InputID     string
	AudioBase64 string
	VideoFrames []string // Length 1 in omni mode, omitted (nil) in audio-only mode.
	ForceListen bool
}

// UnitFramer buffers incoming 16 kHz PCM16LE audio into exact 1.0-second (16,000-sample)
// float32 LE units paired with an optional JPEG video slot and sticky force_listen barge-in latching.
type UnitFramer struct {
	mu                 sync.Mutex
	bufPCM16           []byte
	seq                uint64
	forceListenPending bool
	latestFrameB64     string
	audioOnly          bool
}

// NewUnitFramer creates a fresh 1-second semantic-v5 unit framer (omni mode by default).
func NewUnitFramer() *UnitFramer {
	return &UnitFramer{
		bufPCM16: make([]byte, 0, UnitPCM16Bytes*2),
	}
}

// SetAudioOnly toggles audio-only framing (omitting video_frames on every unit).
func (f *UnitFramer) SetAudioOnly(audioOnly bool) {
	f.mu.Lock()
	f.audioOnly = audioOnly
	if audioOnly {
		f.latestFrameB64 = ""
	}
	f.mu.Unlock()
}

// SetLatestJPEG updates the cached screen JPEG (raw base64) used for subsequent omni video slots.
func (f *UnitFramer) SetLatestJPEG(jpegBytes []byte) {
	if len(jpegBytes) == 0 {
		return
	}
	b64 := base64.StdEncoding.EncodeToString(jpegBytes)
	if len(b64) > MaxImageBase64Bytes {
		return
	}
	f.mu.Lock()
	if !f.audioOnly {
		f.latestFrameB64 = b64
	}
	f.mu.Unlock()
}

// SetForceListen latches sticky force_listen=true until the next emitted unit consumes it.
func (f *UnitFramer) SetForceListen() {
	f.mu.Lock()
	f.forceListenPending = true
	f.mu.Unlock()
}

// ClearPendingAudio discards buffered partial audio without altering cached JPEG or force_listen.
func (f *UnitFramer) ClearPendingAudio() {
	f.mu.Lock()
	clear(f.bufPCM16)
	f.bufPCM16 = f.bufPCM16[:0]
	f.mu.Unlock()
}

// ClearCachedJPEG wipes any cached screenshot immediately (e.g. privacy pause, mute, or revocation).
func (f *UnitFramer) ClearCachedJPEG() {
	f.mu.Lock()
	f.latestFrameB64 = ""
	f.mu.Unlock()
}

// ClearAll wipes both buffered PCM16 audio and cached screenshot (fail-closed privacy boundary).
func (f *UnitFramer) ClearAll() {
	f.mu.Lock()
	clear(f.bufPCM16)
	f.bufPCM16 = f.bufPCM16[:0]
	f.latestFrameB64 = ""
	f.mu.Unlock()
}

func (f *UnitFramer) currentVideoFramesLocked(overrideJPEG []byte, placeholderOnly bool) []string {
	if f.audioOnly {
		return nil
	}
	if placeholderOnly {
		return []string{VideoSlotPlaceholderJPEGBase64()}
	}
	if len(overrideJPEG) > 0 {
		b64 := base64.StdEncoding.EncodeToString(overrideJPEG)
		if len(b64) <= MaxImageBase64Bytes {
			f.latestFrameB64 = b64
		}
	}
	if f.latestFrameB64 != "" {
		return []string{f.latestFrameB64}
	}
	return []string{VideoSlotPlaceholderJPEGBase64()}
}

func (f *UnitFramer) emitUnitLocked(pcm16Full []byte, videoFrames []string) framedUnit {
	f.seq++
	fl := f.forceListenPending
	f.forceListenPending = false
	var audioB64 string
	if pcm16Full == nil {
		audioB64 = silenceFloat32Base64()
	} else {
		audioB64 = base64.StdEncoding.EncodeToString(PCM16ToFloat32LE(pcm16Full))
	}
	return framedUnit{
		InputID:     fmt.Sprintf("unit_%06d", f.seq),
		AudioBase64: audioB64,
		VideoFrames: videoFrames,
		ForceListen: fl,
	}
}

// PushPCM16 appends 16 kHz mono PCM16LE bytes and emits every full 1.0-second unit ready to ship.
func (f *UnitFramer) PushPCM16(pcm16 []byte, overrideJPEG []byte) []framedUnit {
	f.mu.Lock()
	defer f.mu.Unlock()

	videoFrames := f.currentVideoFramesLocked(overrideJPEG, false)
	if len(pcm16) > 0 {
		usable := len(pcm16) &^ 1
		f.bufPCM16 = append(f.bufPCM16, pcm16[:usable]...)
	}

	var units []framedUnit
	for len(f.bufPCM16) >= UnitPCM16Bytes {
		units = append(units, f.emitUnitLocked(f.bufPCM16[:UnitPCM16Bytes], videoFrames))
		remaining := copy(f.bufPCM16, f.bufPCM16[UnitPCM16Bytes:])
		clear(f.bufPCM16[remaining:])
		f.bufPCM16 = f.bufPCM16[:remaining]
	}
	return units
}

// Flush zero-pads any remaining partial audio to exact 1.0s and emits one unit.
// If forceEmitIfEmpty is true and no partial audio is buffered, emits a 1.0s silence unit.
func (f *UnitFramer) Flush(overrideJPEG []byte, forceEmitIfEmpty bool) *framedUnit {
	f.mu.Lock()
	defer f.mu.Unlock()

	videoFrames := f.currentVideoFramesLocked(overrideJPEG, false)
	if len(f.bufPCM16) == 0 {
		if !forceEmitIfEmpty {
			return nil
		}
		u := f.emitUnitLocked(nil, videoFrames)
		return &u
	}
	padded := make([]byte, UnitPCM16Bytes)
	copy(padded, f.bufPCM16)
	clear(f.bufPCM16)
	f.bufPCM16 = f.bufPCM16[:0]
	u := f.emitUnitLocked(padded, videoFrames)
	return &u
}

// EmitPrivacySafeInterruptUnit emits a 1.0s silence unit carrying force_listen: true and NEVER
// attaches any cached desktop screenshot (using placeholder JPEG in omni mode or omitting in audio mode).
func (f *UnitFramer) EmitPrivacySafeInterruptUnit() framedUnit {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forceListenPending = true
	videoFrames := f.currentVideoFramesLocked(nil, true)
	return f.emitUnitLocked(nil, videoFrames)
}

// EmitSilenceClockUnit emits a 1.0s zero-audio continuation unit for cross-unit model generation
// (reusing the latest permitted frame or placeholder in omni mode, without consuming buffered speech).
func (f *UnitFramer) EmitSilenceClockUnit() framedUnit {
	f.mu.Lock()
	defer f.mu.Unlock()
	videoFrames := f.currentVideoFramesLocked(nil, false)
	return f.emitUnitLocked(nil, videoFrames)
}

// --- semantic-v5 Outbound Wire Payloads ---

func effectiveInstructions(custom, langDirective string) string {
	inst := strings.TrimSpace(custom)
	if inst == "" {
		inst = defaultTutorInstructions
	}
	if dir := strings.TrimSpace(langDirective); dir != "" {
		inst = inst + "\n\n" + dir
	}
	return inst
}

func annotateScreenToolSchema() map[string]any {
	return map[string]any{
		"type": "function",
		"function": map[string]any{
			"name":        AnnotateScreenToolName,
			"description": "Draw read-only visual highlights (circle, rect, line, polyline, arc, label, platter, pointer, clear) on the user's screen overlay.",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"observation_id": map[string]any{"type": "string"},
					"space":          map[string]any{"type": "string", "enum": []string{string(dsl.SpaceFramePx), string(dsl.SpaceTileNorm)}},
					"tile_id":        map[string]any{"type": "string"},
					"annotations": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"op":          map[string]any{"type": "string", "enum": []string{"circle", "rect", "line", "polyline", "arc", "label", "platter", "pointer", "clear"}},
								"id":          map[string]any{"type": "string"},
								"points":      map[string]any{"type": "array", "items": map[string]any{"type": "object", "properties": map[string]any{"x": map[string]any{"type": "number"}, "y": map[string]any{"type": "number"}}, "required": []string{"x", "y"}}},
								"radius":      map[string]any{"type": "number"},
								"start_angle": map[string]any{"type": "number"},
								"end_angle":   map[string]any{"type": "number"},
								"color":       map[string]any{"type": "string"},
								"text":        map[string]any{"type": "string"},
							},
							"required": []string{"op"},
						},
					},
				},
				"required": []string{"observation_id", "space", "annotations"},
			},
		},
	}
}

func buildSessionInitPayload(model, instructions, inputMode string, generateAudio bool) ([]byte, error) {
	if inputMode != "audio" {
		inputMode = "omni"
	}
	payload := map[string]any{
		"protocol_version": ProtocolVersion,
		"mode":             "full_duplex",
		"input_mode":       inputMode,
		"fc_duplex":        true,
		"generate_audio":   generateAudio,
		"system": map[string]any{
			"segments": []map[string]any{
				{"kind": "text", "text": instructions},
			},
			"tools": []map[string]any{
				annotateScreenToolSchema(),
			},
		},
	}
	if m := strings.TrimSpace(model); m != "" {
		payload["model"] = m
	}
	msg := map[string]any{
		"type":    "session.init",
		"payload": payload,
	}
	return json.Marshal(msg)
}

func buildInputAppendPayload(u framedUnit) ([]byte, error) {
	inputObj := map[string]any{
		"input_id":     u.InputID,
		"audio_base64": u.AudioBase64,
		"force_listen": u.ForceListen,
	}
	if len(u.VideoFrames) > 0 {
		inputObj["video_frames"] = u.VideoFrames
	}
	msg := map[string]any{
		"type":  "input.append",
		"input": inputObj,
	}
	return json.Marshal(msg)
}

func buildStandaloneEventPayload(directBackend bool, eventID, content string) ([]byte, error) {
	evType := "input.standalone_event"
	if directBackend {
		evType = "standalone_event"
	}
	msg := map[string]any{
		"type":     evType,
		"event_id": eventID,
		"content":  content,
	}
	return json.Marshal(msg)
}

func buildToolResultPayload(directBackend bool, toolCallID, content string) ([]byte, error) {
	evType := "input.tool_result"
	if directBackend {
		evType = "tool_result"
	}
	msg := map[string]any{
		"type":         evType,
		"tool_call_id": toolCallID,
		"content":      content,
	}
	return json.Marshal(msg)
}

func buildSessionClosePayload() ([]byte, error) {
	return json.Marshal(map[string]any{
		"type": "session.close",
	})
}

// --- semantic-v5 Inbound Server Frames ---

type serverStep struct {
	Kind string `json:"kind"`
	Text string `json:"text"`
}

type serverToolCallPayload struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

type serverErrorPayload struct {
	Code    string `json:"code"`
	Type    string `json:"type"`
	Message string `json:"message"`
}

type serverFrame struct {
	Type        string                 `json:"type"`
	SessionID   string                 `json:"session_id"`
	InputID     string                 `json:"input_id"`
	UnitIndex   *int                   `json:"unit_index"`
	Reason      string                 `json:"reason"`
	Steps       []serverStep           `json:"steps"`
	Text        string                 `json:"text"`
	Delta       string                 `json:"delta"`
	Audio       string                 `json:"audio"`
	AudioFormat string                 `json:"audio_format"`
	Format      string                 `json:"format"`
	ToolCallID  string                 `json:"tool_call_id"`
	Name        string                 `json:"name"`
	ArgsDelta   string                 `json:"args_delta"`
	Call        *serverToolCallPayload `json:"call"`
	Error       json.RawMessage        `json:"error"`
	Message     string                 `json:"message"`
	Code        string                 `json:"code"`
}

func extractSpokenDeltaText(f serverFrame) string {
	var b strings.Builder
	for _, st := range f.Steps {
		kind := strings.ToLower(strings.TrimSpace(st.Kind))
		if (kind == "" || kind == "text") && st.Text != "" {
			b.WriteString(st.Text)
		}
	}
	if b.Len() > 0 {
		return b.String()
	}
	if f.Text != "" {
		return f.Text
	}
	return f.Delta
}

func extractErrorInfo(f serverFrame) (code, message string) {
	code = strings.TrimSpace(f.Code)
	message = strings.TrimSpace(f.Message)
	raw := bytes.TrimSpace(f.Error)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return code, message
	}
	var asStr string
	if json.Unmarshal(raw, &asStr) == nil && strings.TrimSpace(asStr) != "" {
		if message == "" {
			message = strings.TrimSpace(asStr)
		}
		return code, message
	}
	var obj serverErrorPayload
	if json.Unmarshal(raw, &obj) == nil {
		if code == "" {
			code = strings.TrimSpace(obj.Code)
		}
		if code == "" {
			code = strings.TrimSpace(obj.Type)
		}
		if message == "" {
			message = strings.TrimSpace(obj.Message)
		}
	}
	return code, message
}

// normalizeToolArguments accepts either a JSON-encoded string ("{...}") or a raw JSON object ({...}).
func normalizeToolArguments(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", ErrInvalidToolArgs
	}
	if len(trimmed) > MaxToolArgsBytes {
		return "", ErrInvalidToolArgs
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return "", ErrInvalidToolArgs
		}
		if len(s) > MaxToolArgsBytes {
			return "", ErrInvalidToolArgs
		}
		return s, nil
	}
	return string(trimmed), nil
}

type rawAnnotateArgs struct {
	ObservationID string `json:"observation_id"`
	Space         string `json:"space"`
	TileID        string `json:"tile_id"`
	Annotations   []struct {
		Op         string         `json:"op"`
		ID         string         `json:"id"`
		Points     []domain.Point `json:"points"`
		Radius     float64        `json:"radius"`
		StartAngle float64        `json:"start_angle"`
		EndAngle   float64        `json:"end_angle"`
		Color      string         `json:"color"`
		Text       string         `json:"text"`
	} `json:"annotations"`
}

func parseAnnotateToolArgs(rawJSON, sid string, ep uint64, turnID, fallbackObsID string, dispRv, tgtRv uint64, fallbackTileID string) (dsl.AnnotationEnvelope, []dsl.AnnotationCommand, error) {
	if len(rawJSON) > MaxToolArgsBytes {
		return dsl.AnnotationEnvelope{}, nil, ErrInvalidToolArgs
	}
	var parsed rawAnnotateArgs
	if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
		return dsl.AnnotationEnvelope{}, nil, err
	}
	obsID := strings.TrimSpace(parsed.ObservationID)
	if obsID == "" {
		obsID = fallbackObsID
	}
	space := dsl.CoordSpace(strings.TrimSpace(parsed.Space))
	if space == "" {
		space = dsl.SpaceFramePx
	}
	tileID := strings.TrimSpace(parsed.TileID)
	if tileID == "" {
		tileID = fallbackTileID
	}
	env := dsl.AnnotationEnvelope{
		SessionID:       sid,
		Epoch:           ep,
		TurnID:          turnID,
		ObservationID:   obsID,
		DisplayRevision: dispRv,
		TargetRevision:  tgtRv,
		TileID:          tileID,
		Space:           space,
	}
	if err := env.Validate(); err != nil {
		return dsl.AnnotationEnvelope{}, nil, err
	}
	cmds := make([]dsl.AnnotationCommand, 0, len(parsed.Annotations))
	for _, a := range parsed.Annotations {
		cmd := dsl.AnnotationCommand{
			Op:         dsl.AnnotationOp(strings.ToLower(strings.TrimSpace(a.Op))),
			ID:         a.ID,
			Points:     a.Points,
			Radius:     a.Radius,
			StartAngle: a.StartAngle,
			EndAngle:   a.EndAngle,
			Color:      a.Color,
			Text:       a.Text,
		}
		valid, err := dsl.ValidateAnnotation(cmd)
		if err != nil {
			continue
		}
		cmds = append(cmds, valid)
		if len(cmds) >= dsl.MaxBatchAnnotations {
			break
		}
	}
	return env, cmds, nil
}

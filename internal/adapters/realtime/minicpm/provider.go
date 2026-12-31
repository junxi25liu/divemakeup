package minicpm

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
)

var (
	_ realtime.Provider         = (*Provider)(nil)
	_ realtime.MuteHintProvider = (*Provider)(nil)
)

// Options configures a single-use MiniCPM-o 5.5 semantic-v5 full-duplex WebSocket provider.
type Options struct {
	Secrets           config.SecretReader
	Budget            *control.SessionBudget
	Instructions      string
	LanguageDirective string
	TextOnly          bool
	ReadLimitBytes    int64
	DialTimeout       time.Duration
	HandshakeTimeout  time.Duration
	WriteTimeout      time.Duration
	UnitAckTimeout    time.Duration
	ToolAckTimeout    time.Duration

	// Unexported test-only seams for deterministic mock WS contract tests.
	testDialURL    string
	testHTTPClient *http.Client
}

type minicpmTurn struct {
	seq           uint64
	sessionID     string
	turnID        string
	epoch         uint64
	obsID         string
	displayRev    uint64
	targetRev     uint64
	defaultTileID string
	transcript    strings.Builder
	audioStreamed bool
	callsInTurn   int
	seenCalls     map[string]struct{}
	toolArgBufs   map[string]*strings.Builder
	toolNames     map[string]string
	revoked       bool
	completed     bool
}

type inFlightUnit struct {
	inputID string
	doneCh  chan struct{}
	once    sync.Once
}

func (u *inFlightUnit) resolve() {
	u.once.Do(func() { close(u.doneCh) })
}

// Provider implements realtime.Provider and realtime.MuteHintProvider over MiniCPM-o 5.5's
// full-duplex semantic-v5 WebSocket protocol (local gateway /v1/realtime, direct /backend, or wss://).
type Provider struct {
	opts   Options
	events chan realtime.Event

	emitMu       sync.Mutex
	eventsClosed bool

	mu               sync.Mutex
	used             bool
	closed           bool
	connected        bool
	muted            bool
	directBackend    bool
	policy           config.SessionPolicy
	budget           *control.SessionBudget
	conn             *websocket.Conn
	connCtx          context.Context
	connCancel       context.CancelFunc
	writeMu          sync.Mutex
	framer           *UnitFramer
	queueDoneCh      chan struct{}
	queueDoneOnce    sync.Once
	sessionCreatedCh chan struct{}
	sessionCreated   sync.Once
	sessionClosedCh  chan struct{}
	sessionClosed    sync.Once
	handshakeErr     error
	maxRevokedEpoch  uint64
	nextTurnSeq      uint64
	activeTurn       *minicpmTurn
	inFlight         *inFlightUnit
	unitIdxToInputID map[int]string
	eventSeq         atomic.Uint64
	wg               sync.WaitGroup
}

// NewProvider creates a single-use MiniCPM-o 5.5 semantic-v5 full-duplex provider.
func NewProvider(opts Options) (*Provider, error) {
	if opts.ReadLimitBytes <= 0 {
		opts.ReadLimitBytes = DefaultReadLimitBytes
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = defaultDialTimeout
	}
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = defaultHandshakeTimeout
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = defaultWriteTimeout
	}
	if opts.UnitAckTimeout <= 0 {
		opts.UnitAckTimeout = defaultUnitAckTimeout
	}
	if opts.ToolAckTimeout <= 0 {
		opts.ToolAckTimeout = defaultToolAckTimeout
	}
	return &Provider{
		opts:             opts,
		budget:           opts.Budget,
		events:           make(chan realtime.Event, eventChannelSize),
		framer:           NewUnitFramer(),
		queueDoneCh:      make(chan struct{}),
		sessionCreatedCh: make(chan struct{}),
		sessionClosedCh:  make(chan struct{}),
		unitIdxToInputID: make(map[int]string),
	}, nil
}

func (p *Provider) Name() string { return ProviderName }

func (p *Provider) SetBudget(b *control.SessionBudget) {
	p.mu.Lock()
	p.budget = b
	p.mu.Unlock()
}

func (p *Provider) Capabilities() realtime.ProviderCapabilities {
	return realtime.ProviderCapabilities{
		SupportsOnDemandTurnImage:     true,
		SupportsContinuousVideo:       true,
		SupportsAudioInput:            true,
		SupportsAudioOutput:           !p.opts.TextOnly,
		SupportsStructuredAnnotations: true,
		SupportsSessionResumption:     false,
		SupportsResponseCancel:        true,
		SupportsAudioTruncate:         false,
		SupportsTextTurn:              true,
		SupportsMuteHint:              true,
		UserTranscriptCap:             realtime.UserTranscriptNone,
		MaxImageBase64Bytes:           MaxImageBase64Bytes,
		TargetMicSampleRate:           InputSampleRateHz,
		OutputSampleRate:              OutputSampleRateHz,
	}
}

func (p *Provider) Events() <-chan realtime.Event { return p.events }

func (p *Provider) nextEventID(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, p.eventSeq.Add(1))
}

func newHardenedHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:           http.ProxyFromEnvironment,
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return ErrRedirectDisallowed
		},
	}
}

func buildOptionalAuthHeaders(rawKey []byte, keyOptional bool) (http.Header, error) {
	trimmed := bytes.TrimSpace(rawKey)
	if len(trimmed) == 0 {
		if keyOptional {
			return nil, nil
		}
		return nil, ErrInvalidCredentials
	}
	if bytes.ContainsAny(trimmed, "\r\n") {
		return nil, ErrInvalidCredentials
	}
	h := make(http.Header, 1)
	h.Set("Authorization", "Bearer "+string(trimmed))
	return h, nil
}

// Connect dials the verified MiniCPM-o 5.5 semantic-v5 WebSocket endpoint, waits for
// session.queue_done (on gateway URLs), sends session.init, and waits for session.created.
func (p *Provider) Connect(ctx context.Context, policy config.SessionPolicy) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if p.used {
		p.mu.Unlock()
		return ErrAlreadyUsed
	}
	p.used = true
	p.mu.Unlock()

	if policy.Provider() != config.ProviderMiniCPM || strings.TrimSpace(policy.SessionID()) == "" || policy.Epoch() == 0 {
		p.closeEvents()
		return ErrInvalidPolicy
	}

	dialURL := strings.TrimSpace(policy.Endpoint())
	if p.opts.testDialURL != "" {
		dialURL = strings.TrimSpace(p.opts.testDialURL)
	} else {
		clean, err := config.VerifyMiniCPMWSEndpointWithPolicy(dialURL, policy.AllowLANPlaintextHTTP())
		if err != nil {
			p.closeEvents()
			return fmt.Errorf("%w: %v", ErrDisallowedEndpoint, err)
		}
		dialURL = clean
	}

	keyOptional := config.IsKeylessMiniCPMEndpoint(dialURL, policy.AllowLANPlaintextHTTP())
	var rawKey []byte
	if p.opts.Secrets != nil {
		if k, err := p.opts.Secrets.Get(config.SecretKeyMiniCPMAPIKey); err == nil {
			rawKey = k
		} else if !keyOptional && !config.IsSecretMissing(err) {
			p.closeEvents()
			return fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
		}
	}
	hdr, hErr := buildOptionalAuthHeaders(rawKey, keyOptional)
	config.ZeroBytes(rawKey)
	if hErr != nil {
		p.closeEvents()
		return hErr
	}

	httpClient := p.opts.testHTTPClient
	if httpClient == nil {
		httpClient = newHardenedHTTPClient()
	} else {
		cp := *httpClient
		cp.CheckRedirect = func(*http.Request, []*http.Request) error {
			return ErrRedirectDisallowed
		}
		httpClient = &cp
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, p.opts.DialTimeout)
	defer dialCancel()

	conn, resp, err := websocket.Dial(dialCtx, dialURL, &websocket.DialOptions{
		HTTPClient: httpClient,
		HTTPHeader: hdr,
	})
	if err != nil {
		p.closeEvents()
		if resp != nil {
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				return fmt.Errorf("minicpm: provider unauthorized (%d)", resp.StatusCode)
			}
			return fmt.Errorf("minicpm: handshake rejected (%d)", resp.StatusCode)
		}
		return errors.New("minicpm: realtime websocket dial failed")
	}
	conn.SetReadLimit(p.opts.ReadLimitBytes)

	connCtx, connCancel := context.WithCancel(context.Background())
	direct := isDirectBackendURL(dialURL)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		connCancel()
		_ = conn.CloseNow()
		p.closeEvents()
		return ErrProviderClosed
	}
	p.policy = policy
	p.conn = conn
	p.connCtx = connCtx
	p.connCancel = connCancel
	p.directBackend = direct
	p.wg.Add(1)
	p.mu.Unlock()

	go p.readLoop(connCtx, conn)

	hsCtx, hsCancel := context.WithTimeout(ctx, p.opts.HandshakeTimeout)
	defer hsCancel()

	// Gateway (/v1/realtime) emits session.queue_done before accepting session.init;
	// direct llama-omni-server (/backend) accepts session.init immediately.
	if !direct {
		select {
		case <-p.queueDoneCh:
			p.mu.Lock()
			hsErr := p.handshakeErr
			p.mu.Unlock()
			if hsErr != nil {
				_ = p.Close()
				return hsErr
			}
		case <-hsCtx.Done():
			_ = p.Close()
			return fmt.Errorf("minicpm: wait session.queue_done: %w", hsCtx.Err())
		}
	}

	initPayload, err := buildSessionInitPayload(
		effectiveInstructions(p.opts.Instructions, p.opts.LanguageDirective),
		!p.opts.TextOnly,
	)
	if err != nil {
		_ = p.Close()
		return err
	}
	if err := p.writeFrame(hsCtx, initPayload); err != nil {
		_ = p.Close()
		return fmt.Errorf("minicpm: send session.init: %w", err)
	}

	select {
	case <-p.sessionCreatedCh:
		p.mu.Lock()
		hsErr := p.handshakeErr
		if hsErr == nil && !p.closed {
			p.connected = true
		}
		p.mu.Unlock()
		if hsErr != nil {
			_ = p.Close()
			return hsErr
		}
	case <-hsCtx.Done():
		_ = p.Close()
		return fmt.Errorf("minicpm: wait session.created: %w", hsCtx.Err())
	}

	p.emit(realtime.Event{
		Kind:       realtime.EventSessionReady,
		SessionID:  policy.SessionID(),
		Epoch:      policy.Epoch(),
		ObservedAt: time.Now(),
	})
	return nil
}

// SendMuteHint records microphone mute state cleanly during soft-sleep pauses.
func (p *Provider) SendMuteHint(_ context.Context, muted bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrProviderClosed
	}
	if !p.connected {
		return ErrNotConnected
	}
	p.muted = muted
	return nil
}

// SubmitTurn transmits screen observation context, typed text (via input.standalone_event),
// and/or 16 kHz PCM16 audio framed into exact 1.0-second float32 LE omni input.append units
// dispatched through MiniCPM-o 5.5's one-in-flight ACK queue.
func (p *Provider) SubmitTurn(ctx context.Context, in realtime.TurnInput) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if !p.connected {
		p.mu.Unlock()
		return ErrNotConnected
	}
	if in.Epoch == 0 || in.Epoch <= p.maxRevokedEpoch {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
	p.nextTurnSeq++
	t := &minicpmTurn{
		seq:         p.nextTurnSeq,
		sessionID:   p.policy.SessionID(),
		turnID:      in.TurnID,
		epoch:       in.Epoch,
		seenCalls:   make(map[string]struct{}),
		toolArgBufs: make(map[string]*strings.Builder),
		toolNames:   make(map[string]string),
	}
	var frameJPEG []byte
	if in.Observation != nil {
		t.obsID = in.Observation.ObservationID
		t.displayRev = in.Observation.DisplayRevision
		t.targetRev = in.Observation.TargetRevision
		if len(in.Observation.Layout.Tiles) > 0 {
			t.defaultTileID = in.Observation.Layout.Tiles[0].DisplayID
		}
		frameJPEG = in.Observation.EncodedJPEG
	}
	if p.activeTurn != nil {
		p.activeTurn.revoked = true
	}
	p.activeTurn = t
	direct := p.directBackend
	p.mu.Unlock()

	if len(frameJPEG) > 0 {
		p.framer.SetLatestJPEG(frameJPEG)
	}

	// 1. Optional observation metadata & typed text via standalone_event.
	trimmedText := strings.TrimSpace(in.Text)
	if trimmedText != "" || t.obsID != "" {
		msg := trimmedText
		if t.obsID != "" {
			prefix := fmt.Sprintf("[Screen observation_id=%s", t.obsID)
			if in.Observation != nil && in.Observation.Layout.EncodedSize.Width > 0 && in.Observation.Layout.EncodedSize.Height > 0 {
				prefix += fmt.Sprintf(" size=%.0fx%.0f", in.Observation.Layout.EncodedSize.Width, in.Observation.Layout.EncodedSize.Height)
			}
			if t.defaultTileID != "" {
				prefix += fmt.Sprintf(" tile_id=%s", t.defaultTileID)
			}
			prefix += "]"
			if msg != "" {
				msg = prefix + "\n" + msg
			} else {
				msg = prefix
			}
		}
		if msg != "" {
			payload, err := buildStandaloneEventPayload(direct, p.nextEventID("typed"), msg)
			if err != nil {
				return err
			}
			if err := p.writeFrame(ctx, payload); err != nil {
				return err
			}
		}
	}

	// 2. Frame 16 kHz PCM16 audio into exact 1.0s float32 LE units with omni video slot.
	var units []framedUnit
	hasAudio := false
	for _, chunk := range in.AudioPCM16 {
		if len(chunk) == 0 {
			continue
		}
		hasAudio = true
		units = append(units, p.framer.PushPCM16(chunk, frameJPEG)...)
	}
	if hasAudio {
		if tail := p.framer.Flush(frameJPEG, false); tail != nil {
			units = append(units, *tail)
		}
	} else {
		// Text-only turn: clock the full-duplex model with a 1.0s silence + current screen frame unit.
		if clockUnit := p.framer.Flush(frameJPEG, true); clockUnit != nil {
			units = append(units, *clockUnit)
		}
	}

	// 3. Ship units sequentially respecting semantic-v5 one-in-flight ACK queue.
	for _, u := range units {
		if err := p.sendUnitAndWaitAck(ctx, t, u); err != nil {
			return err
		}
	}
	return nil
}

func (p *Provider) sendUnitAndWaitAck(ctx context.Context, t *minicpmTurn, u framedUnit) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if t != nil && (t.revoked || t.epoch <= p.maxRevokedEpoch) {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
	// Resolve any stale in-flight slot if somehow left behind.
	if p.inFlight != nil {
		p.inFlight.resolve()
	}
	slot := &inFlightUnit{
		inputID: u.InputID,
		doneCh:  make(chan struct{}),
	}
	p.inFlight = slot
	p.mu.Unlock()

	payload, err := buildInputAppendPayload(u)
	if err != nil {
		p.clearInFlight(slot)
		return err
	}
	if err := p.writeFrame(ctx, payload); err != nil {
		p.clearInFlight(slot)
		return err
	}

	ackCtx, cancel := context.WithTimeout(ctx, p.opts.UnitAckTimeout)
	defer cancel()
	select {
	case <-slot.doneCh:
		p.mu.Lock()
		revoked := t != nil && (t.revoked || t.epoch <= p.maxRevokedEpoch)
		closed := p.closed
		p.mu.Unlock()
		if closed {
			return ErrProviderClosed
		}
		if revoked {
			return ErrEpochRevoked
		}
		return nil
	case <-ackCtx.Done():
		p.clearInFlight(slot)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %s", ErrUnitAckTimeout, u.InputID)
	}
}

func (p *Provider) clearInFlight(slot *inFlightUnit) {
	p.mu.Lock()
	if p.inFlight == slot {
		p.inFlight = nil
	}
	p.mu.Unlock()
	slot.resolve()
}

// CancelTurn synchronously revokes prevEpoch, unblocks any in-flight unit wait,
// latches force_listen: true, and dispatches an immediate interrupt unit to halt model speech.
func (p *Provider) CancelTurn(ctx context.Context, prevEpoch, newEpoch uint64) error {
	p.mu.Lock()
	if prevEpoch > p.maxRevokedEpoch {
		p.maxRevokedEpoch = prevEpoch
	}
	if newEpoch > 0 && newEpoch-1 > p.maxRevokedEpoch {
		p.maxRevokedEpoch = newEpoch - 1
	}
	if p.activeTurn != nil && p.activeTurn.epoch <= p.maxRevokedEpoch {
		p.activeTurn.revoked = true
		p.activeTurn = nil
	}
	if p.inFlight != nil {
		p.inFlight.resolve()
		p.inFlight = nil
	}
	connected := p.connected && !p.closed
	p.mu.Unlock()

	p.framer.ClearPendingAudio()
	p.framer.SetForceListen()

	if !connected {
		return nil
	}
	// Send an immediate 1s silence + latest frame unit carrying force_listen: true
	// so MiniCPM-o 5.5 halts spoken output right away (barge-in).
	interruptUnit := p.framer.Flush(nil, true)
	if interruptUnit == nil {
		return nil
	}
	payload, err := buildInputAppendPayload(*interruptUnit)
	if err != nil {
		return err
	}
	return p.writeFrame(ctx, payload)
}

// Close gracefully sends session.close, waits briefly for session.closed,
// closes the WebSocket, waits for goroutines, and closes Events().
func (p *Provider) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	wasConnected := p.connected
	p.connected = false
	if p.activeTurn != nil {
		p.activeTurn.revoked = true
		p.activeTurn = nil
	}
	if p.inFlight != nil {
		p.inFlight.resolve()
		p.inFlight = nil
	}
	conn := p.conn
	connCancel := p.connCancel
	closedCh := p.sessionClosedCh
	p.mu.Unlock()

	if wasConnected && conn != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseWait)
		if payload, err := buildSessionClosePayload(); err == nil {
			_ = p.writeFrame(closeCtx, payload)
			select {
			case <-closedCh:
			case <-closeCtx.Done():
			}
		}
		cancel()
	}

	if connCancel != nil {
		connCancel()
	}
	if conn != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "client_close")
	}
	p.wg.Wait()
	p.closeEvents()
	return nil
}

func (p *Provider) writeFrame(ctx context.Context, payload []byte) error {
	p.mu.Lock()
	conn := p.conn
	p.mu.Unlock()
	if conn == nil {
		return ErrNotConnected
	}
	wCtx, cancel := context.WithTimeout(ctx, p.opts.WriteTimeout)
	defer cancel()
	p.writeMu.Lock()
	err := conn.Write(wCtx, websocket.MessageText, payload)
	p.writeMu.Unlock()
	return err
}

func (p *Provider) signalQueueDone() {
	p.queueDoneOnce.Do(func() { close(p.queueDoneCh) })
}

func (p *Provider) signalSessionCreated() {
	p.sessionCreated.Do(func() { close(p.sessionCreatedCh) })
}

func (p *Provider) signalSessionClosed() {
	p.sessionClosed.Do(func() { close(p.sessionClosedCh) })
}

func (p *Provider) readLoop(ctx context.Context, conn *websocket.Conn) {
	defer p.wg.Done()
	defer func() {
		p.mu.Lock()
		if p.inFlight != nil {
			p.inFlight.resolve()
			p.inFlight = nil
		}
		p.mu.Unlock()
		p.signalQueueDone()
		p.signalSessionCreated()
		p.signalSessionClosed()
		p.closeEvents()
	}()

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			p.mu.Lock()
			closed := p.closed
			connected := p.connected
			sid := p.policy.SessionID()
			ep := p.policy.Epoch()
			if p.activeTurn != nil {
				ep = p.activeTurn.epoch
			}
			if !connected && p.handshakeErr == nil {
				p.handshakeErr = errors.New("minicpm: websocket closed during handshake")
			}
			p.mu.Unlock()
			if !closed && connected {
				p.emit(realtime.Event{
					Kind:       realtime.EventDisconnected,
					SessionID:  sid,
					Epoch:      ep,
					ObservedAt: time.Now(),
					Err:        errors.New("minicpm: realtime connection closed"),
				})
			}
			return
		}
		p.handleServerFrame(ctx, data)
	}
}

func (p *Provider) handleServerFrame(ctx context.Context, data []byte) {
	var f serverFrame
	if err := json.Unmarshal(data, &f); err != nil {
		return
	}

	switch f.Type {
	case "session.queued", "session.queue_update":
		// Gateway queueing telemetry; keep waiting for session.queue_done.
		return

	case "session.queue_done":
		p.signalQueueDone()
		return

	case "session.created":
		p.signalQueueDone()
		p.signalSessionCreated()
		return

	case "session.closed":
		p.signalSessionClosed()
		return

	case "response.unit.started":
		if f.UnitIndex != nil && strings.TrimSpace(f.InputID) != "" {
			p.mu.Lock()
			p.unitIdxToInputID[*f.UnitIndex] = strings.TrimSpace(f.InputID)
			p.mu.Unlock()
		}
		return

	case "response.unit.committed":
		p.mu.Lock()
		inID := strings.TrimSpace(f.InputID)
		if inID == "" && f.UnitIndex != nil {
			inID = p.unitIdxToInputID[*f.UnitIndex]
			delete(p.unitIdxToInputID, *f.UnitIndex)
		}
		if p.inFlight != nil && (inID == "" || p.inFlight.inputID == inID) {
			slot := p.inFlight
			p.inFlight = nil
			p.mu.Unlock()
			slot.resolve()
			return
		}
		p.mu.Unlock()
		return

	case "response.spoken.delta":
		p.handleSpokenDelta(f)
		return

	case "response.spoken.end":
		p.handleSpokenEnd(f)
		return

	case "response.tool_call.begin":
		p.handleToolCallBegin(f)
		return

	case "response.tool_call.delta":
		p.handleToolCallDelta(f)
		return

	case "response.tool_call.done":
		p.handleToolCallDone(ctx, f)
		return

	case "response.tool_call.abort":
		p.handleToolCallAbort(f)
		return

	case "response.think.begin", "response.think.delta", "response.think.end", "response.non_spoken.end":
		// Internal reasoning / non-spoken lifecycle frames are never surfaced as spoken transcript.
		return

	case "error":
		p.handleServerError(f)
		return
	}
}

func (p *Provider) activeLiveTurnLocked() (*minicpmTurn, bool) {
	t := p.activeTurn
	if t == nil || t.revoked || t.completed || t.epoch <= p.maxRevokedEpoch {
		return nil, false
	}
	return t, true
}

func (p *Provider) handleSpokenDelta(f serverFrame) {
	textDelta := extractSpokenDeltaText(f)
	fmtHint := f.AudioFormat
	if fmtHint == "" {
		fmtHint = f.Format
	}
	pcm16, _ := DecodeAudioPayloadToPCM16(f.Audio, fmtHint)

	p.mu.Lock()
	t, ok := p.activeLiveTurnLocked()
	if !ok {
		p.mu.Unlock()
		return
	}
	sid := t.sessionID
	ep := t.epoch
	turnID := t.turnID
	if textDelta != "" {
		t.transcript.WriteString(textDelta)
	}
	if len(pcm16) > 0 {
		t.audioStreamed = true
	}
	p.mu.Unlock()

	now := time.Now()
	if textDelta != "" {
		p.emit(realtime.Event{
			Kind:       realtime.EventTranscriptDelta,
			SessionID:  sid,
			Epoch:      ep,
			TurnID:     turnID,
			ObservedAt: now,
			Text:       textDelta,
		})
	}
	if len(pcm16) > 0 {
		p.emit(realtime.Event{
			Kind:       realtime.EventAudioDelta,
			SessionID:  sid,
			Epoch:      ep,
			TurnID:     turnID,
			ObservedAt: now,
			AudioPCM16: pcm16,
		})
	}
}

func (p *Provider) handleSpokenEnd(f serverFrame) {
	// Per semantic-v5 spec, slot_eos / listen / tts_pad / slot_end are per-unit boundaries;
	// ONLY turn_eos terminates the spoken turn.
	reason := strings.ToLower(strings.TrimSpace(f.Reason))
	if reason != "turn_eos" {
		return
	}

	p.mu.Lock()
	t, ok := p.activeLiveTurnLocked()
	if !ok {
		p.mu.Unlock()
		return
	}
	t.completed = true
	sid := t.sessionID
	ep := t.epoch
	turnID := t.turnID
	fullText := t.transcript.String()
	hadAudio := t.audioStreamed
	p.mu.Unlock()

	now := time.Now()
	if fullText != "" {
		p.emit(realtime.Event{
			Kind:       realtime.EventTranscriptDone,
			SessionID:  sid,
			Epoch:      ep,
			TurnID:     turnID,
			ObservedAt: now,
			Text:       fullText,
		})
	}
	if hadAudio {
		p.emit(realtime.Event{
			Kind:       realtime.EventAudioDone,
			SessionID:  sid,
			Epoch:      ep,
			TurnID:     turnID,
			ObservedAt: now,
		})
	}
	p.emit(realtime.Event{
		Kind:       realtime.EventTurnComplete,
		SessionID:  sid,
		Epoch:      ep,
		TurnID:     turnID,
		ObservedAt: now,
	})
}

func (p *Provider) handleToolCallBegin(f serverFrame) {
	callID := strings.TrimSpace(f.ToolCallID)
	if callID == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.activeLiveTurnLocked()
	if !ok {
		return
	}
	if _, exists := t.toolArgBufs[callID]; !exists {
		t.toolArgBufs[callID] = &strings.Builder{}
	}
	name := strings.TrimSpace(f.Name)
	if name == "" && f.Call != nil {
		name = strings.TrimSpace(f.Call.Name)
	}
	if name != "" {
		t.toolNames[callID] = name
	}
}

func (p *Provider) handleToolCallDelta(f serverFrame) {
	callID := strings.TrimSpace(f.ToolCallID)
	if callID == "" {
		return
	}
	delta := f.ArgsDelta
	if delta == "" {
		delta = extractSpokenDeltaText(f)
	}
	if delta == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.activeLiveTurnLocked()
	if !ok {
		return
	}
	buf := t.toolArgBufs[callID]
	if buf == nil {
		buf = &strings.Builder{}
		t.toolArgBufs[callID] = buf
	}
	if buf.Len()+len(delta) <= MaxToolArgsBytes {
		buf.WriteString(delta)
	}
}

func (p *Provider) handleToolCallAbort(f serverFrame) {
	callID := strings.TrimSpace(f.ToolCallID)
	p.mu.Lock()
	t, ok := p.activeLiveTurnLocked()
	if !ok {
		p.mu.Unlock()
		return
	}
	sid := t.sessionID
	ep := t.epoch
	turnID := t.turnID
	if callID != "" {
		delete(t.toolArgBufs, callID)
		delete(t.toolNames, callID)
	}
	p.mu.Unlock()

	p.emit(realtime.Event{
		Kind:       realtime.EventToolCallCancelled,
		SessionID:  sid,
		Epoch:      ep,
		TurnID:     turnID,
		ToolCallID: callID,
		ObservedAt: time.Now(),
	})
}

func (p *Provider) handleToolCallDone(ctx context.Context, f serverFrame) {
	callID := strings.TrimSpace(f.ToolCallID)
	if callID == "" {
		callID = p.nextEventID("tc")
	}

	p.mu.Lock()
	t, ok := p.activeLiveTurnLocked()
	if !ok {
		p.mu.Unlock()
		return
	}
	if _, dup := t.seenCalls[callID]; dup {
		p.mu.Unlock()
		return
	}
	if t.callsInTurn >= MaxToolCallsPerTurn {
		direct := p.directBackend
		p.mu.Unlock()
		p.sendToolResultAsync(ctx, direct, callID, `{"ok":false,"error":"tool_call_limit_exceeded"}`)
		return
	}
	t.seenCalls[callID] = struct{}{}
	t.callsInTurn++

	sid := t.sessionID
	ep := t.epoch
	turnID := t.turnID
	obsID := t.obsID
	dispRv := t.displayRev
	tgtRv := t.targetRev
	tileID := t.defaultTileID
	direct := p.directBackend

	toolName := ""
	var rawArgs string
	var argsErr error
	if f.Call != nil {
		toolName = strings.TrimSpace(f.Call.Name)
		if len(bytes.TrimSpace(f.Call.Arguments)) > 0 {
			rawArgs, argsErr = normalizeToolArguments(f.Call.Arguments)
		}
	}
	if toolName == "" {
		toolName = strings.TrimSpace(f.Name)
	}
	if toolName == "" {
		toolName = t.toolNames[callID]
	}
	if rawArgs == "" && argsErr == nil {
		if buf := t.toolArgBufs[callID]; buf != nil && buf.Len() > 0 {
			rawArgs = buf.String()
		}
	}
	delete(t.toolArgBufs, callID)
	delete(t.toolNames, callID)
	p.mu.Unlock()

	if errCode, errMsg := extractErrorInfo(f); errCode != "" || errMsg != "" {
		p.sendToolResultAsync(ctx, direct, callID, `{"ok":false,"error":"upstream_tool_error"}`)
		return
	}

	if toolName != AnnotateScreenToolName {
		p.sendToolResultAsync(ctx, direct, callID, `{"ok":false,"error":"disallowed_tool"}`)
		return
	}
	if argsErr != nil || strings.TrimSpace(rawArgs) == "" {
		p.sendToolResultAsync(ctx, direct, callID, `{"ok":false,"error":"invalid_annotations"}`)
		return
	}

	env, cmds, err := parseAnnotateToolArgs(rawArgs, sid, ep, turnID, obsID, dispRv, tgtRv, tileID)
	if err != nil {
		p.sendToolResultAsync(ctx, direct, callID, `{"ok":false,"error":"invalid_annotations"}`)
		return
	}
	if len(cmds) == 0 {
		p.sendToolResultAsync(ctx, direct, callID, `{"ok":false,"error":"empty_annotations"}`)
		return
	}

	ackCh := make(chan realtime.AnnotationApplyResult, 1)
	p.emit(realtime.Event{
		Kind:          realtime.EventAnnotationBatch,
		SessionID:     sid,
		Epoch:         ep,
		TurnID:        turnID,
		ToolCallID:    callID,
		ObservedAt:    time.Now(),
		AnnotationEnv: env,
		Annotations:   cmds,
		ApplyResultCh: ackCh,
	})

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		timer := time.NewTimer(p.opts.ToolAckTimeout)
		defer timer.Stop()
		content := `{"ok":true}`
		select {
		case res := <-ackCh:
			if res.Applied {
				content = fmt.Sprintf(`{"ok":true,"applied":%d}`, res.Count)
			} else {
				reason := strings.TrimSpace(res.ReasonCode)
				if reason == "" {
					reason = "overlay_apply_failed"
				}
				payload, _ := json.Marshal(map[string]any{"ok": false, "error": reason})
				content = string(payload)
			}
		case <-timer.C:
			// Fallback if caller did not wire ApplyResultCh (e.g. lightweight probe/test).
			content = fmt.Sprintf(`{"ok":true,"applied":%d}`, len(cmds))
		case <-ctx.Done():
			return
		}
		if wire, err := buildToolResultPayload(direct, callID, content); err == nil {
			_ = p.writeFrame(ctx, wire)
		}
	}()
}

func (p *Provider) sendToolResultAsync(ctx context.Context, direct bool, callID, content string) {
	if callID == "" {
		return
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		if wire, err := buildToolResultPayload(direct, callID, content); err == nil {
			_ = p.writeFrame(ctx, wire)
		}
	}()
}

func (p *Provider) handleServerError(f serverFrame) {
	code, msg := extractErrorInfo(f)
	reason := code
	if reason == "" {
		reason = "upstream_error"
	}
	lower := strings.ToLower(code + " " + msg)
	errVal := errors.New("minicpm: realtime upstream error")
	if strings.Contains(lower, "auth") || strings.Contains(lower, "token") || strings.Contains(lower, "unauthoriz") {
		errVal = errors.New("minicpm: provider unauthorized")
	} else if strings.Contains(lower, "rate") || strings.Contains(lower, "429") || strings.Contains(lower, "quota") {
		errVal = errors.New("minicpm: upstream rate limited (429)")
	}

	p.mu.Lock()
	if !p.connected {
		if p.handshakeErr == nil {
			p.handshakeErr = errVal
		}
		p.mu.Unlock()
		p.signalQueueDone()
		p.signalSessionCreated()
		return
	}
	sid := p.policy.SessionID()
	ep := p.policy.Epoch()
	turnID := ""
	if t, ok := p.activeLiveTurnLocked(); ok {
		ep = t.epoch
		turnID = t.turnID
	}
	if p.inFlight != nil {
		slot := p.inFlight
		p.inFlight = nil
		slot.resolve()
	}
	p.mu.Unlock()

	p.emit(realtime.Event{
		Kind:       realtime.EventError,
		SessionID:  sid,
		Epoch:      ep,
		TurnID:     turnID,
		ObservedAt: time.Now(),
		ReasonCode: reason,
		Err:        errVal,
	})
}

func (p *Provider) emit(ev realtime.Event) {
	p.emitMu.Lock()
	defer p.emitMu.Unlock()
	if p.eventsClosed {
		return
	}
	select {
	case p.events <- ev:
	default:
	}
}

func (p *Provider) closeEvents() {
	p.emitMu.Lock()
	defer p.emitMu.Unlock()
	if !p.eventsClosed {
		p.eventsClosed = true
		close(p.events)
	}
}

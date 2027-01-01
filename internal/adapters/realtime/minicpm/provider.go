package minicpm

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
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
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
)

var (
	_ realtime.Provider             = (*Provider)(nil)
	_ realtime.MuteHintProvider     = (*Provider)(nil)
	_ realtime.DuplexStreamProvider = (*Provider)(nil)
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

type obsMeta struct {
	obsID         string
	displayRev    uint64
	targetRev     uint64
	defaultTileID string
	encodedWidth  float64
	encodedHeight float64
}

type minicpmTurn struct {
	seq           uint64
	sessionID     string
	turnID        string
	epoch         uint64
	isDuplex      bool
	latestObs     *obsMeta
	sentInputs    map[string]*obsMeta
	flushed       bool
	awaitStart    bool
	lastSentObs   *obsMeta
	transcript    strings.Builder
	audioStreamed bool
	autoClockSent int
	callsInTurn   int
	seenCalls     map[string]struct{}
	toolArgBufs   map[string]*strings.Builder
	toolNames     map[string]string
	revoked       bool
	completed     bool
}

type inFlightUnit struct {
	inputID string
	turn    *minicpmTurn
	epoch   uint64
	doneCh  chan struct{}
	once    sync.Once
}

func (u *inFlightUnit) resolve() {
	u.once.Do(func() { close(u.doneCh) })
}

type sendJob struct {
	turn        *minicpmTurn
	epoch       uint64
	unit        framedUnit
	standalone  []byte // typed input carried by the first unit, ordered after any pending interrupt
	obs         *obsMeta
	resultCh    chan error // optional synchronous completion signal for SubmitTurn
	isInterrupt bool
}

const sendQueueSize = 32

// Provider implements realtime.Provider, realtime.MuteHintProvider, and realtime.DuplexStreamProvider
// over MiniCPM-o 5.5's full-duplex semantic-v5 WebSocket protocol.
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
	privacyPaused    bool
	cancelWrite      context.CancelFunc
	requireStart     bool
	lastInterrupt    uint64
	directBackend    bool
	audioOnly        bool
	policy           config.SessionPolicy
	budget           *control.SessionBudget
	conn             *websocket.Conn
	connCtx          context.Context
	connCancel       context.CancelFunc
	writeMu          sync.Mutex
	framer           *UnitFramer
	sessionCreatedCh chan struct{}
	sessionCreated   sync.Once
	sessionClosedCh  chan struct{}
	sessionClosed    sync.Once
	handshakeErr     error
	maxRevokedEpoch  uint64
	nextTurnSeq      uint64
	activeTurn       *minicpmTurn
	inFlight         *inFlightUnit
	sendQueue        chan sendJob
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
		sessionCreatedCh: make(chan struct{}),
		sessionClosedCh:  make(chan struct{}),
		sendQueue:        make(chan sendJob, sendQueueSize),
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
		SupportsContinuousAudioStream: true,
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

func buildRemoteAuthHeaders(rawKey []byte) (http.Header, error) {
	trimmed := bytes.TrimSpace(rawKey)
	if len(trimmed) == 0 {
		return nil, ErrInvalidCredentials
	}
	if bytes.ContainsAny(trimmed, "\r\n") {
		return nil, ErrInvalidCredentials
	}
	h := make(http.Header, 2)
	h.Set("Authorization", "Bearer "+string(trimmed))
	return h, nil
}

// Connect dials the verified MiniCPM-o 5.5 semantic-v5 WebSocket endpoint, sends session.init
// immediately (per official semantic-v5 handshake), and waits for session.created.
// Strict loopback/LAN credential isolation: NEVER reads or sends stored cloud API keys to local/LAN endpoints.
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
	model := strings.TrimSpace(policy.Model())
	if model == "" {
		model = DefaultModel
	}
	dialURL = buildDialURLWithModel(dialURL, model)

	// Strict loopback/LAN credential isolation (Astra P0 #1):
	// Local/LAN endpoints NEVER read or transmit SecretKeyMiniCPMAPIKey.
	keylessLocal := config.IsKeylessMiniCPMEndpoint(dialURL, policy.AllowLANPlaintextHTTP())
	hdr := make(http.Header, 2)
	if !keylessLocal {
		if p.opts.Secrets == nil {
			p.closeEvents()
			return ErrInvalidCredentials
		}
		rawKey, err := p.opts.Secrets.Get(config.SecretKeyMiniCPMAPIKey)
		if err != nil {
			p.closeEvents()
			return fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
		}
		authHdr, hErr := buildRemoteAuthHeaders(rawKey)
		config.ZeroBytes(rawKey)
		if hErr != nil {
			p.closeEvents()
			return hErr
		}
		hdr = authHdr
	}
	hdr.Set("X-MiniCPM-Model", model)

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
	audioOnly := isAudioOnlyURL(dialURL) || !policy.ScreenSharingAllowed()
	p.framer.SetAudioOnly(audioOnly)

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
	p.audioOnly = audioOnly
	p.wg.Add(2)
	p.mu.Unlock()

	go p.readLoop(connCtx, conn)
	go p.sendWorkerLoop(connCtx)

	hsCtx, hsCancel := context.WithTimeout(ctx, p.opts.HandshakeTimeout)
	defer hsCancel()

	// Official semantic-v5 handshake sends session.init immediately on open and waits for session.created
	// (optional legacy session.queued / session.queue_done frames are safely ignored in readLoop).
	inputMode := "omni"
	if audioOnly {
		inputMode = "audio"
	}
	initPayload, err := buildSessionInitPayload(
		model,
		effectiveInstructions(p.opts.Instructions, p.opts.LanguageDirective),
		inputMode,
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

// A mic mute only stops live capture. Explicit text and reply clock units
// remain usable in push-to-talk mode. A privacy pause stops all user input.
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
	if muted && p.activeTurn != nil && p.activeTurn.isDuplex {
		p.retireTurnLocked()
		p.drainSendQueueLocked(0, false)
	}
	return nil
}

func (p *Provider) SetPrivacyPaused(paused bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.privacyPaused = paused
	if paused {
		p.retireTurnLocked()
		p.drainSendQueueLocked(0, true)
	}
}

// Hold mu across invalidation and the framer reset. An already queued writer
// rechecks ownership under writeMu, and an active socket write is cancellable.
func (p *Provider) retireTurnLocked() {
	if t := p.activeTurn; t != nil {
		if !t.completed && len(t.sentInputs) > 0 {
			p.requireStart = true
		}
		t.revoked = true
		p.activeTurn = nil
	}
	if p.cancelWrite != nil {
		p.cancelWrite()
	}
	if p.inFlight != nil {
		p.inFlight.resolve()
		p.inFlight = nil
	}
	clear(p.unitIdxToInputID)
	p.framer.ClearAll()
}

// RevokeEpochSync is called synchronously by the stop hooks, then again
// asynchronously by CancelTurn. Never discard a newer turn on the second call.
func (p *Provider) RevokeEpochSync(revokedEpoch, newEpoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if newEpoch > 0 {
		revokedEpoch = max(revokedEpoch, newEpoch-1)
	}
	if revokedEpoch <= p.maxRevokedEpoch {
		return
	}
	p.maxRevokedEpoch = revokedEpoch
	if p.activeTurn == nil || p.activeTurn.epoch <= revokedEpoch {
		p.retireTurnLocked()
	}
	p.drainSendQueueLocked(revokedEpoch, false)
}

func (p *Provider) ClearPendingAudio() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if t := p.activeTurn; t != nil && t.isDuplex {
		p.retireTurnLocked()
		p.drainSendQueueLocked(0, false)
	}
}

func (p *Provider) drainSendQueueLocked(maxRevokedEpoch uint64, dropAll bool) {
	// Keep only jobs strictly newer than maxRevokedEpoch (when !dropAll) so concurrent newEpoch frames survive!
	var keep []sendJob
	for {
		select {
		case job := <-p.sendQueue:
			if dropAll || job.epoch <= maxRevokedEpoch || (job.turn != nil && job.turn.revoked) {
				if job.resultCh != nil {
					select {
					case job.resultCh <- ErrEpochRevoked:
					default:
					}
				}
				continue
			}
			keep = append(keep, job)
		default:
			for _, k := range keep {
				select {
				case p.sendQueue <- k:
				default:
					if k.resultCh != nil {
						select {
						case k.resultCh <- ErrEpochRevoked:
						default:
						}
					}
				}
			}
			return
		}
	}
}

func snapshotObsMeta(obs *domain.ObservationSnapshot) *obsMeta {
	if obs == nil {
		return nil
	}
	m := &obsMeta{
		obsID:         obs.ObservationID,
		displayRev:    obs.DisplayRevision,
		targetRev:     obs.TargetRevision,
		encodedWidth:  obs.Layout.EncodedSize.Width,
		encodedHeight: obs.Layout.EncodedSize.Height,
	}
	if len(obs.Layout.Tiles) > 0 {
		m.defaultTileID = obs.Layout.Tiles[0].DisplayID
	}
	return m
}

func (p *Provider) ensureDuplexTurnLocked(epoch uint64, turnID string) (*minicpmTurn, error) {
	t := p.activeTurn
	if t != nil && !t.revoked && !t.completed {
		if !t.isDuplex {
			return nil, errors.New("minicpm: non-duplex turn currently in progress")
		}
		if t.epoch == epoch && (turnID == "" || t.turnID == turnID) {
			return t, nil
		}
	}
	p.retireTurnLocked()
	p.nextTurnSeq++
	if turnID == "" {
		turnID = fmt.Sprintf("duplex-%d", p.nextTurnSeq)
	}
	t = &minicpmTurn{
		seq:         p.nextTurnSeq,
		sentInputs:  make(map[string]*obsMeta),
		awaitStart:  p.requireStart,
		sessionID:   p.policy.SessionID(),
		turnID:      turnID,
		epoch:       epoch,
		isDuplex:    true,
		seenCalls:   make(map[string]struct{}),
		toolArgBufs: make(map[string]*strings.Builder),
		toolNames:   make(map[string]string),
	}
	p.activeTurn = t
	return t, nil
}

func (p *Provider) enqueueSendJob(job sendJob, dropOldestOnFull bool) bool {
	select {
	case p.sendQueue <- job:
		return true
	default:
		if !dropOldestOnFull {
			return false
		}
		select {
		case old := <-p.sendQueue:
			if old.resultCh != nil {
				select {
				case old.resultCh <- ErrEpochRevoked:
				default:
				}
			}
		default:
		}
		select {
		case p.sendQueue <- job:
			return true
		default:
			return false
		}
	}
}

func (p *Provider) sendWorkerLoop(ctx context.Context) {
	defer p.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-p.sendQueue:
			err := p.executeSendJob(ctx, job)
			if job.resultCh != nil {
				select {
				case job.resultCh <- err:
				default:
				}
			} else if err != nil && !errors.Is(err, ErrEpochRevoked) && !errors.Is(err, ErrProviderClosed) && !errors.Is(err, context.Canceled) {
				// Surface async streaming unit write/ACK failure so TutorEngine clears activeTurnID cleanly.
				p.mu.Lock()
				sid := p.policy.SessionID()
				turnID := ""
				if job.turn != nil {
					turnID = job.turn.turnID
				}
				p.mu.Unlock()
				p.emit(realtime.Event{
					Kind:       realtime.EventError,
					SessionID:  sid,
					Epoch:      job.epoch,
					TurnID:     turnID,
					ObservedAt: time.Now(),
					ReasonCode: "unit_send_failed",
					Err:        err,
				})
			}
		}
	}
}

func (p *Provider) executeSendJob(ctx context.Context, job sendJob) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if !p.connected {
		p.mu.Unlock()
		return ErrNotConnected
	}
	if !job.isInterrupt {
		if !p.canSendLocked(job.turn) {
			p.mu.Unlock()
			return ErrEpochRevoked
		}
	}
	direct := p.directBackend
	sendMeta := job.obs != nil && job.obs.obsID != "" && job.turn != nil && job.turn.lastSentObs != job.obs && job.turn.isDuplex
	slot := &inFlightUnit{
		inputID: job.unit.InputID,
		turn:    job.turn,
		epoch:   job.epoch,
		doneCh:  make(chan struct{}),
	}
	if !job.isInterrupt {
		p.inFlight = slot
	}
	p.mu.Unlock()

	if len(job.standalone) > 0 {
		if err := p.writeTurnFrame(ctx, job.standalone, job.turn, "", nil, false); err != nil {
			p.clearInFlight(slot)
			return err
		}
	}
	if sendMeta {
		meta := fmt.Sprintf("[Screen observation_id=%s", job.obs.obsID)
		if job.obs.encodedWidth > 0 && job.obs.encodedHeight > 0 {
			meta += fmt.Sprintf(" size=%.0fx%.0f", job.obs.encodedWidth, job.obs.encodedHeight)
		}
		if job.obs.defaultTileID != "" {
			meta += fmt.Sprintf(" tile_id=%s", job.obs.defaultTileID)
		}
		meta += "]"
		if wire, err := buildStandaloneEventPayload(direct, p.nextEventID("obs"), meta); err == nil {
			if err := p.writeTurnFrame(ctx, wire, job.turn, "", nil, false); err != nil {
				p.clearInFlight(slot)
				return err
			}
		}
	}

	payload, err := buildInputAppendPayload(job.unit)
	if err != nil {
		if !job.isInterrupt {
			p.clearInFlight(slot)
		}
		return err
	}
	if job.isInterrupt {
		return p.writeInterrupt(ctx, payload, job.epoch)
	}
	if err := p.writeTurnFrame(ctx, payload, job.turn, job.unit.InputID, job.obs, job.unit.isEmptyClock()); err != nil {
		p.clearInFlight(slot)
		return err
	}

	ackCtx, cancel := context.WithTimeout(ctx, p.opts.UnitAckTimeout)
	defer cancel()
	select {
	case <-slot.doneCh:
		p.mu.Lock()
		closed := p.closed
		revoked := job.epoch <= p.maxRevokedEpoch || (job.turn != nil && job.turn.revoked)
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
		return fmt.Errorf("%w: %s", ErrUnitAckTimeout, job.unit.InputID)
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

// A 20 ms chunk can carry the only observation for a 1 s unit. Keep the
// metadata and pixels together until the unit (including a padded tail) ships.
func (p *Provider) StreamDuplexAudio(ctx context.Context, epoch uint64, turnID string, pcm16 []byte, obs *domain.ObservationSnapshot) error {
	return p.frameDuplex(ctx, epoch, turnID, pcm16, obs, false)
}

func (p *Provider) FlushDuplexAudio(ctx context.Context, epoch uint64, turnID string, obs *domain.ObservationSnapshot) error {
	return p.frameDuplex(ctx, epoch, turnID, nil, obs, true)
}

func (p *Provider) frameDuplex(ctx context.Context, epoch uint64, turnID string, pcm16 []byte, obs *domain.ObservationSnapshot, flush bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed {
		return ErrProviderClosed
	}
	if !p.connected {
		return ErrNotConnected
	}
	if p.muted || p.privacyPaused || epoch == 0 || epoch <= p.maxRevokedEpoch {
		return ErrEpochRevoked
	}
	t, err := p.ensureDuplexTurnLocked(epoch, turnID)
	if err != nil {
		return err
	}
	if !p.audioOnly && obs != nil && len(obs.EncodedJPEG) > 0 {
		if base64.StdEncoding.EncodedLen(len(obs.EncodedJPEG)) > MaxImageBase64Bytes {
			return ErrImageTooLarge
		}
		p.framer.SetLatestJPEG(obs.EncodedJPEG)
		t.latestObs = snapshotObsMeta(obs)
	}
	t.flushed = flush
	var units []framedUnit
	if flush {
		if tail := p.framer.Flush(nil, false); tail != nil {
			units = append(units, *tail)
		}
		if len(units) == 0 && p.inFlight == nil && len(p.sendQueue) == 0 && len(t.sentInputs) > 0 {
			p.clockLocked(t)
		}
	} else {
		units = p.framer.PushPCM16(pcm16, nil)
	}
	for _, u := range units {
		p.enqueueSendJob(sendJob{turn: t, epoch: epoch, unit: u, obs: t.latestObs}, true)
	}
	return nil
}

// SubmitTurn transmits screen observation context, typed text (via input.standalone_event),
// and/or 16 kHz PCM16 audio framed into exact 1.0-second float32 LE input.append units
// serialized cleanly through the single outbound worker queue.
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
	if p.privacyPaused || in.Epoch == 0 || in.Epoch <= p.maxRevokedEpoch || (p.muted && len(in.AudioPCM16) > 0) {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
	if err := ctx.Err(); err != nil {
		p.mu.Unlock()
		return err
	}
	p.retireTurnLocked()
	p.nextTurnSeq++
	t := &minicpmTurn{
		seq:         p.nextTurnSeq,
		sentInputs:  make(map[string]*obsMeta),
		awaitStart:  p.requireStart,
		sessionID:   p.policy.SessionID(),
		turnID:      in.TurnID,
		epoch:       in.Epoch,
		isDuplex:    false,
		seenCalls:   make(map[string]struct{}),
		toolArgBufs: make(map[string]*strings.Builder),
		toolNames:   make(map[string]string),
	}
	var meta *obsMeta
	if !p.audioOnly && in.Observation != nil && len(in.Observation.EncodedJPEG) > 0 {
		meta = snapshotObsMeta(in.Observation)
		t.latestObs = meta
	}
	p.activeTurn = t
	direct := p.directBackend
	audioOnly := p.audioOnly
	p.mu.Unlock()

	var frameJPEG []byte
	if !audioOnly && in.Observation != nil && len(in.Observation.EncodedJPEG) > 0 {
		frameJPEG = in.Observation.EncodedJPEG
		if base64.StdEncoding.EncodedLen(len(frameJPEG)) > MaxImageBase64Bytes {
			return ErrImageTooLarge
		}
	}

	// 1. Optional observation metadata & typed text via standalone_event.
	// Write this event on the same FIFO as force_listen. Otherwise a new
	// question can arrive in the previous turn's interrupt frame.
	var standalone []byte
	trimmedText := strings.TrimSpace(in.Text)
	if trimmedText != "" || (meta != nil && meta.obsID != "") {
		msg := trimmedText
		if meta != nil && meta.obsID != "" {
			prefix := fmt.Sprintf("[Screen observation_id=%s", meta.obsID)
			if meta.encodedWidth > 0 && meta.encodedHeight > 0 {
				prefix += fmt.Sprintf(" size=%.0fx%.0f", meta.encodedWidth, meta.encodedHeight)
			}
			if meta.defaultTileID != "" {
				prefix += fmt.Sprintf(" tile_id=%s", meta.defaultTileID)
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
			standalone = payload
		}
	}

	// 2. Frame 16 kHz PCM16 audio into exact 1.0s float32 LE units.
	p.mu.Lock()
	if !p.canSendLocked(t) {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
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
		if clockUnit := p.framer.Flush(frameJPEG, true); clockUnit != nil {
			units = append(units, *clockUnit)
		}
	}

	p.mu.Unlock()

	// 3. Dispatch units synchronously through the single serialized send worker (zero ACK crosstalk!).
	for i, u := range units {
		p.mu.Lock()
		if !p.canSendLocked(t) {
			p.mu.Unlock()
			return ErrEpochRevoked
		}
		t.flushed = i == len(units)-1
		resCh := make(chan error, 1)
		if !p.enqueueSendJob(sendJob{
			turn:       t,
			epoch:      in.Epoch,
			unit:       u,
			obs:        meta,
			standalone: standalone,
			resultCh:   resCh,
		}, false) {
			p.mu.Unlock()
			return ErrUnitAckTimeout
		}
		standalone = nil
		p.mu.Unlock()
		select {
		case err := <-resCh:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			// A cancelled caller must not leave a typed event queued behind
			// an interrupt, even when the connection itself remains live.
			p.mu.Lock()
			if p.activeTurn == t {
				p.retireTurnLocked()
			}
			p.mu.Unlock()
			return ctx.Err()
		}
	}
	return nil
}

// CancelTurn synchronously revokes prevEpoch (preserving any frames already queued for newEpoch),
// wipes buffered PCM & cached screenshots, and sends a privacy-safe force_listen: true interrupt
// unit (NEVER carrying cached desktop pixels) when connected and unmuted.
func (p *Provider) CancelTurn(_ context.Context, prevEpoch, newEpoch uint64) error {
	p.RevokeEpochSync(prevEpoch, newEpoch)

	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.connected || p.closed || p.muted || p.privacyPaused || newEpoch <= p.maxRevokedEpoch || newEpoch <= p.lastInterrupt {
		return nil
	}
	p.lastInterrupt = newEpoch
	p.enqueueSendJob(sendJob{epoch: newEpoch, unit: p.framer.EmitPrivacySafeInterruptUnit(), isInterrupt: true}, true)
	return nil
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
	p.retireTurnLocked()
	p.drainSendQueueLocked(0, true)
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

func (p *Provider) canSendLocked(t *minicpmTurn) bool {
	return !p.closed && p.connected && !p.privacyPaused && t != nil && t == p.activeTurn &&
		!t.revoked && !t.completed && t.epoch > p.maxRevokedEpoch && !(p.muted && t.isDuplex)
}

// Only silence with no desktop pixels may finish an already-started write.
// Real audio, images, typed events and metadata remain cancellable.
func (u framedUnit) isEmptyClock() bool {
	return u.AudioBase64 == silenceFloat32Base64() && (len(u.VideoFrames) == 0 ||
		(len(u.VideoFrames) == 1 && u.VideoFrames[0] == VideoSlotPlaceholderJPEGBase64()))
}

// Serialize first, then check turn ownership immediately before writing. Do
// not hold the state mutex over a potentially blocked network operation.
func (p *Provider) writeTurnFrame(ctx context.Context, payload []byte, t *minicpmTurn, inputID string, obs *obsMeta, emptyClock bool) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	p.mu.Lock()
	if !p.canSendLocked(t) {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
	if inputID != "" {
		t.sentInputs[inputID] = obs
		t.lastSentObs = obs
	}
	wCtx, cancel := context.WithTimeout(ctx, p.opts.WriteTimeout)
	// Cancelling an active coder/websocket Write closes the connection. A
	// synthetic clock may finish under its original deadline during barge-in.
	// The ownership check above still drops every stale queued frame.
	if !emptyClock {
		p.cancelWrite = cancel
	}
	conn := p.conn
	p.mu.Unlock()
	err := conn.Write(wCtx, websocket.MessageText, payload)
	cancel()
	p.mu.Lock()
	p.cancelWrite = nil
	p.mu.Unlock()
	return err
}

func (p *Provider) writeInterrupt(ctx context.Context, payload []byte, epoch uint64) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	p.mu.Lock()
	stale := p.closed || p.privacyPaused || p.muted || epoch <= p.maxRevokedEpoch ||
		(p.activeTurn != nil && p.activeTurn.epoch >= epoch && len(p.activeTurn.sentInputs) > 0)
	p.mu.Unlock()
	if stale {
		return ErrEpochRevoked
	}
	return p.writeLocked(ctx, payload)
}

func (p *Provider) writeFrame(ctx context.Context, payload []byte) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.writeLocked(ctx, payload)
}

func (p *Provider) writeLocked(ctx context.Context, payload []byte) error {
	p.mu.Lock()
	conn := p.conn
	p.mu.Unlock()
	if conn == nil {
		return ErrNotConnected
	}
	wCtx, cancel := context.WithTimeout(ctx, p.opts.WriteTimeout)
	defer cancel()
	return conn.Write(wCtx, websocket.MessageText, payload)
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
	case "session.queued", "session.queue_update", "session.queue_done":
		// Optional legacy gateway queueing frames; session.init is already sent immediately on open.
		return

	case "session.created":
		p.mu.Lock()
		if !p.connected && p.handshakeErr == nil {
			p.handshakeErr = config.VerifyMiniCPMSessionModel(p.policy.Model(), data)
		}
		p.mu.Unlock()
		p.signalSessionCreated()
		return

	case "session.closed":
		p.signalSessionClosed()
		return

	case "response.unit.started":
		p.mu.Lock()
		id := strings.TrimSpace(f.InputID)
		if slot := p.inFlight; slot != nil && slot.turn == p.activeTurn && slot.inputID == id {
			if f.UnitIndex != nil {
				p.unitIdxToInputID[*f.UnitIndex] = id
			}
			p.requireStart = false
			slot.turn.awaitStart = false
		}
		p.mu.Unlock()
		return

	case "response.unit.committed":
		p.handleUnitCommitted(f)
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
		return

	case "error":
		p.handleServerError(f)
		return
	}
}

// A late commit for an interrupt or a previous input must never release
// the current slot. Keep index bindings for delayed deltas until turn retirement.
func (p *Provider) handleUnitCommitted(f serverFrame) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slot := p.inFlight
	if slot == nil || slot.turn != p.activeTurn {
		return
	}
	id, valid := p.frameInputLocked(f)
	if !valid || (id != "" && id != slot.inputID) || (id == "" && slot.turn.awaitStart) {
		return
	}
	if id != "" {
		slot.turn.awaitStart = false
		p.requireStart = false
	}
	p.inFlight = nil
	slot.resolve()
	if len(p.sendQueue) == 0 && slot.turn.flushed && p.canSendLocked(slot.turn) {
		p.clockLocked(slot.turn)
	}
}

// Clock only after the user has finished speaking. An empty queue is
// normal between 20 ms microphone frames, not a signal to insert silence.
func (p *Provider) clockLocked(t *minicpmTurn) {
	if t.autoClockSent >= maxAutoClockUnitsPerTurn {
		t.completed = true
		p.emit(realtime.Event{Kind: realtime.EventError, SessionID: t.sessionID, Epoch: t.epoch, TurnID: t.turnID,
			ObservedAt: time.Now(), ReasonCode: "clock_limit", Err: errors.New("minicpm: missing turn_eos after final clock unit")})
		return
	}
	t.autoClockSent++
	p.enqueueSendJob(sendJob{turn: t, epoch: t.epoch, unit: p.framer.EmitSilenceClockUnit(), obs: t.latestObs}, false)
}

// An unknown index is not an anonymous frame. Never use the current
// input as a fallback for an unrecognized or contradictory identifier.
func (p *Provider) frameInputLocked(f serverFrame) (string, bool) {
	id := strings.TrimSpace(f.InputID)
	if f.UnitIndex == nil {
		return id, true
	}
	mapped := p.unitIdxToInputID[*f.UnitIndex]
	if id == "" {
		return mapped, mapped != ""
	}
	return id, mapped == "" || mapped == id
}

// Attribute each response before it can change transcript, playback, tools,
// or completion. Untagged frames after an interruption need a fresh start.
func (p *Provider) responseTurnLocked(f serverFrame) (*minicpmTurn, bool) {
	t, ok := p.activeLiveTurnLocked()
	if !ok || len(t.sentInputs) == 0 {
		return nil, false
	}
	id, valid := p.frameInputLocked(f)
	if !valid {
		return nil, false
	}
	if id == "" {
		return t, !t.awaitStart
	}
	_, match := t.sentInputs[id]
	return t, match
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
	t, ok := p.responseTurnLocked(f)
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
	t, ok := p.responseTurnLocked(f)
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
	t, ok := p.responseTurnLocked(f)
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
	t, ok := p.responseTurnLocked(f)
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
	t, ok := p.responseTurnLocked(f)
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
	t, ok := p.responseTurnLocked(f)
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
	// A delayed annotation can refer to an earlier unit in this same turn.
	meta := t.lastSentObs
	if id, _ := p.frameInputLocked(f); id != "" {
		meta = t.sentInputs[id]
	}
	var obsID, tileID string
	var dispRv, tgtRv uint64
	if meta != nil {
		obsID, dispRv, tgtRv, tileID = meta.obsID, meta.displayRev, meta.targetRev, meta.defaultTileID
	}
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
			content = `{"ok":false,"error":"apply_timeout"}`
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
		p.signalSessionCreated()
		return
	}
	if f.InputID != "" || f.UnitIndex != nil {
		if _, ok := p.responseTurnLocked(f); !ok {
			p.mu.Unlock()
			return
		}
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

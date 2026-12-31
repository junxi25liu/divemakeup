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
	obsID         string
	displayRev    uint64
	targetRev     uint64
	defaultTileID string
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
	obs         *obsMeta
	resultCh    chan error // optional synchronous completion signal for SubmitTurn
	autoClock   bool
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

// SendMuteHint records microphone mute state; muting immediately wipes buffered PCM & cached JPEG
// and pauses any outbound streaming units (fail-closed privacy/sleep boundary).
func (p *Provider) SendMuteHint(_ context.Context, muted bool) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if !p.connected {
		p.mu.Unlock()
		return ErrNotConnected
	}
	p.muted = muted
	p.mu.Unlock()
	if muted {
		p.framer.ClearAll()
		p.drainSendQueueLockedOrSafe(0, true)
	}
	return nil
}

// RevokeEpochSync synchronously revokes all turns, queued audio/vision units, in-flight ACKs,
// and cached screenshots at or below revokedEpoch without blocking (implements TutorEngine's syncEpochRevoker).
func (p *Provider) RevokeEpochSync(revokedEpoch, newEpoch uint64) {
	p.mu.Lock()
	if revokedEpoch > p.maxRevokedEpoch {
		p.maxRevokedEpoch = revokedEpoch
	}
	if newEpoch > 0 && newEpoch-1 > p.maxRevokedEpoch {
		p.maxRevokedEpoch = newEpoch - 1
	}
	watermark := p.maxRevokedEpoch
	if p.activeTurn != nil && p.activeTurn.epoch <= watermark {
		p.activeTurn.revoked = true
		p.activeTurn = nil
	}
	if p.inFlight != nil && p.inFlight.epoch <= watermark {
		p.inFlight.resolve()
		p.inFlight = nil
	}
	p.mu.Unlock()

	p.framer.ClearAll()
	p.drainSendQueueLockedOrSafe(watermark, false)
}

// ClearPendingAudio discards any unsent sub-second PCM buffered in UnitFramer (e.g. short noise abort).
func (p *Provider) ClearPendingAudio() {
	p.framer.ClearPendingAudio()
}

func (p *Provider) drainSendQueueLockedOrSafe(maxRevokedEpoch uint64, dropAll bool) {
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
		t.revoked = true
	}
	p.nextTurnSeq++
	if turnID == "" {
		turnID = fmt.Sprintf("duplex-%d", p.nextTurnSeq)
	}
	t = &minicpmTurn{
		seq:         p.nextTurnSeq,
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
		if p.muted {
			p.mu.Unlock()
			return nil
		}
		if job.epoch <= p.maxRevokedEpoch || (job.turn != nil && (job.turn.revoked || job.turn.completed)) {
			p.mu.Unlock()
			return ErrEpochRevoked
		}
	}
	direct := p.directBackend
	// Bind observation provenance to the live turn strictly when this unit is actually transmitted!
	if job.obs != nil && job.turn != nil && !job.turn.revoked {
		job.turn.obsID = job.obs.obsID
		job.turn.displayRev = job.obs.displayRev
		job.turn.targetRev = job.obs.targetRev
		job.turn.defaultTileID = job.obs.defaultTileID
	}
	slot := &inFlightUnit{
		inputID: job.unit.InputID,
		epoch:   job.epoch,
		doneCh:  make(chan struct{}),
	}
	if !job.isInterrupt {
		p.inFlight = slot
	}
	p.mu.Unlock()

	if job.obs != nil && job.obs.obsID != "" && !job.isInterrupt {
		meta := fmt.Sprintf("[Screen observation_id=%s", job.obs.obsID)
		if job.obs.encodedWidth > 0 && job.obs.encodedHeight > 0 {
			meta += fmt.Sprintf(" size=%.0fx%.0f", job.obs.encodedWidth, job.obs.encodedHeight)
		}
		if job.obs.defaultTileID != "" {
			meta += fmt.Sprintf(" tile_id=%s", job.obs.defaultTileID)
		}
		meta += "]"
		if wire, err := buildStandaloneEventPayload(direct, p.nextEventID("obs"), meta); err == nil {
			_ = p.writeFrame(ctx, wire)
		}
	}

	payload, err := buildInputAppendPayload(job.unit)
	if err != nil {
		if !job.isInterrupt {
			p.clearInFlight(slot)
		}
		return err
	}
	if err := p.writeFrame(ctx, payload); err != nil {
		if !job.isInterrupt {
			p.clearInFlight(slot)
		}
		return err
	}
	if job.isInterrupt {
		return nil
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

// StreamDuplexAudio pushes a live microphone PCM16LE chunk (16 kHz mono) and optional fresh
// privacy-filtered screen observation directly into the 1-second UnitFramer without waiting for
// end-of-utterance, enabling true full-duplex listen-while-seeing-and-answering.
func (p *Provider) StreamDuplexAudio(_ context.Context, epoch uint64, turnID string, pcm16 []byte, obs *domain.ObservationSnapshot) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if !p.connected {
		p.mu.Unlock()
		return ErrNotConnected
	}
	if p.muted {
		p.mu.Unlock()
		return nil
	}
	if epoch == 0 || epoch <= p.maxRevokedEpoch {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
	t, err := p.ensureDuplexTurnLocked(epoch, turnID)
	if err != nil {
		p.mu.Unlock()
		return err
	}
	audioOnly := p.audioOnly
	p.mu.Unlock()

	var frameJPEG []byte
	var meta *obsMeta
	if !audioOnly && obs != nil && len(obs.EncodedJPEG) > 0 {
		frameJPEG = obs.EncodedJPEG
		p.framer.SetLatestJPEG(frameJPEG)
		meta = snapshotObsMeta(obs)
	}

	units := p.framer.PushPCM16(pcm16, frameJPEG)
	for i, u := range units {
		var jobObs *obsMeta
		if i == 0 {
			jobObs = meta
		}
		p.enqueueSendJob(sendJob{
			turn:  t,
			epoch: epoch,
			unit:  u,
			obs:   jobObs,
		}, true)
	}
	return nil
}

// FlushDuplexAudio zero-pads and ships any trailing sub-second audio buffered in UnitFramer
// (e.g. when the user pauses speaking) without re-sending already-streamed 1s units.
func (p *Provider) FlushDuplexAudio(_ context.Context, epoch uint64, turnID string, obs *domain.ObservationSnapshot) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProviderClosed
	}
	if !p.connected {
		p.mu.Unlock()
		return ErrNotConnected
	}
	if p.muted {
		p.mu.Unlock()
		return nil
	}
	if epoch == 0 || epoch <= p.maxRevokedEpoch {
		p.mu.Unlock()
		return ErrEpochRevoked
	}
	t, err := p.ensureDuplexTurnLocked(epoch, turnID)
	if err != nil {
		p.mu.Unlock()
		return err
	}
	audioOnly := p.audioOnly
	p.mu.Unlock()

	var frameJPEG []byte
	var meta *obsMeta
	if !audioOnly && obs != nil && len(obs.EncodedJPEG) > 0 {
		frameJPEG = obs.EncodedJPEG
		p.framer.SetLatestJPEG(frameJPEG)
		meta = snapshotObsMeta(obs)
	}
	if tail := p.framer.Flush(frameJPEG, false); tail != nil {
		p.enqueueSendJob(sendJob{
			turn:  t,
			epoch: epoch,
			unit:  *tail,
			obs:   meta,
		}, true)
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
		isDuplex:    false,
		seenCalls:   make(map[string]struct{}),
		toolArgBufs: make(map[string]*strings.Builder),
		toolNames:   make(map[string]string),
	}
	meta := snapshotObsMeta(in.Observation)
	if meta != nil {
		t.obsID = meta.obsID
		t.displayRev = meta.displayRev
		t.targetRev = meta.targetRev
		t.defaultTileID = meta.defaultTileID
	}
	if p.activeTurn != nil {
		p.activeTurn.revoked = true
	}
	p.activeTurn = t
	direct := p.directBackend
	audioOnly := p.audioOnly
	p.mu.Unlock()

	var frameJPEG []byte
	if !audioOnly && in.Observation != nil && len(in.Observation.EncodedJPEG) > 0 {
		frameJPEG = in.Observation.EncodedJPEG
		p.framer.SetLatestJPEG(frameJPEG)
	}

	// 1. Optional observation metadata & typed text via standalone_event.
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
			if err := p.writeFrame(ctx, payload); err != nil {
				return err
			}
		}
	}

	// 2. Frame 16 kHz PCM16 audio into exact 1.0s float32 LE units.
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

	// 3. Dispatch units synchronously through the single serialized send worker (zero ACK crosstalk!).
	for _, u := range units {
		resCh := make(chan error, 1)
		if !p.enqueueSendJob(sendJob{
			turn:     t,
			epoch:    in.Epoch,
			unit:     u,
			resultCh: resCh,
		}, false) {
			return ErrUnitAckTimeout
		}
		select {
		case err := <-resCh:
			if err != nil {
				return err
			}
		case <-ctx.Done():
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
	connected := p.connected && !p.closed && !p.muted
	p.mu.Unlock()
	if !connected {
		return nil
	}

	interruptUnit := p.framer.EmitPrivacySafeInterruptUnit()
	p.enqueueSendJob(sendJob{
		epoch:       newEpoch,
		unit:        interruptUnit,
		isInterrupt: true,
	}, true)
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

	p.framer.ClearAll()
	p.drainSendQueueLockedOrSafe(0, true)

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

func (p *Provider) handleUnitCommitted(f serverFrame) {
	p.mu.Lock()
	inID := strings.TrimSpace(f.InputID)
	if inID == "" && f.UnitIndex != nil {
		inID = p.unitIdxToInputID[*f.UnitIndex]
		delete(p.unitIdxToInputID, *f.UnitIndex)
	}
	var resolvedSlot *inFlightUnit
	if p.inFlight != nil && (inID == "" || p.inFlight.inputID == inID) {
		resolvedSlot = p.inFlight
		p.inFlight = nil
	}

	// Cross-unit clocking (Astra P1 #5): if a live turn is still generating (not yet turn_eos),
	// no newer audio unit is queued, and the session is unmuted/active, schedule a bounded 1s
	// zero-silence continuation unit so multi-unit responses never stall after slot_eos/listen.
	var clockTurn *minicpmTurn
	var clockEpoch uint64
	if resolvedSlot != nil && !p.closed && p.connected && !p.muted && len(p.sendQueue) == 0 {
		if t, ok := p.activeLiveTurnLocked(); ok && t.autoClockSent < maxAutoClockUnitsPerTurn {
			t.autoClockSent++
			clockTurn = t
			clockEpoch = t.epoch
		}
	}
	p.mu.Unlock()

	if resolvedSlot != nil {
		resolvedSlot.resolve()
	}
	if clockTurn != nil {
		u := p.framer.EmitSilenceClockUnit()
		p.enqueueSendJob(sendJob{
			turn:      clockTurn,
			epoch:     clockEpoch,
			unit:      u,
			autoClock: true,
		}, false)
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

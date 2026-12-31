package ui

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/decision"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
	"github.com/web-casa/divemakeup/internal/media"
	"github.com/web-casa/divemakeup/internal/media/speech"
	"github.com/web-casa/divemakeup/internal/platform/observe"
	"github.com/web-casa/divemakeup/internal/ports"
	"github.com/web-casa/divemakeup/internal/privacy"
)

var (
	// ErrReauthInProgress rejects concurrent session starts or config saves while a session
	// transition (start or sensitive-settings reauthorization teardown) is in progress (Pi P1-2, P1-3).
	ErrReauthInProgress = errors.New("session: lifecycle transition or reauthorization in progress")

	// ErrPTTLeaseConflict reports a second PTT source attempting capture while another source owns the lease.
	ErrPTTLeaseConflict = errors.New("session: another push-to-talk source currently holds the mic lease")

	// ErrSessionNotActive reports an attempt to record or submit a turn with no active session.
	ErrSessionNotActive = errors.New("session: no active tutor session")

	// ErrPTTBlockedSafety reports a PTT start or commit blocked fail-closed by permissions, timeout, safety pause, or budget.
	ErrPTTBlockedSafety = errors.New("session: push-to-talk blocked by safety, timeout, permission, or budget gate")
)

// DetailedObserver captures physical frames while reporting OS exclusion and self-pollution state
// to drive ExclusionHealthMachine cleanly across both production and marker-probe modes (Pi P0-1).
type DetailedObserver interface {
	CaptureDetailed(ctx context.Context, req ports.CaptureRequest) (observe.CaptureOutcome, error)
	DisplayRevision() uint64
	Close() error
}

// PermissionInspector queries M1-only permissions (Screen Recording + optional Mic) without MyGo coupling.
type PermissionInspector interface {
	CheckAll() (control.PermissionSnapshot, error)
}

// SessionCoreCallbacks bridges pure-Go SessionCore state transitions onto UI dispatchers or tests.
type SessionCoreCallbacks struct {
	OnIssue                        func(iss control.Issue)
	OnIssueCleared                 func()
	OnPhaseChanged                 func(phase control.SessionPhase, epoch uint64)
	OnPTTChanged                   func(active bool, source PTTSource)
	OnTranscriptDelta              func(epoch uint64, turnID, text string)
	OnTranscriptDone               func(epoch uint64, turnID, text string)
	OnTurnComplete                 func(epoch uint64, turnID string)
	OnUserTranscript               func(epoch uint64, turnID, text string)
	OnUserPartialTranscript        func(epoch uint64, turnID, text string)
	OnDegradedNotice               func(notice tutor.DegradedNotice)
	OnShortUtterance               func(transcript string)
	OnEmptyUtterance               func()
	OnSandboxVerified              func(res tutor.SandboxResult)
	OnAIConsentRequired            func(missing []ThirdPartyAIProviderInfo)
	OnPrepareLiveCaptureProtection func(active bool) bool
	OnAudioDuck                    func(ducked bool, gain float32)
	OnHonestActionNotice           func(notice string)
	OnVoiceRetryAvailable          func(available bool)
	OnLocalSTTInFlight             func(inFlight bool)
	OnPTTAudioCommitted            func(source PTTSource)
	OnHandsFreeAutoPaused          func()
}

// SessionCoreOptions configures the pure-Go, zero-MyGo M1 Tutor session orchestrator.
type SessionCoreOptions struct {
	ConfigStore       *config.Store
	OnboardingStore   *config.OnboardingStore
	Secrets           config.SecretStore
	Observer          DetailedObserver
	Mic               MicCaptureHandle
	Audio             tutor.AudioSink
	PlaybackClock     *media.PlaybackClock
	PlaybackRef       *media.PlaybackReference
	Permissions       PermissionInspector
	ProviderBuilder   ProviderBuilder
	OverlayManager    *OverlayManager
	Epochs            *domain.EpochController
	State             *control.StateMachine
	ExclusionHealth   *privacy.ExclusionHealthMachine
	Logger            *slog.Logger
	HostOS            string // Defaults to runtime.GOOS; injectable for cross-OS unit tests.
	MarkerEnabled     bool
	Callbacks         SessionCoreCallbacks
	NowFn             func() time.Time
	IdleCheckInterval time.Duration // Defaults to 5s; injectable for deterministic idle-timeout tests.
	IsExecTaskActive  func() bool   // Optional gate so ambient slams/rumble (<220ms) never interrupt active exec tasks.
}

// SessionCore encapsulates ALL pure-Go M1 session orchestration (Zero-MyGo dependencies):
//   - Full lifecycle transition gate serializing StartLiveSession / StartSandboxSession / SaveConfig / SaveAPIKey
//   - Single-owner PTTLease + atomic hard-duration CommitPTT check & abort-only Global Toggle watchdog
//   - Production ExclusionHealth closed loop via DetailedObserver
//   - Multi-display topology disappearance fail-closed stop + re-verification + non-blocking async close
//   - Onboarding state machine + bounded TCC restart + rollback-safe persistence + 3 offline sandboxes
//   - Optional hands-free EnergyVAD + EchoGate processing loop
type SessionCore struct {
	cfgStore              *config.Store
	onbStore              *config.OnboardingStore
	secrets               config.SecretStore
	observer              DetailedObserver
	mic                   MicCaptureHandle
	audio                 tutor.AudioSink
	clock                 *media.PlaybackClock
	playbackRef           *media.PlaybackReference
	echoGate              *media.EchoGate
	permissions           PermissionInspector
	useDefaultProv        bool
	buildProv             ProviderBuilder
	overlays              *OverlayManager
	epochs                *domain.EpochController
	state                 *control.StateMachine
	exclHealth            *privacy.ExclusionHealthMachine
	logger                *slog.Logger
	hostOS                string
	markerOn              bool
	cb                    SessionCoreCallbacks
	nowFn                 func() time.Time
	idleCheckInterval     time.Duration
	handsFreeSilenceLimit time.Duration // defaults to defaultHandsFreeSilencePause (5m); injectable for tests

	// opMu + transitioning serialize ALL session lifecycle mutations (Start/Reauth/SaveConfig/SaveAPIKey)
	// so concurrent starts or saves can NEVER leak dual providers or start with stale authorization (Pi P1-2).
	opMu          sync.Mutex
	transitioning bool
	stopSeq       atomic.Uint64
	startGen      uint64
	startCancel   context.CancelFunc // cancels any in-flight StartLiveSession on StopSession/Close (guarded by opMu)
	// overlaySyncMu serializes OverlayManager.SetSharingActive* calls strictly outside opMu.
	// Invariant: NEVER hold opMu and overlaySyncMu simultaneously, and NEVER acquire overlaySyncMu inside mygo.RunOnMain.
	overlaySyncMu            sync.Mutex
	sharingStateGen          atomic.Uint64
	cfg                      config.Config
	decisionRouter           *decision.Router
	onboarding               *control.OnboardingMachine
	activeEngine             *tutor.TutorEngine
	activePolicy             *config.SessionPolicy
	activeResolvedSecretSlot config.SecretKey
	activeTranscriptCap      realtime.UserTranscriptCapability
	activeSandboxID          string
	specObsCache             *SpeculativeObsCache
	onPrivacyPaused          func(paused bool)
	prevTargetRect           domain.Rect
	prevTargetWin            domain.WindowIdentity
	liveDisplays             []tutor.OverlayGeometry
	warnThrottleMu           sync.Mutex
	warnLastLogged           map[string]time.Time
	axRunnerMu               sync.Mutex
	axRunner                 *observe.BoundedAXRunner
	sessionSeq               atomic.Uint64
	consentRev               atomic.Uint64
	replayVisible            atomic.Bool
	recoveredFromCorrupt     atomic.Bool
	lastOnboardingPersistErr atomic.Value // Stores sanitized error message from last failed onboarding.json write.
	effectiveLang            atomic.Value // Stores concrete Language for AI Tutor response language (Issue #11).
	closed                   bool
	closeWg                  sync.WaitGroup

	pttMu                 sync.Mutex
	pttLease              PTTLease
	pttTokenSeq           uint64
	captureGenSeq         uint64
	pttWatchdog           *time.Timer
	pttWatchdogSeq        uint64
	lastCutRevokedSession string
	hfCancel              context.CancelFunc
	idleCancel            context.CancelFunc

	hfMu                  sync.Mutex
	hfFrames              []tutor.AudioFrame
	hfEpoch               uint64
	hfLastObsAt           time.Time
	hfStreamTurnID        string
	sleepWake             *media.SleepWakeController
	ledger                *tutor.SessionLedger
	scheduler             *tutor.PoliteScheduler
	decisionLog           *tutor.DecisionLogger
	turnJudge             tutor.TurnJudge
	utteranceSeq          atomic.Uint64
	privacyPaused         atomic.Bool
	lastSafetyPauseReason atomic.Value // Stores allowlisted string from privacy.SensitiveReasonCodeFromError
	lastActivityNano      atomic.Int64
	hfLoopWg              sync.WaitGroup
	voiceRetry            *failedVoiceTake
	voiceRetryMu          sync.Mutex
	voiceRetryTimer       *time.Timer
	bargeInGuard          *speech.BargeInNoiseGuard
	isExecTaskActiveFn    atomic.Value // func() bool

	// Ephemeral, in-memory-only runtime endpoint/token for managed local SenseVoice-Small STT.
	// NEVER persisted to config files or emitted in logs.
	localSTTMu      sync.RWMutex
	localSTTBaseURL string
	localSTTModelID string
	localSTTToken   []byte
	localSTTWrapper atomic.Pointer[localSTTProviderWrapper]
	// Track cumulative TutorEngine usage deltas recorded into DefaultSessionCostTracker.
	costDeltaMu sync.Mutex
	costLastIn  int64
	costLastOut int64
	costLastAud int64
	costLastImg int64
	costSessID  string
}

func resolveLoopbackToken(localCfg config.LocalLLMConfig, rawURL string, secrets config.SecretReader) ([]byte, error) {
	var getFn func(config.SecretKey) ([]byte, error)
	if secrets != nil {
		getFn = secrets.Get
	}
	return config.ResolveLocalTokenForURL(localCfg, "", rawURL, getFn)
}

// ReadLocalToken reads ONLY an isolated external-local Bearer token slot (Lemonade / oMLX) for
// loopback model discovery. Cloud secret keys are strictly rejected. Callers MUST zero returned bytes.
func (c *SessionCore) ReadLocalToken(slot config.SecretKey) ([]byte, error) {
	if slot != config.SecretKeyLocalLemonadeAPIKey && slot != config.SecretKeyLocalOMLXAPIKey {
		return nil, config.ErrInvalidSecretKey
	}
	if c == nil || c.secrets == nil {
		return nil, config.ErrSecretNotFound
	}
	return c.secrets.Get(slot)
}

// NewSessionCore builds a ready pure-Go SessionCore from opts.
func NewSessionCore(opts SessionCoreOptions) *SessionCore {
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	hostOS := strings.TrimSpace(opts.HostOS)
	if hostOS == "" {
		hostOS = runtime.GOOS
	}
	epochs := opts.Epochs
	if epochs == nil {
		epochs = domain.NewEpochController()
	}
	initialEpoch := epochs.Current()
	sm := opts.State
	if sm == nil {
		sm = control.NewStateMachine(initialEpoch)
	}
	overlays := opts.OverlayManager
	if overlays == nil {
		overlays = NewOverlayManager(initialEpoch, opts.MarkerEnabled)
	}
	exclHealth := opts.ExclusionHealth
	if exclHealth == nil {
		exclHealth = privacy.NewExclusionHealthMachine(nowFn)
	}
	useDefaultProv := opts.ProviderBuilder == nil
	buildProv := opts.ProviderBuilder
	if buildProv == nil {
		buildProv = DefaultProviderBuilder
	}

	cfg := config.DefaultConfig()
	recoveredFromCorrupt := false
	if opts.ConfigStore != nil {
		res, err := opts.ConfigStore.Load()
		cfg = res.Config // read-only on every error, so an unreadable file never loosens the mode
		recoveredFromCorrupt = res.RecoveredFromCorrupt
		if err != nil {
			logger.Warn("config load failed, falling back to safe defaults", "err", err)
		}
	}

	onbState := control.DefaultOnboardingState()
	onbLoaded := false
	if opts.OnboardingStore != nil {
		if loaded, _, err := opts.OnboardingStore.Load(); err == nil {
			onbState = loaded
			onbLoaded = true
		} else {
			logger.Warn("onboarding store load failed, using default state", "err", err)
		}
	}
	onb := control.NewOnboardingMachine(onbState, nowFn)
	// Reconcile config.UI.OnboardingCompleted one-way from authoritative onboarding.json so
	// stale config.json can never skip an incomplete v2 flow.
	if onbLoaded {
		authCompleted := onb.State().Completed
		if cfg.UI.OnboardingCompleted != authCompleted {
			cfg.UI.OnboardingCompleted = authCompleted
			if opts.ConfigStore != nil && !recoveredFromCorrupt {
				if err := opts.ConfigStore.Save(cfg); err != nil {
					logger.Warn("reconcile config onboarding_completed failed", "err", err)
				}
			}
		}
	}

	clk := opts.PlaybackClock
	if clk == nil {
		clk = media.NewPlaybackClock(initialEpoch, media.DefaultMixerLatency, media.DefaultEchoTailSuppression, nowFn)
	}
	gateCfg := media.DefaultEchoGateConfig()
	gateCfg.Route = toMediaRoute(cfg.Audio.OutputRoute)
	gateCfg.PlaybackRef = opts.PlaybackRef
	gateCfg.EnableExperimentalEchoFilter = cfg.Audio.EnableExperimentalEchoFilter
	gate := media.NewEchoGate(initialEpoch, clk, gateCfg)

	idleInterval := opts.IdleCheckInterval
	if idleInterval <= 0 {
		idleInterval = 5 * time.Second
	}
	sc := &SessionCore{
		cfgStore:          opts.ConfigStore,
		onbStore:          opts.OnboardingStore,
		secrets:           opts.Secrets,
		observer:          opts.Observer,
		mic:               opts.Mic,
		audio:             opts.Audio,
		clock:             clk,
		playbackRef:       opts.PlaybackRef,
		echoGate:          gate,
		permissions:       opts.Permissions,
		useDefaultProv:    useDefaultProv,
		buildProv:         buildProv,
		overlays:          overlays,
		epochs:            epochs,
		state:             sm,
		exclHealth:        exclHealth,
		logger:            logger,
		hostOS:            hostOS,
		markerOn:          opts.MarkerEnabled,
		cb:                opts.Callbacks,
		nowFn:             nowFn,
		idleCheckInterval: idleInterval,
		cfg:               cfg,
		onboarding:        onb,
		decisionLog:       tutor.NewDecisionLogger(512, nowFn),
		voiceRetry:        newFailedVoiceTake(nowFn),
		bargeInGuard:      speech.NewBargeInNoiseGuard(),
	}
	if opts.IsExecTaskActive != nil {
		sc.isExecTaskActiveFn.Store(opts.IsExecTaskActive)
	}
	sc.recoveredFromCorrupt.Store(recoveredFromCorrupt)
	sc.lastActivityNano.Store(nowFn().UnixNano())
	sc.applyRuntimePreferences(cfg)
	sc.syncMicSystemAudioPreference(cfg)
	sc.rebuildDecisionRouterLocked()
	return sc
}

// RecoveredFromCorrupt reports whether startup loaded a read-only fallback config after
// quarantining a damaged or invalid config.json file.
func (c *SessionCore) RecoveredFromCorrupt() bool {
	return c != nil && c.recoveredFromCorrupt.Load()
}

func (c *SessionCore) applyRuntimePreferences(cfg config.Config) {
	if c.overlays != nil {
		c.overlays.SetReduceMotion(cfg.UI.ReduceMotion)
		c.overlays.SetActionMotionMode(cfg.UI.EffectiveActionFeedbackMotion())
	}
	type privacyPrefSetter interface {
		SetPrivacyPreferences(protectTerminals bool, extraKeywords []string)
	}
	if setter, ok := c.observer.(privacyPrefSetter); ok {
		setter.SetPrivacyPreferences(cfg.Privacy.ProtectTerminals, cfg.Privacy.ExtraBlockedKeywords)
	}
}

// Config returns a deep-cloned copy of the current validated configuration.
func (c *SessionCore) Config() config.Config {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	return c.cfg.Clone()
}

// ConfigStorePath returns the persisted config.json path, or "" if running in-memory only.
func (c *SessionCore) ConfigStorePath() string {
	if c == nil || c.cfgStore == nil {
		return ""
	}
	return c.cfgStore.Path()
}

// SetEffectiveLanguage records the resolved concrete UI language so new live sessions
// default their AI Tutor response language to match the user's interface (Issue #11).
func (c *SessionCore) SetEffectiveLanguage(lang Language) {
	if c == nil {
		return
	}
	norm := config.NormalizeLanguageCode(string(lang))
	if norm == "" || norm == "system" {
		return
	}
	c.effectiveLang.Store(Language(norm))
}

// EffectiveLanguage returns the currently tracked concrete UI language (or "" if unset).
func (c *SessionCore) EffectiveLanguage() Language {
	if c == nil {
		return ""
	}
	if v, ok := c.effectiveLang.Load().(Language); ok {
		return v
	}
	return ""
}

// OnboardingState returns a deep copy of the current OnboardingMachine state.
func (c *SessionCore) OnboardingState() control.OnboardingState {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	return c.onboarding.State()
}

// ExclusionHealth returns the authoritative own-window exclusion state machine.
func (c *SessionCore) ExclusionHealth() *privacy.ExclusionHealthMachine {
	return c.exclHealth
}

// ActivePolicy returns a copy of the currently active frozen SessionPolicy (if any),
// excluding sessions whose installed TutorEngine has already transitioned to Stopped.
func (c *SessionCore) ActivePolicy() (config.SessionPolicy, bool) {
	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	var cp config.SessionPolicy
	if pol != nil {
		cp = *pol
	}
	c.opMu.Unlock()
	if pol == nil {
		return config.SessionPolicy{}, false
	}
	if eng != nil {
		ph := eng.Phase()
		if ph == control.SessionPhaseStopped || ph == control.SessionPhaseStoppedForSafety {
			return config.SessionPolicy{}, false
		}
	}
	return cp, true
}

// ActiveSandboxID returns the currently bound offline sandbox ID (or "" when in live desktop mode).
func (c *SessionCore) ActiveSandboxID() string {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	return c.activeSandboxID
}

// LastOnboardingPersistError returns the most recent onboarding.json write failure message, if any.
func (c *SessionCore) LastOnboardingPersistError() string {
	if c == nil {
		return ""
	}
	if v, ok := c.lastOnboardingPersistErr.Load().(string); ok {
		return v
	}
	return ""
}

func (c *SessionCore) recordOnboardingPersistResult(err error) {
	if c == nil {
		return
	}
	if err == nil {
		c.lastOnboardingPersistErr.Store("")
		return
	}
	c.lastOnboardingPersistErr.Store(err.Error())
}

// SetMicDeviceID validates and persists the preferred microphone device ID and hot-swaps the
// underlying mic adapter when idle. System/loopback device IDs are rejected fail-closed.
func (c *SessionCore) SetMicDeviceID(deviceID string) error {
	clean := strings.TrimSpace(deviceID)
	if clean != "" && config.IsForbiddenAudioDeviceID(clean) {
		return errors.New("session: disallowed audio device id")
	}
	if _, err := c.SaveConfigPatch(func(cfg *config.Config) {
		cfg.Audio.MicDeviceID = clean
	}); err != nil {
		return err
	}
	type deviceIDSetter interface {
		SetDeviceID(string)
	}
	if setter, ok := c.mic.(deviceIDSetter); ok && setter != nil {
		setter.SetDeviceID(clean)
	}
	return nil
}

// ApplyStartupResume reconciles --after-tcc-restart against persisted onboarding state and
// authoritative OS permissions, immediately persisting consumption so stale markers never replay.
func (c *SessionCore) ApplyStartupResume(afterTCCFlag bool) (bool, *control.Issue) {
	perms := c.queryPermissions()

	c.opMu.Lock()
	prev := c.onboarding.State()
	resumed, iss := c.onboarding.ApplyStartupResume(c.hostOS, afterTCCFlag, perms)
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding state on startup resume; rolled back", "err", err)
		return false, iss
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()

	if iss != nil {
		c.emitIssue(*iss)
	}
	return resumed, iss
}

// PrepareTCCRestart validates the macOS TCC restart cap (max 1) and atomically persists
// onboarding.json BEFORE the caller invokes mygo.App.Relaunch("--after-tcc-restart").
// Rolls back in-memory state if persistence fails so the single auto-restart quota is never lost (Pi P2-6).
func (c *SessionCore) PrepareTCCRestart() (bool, *control.Issue) {
	c.opMu.Lock()
	prev := c.onboarding.State()
	allowed, iss := c.onboarding.BeginTCCRestart(c.hostOS)
	if allowed {
		if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
			c.onboarding.RollbackState(prev)
			c.recordOnboardingPersistResult(err)
			c.opMu.Unlock()
			c.logger.Warn("failed to persist onboarding state prior to TCC restart; rolled back quota", "err", err)
			failIss := control.NewIssue(control.IssueScreenPermissionRequired)
			c.emitIssue(failIss)
			return false, &failIss
		}
		c.recordOnboardingPersistResult(nil)
	}
	c.opMu.Unlock()

	if iss != nil {
		c.emitIssue(*iss)
	}
	return allowed, iss
}

// PrepareManualTCCRestart persists pending_tcc_restart for an explicit user click on macOS
// "Restart to Apply" without permanently locking out retries after earlier relaunches (Audit P0-1, P1-2).
func (c *SessionCore) PrepareManualTCCRestart() bool {
	c.opMu.Lock()
	prev := c.onboarding.State()
	allowed := c.onboarding.BeginManualTCCRestart(c.hostOS)
	if allowed {
		if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
			c.onboarding.RollbackState(prev)
			c.recordOnboardingPersistResult(err)
			c.opMu.Unlock()
			c.logger.Warn("failed to persist onboarding state prior to manual TCC restart", "err", err)
			failIss := control.NewIssue(control.IssueScreenPermissionRequired)
			c.emitIssue(failIss)
			return false
		}
		c.recordOnboardingPersistResult(nil)
	}
	c.opMu.Unlock()
	return allowed
}

// RecordOnboardingShown records a zero-PII onboarding shown event.
func (c *SessionCore) RecordOnboardingShown() {
	c.opMu.Lock()
	prev := c.onboarding.State()
	c.onboarding.MarkShown()
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.logger.Warn("failed to persist onboarding shown count; rolled back", "err", err)
	} else {
		c.recordOnboardingPersistResult(nil)
	}
	c.opMu.Unlock()
}

// RecordScreenPermissionPrompt records a zero-PII Screen Recording prompt click.
func (c *SessionCore) RecordScreenPermissionPrompt() {
	c.opMu.Lock()
	prev := c.onboarding.State()
	c.onboarding.RecordScreenPermissionPrompt()
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.logger.Warn("failed to persist screen permission prompt count; rolled back", "err", err)
	} else {
		c.recordOnboardingPersistResult(nil)
	}
	c.opMu.Unlock()
}

// RecordMicPermissionPrompt records a zero-PII Microphone prompt click.
func (c *SessionCore) RecordMicPermissionPrompt() {
	c.opMu.Lock()
	prev := c.onboarding.State()
	c.onboarding.RecordMicPermissionPrompt()
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.logger.Warn("failed to persist mic permission prompt count; rolled back", "err", err)
	} else {
		c.recordOnboardingPersistResult(nil)
	}
	c.opMu.Unlock()
}

// GoBackOnboarding moves one step backward in the onboarding wizard and persists progress (Audit P1-6).
func (c *SessionCore) GoBackOnboarding() control.OnboardingStep {
	c.opMu.Lock()
	prev := c.onboarding.State()
	step := c.onboarding.GoBack()
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		step = prev.Step
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding go-back; rolled back", "err", err)
		return step
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()
	return step
}

// ResetOnboarding resets the wizard back to the v2 ConnectAI step so users can re-run setup or sandboxes (Audit P1-6).
func (c *SessionCore) ResetOnboarding() control.OnboardingState {
	c.opMu.Lock()
	prev := c.onboarding.State()
	c.onboarding.Reset()
	c.onboarding.AdvanceFromWelcome()
	st := c.onboarding.State()
	if err := c.persistOnboardingLocked(st); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		st = prev
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding reset; rolled back", "err", err)
		return st
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()
	return st
}

// CheckAndAdvanceOnboardingPermissions verifies M1-only permissions (Screen Recording + optional Mic)
// and persists onboarding progress.
func (c *SessionCore) CheckAndAdvanceOnboardingPermissions(userGuidedToSettings, allowOfflineSkip bool) (bool, *control.Issue) {
	perms := c.queryPermissions()
	c.opMu.Lock()
	prev := c.onboarding.State()
	ok, iss := c.onboarding.AdvanceFromPermissions(c.hostOS, perms, userGuidedToSettings, allowOfflineSkip)
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding permission advance; rolled back", "err", err)
		errIss := control.ClassifyError(err)
		c.emitIssue(errIss)
		return false, &errIss
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()
	if iss != nil {
		c.emitIssue(*iss)
	}
	return ok, iss
}

// CheckAndAdvanceOnboardingPermissionsForCapability advances from Permissions to LiveTry using the
// minimum OS permission required for cap (VoiceCard=mic only, ScreenGuide/Operate=screen recording).
// Rolls back onboarding state cleanly if atomic persistence fails.
func (c *SessionCore) CheckAndAdvanceOnboardingPermissionsForCapability(cap control.OnboardingCapability) (control.OnboardingStep, bool, error) {
	perms := c.queryPermissions()
	c.opMu.Lock()
	prev := c.onboarding.State()
	step, ok := c.onboarding.AdvanceFromPermissionsForCapability(perms, cap)
	if !ok {
		c.opMu.Unlock()
		return step, false, nil
	}
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.opMu.Unlock()
		c.logger.Warn("failed to persist capability-scoped permission advance; rolled back", "capability", cap, "err", err)
		c.emitIssue(control.ClassifyError(err))
		return prev.Step, false, err
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()
	return step, true, nil
}

// AdvanceOnboardingFromWelcome transitions Welcome -> ConnectAI (v2).
func (c *SessionCore) AdvanceOnboardingFromWelcome() control.OnboardingStep {
	c.opMu.Lock()
	prev := c.onboarding.State()
	step := c.onboarding.AdvanceFromWelcome()
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		step = prev.Step
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding welcome advance; rolled back", "err", err)
		return step
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()
	return step
}

// AdvanceOnboardingFromProvider transitions ConnectAI -> Permissions (v2).
// If already advanced onto LiveTry (e.g. from a legacy Skip-Offline sequence), preserve LiveTry.
func (c *SessionCore) AdvanceOnboardingFromProvider(skipped bool) control.OnboardingStep {
	c.opMu.Lock()
	prev := c.onboarding.State()
	if prev.Step == control.OnboardingStepLiveTry {
		c.opMu.Unlock()
		return prev.Step
	}
	step := c.onboarding.AdvanceFromProviderSetup(skipped)
	if err := c.persistOnboardingLocked(c.onboarding.State()); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		step = prev.Step
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding provider advance; rolled back", "err", err)
		return step
	}
	c.recordOnboardingPersistResult(nil)
	c.opMu.Unlock()
	return step
}

// CompleteOnboarding marks onboarding completed in both onboarding.json and config.json.
func (c *SessionCore) CompleteOnboarding() {
	_ = c.CompleteOnboardingWithError()
}

// CompleteOnboardingWithError marks onboarding completed in authoritative onboarding.json first,
// rolling back in-memory state if persistence fails, and then mirrors onboarding_completed to config.json.
func (c *SessionCore) CompleteOnboardingWithError() error {
	c.opMu.Lock()
	prev := c.onboarding.State()
	st := c.onboarding.Finish()
	if err := c.persistOnboardingLocked(st); err != nil {
		c.onboarding.RollbackState(prev)
		c.recordOnboardingPersistResult(err)
		c.opMu.Unlock()
		c.logger.Warn("failed to persist onboarding completion; rolled back", "err", err)
		c.emitIssue(control.ClassifyError(err))
		return err
	}
	c.recordOnboardingPersistResult(nil)
	prevCfgCompleted := c.cfg.UI.OnboardingCompleted
	c.cfg.UI.OnboardingCompleted = true
	var cfgErr error
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(c.cfg); err != nil {
			cfgErr = err
			c.cfg.UI.OnboardingCompleted = prevCfgCompleted
			c.logger.Warn("failed to mirror onboarding_completed to config.json", "err", err)
		}
	}
	c.opMu.Unlock()
	return cfgErr
}

// HasActiveSession reports whether a live or sandbox Tutor session is currently installed and not stopped.
// Non-blocking; checks engine phase outside opMu to avoid lock-order inversion.
func (c *SessionCore) HasActiveSession() bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	eng := c.activeEngine
	hasPol := c.activePolicy != nil
	c.opMu.Unlock()
	if eng == nil || !hasPol {
		return false
	}
	ph := eng.Phase()
	return ph != control.SessionPhaseStopped && ph != control.SessionPhaseStoppedForSafety
}

// SessionLedgerSnapshot returns the strictly typed, zero-free-text SessionLedger snapshot.
func (c *SessionCore) SessionLedgerSnapshot() tutor.LedgerSnapshot {
	c.hfMu.Lock()
	led := c.ledger
	c.hfMu.Unlock()
	if led == nil {
		return tutor.LedgerSnapshot{}
	}
	return led.Snapshot()
}

// PoliteScheduler returns the active session's independent pending-task PoliteScheduler (or nil).
func (c *SessionCore) PoliteScheduler() *tutor.PoliteScheduler {
	c.hfMu.Lock()
	sched := c.scheduler
	c.hfMu.Unlock()
	return sched
}

// DecisionLogger returns SessionCore's opt-in (default OFF) redacted decision logger.
func (c *SessionCore) DecisionLogger() *tutor.DecisionLogger {
	return c.decisionLog
}

// Close shuts down any active TutorEngine, pending async closes, microphone, observer, and audio sink cleanly (Pi P2-4).
func (c *SessionCore) Close() {
	c.stopSeq.Add(1)
	c.ClearFailedVoiceTake()
	c.revokeAllVoicePipelinesSync()
	c.hfLoopWg.Wait()

	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return
	}
	c.closed = true
	startCancel := c.startCancel
	c.startCancel = nil
	eng := c.activeEngine
	c.activeEngine = nil
	c.activePolicy = nil
	c.activeResolvedSecretSlot = ""
	closeGen := c.sharingStateGen.Add(1)
	c.opMu.Unlock()
	if startCancel != nil {
		startCancel()
	}
	c.applySharingOverlayIfLatest(closeGen, false, nil)

	c.localSTTMu.Lock()
	clear(c.localSTTToken)
	c.localSTTToken = nil
	c.localSTTBaseURL = ""
	c.localSTTModelID = ""
	c.localSTTMu.Unlock()
	if eng != nil {
		_ = eng.Close()
	}
	c.closeWg.Wait()
	if c.mic != nil {
		_ = c.mic.Close()
	}
	if c.observer != nil {
		_ = c.observer.Close()
	}
	if closer, ok := c.audio.(io.Closer); ok && closer != nil {
		_ = closer.Close()
	}
}

func (c *SessionCore) recordSafetyPauseError(err error) string {
	if c == nil {
		return ""
	}
	code := privacy.SensitiveReasonCodeFromError(err)
	if code != "" {
		c.lastSafetyPauseReason.Store(code)
	}
	return code
}

// LastSafetyPauseReason returns the most recent allowlisted non-PII sensitive-window pause reason
// observed during this app session (or "" if none).
func (c *SessionCore) LastSafetyPauseReason() string {
	if c == nil {
		return ""
	}
	if v, ok := c.lastSafetyPauseReason.Load().(string); ok {
		return privacy.SanitizeSensitiveReasonCode(v)
	}
	return ""
}

func (c *SessionCore) queryPermissions() control.PermissionSnapshot {
	if c.permissions == nil {
		return control.PermissionSnapshot{
			ScreenRecording: "not_required",
			Microphone:      "not_required",
		}
	}
	snap, err := c.permissions.CheckAll()
	if err != nil {
		return control.PermissionSnapshot{
			ScreenRecording: "unknown",
			Microphone:      "unknown",
		}
	}
	return snap
}

func (c *SessionCore) persistOnboardingLocked(st control.OnboardingState) error {
	if c.onbStore == nil {
		return nil
	}
	return c.onbStore.Save(st)
}

func (c *SessionCore) emitIssue(iss control.Issue) {
	if c.cb.OnIssue != nil {
		c.cb.OnIssue(iss)
	}
}

func (c *SessionCore) clearIssue() {
	if c.cb.OnIssueCleared != nil {
		c.cb.OnIssueCleared()
	}
}

func (c *SessionCore) notifyPhase(phase control.SessionPhase, ep uint64) {
	if c.cb.OnPhaseChanged != nil {
		c.cb.OnPhaseChanged(phase, ep)
	}
}

// SetExtraExcludePIDs dynamically updates auxiliary Dive Makeup helper PIDs (e.g. dive-approval
// during controlled execution) on the underlying capture observer so approval windows never
// trigger capture self-pollution (ADR-0004).
func (c *SessionCore) SetExtraExcludePIDs(pids []int) {
	type extraPIDExcluder interface {
		SetExtraExcludePIDs([]int)
	}
	if ex, ok := c.observer.(extraPIDExcluder); ok {
		ex.SetExtraExcludePIDs(pids)
	}
}

// IsExclusionVerified reports whether capture-side own-window exclusion is currently verified.
func (c *SessionCore) IsExclusionVerified() bool {
	if c.exclHealth == nil {
		return false
	}
	snap := c.exclHealth.Snapshot()
	return snap.State == privacy.HealthHealthy && snap.LastExclusionState == privacy.ExclusionVerified
}

const (
	maxSanitizedDiagRunes = 160
	maxWarnThrottleKeys   = 64
)

func sanitizeDiagDetail(detail string) string {
	trimmed := strings.TrimSpace(detail)
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), maxSanitizedDiagRunes))
	runes := 0
	lastSpace := false
	for _, r := range trimmed {
		if r == '\r' || r == '\n' || r == '\t' || unicode.IsControl(r) || unicode.IsSpace(r) {
			if !lastSpace && runes > 0 {
				b.WriteByte(' ')
				runes++
				lastSpace = true
			}
		} else {
			b.WriteRune(r)
			runes++
			lastSpace = false
		}
		if runes >= maxSanitizedDiagRunes {
			break
		}
	}
	return strings.TrimSpace(b.String())
}

func (c *SessionCore) logThrottledWarn(key string, minInterval time.Duration, msg string, args ...any) {
	if c == nil || c.logger == nil {
		return
	}
	now := time.Now()
	if c.nowFn != nil {
		now = c.nowFn()
	}
	c.warnThrottleMu.Lock()
	if c.warnLastLogged == nil {
		c.warnLastLogged = make(map[string]time.Time)
	}
	if last, ok := c.warnLastLogged[key]; ok && minInterval > 0 && now.Sub(last) < minInterval {
		c.warnThrottleMu.Unlock()
		return
	}
	if len(c.warnLastLogged) >= maxWarnThrottleKeys {
		clear(c.warnLastLogged)
	}
	c.warnLastLogged[key] = now
	c.warnThrottleMu.Unlock()
	c.logger.Warn(msg, args...)
}

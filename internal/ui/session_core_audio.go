package ui

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
	"github.com/web-casa/divemakeup/internal/media"
	"github.com/web-casa/divemakeup/internal/media/speech"
	"github.com/web-casa/divemakeup/internal/privacy"
)

// PTTSource identifies the exclusive owner of an active push-to-talk microphone lease (Pi P1-2, ZCode P1-2).
type PTTSource string

const (
	PTTSourceNone         PTTSource = ""
	PTTSourceLiveBar      PTTSource = "livebar_hold"
	PTTSourceGlobalToggle PTTSource = "global_toggle"
	PTTSourceQuickInput   PTTSource = "quick_input"
	PTTSourceSettings     PTTSource = "settings"
	PTTSourceHandsFree    PTTSource = "hands_free"
	PTTSourceAny          PTTSource = "any" // Used strictly by authoritative Stop/Safety abort paths.
)

// MicLeaseMode distinguishes PTT capture vs continuous Hands-Free awake/sleeping leases
// under SessionCore's unified MicArbiter (v0.5.1 Batch 4.1, Codex P0-1).
type MicLeaseMode uint8

const (
	MicModeNone MicLeaseMode = iota
	MicModePTT
	MicModeHandsFreeAwake
	MicModeHandsFreeSleeping
)

// PTTLease models single-owner microphone capture ownership with frozen watchdog duration
// and monotonic CaptureGen revocation fencing.
type PTTLease struct {
	Active        bool
	Source        PTTSource
	Mode          MicLeaseMode
	SessionID     string
	Epoch         uint64
	CaptureGen    uint64
	Token         uint64
	MaxDuration   time.Duration
	StartedAt     time.Time
	watchdogArmed bool
}

// MicCaptureHandle abstracts read-only microphone capture so SessionCore tests deterministically
// without host audio hardware. Start binds capture-time SessionID and Epoch provenance directly
// onto every emitted tutor.AudioFrame (Pi P1-1).
type MicCaptureHandle interface {
	Start(sessionID string, epoch uint64) error
	StopAndCommit() ([]tutor.AudioFrame, error)
	Abort()
	Close() error
}

// HandsFreeStreamHandle is an optional interface implemented by production microphone adapters
// (e.g. mygoMicAdapter) to stream continuous 20ms PCM16LE frames into SessionCore's unified
// MicArbiter + SleepWake + EchoGate consumer when HandsFreeEnabled is opted in (v0.5.1 Codex P1).
type HandsFreeStreamHandle interface {
	StartHandsFreeStream(sessionID string, epoch uint64) (<-chan tutor.AudioFrame, error)
}

func (c *SessionCore) syncMicSystemAudioPreference(cfg config.Config) {
	if c == nil || c.mic == nil {
		return
	}
	if sa, ok := c.mic.(interface{ SetIncludeSystemAudio(bool) }); ok {
		sa.SetIncludeSystemAudio(cfg.Audio.EffectiveSystemAudioEnabled())
	}
}

func toMediaRoute(r config.AudioOutputRoute) media.AudioOutputRoute {
	switch r {
	case config.AudioRouteHeadphones:
		return media.AudioRouteHeadphones
	case config.AudioRouteSpeaker:
		return media.AudioRouteSpeaker
	default:
		return media.AudioRouteUnknown
	}
}

// HandleMicHardwareError aborts any active PTT lease and surfaces a structured audio hardware issue (Audit P1-4).
func (c *SessionCore) HandleMicHardwareError(err error) {
	if err == nil {
		return
	}
	c.AbortPTT(PTTSourceAny, 0, false)
	c.emitIssue(control.ClassifyError(err))
}

// EchoGate returns the hands-free EchoGate synchronized with PlaybackClock and AudioOutputRoute.
func (c *SessionCore) EchoGate() *media.EchoGate {
	return c.echoGate
}

// PTTLeaseSnapshot returns a copy of the current microphone lease state.
func (c *SessionCore) PTTLeaseSnapshot() PTTLease {
	c.pttMu.Lock()
	defer c.pttMu.Unlock()
	return c.pttLease
}

// PrecheckPTT performs non-invasive eligibility checks before idle PTT auto-start so
// disabled/denied microphone or text-only Custom HTTP providers never trigger a Wayland
// Portal dialog or cloud connection.
func (c *SessionCore) PrecheckPTT() error {
	if c == nil {
		return ErrSessionNotActive
	}
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return errors.New("session: core closed")
	}
	if c.transitioning {
		c.opMu.Unlock()
		return ErrReauthInProgress
	}
	cfg := c.cfg.Clone()
	pol := c.activePolicy
	c.opMu.Unlock()

	if c.isPrivacyPaused(pol) {
		return ErrPTTBlockedSafety
	}
	if cfg.Provider.Active == config.ProviderCustom && !cfg.Speech.CanTranscribeAudio() {
		c.emitIssue(control.NewLocalizedIssue(control.IssueCustomHTTPTextOnly, c.nowFn()))
		return tutor.ErrAudioInputNotSupported
	}
	if !cfg.Audio.MicEnabled {
		c.emitIssue(control.NewIssue(control.IssueMicPermissionDenied))
		return ErrPTTBlockedSafety
	}
	if !c.queryPermissions().MicGranted() {
		c.emitIssue(control.NewIssue(control.IssueMicPermissionDenied))
		return ErrPTTBlockedSafety
	}
	return nil
}

// SetPrivacyPauseCallback registers an optional listener invoked when privacy pause state changes.
func (c *SessionCore) SetPrivacyPauseCallback(fn func(paused bool)) {
	if c == nil {
		return
	}
	c.opMu.Lock()
	c.onPrivacyPaused = fn
	c.opMu.Unlock()
}

// BeginPTT acquires the single-owner microphone lease after passing all fail-closed pre-gates
// (active session, MicAllowed, OS mic permission, non-SafetyPause, non-HealthBlocked, budget,
// and lease exclusivity) BEFORE opening microphone hardware (Pi P1-1, P1-2, ZCode P1-2).
// For PTTSourceGlobalToggle, freezes MaxTogglePTTDurationSec and arms an abort-only watchdog.
func (c *SessionCore) BeginPTT(source PTTSource) (uint64, error) {
	if source != PTTSourceLiveBar && source != PTTSourceGlobalToggle && source != PTTSourceQuickInput && source != PTTSourceSettings {
		return 0, fmt.Errorf("session: invalid PTT source %q", source)
	}

	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	maxSecs := c.cfg.Audio.MaxTogglePTTDurationSec
	trans := c.transitioning
	sandbox := c.activeSandboxID
	c.opMu.Unlock()

	if trans {
		return 0, ErrReauthInProgress
	}
	if eng == nil || pol == nil {
		c.emitIssue(control.NewIssue(control.IssueSessionNotStarted))
		return 0, ErrSessionNotActive
	}
	if !pol.MicAllowed() {
		if sandbox != "" {
			c.emitIssue(control.NewLocalizedIssue(control.IssueOfflineSandboxTextOnly, c.nowFn()))
			return 0, ErrPTTBlockedSafety
		}
		if pol.Provider() == config.ProviderCustom && !pol.Speech().CanTranscribeAudio() {
			c.emitIssue(control.NewLocalizedIssue(control.IssueCustomHTTPTextOnly, c.nowFn()))
			return 0, tutor.ErrAudioInputNotSupported
		}
		c.emitIssue(control.NewIssue(control.IssueMicPermissionDenied))
		return 0, ErrPTTBlockedSafety
	}
	phase := eng.Phase()
	if phase == control.SessionPhaseStopped || phase == control.SessionPhaseStoppedForSafety {
		return 0, ErrPTTBlockedSafety
	}
	if sandbox == "" && pol.ScreenSharingAllowed() && c.exclHealth.Snapshot().State == privacy.HealthBlocked {
		c.emitIssue(control.NewIssue(control.IssueSelfPollutionDetected))
		return 0, ErrPTTBlockedSafety
	}
	if c.isPrivacyPaused(pol) {
		return 0, ErrPTTBlockedSafety
	}
	if !c.queryPermissions().MicGranted() {
		c.emitIssue(control.NewIssue(control.IssueMicPermissionDenied))
		return 0, ErrPTTBlockedSafety
	}
	if b := eng.BudgetSnapshot(); b.Exhausted {
		c.emitIssue(control.NewIssue(control.IssueBudgetHardLimitReached))
		return 0, ErrPTTBlockedSafety
	}

	ep := eng.CurrentEpoch()
	sid := pol.SessionID()
	if maxSecs < 5 {
		maxSecs = 45
	}
	frozenMaxDur := time.Duration(maxSecs) * time.Second

	c.pttMu.Lock()
	if c.pttLease.Active {
		c.pttMu.Unlock()
		return 0, ErrPTTLeaseConflict
	}
	c.pttTokenSeq++
	c.captureGenSeq++
	token := c.pttTokenSeq
	lease := PTTLease{
		Active:        true,
		Source:        source,
		Mode:          MicModePTT,
		SessionID:     sid,
		Epoch:         ep,
		CaptureGen:    c.captureGenSeq,
		Token:         token,
		MaxDuration:   frozenMaxDur,
		StartedAt:     c.nowFn(),
		watchdogArmed: source == PTTSourceGlobalToggle,
	}
	c.pttLease = lease
	c.pttMu.Unlock()
	c.lastActivityNano.Store(c.nowFn().UnixNano())

	if c.mic != nil {
		if err := c.mic.Start(sid, ep); err != nil {
			c.pttMu.Lock()
			if c.pttLease.Active && c.pttLease.Token == token {
				c.pttLease = PTTLease{}
			}
			c.pttMu.Unlock()
			c.emitIssue(control.ClassifyError(err))
			return 0, err
		}
	}
	// Notify mute-hint-capable realtime providers (e.g. Doubao V3) that user mic is live (Codex P1).
	eng.SetMicMutedHint(context.Background(), false)

	// Codex P1-2: Re-verify lease ownership under pttMu AFTER c.mic.Start returns; if StopSession
	// or AbortPTT revoked this lease while audio hardware was opening, abort hardware cleanly and
	// NEVER publish MediaListening or OnPTTChanged(true)!
	c.pttMu.Lock()
	stillOwned := c.pttLease.Active && c.pttLease.Token == token
	if !stillOwned {
		c.pttMu.Unlock()
		if c.mic != nil {
			c.mic.Abort()
		}
		return 0, ErrPTTBlockedSafety
	}
	// Arm abort-only watchdog for Global Toggle hotkey (Pi P1-2, P1-5: NEVER auto-commits a paid turn!).
	if source == PTTSourceGlobalToggle {
		c.pttWatchdogSeq++
		wSeq := c.pttWatchdogSeq
		c.pttWatchdog = time.AfterFunc(frozenMaxDur, func() {
			c.onPTTWatchdogExpired(PTTSourceGlobalToggle, token, wSeq)
		})
	}
	c.pttMu.Unlock()

	c.state.SetMedia(control.MediaListening)
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(true, source)
	}
	return token, nil
}

// ArmPTTWatchdog arms the frozen abort-only MaxTogglePTTDurationSec watchdog for an active
// Global Toggle or latched Tap-to-Toggle LiveBar lease.
func (c *SessionCore) ArmPTTWatchdog(source PTTSource, token uint64) bool {
	if c == nil || (source != PTTSourceGlobalToggle && source != PTTSourceLiveBar) {
		return false
	}
	c.pttMu.Lock()
	if !c.pttLease.Active || c.pttLease.Source != source || (token != 0 && c.pttLease.Token != token) {
		c.pttMu.Unlock()
		return false
	}
	if c.pttWatchdog != nil {
		c.pttWatchdog.Stop()
		c.pttWatchdog = nil
	}
	dur := c.pttLease.MaxDuration
	if dur <= 0 {
		dur = 45 * time.Second
		c.pttLease.MaxDuration = dur
	}
	elapsed := c.nowFn().Sub(c.pttLease.StartedAt)
	if elapsed < 0 {
		elapsed = 0
	}
	remaining := dur - elapsed
	c.pttLease.watchdogArmed = true
	tok := c.pttLease.Token
	c.pttWatchdogSeq++
	wSeq := c.pttWatchdogSeq
	if remaining <= 0 {
		c.pttMu.Unlock()
		c.onPTTWatchdogExpired(source, tok, wSeq)
		return true
	}
	c.pttWatchdog = time.AfterFunc(remaining, func() {
		c.onPTTWatchdogExpired(source, tok, wSeq)
	})
	c.pttMu.Unlock()
	return true
}

// onToggleWatchdogExpired atomically consumes the matching Global Toggle lease inside ONE pttMu acquisition
// (eliminating the check-then-abort TOCTOU gap; Pi P1-5) and strictly aborts without committing.
func (c *SessionCore) onToggleWatchdogExpired(token uint64, wSeq uint64) {
	c.onPTTWatchdogExpired(PTTSourceGlobalToggle, token, wSeq)
}

func (c *SessionCore) onPTTWatchdogExpired(source PTTSource, token uint64, wSeq uint64) {
	c.pttMu.Lock()
	if !c.pttLease.Active || c.pttLease.Source != source || c.pttLease.Token != token || c.pttWatchdogSeq != wSeq {
		c.pttMu.Unlock()
		return
	}
	c.pttLease = PTTLease{}
	if c.pttWatchdog != nil {
		c.pttWatchdog.Stop()
		c.pttWatchdog = nil
	}
	c.pttMu.Unlock()

	if c.mic != nil {
		c.mic.Abort()
	}
	c.opMu.Lock()
	engForMute := c.activeEngine
	c.opMu.Unlock()
	if engForMute != nil {
		engForMute.SetMicMutedHint(context.Background(), true)
	}
	c.state.SetMedia(control.MediaMuted)
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(false, source)
	}
	c.emitIssue(control.NewIssue(control.IssueTogglePTTTimeout))
}

// CommitPTT ends and submits the active microphone turn ONLY if:
//  1. source+token match the active lease owner (non-owners are a strict no-op);
//  2. Global Toggle hard MaxDuration has NOT elapsed (checked atomically under pttMu using nowFn(); Pi P1-5);
//  3. epoch, session phase, and ExclusionHealth/sensitive gates remain valid.
//
// Any timeout or safety degradation downgrades cleanly to Abort without submitting a paid turn.
func (c *SessionCore) CommitPTT(ctx context.Context, source PTTSource, token uint64) (string, bool, error) {
	c.pttMu.Lock()
	if !c.pttLease.Active || c.pttLease.Source != source || (token != 0 && c.pttLease.Token != token) {
		c.pttMu.Unlock()
		return "", false, nil // Non-owner no-op.
	}
	lease := c.pttLease
	c.pttLease = PTTLease{}
	if c.pttWatchdog != nil {
		c.pttWatchdog.Stop()
		c.pttWatchdog = nil
	}
	timedOut := (lease.Source == PTTSourceGlobalToggle || lease.watchdogArmed) && lease.MaxDuration > 0 && c.nowFn().Sub(lease.StartedAt) > lease.MaxDuration
	c.pttMu.Unlock()

	c.state.SetMedia(control.MediaMuted)
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(false, source)
	}

	if timedOut {
		if c.mic != nil {
			c.mic.Abort()
		}
		c.emitIssue(control.NewIssue(control.IssueTogglePTTTimeout))
		return "", false, ErrPTTBlockedSafety
	}

	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	trans := c.transitioning
	sandbox := c.activeSandboxID
	c.opMu.Unlock()

	if trans || eng == nil || pol == nil || eng.CurrentEpoch() != lease.Epoch || pol.SessionID() != lease.SessionID ||
		eng.Phase() == control.SessionPhaseStopped || eng.Phase() == control.SessionPhaseStoppedForSafety ||
		c.isPrivacyPaused(pol) ||
		(sandbox == "" && pol.ScreenSharingAllowed() && !c.exclHealth.CanUpload()) {
		if c.mic != nil {
			c.mic.Abort()
		}
		return "", false, ErrPTTBlockedSafety
	}

	var frames []tutor.AudioFrame
	if c.mic != nil {
		var err error
		frames, err = c.mic.StopAndCommit()
		if err != nil {
			c.emitIssue(control.ClassifyError(err))
			return "", false, err
		}
	}
	if len(frames) == 0 {
		return "", false, nil
	}
	// Fire ack cue strictly AFTER StopAndCommit has stopped recording and released the mic
	// so hardware without AEC never captures the 60ms chime into the utterance tail frame.
	if c.cb.OnPTTAudioCommitted != nil {
		c.cb.OnPTTAudioCommitted(source)
	}
	c.voiceRetry.RecordPending(frames, 16000)

	if sandbox == "" && c.overlays != nil {
		c.overlays.NotifyNewTurnStarted()
	}
	var obsPtr *domain.ObservationSnapshot
	var obsSrc tutor.ObservationSource
	startedSpec := false
	if sandbox == "" && pol.ScreenSharingAllowed() && c.observer != nil {
		// Launch speculative STT concurrently with physical capture (never relaxing exclHealth).
		if pcm, ok := flattenAudioFramesPCM16(frames, maxSpeculativePCMBytes); ok {
			startedSpec = c.PrestartSpeculativeSTT(ctx, pcm)
		}
		obs, err := c.capturePhysicalForTurn(ctx, *pol, eng)
		if err != nil {
			if startedSpec {
				c.AbortSpeculativeSTT()
			}
			c.voiceRetry.ClearPending()
			return "", false, err
		}
		obsPtr = &obs
		obsSrc = tutor.SourcePhysicalCapture
	}
	if c.cb.OnLocalSTTInFlight != nil && c.IsStandaloneSTTSession() {
		c.cb.OnLocalSTTInFlight(true)
	}
	turnID, err := eng.SubmitTurn(ctx, tutor.TurnRequest{
		AudioFrames:       frames,
		Observation:       obsPtr,
		ObservationSource: obsSrc,
	})
	if err != nil {
		if startedSpec {
			c.AbortSpeculativeSTT()
		}
		if c.cb.OnLocalSTTInFlight != nil {
			c.cb.OnLocalSTTInFlight(false)
		}
		if isRetryableVoiceSubmitErr(err) {
			c.promotePendingVoiceTake()
		} else {
			c.voiceRetry.ClearPending()
		}
		c.emitIssue(control.ClassifyError(err))
		eng.SetMicMutedHint(context.Background(), true)
		return "", false, err
	}
	// Mic is idle again between PTT turns; send mute hint so Doubao V3 never hits 52000042 (Codex P1).
	eng.SetMicMutedHint(context.Background(), true)
	return turnID, true, nil
}

// AbortPTT immediately cancels an active microphone lease WITHOUT submitting a model turn.
//   - source == PTTSourceAny aborts any active lease (used by Stop/Safety/EpochRevoke).
//   - source == PTTSourceLiveBar only aborts LiveBar-owned leases (blur/hide never kills Global Toggle!).
//   - isWatchdogTimeout == true emits IssueTogglePTTTimeout.
func (c *SessionCore) AbortPTT(source PTTSource, token uint64, isWatchdogTimeout bool) bool {
	c.pttMu.Lock()
	if !c.pttLease.Active {
		c.pttMu.Unlock()
		return false
	}
	if source != PTTSourceAny && c.pttLease.Source != source {
		c.pttMu.Unlock()
		return false
	}
	if token != 0 && c.pttLease.Token != token {
		c.pttMu.Unlock()
		return false
	}
	owner := c.pttLease.Source
	c.pttLease = PTTLease{}
	if c.pttWatchdog != nil {
		c.pttWatchdog.Stop()
		c.pttWatchdog = nil
	}
	hfCancel := c.hfCancel
	if owner == PTTSourceHandsFree || source == PTTSourceAny {
		c.hfCancel = nil
	}
	c.pttMu.Unlock()

	if hfCancel != nil && (owner == PTTSourceHandsFree || source == PTTSourceAny) {
		hfCancel()
	}
	c.AbortSpeculativeSTT()
	if c.mic != nil {
		c.mic.Abort()
	}
	c.opMu.Lock()
	engForMute := c.activeEngine
	c.opMu.Unlock()
	if engForMute != nil {
		if owner != PTTSourceHandsFree {
			engForMute.SetMicMutedHint(context.Background(), true)
		} else if engForMute.SupportsContinuousAudioStream() {
			engForMute.SetMicMutedHint(context.Background(), true)
			engForMute.AbortDuplexTurn(true)
			c.resetHandsFreeBuffers(engForMute.CurrentEpoch())
		}
	}
	c.state.SetMedia(control.MediaMuted)
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(false, owner)
	}
	if isWatchdogTimeout {
		c.emitIssue(control.NewIssue(control.IssueTogglePTTTimeout))
	}
	return true
}

// AbortMicIfOwnedBy aborts active microphone capture ONLY when the active lease belongs to owner
// (or owner == PTTSourceAny). Closing Settings or QuickInput calls this with its own PTTSource so
// an active LiveBar or GlobalToggle voice capture is never disrupted (v0.5.1 Batch 2.5).
func (c *SessionCore) AbortMicIfOwnedBy(owner PTTSource) bool {
	if owner == PTTSourceNone {
		return false
	}
	return c.AbortPTT(owner, 0, false)
}

// SetPrivacyPaused updates the authoritative SessionCore privacy-pause state (bound to sensitive
// window blocks or user privacy shield), clearing owned mutable voice buffers fail-closed (Codex P0-1).
func (c *SessionCore) SetPrivacyPaused(paused bool) {
	c.privacyPaused.Store(paused)
	var (
		specCache *SpeculativeObsCache
		pauseCB   func(bool)
	)
	c.opMu.Lock()
	pol := c.activePolicy
	eng := c.activeEngine
	specCache = c.specObsCache
	pauseCB = c.onPrivacyPaused
	c.opMu.Unlock()
	if eng != nil {
		eng.SetProviderPrivacyPaused(paused)
	}
	if paused {
		if specCache != nil {
			specCache.Invalidate()
		}
		c.ClearFailedVoiceTake()
		c.hfMu.Lock()
		for i := range c.hfFrames {
			clear(c.hfFrames[i].PCM16)
		}
		c.hfFrames = nil
		c.hfLastObsAt = time.Time{}
		c.hfStreamTurnID = ""
		if c.sleepWake != nil {
			sleeping := c.sleepWake.State() != media.VoiceAwake
			c.sleepWake.Clear()
			if sleeping {
				c.sleepWake.EnterSleep(c.nowFn())
			}
		}
		if c.ledger != nil && pol != nil && eng != nil {
			c.ledger.Record(pol.SessionID(), eng.CurrentEpoch(), tutor.LedgerPrivacyPaused, "", "privacy_pause", 0, 1)
		}
		c.hfMu.Unlock()
		if eng != nil {
			eng.SetMicMutedHint(context.Background(), true)
			eng.AbortDuplexTurn(true)
		}
	} else if eng != nil {
		c.pttMu.Lock()
		hfAwake := c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree && c.pttLease.Mode == MicModeHandsFreeAwake
		c.pttMu.Unlock()
		if hfAwake {
			eng.SetMicMutedHint(context.Background(), false)
		}
	}
	if pauseCB != nil {
		pauseCB(paused)
	}
}

// IsPrivacyPaused reports whether the active session is currently paused for privacy
// (sensitive window block, user privacy shield, or blocked screen-exclusion health).
func (c *SessionCore) IsPrivacyPaused() bool {
	if c == nil {
		return true
	}
	if c.privacyPaused.Load() {
		return true
	}
	c.opMu.Lock()
	pol := c.activePolicy
	c.opMu.Unlock()
	return c.isPrivacyPaused(pol)
}

// isPrivacyPaused evaluates the authoritative privacy-shield state from SessionCore's
// explicit privacyPaused flag and ExclusionHealthMachine (when screen sharing is active).
func (c *SessionCore) isPrivacyPaused(pol *config.SessionPolicy) bool {
	if c.privacyPaused.Load() {
		return true
	}
	if pol != nil && pol.ScreenSharingAllowed() && c.exclHealth != nil && c.exclHealth.Snapshot().State == privacy.HealthBlocked {
		return true
	}
	return false
}

func (c *SessionCore) rollbackHandsFreeLease(token, captureGen uint64, cancel context.CancelFunc) bool {
	if cancel != nil {
		cancel()
	}
	c.pttMu.Lock()
	owned := c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree && c.pttLease.Token == token && c.pttLease.CaptureGen == captureGen
	if owned {
		c.pttLease = PTTLease{}
		c.hfCancel = nil
	}
	c.pttMu.Unlock()
	return owned
}

func (c *SessionCore) launchHandsFreeLoop(loopCtx context.Context, frames <-chan tutor.AudioFrame, gen uint64, sid string) {
	c.hfLoopWg.Add(1)
	go func(captureGen uint64, sessionID string) {
		defer c.hfLoopWg.Done()
		defer func() {
			c.pttMu.Lock()
			if c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree && c.pttLease.CaptureGen == captureGen {
				c.pttLease = PTTLease{}
				c.hfCancel = nil
			}
			c.pttMu.Unlock()
		}()
		for {
			select {
			case <-loopCtx.Done():
				return
			case fr, ok := <-frames:
				if !ok {
					return
				}
				c.pttMu.Lock()
				leaseOK := c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree && c.pttLease.CaptureGen == captureGen && c.pttLease.SessionID == sessionID
				c.pttMu.Unlock()
				if !leaseOK {
					return
				}
				if fr.SessionID != "" && fr.SessionID != sessionID {
					continue
				}
				c.opMu.Lock()
				curEng := c.activeEngine
				c.opMu.Unlock()
				if curEng == nil {
					return
				}
				frameEpoch := fr.Epoch
				if frameEpoch == 0 {
					frameEpoch = curEng.CurrentEpoch()
				}
				_, _, _ = c.FeedHandsFreeFrame(loopCtx, frameEpoch, fr.PCM16)
			}
		}
	}(gen, sid)
}

// StartHandsFreeAtomic atomically checks live session eligibility and lease availability (lock
// order: opMu -> pttMu), acquires the PTTSourceHandsFree lease FIRST (returning ErrPTTLeaseConflict
// WITHOUT touching c.mic.Abort() if another source owns the mic), opens StartHandsFreeStream,
// and launches the continuous consumer goroutine (rolling back ONLY its own lease on failure).
func (c *SessionCore) StartHandsFreeAtomic() error {
	return c.startHandsFreeInternal(false)
}

func (c *SessionCore) startHandsFreeInternal(allowWhileTransitioning bool) error {
	if c == nil || c.mic == nil {
		return ErrPTTBlockedSafety
	}
	streamMic, ok := c.mic.(HandsFreeStreamHandle)
	if !ok {
		return ErrPTTBlockedSafety
	}
	if !c.queryPermissions().MicGranted() {
		return ErrPTTBlockedSafety
	}
	loopCtx, loopCancel := context.WithCancel(context.Background())

	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	if c.closed || (!allowWhileTransitioning && c.transitioning) || eng == nil || pol == nil || !pol.HandsFreeAllowed() || c.isPrivacyPaused(pol) {
		c.opMu.Unlock()
		loopCancel()
		return ErrPTTBlockedSafety
	}
	ep := eng.CurrentEpoch()
	sid := pol.SessionID()

	c.pttMu.Lock()
	if c.pttLease.Active {
		c.pttMu.Unlock()
		c.opMu.Unlock()
		loopCancel()
		return ErrPTTLeaseConflict
	}
	c.pttTokenSeq++
	c.captureGenSeq++
	token := c.pttTokenSeq
	gen := c.captureGenSeq
	c.pttLease = PTTLease{
		Active:     true,
		Source:     PTTSourceHandsFree,
		Mode:       MicModeHandsFreeAwake,
		SessionID:  sid,
		Epoch:      ep,
		CaptureGen: gen,
		Token:      token,
		StartedAt:  c.nowFn(),
	}
	c.hfCancel = loopCancel
	c.pttMu.Unlock()
	c.opMu.Unlock()

	frames, sErr := streamMic.StartHandsFreeStream(sid, ep)
	if sErr != nil {
		c.rollbackHandsFreeLease(token, gen, loopCancel)
		return sErr
	}
	if frames == nil {
		if c.rollbackHandsFreeLease(token, gen, loopCancel) {
			c.mic.Abort()
		}
		return errors.New("session: nil hands-free frame channel")
	}

	c.opMu.Lock()
	sessionValid := !c.closed && (allowWhileTransitioning || !c.transitioning) && c.activeEngine == eng && c.activePolicy != nil && c.activePolicy.SessionID() == sid
	if !sessionValid || c.isPrivacyPaused(pol) {
		c.opMu.Unlock()
		if c.rollbackHandsFreeLease(token, gen, loopCancel) {
			c.mic.Abort()
		}
		return ErrPTTBlockedSafety
	}
	c.pttMu.Lock()
	stillOwned := c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree && c.pttLease.Token == token && c.pttLease.CaptureGen == gen
	anotherActive := c.pttLease.Active && !stillOwned
	c.pttMu.Unlock()
	if !stillOwned {
		c.opMu.Unlock()
		loopCancel()
		if !anotherActive {
			c.mic.Abort()
		}
		return ErrPTTBlockedSafety
	}
	// Resume the provider before the consumer can deliver its first frame.
	if eng.SupportsContinuousAudioStream() && !c.isPrivacyPaused(pol) {
		eng.SetMicMutedHint(loopCtx, false)
	}
	c.launchHandsFreeLoop(loopCtx, frames, gen, sid)
	c.opMu.Unlock()
	c.state.SetMedia(control.MediaListening)
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(true, PTTSourceHandsFree)
	}
	return nil
}

// StartHandsFreeConsumer binds a unified PTTSourceHandsFree MicLease (mutually exclusive with PTT/Settings)
// and launches the production continuous frame consumer goroutine (Codex v3 P0-1). The goroutine
// checks lease CaptureGen, active session/epoch, privacy pause, SleepWakeController, and EchoGate on
// every frame, and exits immediately when the lease is revoked by StopSession/SafetyStop/OnCutInputs.
func (c *SessionCore) StartHandsFreeConsumer(ctx context.Context, frames <-chan tutor.AudioFrame) (uint64, error) {
	if frames == nil {
		return 0, errors.New("session: nil hands-free frame channel")
	}
	if !c.queryPermissions().MicGranted() {
		return 0, ErrPTTBlockedSafety
	}
	loopCtx, loopCancel := context.WithCancel(ctx)

	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	if c.closed || c.transitioning || eng == nil || pol == nil || !pol.HandsFreeAllowed() || c.isPrivacyPaused(pol) {
		c.opMu.Unlock()
		loopCancel()
		return 0, ErrPTTBlockedSafety
	}
	ep := eng.CurrentEpoch()
	sid := pol.SessionID()

	c.pttMu.Lock()
	if c.pttLease.Active {
		c.pttMu.Unlock()
		c.opMu.Unlock()
		loopCancel()
		return 0, ErrPTTLeaseConflict
	}
	c.pttTokenSeq++
	c.captureGenSeq++
	gen := c.captureGenSeq
	c.pttLease = PTTLease{
		Active:     true,
		Source:     PTTSourceHandsFree,
		Mode:       MicModeHandsFreeAwake,
		SessionID:  sid,
		Epoch:      ep,
		CaptureGen: gen,
		Token:      c.pttTokenSeq,
		StartedAt:  c.nowFn(),
	}
	c.hfCancel = loopCancel
	c.pttMu.Unlock()
	// Resume the provider before the consumer can deliver its first frame.
	if eng.SupportsContinuousAudioStream() && !c.isPrivacyPaused(pol) {
		eng.SetMicMutedHint(loopCtx, false)
	}
	c.launchHandsFreeLoop(loopCtx, frames, gen, sid)
	c.opMu.Unlock()
	c.state.SetMedia(control.MediaListening)
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(true, PTTSourceHandsFree)
	}
	return gen, nil
}

type heuristicTurnJudgeAdapter struct{}

func (heuristicTurnJudgeAdapter) Evaluate(_ context.Context, tc tutor.TurnContext) tutor.TurnDecision {
	return (tutor.HeuristicTurnJudge{}).Evaluate(tc)
}

// startIdlePowerWatcher launches a lightweight background ticker that evaluates CheckIdlePowerState
// for sessionID until revoked by StopSession / SafetyStop / Close (v0.5.1 Codex P1).
func (c *SessionCore) startIdlePowerWatcher(sessionID string) {
	c.pttMu.Lock()
	if c.idleCancel != nil {
		c.idleCancel()
		c.idleCancel = nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.idleCancel = cancel
	interval := c.idleCheckInterval
	c.pttMu.Unlock()

	if interval <= 0 {
		interval = 5 * time.Second
	}
	c.hfLoopWg.Add(1)
	go func() {
		defer c.hfLoopWg.Done()
		tk := time.NewTicker(interval)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
				c.opMu.Lock()
				pol := c.activePolicy
				c.opMu.Unlock()
				if pol == nil || pol.SessionID() != sessionID {
					return
				}
				_, timedOut := c.CheckIdlePowerState(c.nowFn())
				if timedOut {
					return
				}
			}
		}
	}()
}

const defaultHandsFreeSilencePause = 5 * time.Minute

// silenceAutoPauseTracker tracks continuous silence using monotonic clock deltas and fires
// exactly once per continuous silence window after reaching threshold (default 5m).
type silenceAutoPauseTracker struct {
	mu        sync.Mutex
	threshold time.Duration
	nowFn     func() time.Time
	since     time.Time
	paused    bool
}

func newSilenceAutoPauseTracker(threshold time.Duration, nowFn func() time.Time) *silenceAutoPauseTracker {
	if threshold <= 0 {
		threshold = defaultHandsFreeSilencePause
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &silenceAutoPauseTracker{
		threshold: threshold,
		nowFn:     nowFn,
	}
}

// Observe records whether the latest audio interval was silent and returns true exactly once
// when continuous silence reaches or exceeds the configured threshold.
func (t *silenceAutoPauseTracker) Observe(isSilent bool) bool {
	if t == nil {
		return false
	}
	now := t.nowFn()
	t.mu.Lock()
	defer t.mu.Unlock()
	if !isSilent {
		t.since = time.Time{}
		t.paused = false
		return false
	}
	if t.paused {
		return false
	}
	if t.since.IsZero() || now.Before(t.since) {
		t.since = now
		return false
	}
	if now.Sub(t.since) >= t.threshold {
		t.paused = true
		return true
	}
	return false
}

// Reset clears any accumulated silence duration and paused latch.
func (t *silenceAutoPauseTracker) Reset() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.since = time.Time{}
	t.paused = false
	t.mu.Unlock()
}

// Paused reports whether the tracker has triggered auto-pause for the current silence window.
func (t *silenceAutoPauseTracker) Paused() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.paused
}

// Elapsed returns the current continuous silence duration (0 when active speech or reset).
func (t *silenceAutoPauseTracker) Elapsed() time.Duration {
	if t == nil {
		return 0
	}
	now := t.nowFn()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.since.IsZero() || now.Before(t.since) {
		return 0
	}
	return now.Sub(t.since)
}

// Threshold returns the configured continuous silence auto-pause threshold.
func (t *silenceAutoPauseTracker) Threshold() time.Duration {
	if t == nil {
		return defaultHandsFreeSilencePause
	}
	return t.threshold
}

// HandleSystemLockOrSleep safely pauses active continuous microphone streaming (Hands-Free)
// when the OS locks or enters sleep, while keeping the session alive so unlocking does not
// destroy in-flight work. Returns true if an active continuous mic stream was paused.
func (c *SessionCore) HandleSystemLockOrSleep() bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	eng := c.activeEngine
	var ep uint64
	if eng != nil {
		ep = eng.CurrentEpoch()
	}
	c.opMu.Unlock()

	var hfCancel context.CancelFunc
	c.pttMu.Lock()
	paused := c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree
	if paused {
		hfCancel = c.hfCancel
		c.hfCancel = nil
		c.pttLease = PTTLease{}
		c.captureGenSeq++
	}
	c.pttMu.Unlock()
	if !paused {
		return false
	}
	if hfCancel != nil {
		hfCancel()
	}
	if c.mic != nil {
		c.mic.Abort()
	}
	c.resetHandsFreeBuffers(ep)
	if eng != nil {
		eng.SetMicMutedHint(context.Background(), true)
		eng.AbortDuplexTurn(true)
	}
	if c.state != nil {
		c.state.SetMedia(control.MediaMuted)
	}
	if c.cb.OnPTTChanged != nil {
		c.cb.OnPTTChanged(false, PTTSourceHandsFree)
	}
	if c.cb.OnHandsFreeAutoPaused != nil {
		c.cb.OnHandsFreeAutoPaused()
	}
	return true
}

// CheckIdlePowerState evaluates three-tier idle token protection for the active session:
//   - Tier 1 (IdleSleepSeconds): transitions SleepWakeController -> VoiceSleeping (local wake only, zero cloud calls).
//   - Hands-Free Silence Pause (defaultHandsFreeSilencePause = 5m): releases the Hands-Free mic lease and aborts capture
//     while keeping the session alive so the user can resume speaking anytime.
//   - Tier 2 (IdleTimeoutMinutes): triggers authoritative StopSession(StopSourceIdleTimeout) to end billing.
func (c *SessionCore) CheckIdlePowerState(now time.Time) (enteredSleep bool, timedOut bool) {
	if now.IsZero() {
		now = c.nowFn()
	}
	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	c.opMu.Unlock()
	if eng == nil || pol == nil {
		return false, false
	}
	if eng.Phase() != control.SessionPhaseActive && eng.Phase() != control.SessionPhasePaused {
		return false, false
	}
	lastAct := time.Unix(0, c.lastActivityNano.Load())
	idleDur := now.Sub(lastAct)
	if idleDur < 0 {
		return false, false
	}

	// Tier 2 hard idle disconnect timeout takes precedence.
	if hardMins := pol.IdleTimeoutMinutes(); hardMins > 0 && idleDur >= time.Duration(hardMins)*time.Minute {
		c.StopSession(control.StopSourceIdleTimeout, "session idle timeout")
		return false, true
	}

	// Hands-Free silence auto-pause releases the local mic stream after 5m of silence
	// while keeping the session alive for instant resumption.
	hfLimit := c.handsFreeSilenceLimit
	if hfLimit <= 0 {
		hfLimit = defaultHandsFreeSilencePause
	}
	if idleDur >= hfLimit && (c.clock == nil || !c.clock.IsEchoSuppressed()) {
		var hfCancel context.CancelFunc
		c.pttMu.Lock()
		autoPaused := c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree
		if autoPaused {
			hfCancel = c.hfCancel
			c.hfCancel = nil
			c.pttLease = PTTLease{}
		}
		c.pttMu.Unlock()
		if autoPaused {
			if hfCancel != nil {
				hfCancel()
			}
			if c.mic != nil {
				c.mic.Abort()
			}
			eng.SetMicMutedHint(context.Background(), true)
			eng.AbortDuplexTurn(true)
			c.resetHandsFreeBuffers(eng.CurrentEpoch())
			if c.state != nil {
				c.state.SetMedia(control.MediaMuted)
			}
			if c.cb.OnPTTChanged != nil {
				c.cb.OnPTTChanged(false, PTTSourceHandsFree)
			}
			if c.cb.OnHandsFreeAutoPaused != nil {
				c.cb.OnHandsFreeAutoPaused()
			}
			return false, false
		}
	}

	// Tier 1 soft voice sleep (only when idle >= IdleSleepSeconds and not currently playing audio).
	if sleepSecs := pol.IdleSleepSeconds(); sleepSecs > 0 && idleDur >= time.Duration(sleepSecs)*time.Second {
		if c.clock != nil && c.clock.IsEchoSuppressed() {
			return false, false
		}
		c.hfMu.Lock()
		sw := c.sleepWake
		led := c.ledger
		c.hfMu.Unlock()
		if sw != nil && sw.EnterSleep(now) {
			c.pttMu.Lock()
			if c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree {
				c.pttLease.Mode = MicModeHandsFreeSleeping
			}
			c.pttMu.Unlock()
			c.resetHandsFreeBuffers(eng.CurrentEpoch())
			eng.SetMicMutedHint(context.Background(), true)
			eng.AbortDuplexTurn(true)
			if led != nil {
				led.Record(pol.SessionID(), eng.CurrentEpoch(), tutor.LedgerVoiceSleep, "", "idle_sleep", idleDur.Milliseconds(), 1)
			}
			return true, false
		}
	}
	return false, false
}

// VoicePowerState returns the current SleepWakeController state (VoiceAwake if no live session).
func (c *SessionCore) VoicePowerState() media.VoicePowerState {
	c.hfMu.Lock()
	sw := c.sleepWake
	c.hfMu.Unlock()
	if sw == nil {
		return media.VoiceAwake
	}
	return sw.State()
}

// revokeAllVoicePipelinesSync synchronously invalidates ALL active mic leases (PTT or HandsFree),
// stops the HandsFree consumer context, and wipes owned mutable PCM buffers + session ledger/scheduler
// on terminal StopSession / TutorEngine SafetyStop (Codex v3 P0-1). Never acquires c.opMu.
// Returns whether an active user audio turn (PTT lease or non-empty HandsFree utterance) was revoked
// and the SessionID owning that revoked lease.
func (c *SessionCore) revokeAllVoicePipelinesSync() (bool, string) {
	c.pttMu.Lock()
	owner := c.pttLease.Source
	hadLease := c.pttLease.Active
	leaseSID := c.pttLease.SessionID
	c.pttLease = PTTLease{}
	c.captureGenSeq++
	if c.pttWatchdog != nil {
		c.pttWatchdog.Stop()
		c.pttWatchdog = nil
	}
	hfCancel := c.hfCancel
	c.hfCancel = nil
	idleCancel := c.idleCancel
	c.idleCancel = nil
	c.pttMu.Unlock()

	if idleCancel != nil {
		idleCancel()
	}
	if hfCancel != nil {
		hfCancel()
	}
	if c.mic != nil && hadLease {
		c.mic.Abort()
	}

	c.hfMu.Lock()
	hadHFUtterance := owner == PTTSourceHandsFree && len(c.hfFrames) > 0
	for i := range c.hfFrames {
		clear(c.hfFrames[i].PCM16)
	}
	c.hfFrames = nil
	if c.sleepWake != nil {
		c.sleepWake.Clear()
	}
	if c.scheduler != nil {
		c.scheduler.OnSessionEnded()
	}
	if c.ledger != nil {
		c.ledger.Clear()
	}
	c.hfMu.Unlock()

	if hadLease {
		c.state.SetMedia(control.MediaMuted)
		if c.cb.OnPTTChanged != nil {
			c.cb.OnPTTChanged(false, owner)
		}
	}
	hadActiveUserAudio := (hadLease && owner != PTTSourceHandsFree) || hadHFUtterance
	return hadActiveUserAudio, leaseSID
}

func (c *SessionCore) consumeCutRevokedSession(sessionID string) bool {
	c.pttMu.Lock()
	defer c.pttMu.Unlock()
	if c.lastCutRevokedSession != "" && c.lastCutRevokedSession == sessionID {
		c.lastCutRevokedSession = ""
		return true
	}
	return false
}

// FeedHandsFreeFrame feeds one 20ms PCM16LE mic frame through Privacy gate + SleepWakeController +
// single-lock EchoGate + EnergyVAD when optional hands-free mode is explicitly enabled in the frozen
// SessionPolicy (Pi P2-8, v0.5.1 Batch 4.1 & 4.2):
//   - Fail-closed drops frames & clears buffers while privacyPaused or ExclusionHealth is blocked.
//   - While VoiceSleeping/VoiceSleepDisconnected, runs pure local wake confirmation with pre-roll
//     merging (zero cloud calls on short noise bursts, zero duplicate/dropped leading frames).
//   - Suppresses acoustic speaker echo during playback + unified 180ms tail unless BargeInOverride fires.
//   - On BargeInOverride, calls InterruptReply, verifies fresh legal rep.NewEpoch, and carries the
//     triggering near-end frame cleanly into the new epoch (Codex P1-4).
//   - Buffers active utterance frames with bound SessionID+Epoch and submits on VADSpeechEnded.
//   - Strictly aborts and emits IssueTogglePTTTimeout on VADMaxDurationHit (never auto-commits).
func (c *SessionCore) FeedHandsFreeFrame(ctx context.Context, epoch uint64, pcm16 []byte) (media.EchoGateDecision, string, error) {
	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	trans := c.transitioning
	sandbox := c.activeSandboxID
	gate := c.echoGate
	c.opMu.Unlock()

	if trans || eng == nil || pol == nil || !pol.HandsFreeAllowed() || epoch == 0 || eng.CurrentEpoch() != epoch {
		return media.EchoGateDecision{Suppressed: true}, "", nil
	}
	if eng.Phase() == control.SessionPhaseStopped || eng.Phase() == control.SessionPhaseStoppedForSafety {
		return media.EchoGateDecision{Suppressed: true}, "", nil
	}
	if c.isPrivacyPaused(pol) {
		return media.EchoGateDecision{Suppressed: true}, "", nil
	}

	// Tier-1 SleepWakeController local pre-roll & wake confirmation (zero network calls while sleeping).
	c.hfMu.Lock()
	sw := c.sleepWake
	led := c.ledger
	sched := c.scheduler
	c.hfMu.Unlock()

	var wakeMerged []media.PreRollFrame
	if sw != nil && sw.State() != media.VoiceAwake {
		wakeAct := sw.Feed(pcm16, c.nowFn())
		if !wakeAct.WokeUp {
			return media.EchoGateDecision{Suppressed: true}, "", nil
		}
		wakeMerged = wakeAct.MergedFrames
		c.lastActivityNano.Store(c.nowFn().UnixNano())
		c.pttMu.Lock()
		if c.pttLease.Active && c.pttLease.Source == PTTSourceHandsFree {
			c.pttLease.Mode = MicModeHandsFreeAwake
		}
		c.pttMu.Unlock()
		eng.SetMicMutedHint(context.Background(), false)
		if led != nil {
			code := "wake_local"
			if wakeAct.NeedsReconnect {
				code = "wake_reconnect"
			}
			led.Record(pol.SessionID(), epoch, tutor.LedgerVoiceWake, "", code, 0, len(wakeMerged))
		}
		if sched != nil {
			sched.OnUserEngaged()
		}
	}

	dec := gate.ProcessFrame(epoch, pcm16)
	if dec.Suppressed {
		return dec, "", nil
	}

	framePCM := dec.FilteredPCM16
	if len(framePCM) == 0 {
		framePCM = pcm16
	}

	if dec.BargeInOverride {
		// Guard active controlled execution tasks against transient percussive spikes (<220ms)
		// and unvoiced low-frequency rumble (door slam, cough, desk tap) without recognized words.
		if fn, ok := c.isExecTaskActiveFn.Load().(func() bool); ok && fn != nil && fn() {
			if c.bargeInGuard != nil && !c.bargeInGuard.EvaluateFrame(framePCM, c.nowFn()) {
				return dec, "", nil
			}
		}
		// Codex P1-4: Interrupt reply first, obtain fresh legal rep.NewEpoch, verify session still
		// active & non-paused, and carry the triggering near-end frame into the new epoch!
		rep := c.InterruptReply(control.StopSourceNewPTT, "hands-free high-energy barge-in")
		newEpoch := rep.NewEpoch
		c.opMu.Lock()
		stillEng := c.activeEngine
		stillPol := c.activePolicy
		stillSandbox := c.activeSandboxID
		c.opMu.Unlock()
		if stillEng != nil && stillPol != nil && !c.isPrivacyPaused(stillPol) && newEpoch > 0 {
			c.lastActivityNano.Store(c.nowFn().UnixNano())
			bargeFrame := tutor.AudioFrame{
				SessionID: stillPol.SessionID(),
				Epoch:     newEpoch,
				PCM16:     slices.Clone(framePCM),
			}
			if stillEng.SupportsContinuousAudioStream() {
				c.hfMu.Lock()
				c.hfEpoch = newEpoch
				c.hfFrames = nil
				c.hfLastObsAt = time.Time{}
				c.hfStreamTurnID = ""
				if c.ledger != nil {
					c.ledger.Record(stillPol.SessionID(), newEpoch, tutor.LedgerTurnInterrupted, "", "interrupted", 0, 1)
				}
				c.hfMu.Unlock()
				obsPtr, obsSrc := c.captureDuplexObservationIfDue(ctx, *stillPol, stillEng, stillSandbox, newEpoch)
				if tid, err := stillEng.StreamAudioFrame(ctx, bargeFrame, obsPtr, obsSrc); err == nil && tid != "" {
					c.hfMu.Lock()
					c.hfStreamTurnID = tid
					c.hfMu.Unlock()
				}
				return dec, "", nil
			}
			c.hfMu.Lock()
			c.hfEpoch = newEpoch
			c.hfFrames = []tutor.AudioFrame{bargeFrame}
			if c.ledger != nil {
				c.ledger.Record(stillPol.SessionID(), newEpoch, tutor.LedgerTurnInterrupted, "", "interrupted", 0, 1)
			}
			c.hfMu.Unlock()
		}
		return dec, "", nil
	}

	duplexStream := eng.SupportsContinuousAudioStream()

	switch dec.VAD.Transition {
	case media.VADSpeechStarted, media.VADSpeechContinuing:
		c.lastActivityNano.Store(c.nowFn().UnixNano())
		if sched != nil {
			sched.OnUserEngaged()
		}
		if duplexStream {
			if dec.VAD.Transition == media.VADSpeechStarted && sandbox == "" && c.overlays != nil {
				c.overlays.NotifyNewTurnStarted()
			}
			c.hfMu.Lock()
			if c.hfEpoch != epoch {
				c.hfEpoch = epoch
				c.hfFrames = nil
				c.hfLastObsAt = time.Time{}
				c.hfStreamTurnID = ""
			}
			// Drain any wake pre-roll frames captured during prior VADNoChange frames (Astra P2 #11).
			// Transfer ownership. A shallow slice copy would still alias the PCM buffers.
			bufferedWake := c.hfFrames
			c.hfFrames = nil
			c.hfMu.Unlock()
			if len(bufferedWake) > 0 {
				defer func() {
					for _, bf := range bufferedWake {
						clear(bf.PCM16)
					}
				}()
			}

			obsPtr, obsSrc := c.captureDuplexObservationIfDue(ctx, *pol, eng, sandbox, epoch)
			var lastTurnID string
			attachedObs := false
			for _, bf := range bufferedWake {
				var fObs *domain.ObservationSnapshot
				if !attachedObs && obsPtr != nil {
					fObs = obsPtr
					attachedObs = true
				}
				tid, err := eng.StreamAudioFrame(ctx, bf, fObs, obsSrc)
				if err != nil {
					return dec, "", err
				}
				if tid != "" {
					lastTurnID = tid
				}
			}
			if len(wakeMerged) > 0 {
				for _, wf := range wakeMerged {
					var fObs *domain.ObservationSnapshot
					if !attachedObs && obsPtr != nil {
						fObs = obsPtr
						attachedObs = true
					}
					tid, err := eng.StreamAudioFrame(ctx, tutor.AudioFrame{
						SessionID: pol.SessionID(),
						Epoch:     epoch,
						PCM16:     slices.Clone(wf.PCM16),
					}, fObs, obsSrc)
					clear(wf.PCM16)
					if err != nil {
						return dec, "", err
					}
					if tid != "" {
						lastTurnID = tid
					}
				}
			} else {
				var fObs *domain.ObservationSnapshot
				if !attachedObs && obsPtr != nil {
					fObs = obsPtr
				}
				tid, err := eng.StreamAudioFrame(ctx, tutor.AudioFrame{
					SessionID: pol.SessionID(),
					Epoch:     epoch,
					PCM16:     slices.Clone(framePCM),
				}, fObs, obsSrc)
				if err != nil {
					return dec, "", err
				}
				lastTurnID = tid
			}
			if lastTurnID != "" {
				c.hfMu.Lock()
				c.hfStreamTurnID = lastTurnID
				c.hfMu.Unlock()
			}
			return dec, lastTurnID, nil
		}
		c.hfMu.Lock()
		if c.hfEpoch != epoch {
			c.hfEpoch = epoch
			c.hfFrames = nil
		}
		// Prepend strictly ascending pre-roll + wake frames on exact wake transition (zero duplicates).
		for _, wf := range wakeMerged {
			if len(c.hfFrames) < 6000 {
				c.hfFrames = append(c.hfFrames, tutor.AudioFrame{
					SessionID: pol.SessionID(),
					Epoch:     epoch,
					PCM16:     slices.Clone(wf.PCM16),
				})
			}
			clear(wf.PCM16)
		}
		if len(wakeMerged) == 0 && len(c.hfFrames) < 6000 {
			c.hfFrames = append(c.hfFrames, tutor.AudioFrame{
				SessionID: pol.SessionID(),
				Epoch:     epoch,
				PCM16:     slices.Clone(framePCM),
			})
		}
		c.hfMu.Unlock()
		return dec, "", nil

	case media.VADUtteranceTooShort:
		if duplexStream {
			eng.AbortDuplexTurn(true)
		}
		c.resetHandsFreeBuffers(epoch)
		return dec, "", nil

	case media.VADMaxDurationHit:
		if duplexStream {
			eng.AbortDuplexTurn(true)
		}
		c.resetHandsFreeBuffers(epoch)
		c.emitIssue(control.NewIssue(control.IssueTogglePTTTimeout))
		return dec, "", ErrPTTBlockedSafety

	case media.VADSpeechEnded:
		c.lastActivityNano.Store(c.nowFn().UnixNano())
		if duplexStream {
			obsPtr, obsSrc := c.captureDuplexObservationIfDue(ctx, *pol, eng, sandbox, epoch)
			turnID, err := eng.FlushAudioStream(ctx, obsPtr, obsSrc)
			c.hfMu.Lock()
			if turnID == "" {
				turnID = c.hfStreamTurnID
			}
			c.hfStreamTurnID = ""
			c.hfMu.Unlock()
			if err != nil {
				c.emitIssue(control.ClassifyError(err))
				return dec, "", err
			}
			if led != nil && turnID != "" {
				led.Record(pol.SessionID(), epoch, tutor.LedgerTurnSubmitted, "", "ok", 0, 1)
			}
			return dec, turnID, nil
		}
		c.hfMu.Lock()
		frames := slices.Clone(c.hfFrames)
		c.hfFrames = nil
		c.hfMu.Unlock()
		if len(frames) == 0 {
			return dec, "", nil
		}
		if sandbox == "" && c.overlays != nil {
			c.overlays.NotifyNewTurnStarted()
		}
		var obsPtr *domain.ObservationSnapshot
		var obsSrc tutor.ObservationSource
		startedSpec := false
		if sandbox == "" && pol.ScreenSharingAllowed() && c.observer != nil {
			// Run speculative STT concurrently with physical capture (exclHealth gate stays strict).
			if pcm, ok := flattenAudioFramesPCM16(frames, maxSpeculativePCMBytes); ok {
				startedSpec = c.PrestartSpeculativeSTT(ctx, pcm)
			}
			obs, err := c.capturePhysicalForTurn(ctx, *pol, eng)
			if err != nil {
				if startedSpec {
					c.AbortSpeculativeSTT()
				}
				return dec, "", err
			}
			obsPtr = &obs
			obsSrc = tutor.SourcePhysicalCapture
		}
		c.voiceRetry.RecordPending(frames, 16000)
		if c.cb.OnLocalSTTInFlight != nil && c.IsStandaloneSTTSession() {
			c.cb.OnLocalSTTInFlight(true)
		}
		turnID, err := eng.SubmitTurn(ctx, tutor.TurnRequest{
			AudioFrames:       frames,
			Observation:       obsPtr,
			ObservationSource: obsSrc,
		})
		if err != nil {
			if startedSpec {
				c.AbortSpeculativeSTT()
			}
			if c.cb.OnLocalSTTInFlight != nil {
				c.cb.OnLocalSTTInFlight(false)
			}
			if isRetryableVoiceSubmitErr(err) {
				c.promotePendingVoiceTake()
			} else {
				c.voiceRetry.ClearPending()
			}
			c.emitIssue(control.ClassifyError(err))
			return dec, "", err
		}
		if led != nil {
			led.Record(pol.SessionID(), epoch, tutor.LedgerTurnSubmitted, "", "ok", 0, len(frames))
		}
		return dec, turnID, nil
	}
	if len(wakeMerged) > 0 {
		c.hfMu.Lock()
		if c.hfEpoch != epoch {
			c.hfEpoch = epoch
			c.hfFrames = nil
		}
		for _, wf := range wakeMerged {
			if len(c.hfFrames) < 6000 {
				c.hfFrames = append(c.hfFrames, tutor.AudioFrame{
					SessionID: pol.SessionID(),
					Epoch:     epoch,
					PCM16:     slices.Clone(wf.PCM16),
				})
			}
			clear(wf.PCM16)
		}
		c.hfMu.Unlock()
	}
	return dec, "", nil
}

func (c *SessionCore) captureDuplexObservationIfDue(ctx context.Context, pol config.SessionPolicy, eng *tutor.TutorEngine, sandbox string, epoch uint64) (*domain.ObservationSnapshot, tutor.ObservationSource) {
	if sandbox != "" || !pol.ScreenSharingAllowed() || c.observer == nil {
		return nil, tutor.SourcePhysicalCapture
	}
	now := c.nowFn()
	c.hfMu.Lock()
	due := c.hfLastObsAt.IsZero() || now.Sub(c.hfLastObsAt) >= time.Second
	if due {
		c.hfLastObsAt = now
	}
	c.hfMu.Unlock()
	if !due {
		return nil, tutor.SourcePhysicalCapture
	}
	obs, err := c.capturePhysicalForTurn(ctx, pol, eng)
	if err != nil {
		c.hfMu.Lock()
		if c.hfEpoch == epoch {
			c.hfLastObsAt = time.Time{}
		}
		c.hfMu.Unlock()
		return nil, tutor.SourcePhysicalCapture
	}
	return &obs, tutor.SourcePhysicalCapture
}

func (c *SessionCore) resetHandsFreeBuffers(newEpoch uint64) {
	c.hfMu.Lock()
	for i := range c.hfFrames {
		clear(c.hfFrames[i].PCM16)
	}
	c.hfEpoch = newEpoch
	c.hfFrames = nil
	c.hfLastObsAt = time.Time{}
	c.hfStreamTurnID = ""
	c.hfMu.Unlock()
	if c.bargeInGuard != nil {
		c.bargeInGuard.Reset()
	}
	c.AbortSpeculativeSTT()
}

// SetLocalSTTRuntime updates the ephemeral in-memory loopback URL and BearerToken for
// dive-launcher's managed SenseVoice-Small STT server. Token bytes are cloned defensively,
// prior bytes are zeroed, and nothing is ever written to config files or logs.
func (c *SessionCore) SetLocalSTTRuntime(baseURL, modelID string, bearerToken []byte) {
	if c == nil {
		return
	}
	trimmedURL := strings.TrimSpace(baseURL)
	if trimmedURL != "" && !config.IsLoopbackEndpoint(trimmedURL) {
		trimmedURL = ""
	}
	c.localSTTMu.Lock()
	clear(c.localSTTToken)
	if trimmedURL == "" {
		c.localSTTBaseURL = ""
		c.localSTTModelID = ""
		c.localSTTToken = nil
	} else {
		c.localSTTBaseURL = trimmedURL
		c.localSTTModelID = strings.TrimSpace(modelID)
		if len(bearerToken) > 0 {
			c.localSTTToken = bytes.Clone(bearerToken)
		} else {
			c.localSTTToken = nil
		}
	}
	c.localSTTMu.Unlock()
}

// LocalSTTRuntimeURL returns the currently configured in-memory loopback local STT URL, if any.
func (c *SessionCore) LocalSTTRuntimeURL() string {
	if c == nil {
		return ""
	}
	c.localSTTMu.RLock()
	defer c.localSTTMu.RUnlock()
	return c.localSTTBaseURL
}

type localSTTProviderWrapper struct {
	inner        realtime.Provider
	stt          speech.Transcriber
	spec         *speech.SpeculativeSTT
	confirmShort bool
	zeroTok      func()
	events       chan realtime.Event
	synthCh      chan realtime.Event
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	closeOnce    sync.Once
}

const maxSpeculativePCMBytes = 16000 * 2 * 30 // 30s @ 16kHz mono PCM16LE

func newLocalSTTProviderWrapper(inner realtime.Provider, stt speech.Transcriber, confirmShort bool, zeroTok func()) *localSTTProviderWrapper {
	ctx, cancel := context.WithCancel(context.Background())
	var spec *speech.SpeculativeSTT
	if stt != nil {
		spec = speech.NewSpeculativeSTT(stt, 16000)
	}
	w := &localSTTProviderWrapper{
		inner:        inner,
		stt:          stt,
		spec:         spec,
		confirmShort: confirmShort,
		zeroTok:      zeroTok,
		events:       make(chan realtime.Event, 64),
		synthCh:      make(chan realtime.Event, 8),
		ctx:          ctx,
		cancel:       cancel,
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		defer close(w.events)
		inCh := inner.Events()
		for {
			// Prioritize locally emitted STT transcript / warning events before inner responses.
			select {
			case ev := <-w.synthCh:
				select {
				case w.events <- ev:
				case <-ctx.Done():
					return
				}
				continue
			default:
			}
			select {
			case <-ctx.Done():
				return
			case ev := <-w.synthCh:
				select {
				case w.events <- ev:
				case <-ctx.Done():
					return
				}
			case ev, ok := <-inCh:
				if !ok {
					return
				}
				select {
				case w.events <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return w
}

func (w *localSTTProviderWrapper) emit(ev realtime.Event) {
	select {
	case w.synthCh <- ev:
	case <-w.ctx.Done():
	}
}

func (w *localSTTProviderWrapper) Name() string { return w.inner.Name() }

func (w *localSTTProviderWrapper) Capabilities() realtime.ProviderCapabilities {
	caps := w.inner.Capabilities()
	caps.SupportsAudioInput = true
	caps.UserTranscriptCap = realtime.UserTranscriptBatchFinal
	return caps
}

func (w *localSTTProviderWrapper) Connect(ctx context.Context, policy config.SessionPolicy) error {
	return w.inner.Connect(ctx, policy)
}

// PrestartSpeculative launches a lock-free speculative transcription snapshot using an
// independent cancellable context tied to w.ctx when ctx is nil.
func (w *localSTTProviderWrapper) PrestartSpeculative(ctx context.Context, pcm []byte) {
	if w == nil || w.spec == nil || len(pcm) == 0 {
		return
	}
	parent := ctx
	if parent == nil {
		parent = w.ctx
	}
	if parent != nil && parent.Err() != nil {
		return
	}
	w.spec.Prestart(parent, pcm)
}

// AbortSpeculative cancels any in-flight speculative transcription immediately.
func (w *localSTTProviderWrapper) AbortSpeculative() {
	if w == nil || w.spec == nil {
		return
	}
	w.spec.Abort()
}

// PrestartSpeculativeSTT triggers speculative STT when exclusion health allows uploads and
// privacy is not paused (never holds pttMu or eng.mu).
// Returns true if an active localSTTProviderWrapper accepted the snapshot.
func (c *SessionCore) PrestartSpeculativeSTT(ctx context.Context, pcm []byte) bool {
	if c == nil || len(pcm) == 0 {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if c.exclHealth == nil || !c.exclHealth.CanUpload() || c.IsPrivacyPaused() {
		return false
	}
	w := c.localSTTWrapper.Load()
	if w == nil {
		return false
	}
	w.PrestartSpeculative(ctx, pcm)
	return true
}

// AbortSpeculativeSTT cancels any active speculative STT lock-free.
func (c *SessionCore) AbortSpeculativeSTT() {
	if c == nil {
		return
	}
	if w := c.localSTTWrapper.Load(); w != nil {
		w.AbortSpeculative()
	}
}

// NewConfiguredTTSClient builds a standalone TTSClient from the current config and SecretStore
// without leaking credentials outside the callback. Returns (nil, nil) when TTS is disabled or unconfigured.
func (c *SessionCore) NewConfiguredTTSClient() (*speech.TTSClient, error) {
	if c == nil {
		return nil, nil
	}
	cfg := c.Config()
	spCfg := cfg.Speech
	if !spCfg.TTSEnabled || spCfg.EffectiveTTSProvider() == config.SpeechTTSNone || strings.TrimSpace(spCfg.TTSBaseURL) == "" {
		return nil, nil
	}
	secrets := c.secrets
	localCfg := cfg.LocalLLM
	allowLAN := cfg.Privacy.AllowLANPlaintextHTTP
	customHost := normalizedHostFromURL(cfg.Provider.CustomBaseURL)
	ttsHost := normalizedHostFromURL(spCfg.TTSBaseURL)
	return speech.NewTTSClient(speech.TTSConfig{
		BaseURL:               spCfg.TTSBaseURL,
		AllowLANPlaintextHTTP: allowLAN,
		Model:                 spCfg.TTSModel,
		Voice:                 spCfg.TTSVoice,
		Speed:                 spCfg.TTSSpeed,
		Timeout:               4 * time.Second,
		APIKeyFunc: func() ([]byte, error) {
			if config.IsLoopbackEndpoint(spCfg.TTSBaseURL) {
				return resolveLoopbackToken(localCfg, spCfg.TTSBaseURL, secrets)
			}
			var fallbacks []config.SecretKey
			if vf := config.VendorFallbackSecretKeyForURL(spCfg.TTSBaseURL); vf != "" {
				fallbacks = append(fallbacks, vf)
			}
			if customHost != "" && ttsHost == customHost {
				fallbacks = append(fallbacks, config.SecretKeyCustomAPIKey)
			}
			k, _, err := config.ResolveSecretWithFallback(secrets, config.SecretKeyTTSAPIKey, fallbacks...)
			return k, err
		},
	})
}

func (w *localSTTProviderWrapper) SubmitTurn(ctx context.Context, in realtime.TurnInput) error {
	if strings.TrimSpace(in.Text) == "" && len(in.AudioPCM16) > 0 && w.stt != nil {
		var flat bytes.Buffer
		for _, ch := range in.AudioPCM16 {
			_, _ = flat.Write(ch)
		}
		var transcribed string
		if flat.Len() > 0 {
			var err error
			if w.spec != nil {
				transcribed, err = w.spec.Commit(ctx, flat.Bytes())
			} else {
				transcribed, err = w.stt.Transcribe(ctx, flat.Bytes(), 16000)
			}
			if err != nil {
				w.emit(realtime.Event{
					Kind:       realtime.EventError,
					SessionID:  in.SessionID,
					Epoch:      in.Epoch,
					TurnID:     in.TurnID,
					ObservedAt: time.Now(),
					ReasonCode: "stt_failed",
					Err:        err,
				})
				return err
			}
		}
		rawText := strings.TrimSpace(transcribed)
		if tutor.IsEmptyOrNoiseTranscript(rawText) {
			w.emit(realtime.Event{
				Kind:       realtime.EventWarning,
				SessionID:  in.SessionID,
				Epoch:      in.Epoch,
				TurnID:     in.TurnID,
				ObservedAt: time.Now(),
				ReasonCode: "stt_empty_or_noise",
				Text:       rawText,
			})
			w.emit(realtime.Event{
				Kind:       realtime.EventTurnComplete,
				SessionID:  in.SessionID,
				Epoch:      in.Epoch,
				TurnID:     in.TurnID,
				ObservedAt: time.Now(),
			})
			return nil
		}
		if w.confirmShort && tutor.IsShortAccidentalUtterance(rawText) {
			w.emit(realtime.Event{
				Kind:       realtime.EventWarning,
				SessionID:  in.SessionID,
				Epoch:      in.Epoch,
				TurnID:     in.TurnID,
				ObservedAt: time.Now(),
				ReasonCode: "stt_short_confirm",
				Text:       rawText,
			})
			w.emit(realtime.Event{
				Kind:       realtime.EventTurnComplete,
				SessionID:  in.SessionID,
				Epoch:      in.Epoch,
				TurnID:     in.TurnID,
				ObservedAt: time.Now(),
			})
			return nil
		}
		w.emit(realtime.Event{
			Kind:       realtime.EventUserTranscript,
			SessionID:  in.SessionID,
			Epoch:      in.Epoch,
			TurnID:     in.TurnID,
			ObservedAt: time.Now(),
			Text:       rawText,
		})
		in.Text = rawText
		in.AudioPCM16 = nil
	}
	return w.inner.SubmitTurn(ctx, in)
}

func (w *localSTTProviderWrapper) CancelTurn(ctx context.Context, prevEpoch, newEpoch uint64) error {
	w.AbortSpeculative()
	return w.inner.CancelTurn(ctx, prevEpoch, newEpoch)
}

func (w *localSTTProviderWrapper) SetPrivacyPaused(paused bool) {
	if p, ok := w.inner.(interface{ SetPrivacyPaused(bool) }); ok {
		p.SetPrivacyPaused(paused)
	}
}

func (w *localSTTProviderWrapper) SendMuteHint(ctx context.Context, muted bool) error {
	if mp, ok := w.inner.(realtime.MuteHintProvider); ok {
		return mp.SendMuteHint(ctx, muted)
	}
	return nil
}

func (w *localSTTProviderWrapper) Events() <-chan realtime.Event { return w.events }

func (w *localSTTProviderWrapper) Close() error {
	var err error
	w.closeOnce.Do(func() {
		w.AbortSpeculative()
		w.cancel()
		if w.inner != nil {
			err = w.inner.Close()
		}
		w.wg.Wait()
		if w.zeroTok != nil {
			w.zeroTok()
		}
	})
	return err
}

// IsOnsetLocked reports whether TutorEngine's acoustic onset pre-lock is currently active and unexpired.
func (c *SessionCore) IsOnsetLocked() bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	eng := c.activeEngine
	c.opMu.Unlock()
	if eng == nil {
		return false
	}
	return eng.IsOnsetLocked()
}

// HandleSpeechOnset engages TutorEngine's acoustic OnsetGuard and playback ducking while speaking or acting.
func (c *SessionCore) HandleSpeechOnset() uint64 {
	if c == nil {
		return 0
	}
	c.opMu.Lock()
	eng := c.activeEngine
	c.opMu.Unlock()
	if eng == nil {
		return 0
	}
	return eng.HandleSpeechOnset()
}

// DiscardEchoOnset discards a spurious TTS echo / click-pop onset token.
func (c *SessionCore) DiscardEchoOnset(token uint64) bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	eng := c.activeEngine
	c.opMu.Unlock()
	if eng == nil {
		return false
	}
	return eng.DiscardEchoOnset(token)
}

// IsStandaloneSTTSession reports whether the active session uses a Custom provider with standalone STT
// (where EventUserTranscript fires once with a complete final transcript rather than streaming partials).
func (c *SessionCore) IsStandaloneSTTSession() bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	pol := c.activePolicy
	c.opMu.Unlock()
	if pol == nil || !pol.Speech().CanTranscribeAudio() {
		return false
	}
	if pol.Provider() == config.ProviderCustom {
		return true
	}
	return pol.Speech().EffectiveSTTProvider() == config.SpeechSTTLocalSenseVoice && c.LocalSTTRuntimeURL() != ""
}

// IsBatchFinalUserTranscriptSession reports whether the active session's provider emits complete
// final user transcripts per turn (e.g. Qwen & OpenAI Realtime) rather than streaming partials,
// allowing 0ms voice-to-execution dispatch without waiting for a settle debounce.
func (c *SessionCore) IsBatchFinalUserTranscriptSession() bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	eng := c.activeEngine
	hasPol := c.activePolicy != nil
	capVal := c.activeTranscriptCap
	c.opMu.Unlock()
	if eng == nil || !hasPol || capVal != realtime.UserTranscriptBatchFinal {
		return false
	}
	ph := eng.Phase()
	return ph != control.SessionPhaseStopped && ph != control.SessionPhaseStoppedForSafety
}

// ShouldClientAutoEndpoint reports whether unified-bar/toggle PTT should apply client-side
// adaptive silence endpointing without risking double-commits against server-side VAD.
func (c *SessionCore) ShouldClientAutoEndpoint() bool {
	if c == nil {
		return false
	}
	c.opMu.Lock()
	pol := c.activePolicy
	c.opMu.Unlock()
	if pol == nil {
		return false
	}
	if pol.Provider() == config.ProviderCustom {
		return pol.Speech().CanTranscribeAudio()
	}
	switch pol.Provider() {
	case config.ProviderMock, config.ProviderQwen, config.ProviderOpenAI, config.ProviderGemini:
		// All verified manual-VAD / turn_detection:null providers.
		return true
	default:
		return false
	}
}

package ui

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	customprov "github.com/web-casa/divemakeup/internal/adapters/realtime/custom"
	doubaoprov "github.com/web-casa/divemakeup/internal/adapters/realtime/doubao"
	"github.com/web-casa/divemakeup/internal/adapters/realtime/gemini"
	minicpmprov "github.com/web-casa/divemakeup/internal/adapters/realtime/minicpm"
	mockprov "github.com/web-casa/divemakeup/internal/adapters/realtime/mock"
	openaiprov "github.com/web-casa/divemakeup/internal/adapters/realtime/openai"
	"github.com/web-casa/divemakeup/internal/adapters/realtime/qwen"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/realtime"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
	"github.com/web-casa/divemakeup/internal/media"
	"github.com/web-casa/divemakeup/internal/media/speech"
	"github.com/web-casa/divemakeup/internal/privacy"
	"github.com/web-casa/divemakeup/internal/telemetry"
)

// ProviderBuilder constructs a realtime.Provider for a frozen SessionPolicy.
type ProviderBuilder func(policy config.SessionPolicy, secrets config.SecretReader, budget *control.SessionBudget) (realtime.Provider, error)

// DefaultProviderBuilder constructs the verified read-only provider (mock, qwen, gemini, openai, or custom).
func DefaultProviderBuilder(policy config.SessionPolicy, secrets config.SecretReader, budget *control.SessionBudget) (realtime.Provider, error) {
	return defaultProviderBuilderWithSTTOverride(policy, secrets, budget, "", "", nil)
}

func defaultProviderBuilderWithSTTOverride(
	policy config.SessionPolicy,
	secrets config.SecretReader,
	budget *control.SessionBudget,
	localSTTBaseURL string,
	localSTTModelID string,
	localSTTTokenFn func() ([]byte, error),
) (realtime.Provider, error) {
	return defaultProviderBuilderWithSTTOverrideAndConfig(policy, secrets, budget, "", localSTTBaseURL, localSTTModelID, localSTTTokenFn)
}

func defaultProviderBuilderWithSTTOverrideAndConfig(
	policy config.SessionPolicy,
	secrets config.SecretReader,
	budget *control.SessionBudget,
	cfgPath string,
	localSTTBaseURL string,
	localSTTModelID string,
	localSTTTokenFn func() ([]byte, error),
) (realtime.Provider, error) {
	langDirective := TutorLanguageDirective(policy.ResponseLanguage())
	// Realtime providers fix their instructions per session, so the response style goes in
	// here. The custom provider applies it per turn instead.
	if policy.Provider() != config.ProviderCustom {
		if style := config.ResponseStyleFor(policy.TurnStyle(), policy.DecisionVerifyMode()).Directive(); style != "" {
			langDirective = strings.TrimSpace(style + "\n\n" + langDirective)
		}
	}
	if strings.TrimSpace(cfgPath) != "" {
		if instrPath := config.DefaultInstructionsPath(cfgPath); instrPath != "" {
			if rawInstr, err := config.LoadUserInstructions(instrPath); err == nil {
				if sec := config.FormatUserInstructionsPromptSection(rawInstr); sec != "" {
					if langDirective != "" {
						langDirective += "\n\n" + sec
					} else {
						langDirective = sec
					}
				}
			}
		}
	}
	realtimeVoice := strings.TrimSpace(policy.Speech().RealtimeVoice)
	nonOpenAIVoice := realtimeVoice
	if strings.EqualFold(nonOpenAIVoice, config.DefaultTTSVoice) {
		nonOpenAIVoice = ""
	}
	switch policy.Provider() {
	case config.ProviderMock:
		return mockprov.NewProvider(mockprov.Options{
			Language: policy.ResponseLanguage(),
		}), nil
	case config.ProviderQwen:
		if secrets == nil {
			return nil, config.ErrSecretStoreUnsupported
		}
		return qwen.NewProvider(qwen.Options{
			Secrets:           secrets,
			Budget:            budget,
			Voice:             nonOpenAIVoice,
			LanguageDirective: langDirective,
		})
	case config.ProviderGemini:
		if secrets == nil {
			return nil, config.ErrSecretStoreUnsupported
		}
		return gemini.NewProvider(gemini.Options{
			Secrets:           secrets,
			Budget:            budget,
			Voice:             nonOpenAIVoice,
			LanguageDirective: langDirective,
		})
	case config.ProviderOpenAI:
		if secrets == nil {
			return nil, config.ErrSecretStoreUnsupported
		}
		return openaiprov.NewProvider(openaiprov.Options{
			Secrets:           secrets,
			Budget:            budget,
			Voice:             realtimeVoice,
			LanguageDirective: langDirective,
		})
	case config.ProviderDoubao:
		if secrets == nil {
			return nil, config.ErrSecretStoreUnsupported
		}
		doubaoVoice := policy.DoubaoVoice()
		if doubaoVoice == "" || (doubaoVoice == config.DefaultDoubaoVoice && nonOpenAIVoice != "") {
			doubaoVoice = nonOpenAIVoice
		}
		return doubaoprov.NewProvider(doubaoprov.Options{
			Secrets:           secrets,
			Budget:            budget,
			Voice:             doubaoVoice,
			LanguageDirective: langDirective,
		})
	case config.ProviderMiniCPM:
		if secrets == nil {
			if policy.MiniCPMAPIKeyOptional() {
				secrets = config.NewMemorySecretStore()
			} else {
				return nil, config.ErrSecretStoreUnsupported
			}
		}
		return minicpmprov.NewProvider(minicpmprov.Options{
			Secrets:           secrets,
			Budget:            budget,
			LanguageDirective: langDirective,
			TextOnly:          policy.Speech().RealtimeTextOnly,
		})
	case config.ProviderCustom:
		if secrets == nil {
			if policy.CustomAPIKeyOptional() || config.IsKeylessLocalEndpoint(policy.Endpoint(), policy.AllowLANPlaintextHTTP()) {
				secrets = config.NewMemorySecretStore()
			} else {
				return nil, config.ErrSecretStoreUnsupported
			}
		}
		spCfg := policy.Speech()
		localCfg := policy.LocalLLM()
		customHost := normalizedHostFromURL(policy.Endpoint())
		var sttClient speech.Transcriber
		if spCfg.CanTranscribeAudio() {
			if spCfg.EffectiveSTTProvider() == config.SpeechSTTLocalSenseVoice && strings.TrimSpace(localSTTBaseURL) != "" {
				model := strings.TrimSpace(localSTTModelID)
				if model == "" {
					model = spCfg.STTModel
				}
				if model == "" {
					model = config.DefaultLocalSTTModelID
				}
				if c, err := speech.NewSTTClient(speech.STTConfig{
					BaseURL:               strings.TrimSpace(localSTTBaseURL),
					AllowLANPlaintextHTTP: false,
					Model:                 model,
					APIKeyFunc:            localSTTTokenFn,
				}); err == nil {
					sttClient = c
				}
			} else if spCfg.EffectiveSTTProvider() != config.SpeechSTTLocalSenseVoice && strings.TrimSpace(spCfg.STTBaseURL) != "" {
				sttHost := normalizedHostFromURL(spCfg.STTBaseURL)
				if c, err := speech.NewSTTClient(speech.STTConfig{
					BaseURL:               spCfg.STTBaseURL,
					AllowLANPlaintextHTTP: policy.AllowLANPlaintextHTTP(),
					Model:                 spCfg.STTModel,
					APIKeyFunc: func() ([]byte, error) {
						if config.IsLoopbackEndpoint(spCfg.STTBaseURL) {
							return resolveLoopbackToken(localCfg, spCfg.STTBaseURL, secrets)
						}
						var fallbacks []config.SecretKey
						if vf := config.VendorFallbackSecretKeyForURL(spCfg.STTBaseURL); vf != "" {
							fallbacks = append(fallbacks, vf)
						}
						// Pi P1-2: ONLY reuse Custom primary key if host strictly matches (never leak cross-vendor keys!).
						if customHost != "" && sttHost == customHost {
							fallbacks = append(fallbacks, config.SecretKeyCustomAPIKey)
						}
						k, _, err := config.ResolveSecretWithFallback(secrets, config.SecretKeySTTAPIKey, fallbacks...)
						return k, err
					},
				}); err == nil {
					sttClient = c
				}
			}
		}
		var ttsClient *speech.TTSClient
		if spCfg.TTSEnabled && spCfg.EffectiveTTSProvider() != config.SpeechTTSNone && strings.TrimSpace(spCfg.TTSBaseURL) != "" {
			ttsHost := normalizedHostFromURL(spCfg.TTSBaseURL)
			if c, err := speech.NewTTSClient(speech.TTSConfig{
				BaseURL:               spCfg.TTSBaseURL,
				AllowLANPlaintextHTTP: policy.AllowLANPlaintextHTTP(),
				Model:                 spCfg.TTSModel,
				Voice:                 spCfg.TTSVoice,
				Speed:                 spCfg.TTSSpeed,
				APIKeyFunc: func() ([]byte, error) {
					if config.IsLoopbackEndpoint(spCfg.TTSBaseURL) {
						return resolveLoopbackToken(localCfg, spCfg.TTSBaseURL, secrets)
					}
					var fallbacks []config.SecretKey
					if vf := config.VendorFallbackSecretKeyForURL(spCfg.TTSBaseURL); vf != "" {
						fallbacks = append(fallbacks, vf)
					}
					// Pi P1-2: ONLY reuse Custom primary key if host strictly matches.
					if customHost != "" && ttsHost == customHost {
						fallbacks = append(fallbacks, config.SecretKeyCustomAPIKey)
					}
					k, _, err := config.ResolveSecretWithFallback(secrets, config.SecretKeyTTSAPIKey, fallbacks...)
					return k, err
				},
			}); err == nil {
				ttsClient = c
			}
		}
		if fb := config.VendorFallbackSecretKeyForURL(policy.Endpoint()); fb != "" {
			secrets = primaryFallbackSecretReader{
				base:      secrets,
				primary:   config.SecretKeyCustomAPIKey,
				fallbacks: []config.SecretKey{fb},
			}
		}
		return customprov.NewProvider(customprov.Options{
			Secrets:               secrets,
			Budget:                budget,
			LanguageDirective:     langDirective,
			DisableThinking:       policy.DisableThinking(),
			ReasoningEffort:       policy.ReasoningEffort(),
			LocalLLM:              localCfg,
			STT:                   sttClient,
			TTS:                   ttsClient,
			ConfirmShortUtterance: spCfg.ConfirmShortUtterance,
		})
	default:
		return nil, fmt.Errorf("session: unsupported provider %q", policy.Provider())
	}
}

// IsLiveSharingActive reports whether a live desktop screen-sharing session (NOT an offline sandbox)
// is active OR a lifecycle start/reauth transition is currently in flight (Codex P1-1: prevents
// Replay idle shortcut from racing with an in-progress StartLiveSession).
func (c *SessionCore) IsLiveSharingActive() bool {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	if c.transitioning {
		return true
	}
	return c.activePolicy != nil && c.activeSandboxID == "" && c.activePolicy.ScreenSharingAllowed()
}

// IsLiveSharingSessionActive reports whether an actual live screen-sharing session
// (excluding offline sandboxes, ShareDisabled sessions, and unrelated transitions) is active.
func (c *SessionCore) IsLiveSharingSessionActive() bool {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	return c.activeEngine != nil && c.activePolicy != nil && c.activeSandboxID == "" && c.activePolicy.ScreenSharingAllowed()
}

func (c *SessionCore) applySharingOverlayIfLatest(gen uint64, active bool, authorizedIDs []string) {
	c.overlaySyncMu.Lock()
	defer c.overlaySyncMu.Unlock()
	if c.sharingStateGen.Load() != gen {
		return
	}
	if active {
		c.overlays.SetSharingActiveDisplays(true, authorizedIDs)
	} else {
		c.overlays.SetSharingActive(false)
	}
}

func buildSessionBudget(pol config.SessionPolicy) *control.SessionBudget {
	var limits control.BudgetLimits
	switch pol.Provider() {
	case config.ProviderGemini:
		limits = control.DefaultGeminiLiveLimits()
	default:
		limits = control.DefaultQwenLimits()
	}
	if pol.MaxSessionDuration() > 0 {
		limits.MaxSessionDuration = pol.MaxSessionDuration()
	}
	limits.SoftCostWarningUSD = pol.SoftCostWarningUSD()
	limits.MaxEstimatedCostUSD = pol.HardCostLimitUSD()
	return control.NewSessionBudget(limits)
}

// closeEngineAsync closes oldEngine off the UI main thread while tracking it in closeWg so
// SessionCore.Close() waits cleanly and UI Stop/Topology callbacks never freeze (Pi P2-3).
func (c *SessionCore) closeEngineAsync(oldEngine *tutor.TutorEngine) {
	if oldEngine == nil {
		return
	}
	c.closeWg.Add(1)
	go func() {
		defer c.closeWg.Done()
		_ = oldEngine.Close()
	}()
}

// StartSandboxSession launches an offline zero-network, zero-permission session bound strictly
// to ProviderMock and one of the 3 canonical sandboxes (FlyerAnnotate, GuideFinder, MockForm).
// Serialized under transitioning so concurrent starts/saves never leak dual engines (Pi P1-2).
func (c *SessionCore) StartSandboxSession(ctx context.Context, sandboxID string) error {
	spec, ok := tutor.SandboxByID(sandboxID)
	if !ok {
		return fmt.Errorf("session: unknown sandbox %q", sandboxID)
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
	c.transitioning = true
	cfg := c.cfg.Clone()
	prev := c.activeEngine
	c.opMu.Unlock()

	defer func() {
		c.opMu.Lock()
		c.transitioning = false
		c.opMu.Unlock()
	}()

	if _, ok := c.overlays.DisplayOverlayGeometry(spec.DisplayID); !ok {
		_, _ = c.overlays.BindDisplay(spec.DisplayID, spec.LogicalSize, domain.Point{}, 0)
	}

	cfg.Provider.Active = config.ProviderMock
	cfg.Share = config.ShareConfig{
		DefaultShareMode:     domain.SharePinnedDisplay,
		AuthorizedDisplayIDs: []string{spec.DisplayID},
		IncludeSecondaryTile: false,
	}

	// Tear down previous engine cleanly BEFORE starting replacement (guarantees <= 1 active provider).
	if prev != nil {
		c.AbortPTT(PTTSourceAny, 0, false)
		var prevStopGen uint64
		c.opMu.Lock()
		if c.activeEngine == prev {
			c.activeEngine = nil
			c.activePolicy = nil
			c.activeResolvedSecretSlot = ""
			c.activeSandboxID = ""
			prevStopGen = c.sharingStateGen.Add(1)
		}
		c.opMu.Unlock()
		c.localSTTWrapper.Store(nil)
		if prevStopGen != 0 {
			c.applySharingOverlayIfLatest(prevStopGen, false, nil)
		}
		_ = prev.Close()
	}

	seq := c.sessionSeq.Add(1)
	ep := c.epochs.Current()
	if seq > 1 || prev != nil {
		ep = c.epochs.Revoke(domain.RevokeEscPause, "start sandbox session").NewEpoch
	}
	c.opMu.Lock()
	preGen := c.sharingStateGen.Add(1)
	c.opMu.Unlock()
	c.applySharingOverlayIfLatest(preGen, false, nil)
	c.overlays.ClearAll(ep)
	sid := fmt.Sprintf("sandbox-%s-%d", spec.ID, seq)
	pol, err := config.BuildSessionPolicy(config.SessionPolicyInput{
		Config:           cfg,
		SessionID:        sid,
		Epoch:            ep,
		PinnedDisplayID:  spec.DisplayID,
		MicAllowed:       false,
		ResponseLanguage: string(c.EffectiveLanguage()),
		CreatedAt:        c.nowFn(),
	})
	if err != nil {
		return err
	}
	budget := buildSessionBudget(pol)
	prov, err := c.buildProv(pol, nil, budget)
	if err != nil {
		return err
	}
	syncAudioSinkPlaybackRate(c.audio, pol.Provider(), pol.Speech().TTSSpeed)
	eng, err := tutor.NewTutorEngine(tutor.Options{
		Policy:          pol,
		Provider:        prov,
		Epochs:          c.epochs,
		State:           c.state,
		Budget:          budget,
		Overlay:         c.overlays,
		Audio:           c.audio,
		Revisions:       c.overlays,
		ExclusionHealth: c.exclHealth,
		Callbacks:       c.buildEngineCallbacks(spec.ID, sid),
		NowFn:           c.nowFn,
	})
	if err != nil {
		_ = prov.Close()
		return err
	}
	if err := eng.Start(ctx); err != nil {
		_ = eng.Close()
		return err
	}

	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		_ = eng.Close()
		return errors.New("session: core closed")
	}
	c.activeEngine = eng
	c.activePolicy = &pol
	c.activeResolvedSecretSlot = ""
	c.activeTranscriptCap = prov.Capabilities().UserTranscriptCap
	c.activeSandboxID = spec.ID
	c.prevTargetRect = domain.Rect{}
	c.prevTargetWin = domain.WindowIdentity{}
	c.echoGate.Reset(ep)
	c.resetHandsFreeBuffers(ep)
	sbGen := c.sharingStateGen.Add(1)
	c.opMu.Unlock()

	c.clearIssue()
	// Offline sandbox runs against synthetic fixture frames, NOT live OS desktop screen sharing.
	// Keep sharingActive=false so idle full-screen Overlay windows stay Hidden until actual
	// sandbox annotations arrive or the user explicitly starts a live desktop sharing session.
	c.applySharingOverlayIfLatest(sbGen, false, nil)
	c.notifyPhase(control.SessionPhaseActive, ep)
	return nil
}

// StartLiveSession starts a real desktop Tutor session (Mock, Qwen, or Gemini) under the
// serialized transitioning gate (Pi P1-2):
//  1. Validates config, BYOK key, M1 permissions, live display topology, and ExclusionHealth
//     BEFORE tearing down any currently running session (so failed starts never destroy healthy state!).
//  2. Serializes against concurrent StartLiveSession / SaveConfig / SaveAPIKey so dual providers
//     and stale-config starts are impossible.
func (c *SessionCore) StartLiveSession(ctx context.Context) error {
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return errors.New("session: core closed")
	}
	if c.transitioning {
		c.opMu.Unlock()
		return ErrReauthInProgress
	}
	// Codex P1-25: Refuse to restart live desktop sharing while Replay window is open without verified exclusion!
	if c.replayVisible.Load() && !c.IsExclusionVerified() {
		c.opMu.Unlock()
		return errors.New("session: cannot start screen sharing while Replay window is open without verified capture exclusion")
	}
	c.transitioning = true
	myStopSeq := c.stopSeq.Load()
	c.startGen++
	myStartGen := c.startGen
	startCtx, startCancel := context.WithCancel(ctx)
	c.startCancel = startCancel
	cfg := c.cfg.Clone()
	startConsentRev := c.consentRev.Load()
	liveDisplays := slices.Clone(c.liveDisplays)
	prev := c.activeEngine
	c.opMu.Unlock()

	isAborted := func() bool {
		return c.stopSeq.Load() != myStopSeq || startCtx.Err() != nil
	}

	holdingTransition := true
	defer func() {
		startCancel()
		if !holdingTransition {
			return
		}
		c.opMu.Lock()
		if c.startGen == myStartGen {
			c.startCancel = nil
		}
		c.transitioning = false
		c.opMu.Unlock()
	}()
	preparedLiveProtection := false
	startedOK := false
	defer func() {
		if !startedOK && preparedLiveProtection && c.cb.OnPrepareLiveCaptureProtection != nil {
			if !c.IsLiveSharingSessionActive() {
				c.cb.OnPrepareLiveCaptureProtection(false)
			}
		}
	}()

	if err := cfg.Validate(); err != nil {
		c.emitIssue(control.ClassifyError(err))
		return err
	}

	var secretReader config.SecretReader
	var resolvedPrimarySlot config.SecretKey
	if sk := cfg.Provider.ActiveSecretKey(); sk != "" {
		keyOptional := (cfg.Provider.Active == config.ProviderCustom && config.IsKeylessLocalEndpoint(cfg.Provider.CustomBaseURL, cfg.Privacy.AllowLANPlaintextHTTP)) ||
			(cfg.Provider.Active == config.ProviderMiniCPM && config.IsKeylessMiniCPMEndpoint(cfg.Provider.MiniCPMEndpoint, cfg.Privacy.AllowLANPlaintextHTTP))
		if c.secrets == nil {
			if keyOptional {
				secretReader = config.NewMemorySecretStore()
			} else {
				c.emitIssue(control.NewIssue(control.IssueSecretStoreUnavailable))
				return config.ErrSecretStoreUnsupported
			}
		} else {
			fallbacks := config.FallbackSecretKeysForPrimary(cfg.Provider)
			has, matchedSlot, err := config.HasSecretWithFallback(c.secrets, sk, fallbacks...)
			if err != nil && !keyOptional {
				c.emitIssue(control.ClassifyError(err))
				return err
			}
			if !has && !keyOptional {
				c.emitIssue(control.NewIssue(control.IssueAPIKeyMissing))
				return config.ErrSecretNotFound
			}
			if has {
				resolvedPrimarySlot = matchedSlot
			}
			secretReader = c.secrets
			if len(fallbacks) > 0 {
				secretReader = primaryFallbackSecretReader{base: c.secrets, primary: sk, fallbacks: fallbacks}
			}
		}
	}

	perms := c.queryPermissions()
	if cfg.Share.DefaultShareMode != domain.ShareDisabled && !perms.ScreenGranted() {
		c.emitIssue(control.NewIssue(control.IssueScreenPermissionRequired))
		return errors.New("session: screen recording permission required")
	}
	// Custom HTTP models accept audio ONLY when standalone STT is configured (Astra R07 + v0.3.0 STT).
	providerSupportsAudio := cfg.Provider.Active != config.ProviderCustom || cfg.Speech.CanTranscribeAudio()
	micAllowed := providerSupportsAudio && cfg.Audio.MicEnabled && perms.MicGranted()
	micAdvisoryNeeded := providerSupportsAudio && cfg.Audio.MicEnabled && !perms.MicGranted()

	visibleIDs := make([]string, 0, len(liveDisplays))
	for _, d := range liveDisplays {
		visibleIDs = append(visibleIDs, d.DisplayID)
	}
	validIDs, _, hasAuth := config.ValidateAuthorizedDisplaysAgainstTopology(cfg.Share, visibleIDs)
	pinnedID := ""
	if cfg.Share.DefaultShareMode == domain.SharePinnedDisplay {
		if !hasAuth || len(validIDs) != 1 {
			c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
			return privacy.ErrNoAuthorizedDisplay
		}
		pinnedID = validIDs[0]
	} else if cfg.Share.DefaultShareMode != domain.ShareDisabled && !hasAuth {
		c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
		return privacy.ErrNoAuthorizedDisplay
	}

	// Build candidate policy first and run mandatory ExclusionHealth verification BEFORE tearing down prev.
	probePol, err := config.BuildSessionPolicy(config.SessionPolicyInput{
		Config:           cfg,
		SessionID:        "verify-probe",
		Epoch:            c.epochs.Current(),
		PinnedDisplayID:  pinnedID,
		MicAllowed:       micAllowed,
		ResponseLanguage: string(c.EffectiveLanguage()),
		CreatedAt:        c.nowFn(),
	})
	if err != nil {
		c.emitIssue(control.ClassifyError(err))
		return err
	}
	if probePol.ScreenSharingAllowed() {
		if isAborted() {
			return context.Canceled
		}
		if c.observer != nil {
			if prep, ok := c.observer.(capturePreparer); ok {
				if err := c.runPrepareCapture(startCtx, prep); err != nil {
					if !errors.Is(err, context.Canceled) && c.stopSeq.Load() == myStopSeq {
						c.emitIssue(control.ClassifyError(err))
					}
					if isAborted() {
						return context.Canceled
					}
					return err
				}
			}
		}
		if isAborted() {
			return context.Canceled
		}
		// Enable OS capture-exclusion protection (e.g. Windows WDA_EXCLUDEFROMCAPTURE) on our own
		// windows BEFORE running the self-pollution verification probe so visible own windows are
		// not falsely reported as unprotected/degraded on the first capture.
		if c.cb.OnPrepareLiveCaptureProtection != nil {
			preparedLiveProtection = true
			if !c.cb.OnPrepareLiveCaptureProtection(true) {
				err := errors.New("session: timed out applying window capture protection before live capture")
				if !isAborted() {
					c.emitIssue(control.ClassifyError(err))
					return err
				}
				return context.Canceled
			}
		}
		if isAborted() {
			return context.Canceled
		}
		if c.observer != nil {
			if err := c.verifyExclusionHealth(startCtx, probePol, true); err != nil {
				if isAborted() || errors.Is(err, context.Canceled) {
					return context.Canceled
				}
				return err
			}
		}
	}

	if isAborted() {
		return context.Canceled
	}

	// Validation & ExclusionHealth succeeded: now tear down prior engine cleanly before connecting new provider.
	if prev != nil {
		c.AbortPTT(PTTSourceAny, 0, false)
		var prevStopGen uint64
		c.opMu.Lock()
		if c.activeEngine == prev {
			c.activeEngine = nil
			c.activePolicy = nil
			c.activeResolvedSecretSlot = ""
			c.activeSandboxID = ""
			prevStopGen = c.sharingStateGen.Add(1)
		}
		c.opMu.Unlock()
		c.localSTTWrapper.Store(nil)
		if prevStopGen != 0 {
			c.applySharingOverlayIfLatest(prevStopGen, false, nil)
		}
		_ = prev.Close()
	}

	seq := c.sessionSeq.Add(1)
	ep := c.epochs.Current()
	if seq > 1 || prev != nil {
		ep = c.epochs.Revoke(domain.RevokeEscPause, "start live tutor session").NewEpoch
	}
	c.overlays.ClearAll(ep)
	sid := fmt.Sprintf("live-%s-%d", cfg.Provider.Active, seq)
	c.resetSessionCostTracking(sid)
	pol, err := config.BuildSessionPolicy(config.SessionPolicyInput{
		Config:           cfg,
		SessionID:        sid,
		Epoch:            ep,
		PinnedDisplayID:  pinnedID,
		MicAllowed:       micAllowed,
		ResponseLanguage: string(c.EffectiveLanguage()),
		CreatedAt:        c.nowFn(),
	})
	if err != nil {
		c.emitIssue(control.ClassifyError(err))
		return err
	}

	budget := buildSessionBudget(pol)
	prov, err := c.buildProviderForPolicy(pol, secretReader, budget)
	if err != nil {
		c.emitIssue(control.ClassifyError(err))
		return err
	}

	syncAudioSinkPlaybackRate(c.audio, pol.Provider(), pol.Speech().TTSSpeed)
	eng, err := tutor.NewTutorEngine(tutor.Options{
		Policy:          pol,
		Provider:        prov,
		Epochs:          c.epochs,
		State:           c.state,
		Budget:          budget,
		Overlay:         c.overlays,
		Audio:           c.audio,
		Revisions:       c.overlays,
		ExclusionHealth: c.exclHealth,
		Decider:         c.ActiveDecisionRouter(),
		Callbacks:       c.buildEngineCallbacks("", sid),
		NowFn:           c.nowFn,
	})
	if err != nil {
		_ = prov.Close()
		c.emitIssue(control.ClassifyError(err))
		return err
	}

	if isAborted() {
		_ = eng.Close()
		return context.Canceled
	}
	if err := eng.Start(startCtx); err != nil {
		_ = eng.Close()
		if isAborted() || errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		c.emitIssue(control.ClassifyError(err))
		return err
	}

	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		_ = eng.Close()
		return errors.New("session: core closed")
	}
	if c.stopSeq.Load() != myStopSeq || startCtx.Err() != nil {
		c.opMu.Unlock()
		_ = eng.Close()
		return context.Canceled
	}
	// Codex P1-1: Re-check replayVisible atomically under opMu right before installing the live engine!
	if c.replayVisible.Load() && pol.ScreenSharingAllowed() && !c.IsExclusionVerified() {
		c.opMu.Unlock()
		_ = eng.Close()
		return errors.New("session: cannot activate screen sharing while Replay window is open without verified capture exclusion")
	}
	_ = startConsentRev
	c.activeEngine = eng
	c.activePolicy = &pol
	c.activeResolvedSecretSlot = resolvedPrimarySlot
	c.activeTranscriptCap = prov.Capabilities().UserTranscriptCap
	if w, ok := prov.(*localSTTProviderWrapper); ok {
		c.localSTTWrapper.Store(w)
	} else {
		c.localSTTWrapper.Store(nil)
	}
	c.activeSandboxID = ""
	c.prevTargetRect = domain.Rect{}
	c.prevTargetWin = domain.WindowIdentity{}
	c.privacyPaused.Store(false)
	c.lastActivityNano.Store(c.nowFn().UnixNano())
	gateCfg := media.DefaultEchoGateConfig()
	gateCfg.Route = toMediaRoute(cfg.Audio.OutputRoute)
	gateCfg.PlaybackRef = c.playbackRef
	gateCfg.EnableExperimentalEchoFilter = pol.EnableExperimentalEchoFilter()
	c.echoGate = media.NewEchoGate(ep, c.clock, gateCfg)
	swCfg := media.DefaultSleepWakeConfig()
	swCfg.PreRollMillis = pol.PreRollMillis()
	var activeJudge tutor.TurnJudge = heuristicTurnJudgeAdapter{}
	if pol.EnableFastTurnJudge() {
		if fj, fjErr := tutor.NewOpenAICompatTurnJudge(tutor.OpenAICompatTurnJudgeOptions{
			Policy:  pol,
			Secrets: secretReader,
			Budget:  budget,
			IsFresh: func(sessID string, checkEp, _, _ uint64) bool {
				c.opMu.Lock()
				curEng := c.activeEngine
				curPol := c.activePolicy
				c.opMu.Unlock()
				if curEng == nil || curPol == nil {
					return false
				}
				return curPol.SessionID() == sessID && curEng.CurrentEpoch() == checkEp && !c.isPrivacyPaused(curPol)
			},
			NowFn: c.nowFn,
		}); fjErr == nil {
			activeJudge = fj
		}
	}
	c.hfMu.Lock()
	c.sleepWake = media.NewSleepWakeController(swCfg)
	c.ledger = tutor.NewSessionLedger(pol.SessionID(), ep, 256, c.nowFn)
	c.scheduler = tutor.NewPoliteScheduler(pol.SessionID(), tutor.DefaultPoliteSchedulerConfig(), c.nowFn)
	c.turnJudge = activeJudge
	c.hfMu.Unlock()
	c.resetHandsFreeBuffers(ep)
	// Keep c.transitioning = true (holdingTransition = true) until idle watcher, automatic
	// Hands-Free startup, sharing-border activation, and phase notification complete (Shard B P1-2).
	c.opMu.Unlock()

	if isAborted() {
		c.uninstallAbortedStartupEngine(eng, pol.SessionID(), false)
		return context.Canceled
	}

	// Schedule automatic background idle power watcher (Tier 1 sleep + Tier 2 hard disconnect; Codex P1).
	c.startIdlePowerWatcher(pol.SessionID())

	// Production continuous Hands-Free streaming when opted in and mic supports streaming (Codex P1).
	var hfErr error
	if pol.HandsFreeAllowed() && c.mic != nil {
		if _, ok := c.mic.(HandsFreeStreamHandle); ok {
			if isAborted() {
				c.uninstallAbortedStartupEngine(eng, pol.SessionID(), false)
				return context.Canceled
			}
			if hfErr = c.startHandsFreeInternal(true); hfErr != nil {
				c.logger.Warn("failed to start hands-free mic stream", "err", hfErr)
			}
			if isAborted() {
				c.uninstallAbortedStartupEngine(eng, pol.SessionID(), true)
				return context.Canceled
			}
		}
	}

	// Re-verify session ownership under opMu before illuminating sharing borders or emitting active phase.
	// Never notify c.overlays while holding c.opMu (prevents AB-BA deadlock with UI main thread).
	c.opMu.Lock()
	abortedNow := c.stopSeq.Load() != myStopSeq || startCtx.Err() != nil
	stillValid := !c.closed && !abortedNow && c.activeEngine == eng && c.activePolicy != nil && c.activePolicy.Epoch() == ep
	var startGen uint64
	if stillValid {
		startGen = c.sharingStateGen.Add(1)
	}
	c.opMu.Unlock()
	if !stillValid {
		if abortedNow {
			c.uninstallAbortedStartupEngine(eng, pol.SessionID(), true)
			return context.Canceled
		}
		return errors.New("session: startup superseded by stop or close")
	}
	c.applySharingOverlayIfLatest(startGen, pol.ScreenSharingAllowed(), pol.AuthorizedDisplayIDs())
	c.opMu.Lock()
	abortedNow = c.stopSeq.Load() != myStopSeq || startCtx.Err() != nil
	stillValid = !c.closed && !abortedNow && c.activeEngine == eng && c.activePolicy != nil && c.activePolicy.Epoch() == ep
	var rollbackGen uint64
	if !stillValid {
		rollbackGen = c.sharingStateGen.Add(1)
	}
	c.opMu.Unlock()
	if !stillValid {
		c.applySharingOverlayIfLatest(rollbackGen, false, nil)
		if abortedNow {
			c.uninstallAbortedStartupEngine(eng, pol.SessionID(), true)
			return context.Canceled
		}
		return errors.New("session: startup superseded by stop or close")
	}

	// Audit P0-8 & P1-8: Clear stale error banners on successful start (preserving non-fatal mic advisory
	// if mic is enabled but ungranted or Hands-Free failed to start), and illuminate blue sharing borders
	// ONLY on authorized displays!
	if micAdvisoryNeeded {
		c.emitIssue(control.NewIssue(control.IssueMicPermissionDenied))
	} else if hfErr != nil {
		iss := control.ClassifyError(hfErr)
		if iss.Code == control.IssueNetworkDisconnected {
			iss = control.NewIssue(control.IssueMicPermissionDenied)
		}
		c.emitIssue(iss)
	} else {
		c.clearIssue()
	}
	c.notifyPhase(control.SessionPhaseActive, ep)
	if !pol.ScreenSharingAllowed() || c.IsLiveSharingSessionActive() {
		startedOK = true
	}
	return nil
}

type capturePreparer interface {
	PrepareCapture(ctx context.Context) error
}

func (c *SessionCore) uninstallAbortedStartupEngine(eng *tutor.TutorEngine, sessionID string, stopVoice bool) {
	c.opMu.Lock()
	owned := c.activeEngine == eng
	var stopGen uint64
	if owned {
		c.activeEngine = nil
		c.activePolicy = nil
		c.activeResolvedSecretSlot = ""
		c.activeSandboxID = ""
		c.prevTargetRect = domain.Rect{}
		c.prevTargetWin = domain.WindowIdentity{}
		stopGen = c.sharingStateGen.Add(1)
	}
	c.opMu.Unlock()
	if !owned {
		return
	}
	if stopVoice {
		c.pttMu.Lock()
		leaseMatches := c.pttLease.Active && c.pttLease.SessionID == sessionID
		c.pttMu.Unlock()
		if leaseMatches {
			c.revokeAllVoicePipelinesSync()
		} else {
			c.pttMu.Lock()
			idleCancel := c.idleCancel
			c.idleCancel = nil
			c.pttMu.Unlock()
			if idleCancel != nil {
				idleCancel()
			}
		}
	} else {
		c.pttMu.Lock()
		idleCancel := c.idleCancel
		c.idleCancel = nil
		c.pttMu.Unlock()
		if idleCancel != nil {
			idleCancel()
		}
	}
	c.applySharingOverlayIfLatest(stopGen, false, nil)
	_ = eng.Close()
}

func shareSelectionInvalidatesPortalToken(prev, next config.ShareConfig) bool {
	if !slices.Equal(prev.AuthorizedDisplayIDs, next.AuthorizedDisplayIDs) {
		return true
	}
	return next.DefaultShareMode == domain.ShareDisabled && prev.DefaultShareMode != domain.ShareDisabled
}

func (c *SessionCore) clearPortalRestoreTokenIfLinux() {
	if c.hostOS != "linux" {
		return
	}
	tokPath, err := config.DefaultPortalRestoreTokenPath()
	if err != nil {
		if c.logger != nil {
			c.logger.Warn("resolve portal restore token path failed", "err", err)
		}
		return
	}
	if err := config.RemovePortalRestoreToken(tokPath); err != nil {
		if c.logger != nil {
			c.logger.Warn("remove stale portal restore token failed", "err", err)
		}
	}
}

func (c *SessionCore) runPrepareCapture(ctx context.Context, prep capturePreparer) error {
	prepCtx, prepCancel := context.WithTimeout(ctx, 60*time.Second)
	defer prepCancel()
	err := prep.PrepareCapture(prepCtx)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return fmt.Errorf("portal screencast: capture preparation timed out: %w", err)
	}
	return err
}

// verifyExclusionHealth executes a verification observation via DetailedObserver.
// explicitUserRecovery is true ONLY on explicit user-initiated StartLiveSession; passive mid-turn
// re-checks NEVER auto-clear sticky HealthBlocked (Pi P2-2).
func (c *SessionCore) verifyExclusionHealth(ctx context.Context, pol config.SessionPolicy, explicitUserRecovery bool) error {
	if c.exclHealth.Snapshot().State == privacy.HealthBlocked {
		if !explicitUserRecovery {
			c.emitIssue(control.NewIssue(control.IssueSelfPollutionDetected))
			return privacy.ErrSelfPollutedCapture
		}
		c.exclHealth.BeginRecoveryVerification("explicit_user_session_restart")
	}
	for attempt := 0; attempt < 2; attempt++ {
		probeGen, ok := c.exclHealth.BeginVerifying()
		if !ok {
			c.emitIssue(control.NewIssue(control.IssueSelfPollutionDetected))
			return privacy.ErrSelfPollutedCapture
		}

		out, capErr := c.observer.CaptureDetailed(ctx, pol.CaptureRequest(1920))
		if errors.Is(capErr, privacy.ErrCaptureBlockedSensitive) {
			c.emitIssue(control.NewSensitiveWindowIssue(c.recordSafetyPauseError(capErr)))
			return capErr
		}
		if errors.Is(capErr, privacy.ErrNoAuthorizedDisplay) || errors.Is(capErr, privacy.ErrShareDisabled) {
			c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
			return capErr
		}

		dispRev, _ := c.overlays.CurrentRevisions()
		obsRev := max(out.DisplayRevision, dispRev)
		health := c.exclHealth.RecordObservation(probeGen, obsRev, out.Exclusion, out.SelfPollution, capErr)
		if errors.Is(capErr, context.Canceled) && health != privacy.HealthBlocked {
			return capErr
		}
		switch health {
		case privacy.HealthHealthy:
			return nil
		case privacy.HealthDegraded:
			c.emitIssue(control.NewIssue(control.IssueExclusionDegraded))
			return nil
		case privacy.HealthBlocked:
			c.emitIssue(control.NewIssue(control.IssueSelfPollutionDetected))
			if capErr != nil {
				return capErr
			}
			return privacy.ErrSelfPollutedCapture
		default:
			if attempt == 0 && health == privacy.HealthUnknown && capErr == nil && !out.SelfPollution.Polluted && out.Exclusion != privacy.ExclusionFailed {
				continue
			}
			if capErr != nil {
				c.emitIssue(control.ClassifyError(capErr))
				return capErr
			}
			c.emitIssue(control.NewIssue(control.IssueSelfPollutionDetected))
			return tutor.ErrExclusionUnverified
		}
	}
	c.emitIssue(control.NewIssue(control.IssueSelfPollutionDetected))
	return tutor.ErrExclusionUnverified
}

// HandleDisplaysChanged reconciles display topology changes atomically (Pi P1-7, P2-3):
//  1. Updates OverlayManager (clearing stale annotations & advancing DisplayRevision).
//  2. Invalidates ExclusionHealth so subsequent captures MUST re-verify before uploading.
//  3. If an active live session's authorized display vanished, synchronously stops local pipelines
//     and closes the provider asynchronously (never freezing the UI main thread!).
func (c *SessionCore) HandleDisplaysChanged(displays []tutor.OverlayGeometry) (dispRev uint64, stopped bool) {
	dispRev = c.overlays.UpdateDisplays(displays, 0)
	c.exclHealth.OnTopologyOrOverlayChanged(dispRev, "display_topology_changed")

	visibleIDs := make([]string, 0, len(displays))
	for _, d := range displays {
		if id := strings.TrimSpace(d.DisplayID); id != "" {
			visibleIDs = append(visibleIDs, id)
		}
	}

	c.opMu.Lock()
	c.liveDisplays = slices.Clone(displays)
	var stopEngine *tutor.TutorEngine
	var stopGen uint64
	if c.activePolicy != nil && c.activeSandboxID == "" && c.activePolicy.ScreenSharingAllowed() {
		shareCfg := config.ShareConfig{
			DefaultShareMode:     c.activePolicy.ShareMode(),
			AuthorizedDisplayIDs: c.activePolicy.AuthorizedDisplayIDs(),
			IncludeSecondaryTile: c.activePolicy.IncludeSecondaryTile(),
		}
		_, _, hasAuth := config.ValidateAuthorizedDisplaysAgainstTopology(shareCfg, visibleIDs)
		if !hasAuth {
			stopEngine = c.activeEngine
			c.activeEngine = nil
			c.activePolicy = nil
			c.activeResolvedSecretSlot = ""
			stopGen = c.sharingStateGen.Add(1)
			stopped = true
		}
	}
	c.opMu.Unlock()

	if stopEngine != nil {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		c.AbortPTT(PTTSourceAny, 0, false)
		c.resetHandsFreeBuffers(c.epochs.Current())
		rep := stopEngine.StopSession(control.StopSourceDisplayTopology, "authorized display disconnected")
		c.closeEngineAsync(stopEngine)
		c.notifyPhase(rep.ResultPhase, rep.NewEpoch)
		c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
	}
	return dispRev, stopped
}

// ResumePausedSession transitions an active paused session back to listening-ready
// (SessionPhaseIdle) WITHOUT tearing down the engine or revoking the execution epoch.
// Returns (false, nil) when no active engine exists or the session is not paused.
func (c *SessionCore) ResumePausedSession() (resumed bool, err error) {
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return false, errors.New("session: core closed")
	}
	if c.transitioning {
		c.opMu.Unlock()
		return false, ErrReauthInProgress
	}
	eng := c.activeEngine
	pol := c.activePolicy
	if eng == nil || pol == nil {
		c.opMu.Unlock()
		return false, nil
	}
	if eng.Phase() != control.SessionPhasePaused {
		c.opMu.Unlock()
		return false, nil
	}
	if c.isPrivacyPaused(pol) {
		c.opMu.Unlock()
		return false, ErrPTTBlockedSafety
	}
	ep := eng.CurrentEpoch()
	if c.activeEngine != eng || c.activePolicy == nil || c.epochs.Current() != ep {
		c.opMu.Unlock()
		return false, nil
	}
	c.lastActivityNano.Store(c.nowFn().UnixNano())
	c.opMu.Unlock()

	if c.epochs.Current() != ep {
		return false, nil
	}
	c.notifyPhase(control.SessionPhaseIdle, ep)
	return true, nil
}

// isExecTaskActive returns whether an external multi-step controlled execution task
// is currently running or being submitted.
func (c *SessionCore) isExecTaskActive() bool {
	if c == nil {
		return false
	}
	fn, ok := c.isExecTaskActiveFn.Load().(func() bool)
	return ok && fn != nil && fn()
}

// StopListening performs a manual microphone mute / audio-uplink stop cleanly.
// Unlike StopSession or InterruptReply, StopListening NEVER revokes the execution epoch,
// NEVER clears execution overlays, and NEVER cancels an active multi-step controlled
// execution task or its in-flight final action verification.
func (c *SessionCore) StopListening(source PTTSource) bool {
	if c == nil {
		return false
	}
	if source == PTTSourceNone {
		source = PTTSourceAny
	}
	aborted := c.AbortPTT(source, 0, false)
	if !aborted && c.PTTLeaseSnapshot().Active {
		// Another PTT source owns the active lease; do not disturb its buffers or mute state.
		return false
	}
	c.opMu.Lock()
	eng := c.activeEngine
	ep := c.epochs.Current()
	c.opMu.Unlock()
	if eng != nil {
		eng.SetMicMutedHint(context.Background(), true)
	}
	if !aborted && eng != nil {
		// Ensure buffered hands-free frames are discarded on manual mute even if the lease
		// was already transitioning, without bumping epochs or disrupting exec verification.
		c.resetHandsFreeBuffers(ep)
		c.state.SetMedia(control.MediaMuted)
		return true
	}
	return aborted
}

// InterruptReply pauses the current model response (mutes TTS, clears overlays, bumps epoch)
// while keeping the active session alive for the next user turn.
func (c *SessionCore) InterruptReply(source control.StopSource, detail string) control.StopReport {
	c.AbortPTT(PTTSourceLiveBar, 0, false)
	c.AbortPTT(PTTSourceGlobalToggle, 0, false)
	c.AbortPTT(PTTSourceQuickInput, 0, false)
	c.AbortPTT(PTTSourceSettings, 0, false)
	c.opMu.Lock()
	eng := c.activeEngine
	gate := c.echoGate
	c.opMu.Unlock()

	c.hfMu.Lock()
	sched := c.scheduler
	c.hfMu.Unlock()
	if sched != nil {
		sched.OnInterruptReply()
	}

	if eng != nil {
		rep := eng.InterruptReply(source, detail)
		gate.Reset(rep.NewEpoch)
		if upd, ok := c.mic.(interface{ UpdateStreamEpoch(uint64) }); ok && rep.NewEpoch > 0 {
			upd.UpdateStreamEpoch(rep.NewEpoch)
		}
		c.resetHandsFreeBuffers(rep.NewEpoch)
		c.notifyPhase(rep.ResultPhase, rep.NewEpoch)
		return rep
	}
	ep := c.epochs.Revoke(domain.RevokeEscPause, detail).NewEpoch
	c.overlays.ClearAll(ep)
	gate.Reset(ep)
	c.resetHandsFreeBuffers(ep)
	c.notifyPhase(control.SessionPhasePaused, ep)
	return control.StopReport{NewEpoch: ep, Source: source, Mode: control.StopModeInterruptReply, ResultPhase: control.SessionPhasePaused}
}

// StopSession terminates the active session completely (EndSession): synchronously cuts PTT/HandsFree,
// mutes audio, clears overlays, and revokes epoch (<1ms), then closes the network provider
// asynchronously so the UI main thread never freezes (Pi P2-3).
func (c *SessionCore) StopSession(source control.StopSource, detail string) control.StopReport {
	c.stopSeq.Add(1)
	c.ClearFailedVoiceTake()
	c.revokeAllVoicePipelinesSync()
	c.opMu.Lock()
	startCancel := c.startCancel
	c.startCancel = nil
	eng := c.activeEngine
	gate := c.echoGate
	c.activeEngine = nil
	c.activePolicy = nil
	c.activeResolvedSecretSlot = ""
	c.activeSandboxID = ""
	c.prevTargetRect = domain.Rect{}
	c.prevTargetWin = domain.WindowIdentity{}
	stopGen := c.sharingStateGen.Add(1)
	c.opMu.Unlock()
	c.AbortSpeculativeSTT()
	c.localSTTWrapper.Store(nil)
	if startCancel != nil {
		startCancel()
	}
	c.applySharingOverlayIfLatest(stopGen, false, nil)
	c.overlays.NotifySessionStopped()

	var rep control.StopReport
	if eng != nil {
		rep = eng.StopSession(source, detail)
		c.closeEngineAsync(eng)
	} else {
		ep := c.epochs.Revoke(domain.RevokeEscTerminate, detail).NewEpoch
		c.overlays.ClearAll(ep)
		rep = control.StopReport{NewEpoch: ep, Source: source, Mode: control.StopModeEndSession, ResultPhase: control.SessionPhaseStopped}
	}
	gate.Reset(rep.NewEpoch)
	c.resetHandsFreeBuffers(rep.NewEpoch)
	c.notifyPhase(rep.ResultPhase, rep.NewEpoch)
	return rep
}

func (c *SessionCore) buildEngineCallbacks(sandboxID, sessionID string) tutor.Callbacks {
	isCurrentSession := func() bool {
		c.opMu.Lock()
		cur := c.activePolicy != nil && c.activePolicy.SessionID() == sessionID
		c.opMu.Unlock()
		return cur
	}
	return tutor.Callbacks{
		OnTranscriptDelta: func(ep uint64, turnID, delta string) {
			if !isCurrentSession() {
				return
			}
			if c.cb.OnTranscriptDelta != nil {
				c.cb.OnTranscriptDelta(ep, turnID, delta)
			}
		},
		OnTranscriptDone: func(ep uint64, turnID, full string) {
			if !isCurrentSession() {
				return
			}
			c.lastActivityNano.Store(c.nowFn().UnixNano())
			c.recordSessionCostDelta(sessionID)
			if c.cb.OnTranscriptDone != nil {
				c.cb.OnTranscriptDone(ep, turnID, full)
			}
		},
		OnUserPartialTranscript: func(ep uint64, turnID, text string) {
			if !isCurrentSession() {
				return
			}
			c.lastActivityNano.Store(c.nowFn().UnixNano())
			c.opMu.Lock()
			pol := c.activePolicy
			c.opMu.Unlock()
			c.hfMu.Lock()
			sched := c.scheduler
			judge := c.turnJudge
			sw := c.sleepWake
			c.hfMu.Unlock()
			if sched != nil {
				sched.OnUserEngaged()
			}
			trimmedText := strings.TrimSpace(text)
			if judge != nil && pol != nil && trimmedText != "" {
				moment := tutor.MomentUserSpeaking
				switch {
				case c.isPrivacyPaused(pol):
					moment = tutor.MomentPausedPrivacy
				case sw != nil && sw.State() != media.VoiceAwake:
					moment = tutor.MomentSleeping
				case c.clock != nil && c.clock.IsEchoSuppressed():
					moment = tutor.MomentBothSpeaking
				}
				tc := tutor.TurnContext{
					SessionID:       pol.SessionID(),
					Epoch:           ep,
					UtteranceSeq:    c.utteranceSeq.Add(1),
					SnapshotVersion: 1,
					Moment:          moment,
					TranscriptCap:   realtime.UserTranscriptStreamingPartial,
					TurnStyle:       pol.TurnStyle(),
					UserText:        tutor.TruncateTurnExcerpt(text, 256),
				}
				dec := judge.Evaluate(context.Background(), tc)
				if c.decisionLog != nil {
					c.decisionLog.Record(tc, dec)
				}
				if dec.Action == tutor.TurnInterruptAssistant && moment == tutor.MomentBothSpeaking && !c.isExecTaskActive() {
					c.InterruptReply(control.StopSourceNewPTT, "turn_judge_overlap_interrupt")
				}
			}
			if trimmedText != "" && c.cb.OnUserPartialTranscript != nil {
				c.cb.OnUserPartialTranscript(ep, turnID, trimmedText)
			}
		},
		OnUserTranscript: func(ep uint64, turnID, text string) {
			if !isCurrentSession() {
				return
			}
			if c.cb.OnLocalSTTInFlight != nil {
				c.cb.OnLocalSTTInFlight(false)
			}
			c.voiceRetry.ClearPending()
			c.lastActivityNano.Store(c.nowFn().UnixNano())
			c.opMu.Lock()
			pol := c.activePolicy
			c.opMu.Unlock()
			c.hfMu.Lock()
			sched := c.scheduler
			judge := c.turnJudge
			sw := c.sleepWake
			c.hfMu.Unlock()
			if sched != nil {
				sched.OnUserEngaged()
			}
			trimmedText := strings.TrimSpace(text)
			if judge != nil && pol != nil && trimmedText != "" {
				moment := tutor.MomentUserSpeaking
				switch {
				case c.isPrivacyPaused(pol):
					moment = tutor.MomentPausedPrivacy
				case sw != nil && sw.State() != media.VoiceAwake:
					moment = tutor.MomentSleeping
				case c.clock != nil && c.clock.IsEchoSuppressed():
					moment = tutor.MomentBothSpeaking
				}
				tc := tutor.TurnContext{
					SessionID:       pol.SessionID(),
					Epoch:           ep,
					UtteranceSeq:    c.utteranceSeq.Add(1),
					SnapshotVersion: 1,
					Moment:          moment,
					TranscriptCap:   realtime.UserTranscriptStreamingPartial,
					TurnStyle:       pol.TurnStyle(),
					UserText:        tutor.TruncateTurnExcerpt(text, 256),
				}
				dec := judge.Evaluate(context.Background(), tc)
				if c.decisionLog != nil {
					c.decisionLog.Record(tc, dec)
				}
				if dec.Action == tutor.TurnInterruptAssistant && moment == tutor.MomentBothSpeaking && !c.isExecTaskActive() {
					c.InterruptReply(control.StopSourceNewPTT, "turn_judge_overlap_interrupt")
				}
			}
			if trimmedText != "" && c.cb.OnUserTranscript != nil {
				c.cb.OnUserTranscript(ep, turnID, trimmedText)
			}
		},
		OnTurnComplete: func(ep uint64, turnID string) {
			if !isCurrentSession() {
				return
			}
			c.lastActivityNano.Store(c.nowFn().UnixNano())
			c.recordSessionCostDelta(sessionID)
			c.opMu.Lock()
			pol := c.activePolicy
			c.opMu.Unlock()
			c.hfMu.Lock()
			led := c.ledger
			c.hfMu.Unlock()
			if led != nil && pol != nil {
				led.Record(pol.SessionID(), ep, tutor.LedgerTurnCompleted, "", "ok", 0, 1)
			}
			// Realtime OnTurnComplete is strictly decoupled from multi-step controlled execution
			// lifecycle: never revoke epochs, stop the session, or cancel an active exec task.
			if sandboxID != "" && !c.isExecTaskActive() {
				// Sandbox previews render inside a standalone canvas with zero OS menu-bar inset.
				c.VerifySandbox(sandboxID, domain.Point{})
			}
			if c.cb.OnTurnComplete != nil {
				c.cb.OnTurnComplete(ep, turnID)
			}
		},
		OnCutInputs: func(mode control.StopMode, _ control.SessionPhase) {
			// Guard against retired engines finishing closeEngineAsync clobbering a newer live session.
			if !isCurrentSession() {
				return
			}
			// Codex v3 P0-1: TutorEngine internal SafetyStop / EndSession synchronously revokes
			// any active MicLease (PTT or HandsFree) and wipes owned buffers before async close!
			if mode == control.StopModeEndSession || mode == control.StopModeSafetyPause {
				if hadActiveUserAudio, leaseSID := c.revokeAllVoicePipelinesSync(); hadActiveUserAudio && leaseSID == sessionID {
					c.pttMu.Lock()
					c.lastCutRevokedSession = sessionID
					c.pttMu.Unlock()
				}
			} else if mode == control.StopModeInterruptReply {
				c.hfMu.Lock()
				sched := c.scheduler
				c.hfMu.Unlock()
				if sched != nil {
					sched.OnInterruptReply()
				}
			}
		},
		OnDegradedNotice: func(notice tutor.DegradedNotice) {
			if !isCurrentSession() {
				return
			}
			safeCode := sanitizeDiagDetail(notice.Code)
			safeDetail := sanitizeDiagDetail(notice.Detail)
			c.logThrottledWarn("degraded:"+safeCode, 5*time.Second, "tutor annotation degraded",
				"code", safeCode,
				"detail", safeDetail,
			)
			if c.cb.OnDegradedNotice != nil {
				c.cb.OnDegradedNotice(notice)
			}
		},
		OnWarning: func(code, detail string) {
			if !isCurrentSession() {
				return
			}
			switch code {
			case "budget_soft_warning":
				c.emitIssue(control.NewIssue(control.IssueBudgetSoftWarning))
			case "budget_hard_limit":
				c.emitIssue(control.NewIssue(control.IssueBudgetHardLimitReached))
			case "stt_short_confirm":
				if c.cb.OnLocalSTTInFlight != nil {
					c.cb.OnLocalSTTInFlight(false)
				}
				c.voiceRetry.ClearPending()
				if c.cb.OnShortUtterance != nil && strings.TrimSpace(detail) != "" {
					c.cb.OnShortUtterance(strings.TrimSpace(detail))
				}
			case "stt_empty_or_noise":
				if c.cb.OnLocalSTTInFlight != nil {
					c.cb.OnLocalSTTInFlight(false)
				}
				c.voiceRetry.ClearPending()
				if c.cb.OnEmptyUtterance != nil {
					c.cb.OnEmptyUtterance()
				}
			default:
				safeCode := sanitizeDiagDetail(code)
				c.logThrottledWarn("warning:"+safeCode, 5*time.Second, "tutor provider warning",
					"code", safeCode,
				)
			}
		},
		OnError: func(err error) {
			if !isCurrentSession() {
				return
			}
			if c.cb.OnLocalSTTInFlight != nil {
				c.cb.OnLocalSTTInFlight(false)
			}
			if err != nil {
				if isRetryableVoiceSubmitErr(err) {
					c.promotePendingVoiceTake()
				} else {
					c.voiceRetry.ClearPending()
				}
				c.emitIssue(control.ClassifyError(err))
			}
		},
		OnStopReport: func(rep control.StopReport) {
			// Guard against retired engines finishing closeEngineAsync clobbering active overlays/phase!
			if !isCurrentSession() {
				return
			}
			if c.cb.OnLocalSTTInFlight != nil {
				c.cb.OnLocalSTTInFlight(false)
			}
			c.ClearFailedVoiceTake()
			cutRevoked := c.consumeCutRevokedSession(sessionID)
			if rep.ResultPhase == control.SessionPhaseStopped || rep.ResultPhase == control.SessionPhaseStoppedForSafety {
				var stopGen uint64
				var deadEng *tutor.TutorEngine
				var closeTracked bool
				c.opMu.Lock()
				cur := c.activePolicy != nil && c.activePolicy.SessionID() == sessionID
				if cur {
					deadEng = c.activeEngine
					c.activeEngine = nil
					c.activePolicy = nil
					c.activeResolvedSecretSlot = ""
					c.activeSandboxID = ""
					c.prevTargetRect = domain.Rect{}
					c.prevTargetWin = domain.WindowIdentity{}
					stopGen = c.sharingStateGen.Add(1)
					if deadEng != nil && !c.closed {
						c.closeWg.Add(1)
						closeTracked = true
					}
				}
				c.opMu.Unlock()
				var stopDetail string
				if deadEng != nil {
					stopDetail = deadEng.LastStopDetail()
				}
				if cur {
					c.applySharingOverlayIfLatest(stopGen, false, nil)
					c.overlays.NotifySessionStopped()
					if deadEng != nil && closeTracked {
						go func() {
							defer c.closeWg.Done()
							_ = deadEng.Close()
						}()
					}
				}
				if rep.Source == control.StopSourceDisconnect {
					// Suppress red disconnect banner ONLY for pure idle background timeouts with no active turn/mic.
					lease := c.PTTLeaseSnapshot()
					hadActiveMic := cutRevoked || (lease.Active && (lease.SessionID == "" || lease.SessionID == sessionID))
					if !strings.HasPrefix(stopDetail, "idle_disconnect:") || hadActiveMic {
						c.emitIssue(control.NewIssue(control.IssueNetworkDisconnected))
					}
				}
			}
			c.notifyPhase(rep.ResultPhase, rep.NewEpoch)
		},
		OnAudioDuck: func(ducked bool, gain float32) {
			if !isCurrentSession() {
				return
			}
			if c.cb.OnAudioDuck != nil {
				c.cb.OnAudioDuck(ducked, gain)
			}
		},
		OnHonestActionNotice: func(notice string) {
			if !isCurrentSession() {
				return
			}
			if c.cb.OnHonestActionNotice != nil {
				c.cb.OnHonestActionNotice(notice)
			}
		},
	}
}

func (c *SessionCore) buildProviderForPolicy(pol config.SessionPolicy, secrets config.SecretReader, budget *control.SessionBudget) (realtime.Provider, error) {
	cfgPath := c.ConfigStorePath()
	invokeDefaultOrCustom := func() (realtime.Provider, error) {
		if c.useDefaultProv {
			return defaultProviderBuilderWithSTTOverrideAndConfig(pol, secrets, budget, cfgPath, "", "", nil)
		}
		if c.buildProv == nil {
			return nil, errors.New("session: provider builder is nil")
		}
		return c.buildProv(pol, secrets, budget)
	}
	if pol.Speech().EffectiveSTTProvider() != config.SpeechSTTLocalSenseVoice {
		return invokeDefaultOrCustom()
	}
	c.localSTTMu.RLock()
	baseURL := c.localSTTBaseURL
	modelID := c.localSTTModelID
	var tokCopy []byte
	if len(c.localSTTToken) > 0 {
		tokCopy = bytes.Clone(c.localSTTToken)
	}
	c.localSTTMu.RUnlock()
	if baseURL == "" || !pol.Speech().CanTranscribeAudio() {
		return invokeDefaultOrCustom()
	}
	var tokFn func() ([]byte, error)
	var zeroTok func()
	if len(tokCopy) > 0 {
		var tokMu sync.Mutex
		tokFn = func() ([]byte, error) {
			tokMu.Lock()
			defer tokMu.Unlock()
			if len(tokCopy) == 0 {
				return nil, errors.New("session: local STT token cleared")
			}
			c.localSTTMu.RLock()
			stillSame := c.localSTTBaseURL == baseURL && bytes.Equal(c.localSTTToken, tokCopy)
			c.localSTTMu.RUnlock()
			if !stillSame {
				return nil, errors.New("session: local STT runtime endpoint or token changed")
			}
			return bytes.Clone(tokCopy), nil
		}
		zeroTok = func() {
			tokMu.Lock()
			clear(tokCopy)
			tokCopy = nil
			tokMu.Unlock()
		}
	}
	if pol.Provider() == config.ProviderCustom {
		inner, err := defaultProviderBuilderWithSTTOverrideAndConfig(pol, secrets, budget, cfgPath, "", "", nil)
		if err != nil {
			if zeroTok != nil {
				zeroTok()
			}
			return nil, err
		}
		model := strings.TrimSpace(modelID)
		if model == "" {
			model = pol.Speech().STTModel
		}
		if model == "" {
			model = config.DefaultLocalSTTModelID
		}
		sttClient, sttErr := speech.NewSTTClient(speech.STTConfig{
			BaseURL:               strings.TrimSpace(baseURL),
			AllowLANPlaintextHTTP: false,
			Model:                 model,
			APIKeyFunc:            tokFn,
		})
		if sttErr != nil {
			if zeroTok != nil {
				zeroTok()
			}
			c.logger.Warn("managed local STT wrapper skipped due to client init error", "err", sttErr)
			return inner, nil
		}
		return newLocalSTTProviderWrapper(inner, sttClient, pol.Speech().ConfirmShortUtterance, zeroTok), nil
	}
	if c.buildProv == nil && !c.useDefaultProv {
		if zeroTok != nil {
			zeroTok()
		}
		return nil, errors.New("session: provider builder is nil")
	}
	var inner realtime.Provider
	var err error
	if c.useDefaultProv {
		inner, err = defaultProviderBuilderWithSTTOverrideAndConfig(pol, secrets, budget, cfgPath, "", "", nil)
	} else {
		inner, err = c.buildProv(pol, secrets, budget)
	}
	if err != nil {
		if zeroTok != nil {
			zeroTok()
		}
		return nil, err
	}
	model := strings.TrimSpace(modelID)
	if model == "" {
		model = pol.Speech().STTModel
	}
	if model == "" {
		model = config.DefaultLocalSTTModelID
	}
	sttClient, sttErr := speech.NewSTTClient(speech.STTConfig{
		BaseURL:               strings.TrimSpace(baseURL),
		AllowLANPlaintextHTTP: false,
		Model:                 model,
		APIKeyFunc:            tokFn,
	})
	if sttErr != nil {
		if zeroTok != nil {
			zeroTok()
		}
		c.logger.Warn("managed local STT wrapper skipped due to client init error", "err", sttErr)
		return inner, nil
	}
	return newLocalSTTProviderWrapper(inner, sttClient, pol.Speech().ConfirmShortUtterance, zeroTok), nil
}

const estimatedTokensPerImageFrame int64 = 765

func (c *SessionCore) resetSessionCostTracking(sessionID string) {
	if c == nil || sessionID == "" {
		return
	}
	c.costDeltaMu.Lock()
	if c.costSessID != sessionID {
		c.costSessID = sessionID
		c.costLastIn = 0
		c.costLastOut = 0
		c.costLastAud = 0
		c.costLastImg = 0
		c.costDeltaMu.Unlock()
		telemetry.DefaultSessionCostTracker().Reset()
		return
	}
	c.costDeltaMu.Unlock()
}

func (c *SessionCore) recordSessionCostDelta(sessionID string) {
	if sessionID == "" {
		return
	}
	c.opMu.Lock()
	eng := c.activeEngine
	pol := c.activePolicy
	c.opMu.Unlock()
	if eng == nil || pol == nil || pol.SessionID() != sessionID {
		return
	}
	usage := eng.BudgetSnapshot()
	audioTok := int64(math.Round(usage.AudioHistorySecs * 25.0))
	if audioTok < 0 {
		audioTok = 0
	}
	c.costDeltaMu.Lock()
	var resetTracker bool
	if c.costSessID != sessionID {
		c.costSessID = sessionID
		c.costLastIn = 0
		c.costLastOut = 0
		c.costLastAud = 0
		c.costLastImg = 0
		resetTracker = true
	}
	dIn := usage.InputTokens - c.costLastIn
	dOut := usage.OutputTokens - c.costLastOut
	dAud := audioTok - c.costLastAud
	dImg := usage.ImageFrames - c.costLastImg
	if dIn > 0 {
		c.costLastIn = usage.InputTokens
	} else {
		dIn = 0
	}
	if dOut > 0 {
		c.costLastOut = usage.OutputTokens
	} else {
		dOut = 0
	}
	if dAud > 0 {
		c.costLastAud = audioTok
	} else {
		dAud = 0
	}
	if dImg > 0 {
		c.costLastImg = usage.ImageFrames
	} else {
		dImg = 0
	}
	c.costDeltaMu.Unlock()
	if resetTracker {
		telemetry.DefaultSessionCostTracker().Reset()
	}
	if dIn == 0 && dOut == 0 && dAud == 0 && dImg == 0 {
		return
	}
	telemetry.DefaultSessionCostTracker().Record(telemetry.UsageRecord{
		Provider:         string(pol.Provider()),
		Model:            pol.Model(),
		InputTokens:      dIn,
		OutputTokens:     dOut,
		AudioInputTokens: dAud,
		ImageTokens:      dImg * estimatedTokensPerImageFrame,
		Estimated:        true,
	})
}

package ui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	customprov "github.com/web-casa/divemakeup/internal/adapters/realtime/custom"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/decision"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
)

type primaryFallbackSecretReader struct {
	base      config.SecretReader
	primary   config.SecretKey
	fallbacks []config.SecretKey
}

func (r primaryFallbackSecretReader) Get(key config.SecretKey) ([]byte, error) {
	if key == r.primary && len(r.fallbacks) > 0 {
		k, _, err := config.ResolveSecretWithFallback(r.base, key, r.fallbacks...)
		return k, err
	}
	return r.base.Get(key)
}

func (r primaryFallbackSecretReader) Has(key config.SecretKey) (bool, error) {
	if key == r.primary && len(r.fallbacks) > 0 {
		ok, _, err := config.HasSecretWithFallback(r.base, key, r.fallbacks...)
		return ok, err
	}
	return r.base.Has(key)
}

type probeSecretReader struct {
	base       config.SecretReader
	overlay    map[config.SecretKey][]byte
	blockedKey config.SecretKey
}

func (p *probeSecretReader) Get(key config.SecretKey) ([]byte, error) {
	if raw, ok := p.overlay[key]; ok {
		return bytes.Clone(raw), nil
	}
	if p.blockedKey != "" && key == p.blockedKey {
		return nil, config.ErrSecretNotFound
	}
	if p.base == nil {
		return nil, config.ErrSecretNotFound
	}
	return p.base.Get(key)
}

func (p *probeSecretReader) Has(key config.SecretKey) (bool, error) {
	if raw, ok := p.overlay[key]; ok {
		return len(raw) > 0, nil
	}
	if p.blockedKey != "" && key == p.blockedKey {
		return false, nil
	}
	if p.base == nil {
		return false, nil
	}
	return p.base.Has(key)
}

func (p *probeSecretReader) zero() {
	for k, v := range p.overlay {
		config.ZeroBytes(v)
		delete(p.overlay, k)
	}
}

// ApplyExternalExecutionConfig reconciles an externally persisted ExecutionConfig (e.g. written
// by dive-broker from the isolated cmd/dive-approval popup) into SessionCore's in-memory snapshot
// without touching config.json or unrelated settings. It returns true when effective startup mode
// or approval tier changed.
func (c *SessionCore) ApplyExternalExecutionConfig(execCfg config.ExecutionConfig) (config.ExecutionConfig, bool) {
	applied, changed, _ := c.TryApplyExternalExecutionConfig(execCfg)
	return applied, changed
}

// TryApplyExternalExecutionConfig reconciles execCfg into SessionCore and sets retryLater=true
// when a transient SessionCore operation (c.transitioning) prevented immediate application so
// callers do not advance their file-watcher baseline prematurely.
func (c *SessionCore) TryApplyExternalExecutionConfig(execCfg config.ExecutionConfig) (applied config.ExecutionConfig, changed bool, retryLater bool) {
	if c == nil {
		return config.ExecutionConfig{}, false, false
	}
	c.opMu.Lock()
	defer c.opMu.Unlock()
	if c.closed {
		return c.cfg.Execution, false, false
	}
	if c.transitioning {
		return c.cfg.Execution, false, true
	}
	prevMode := c.cfg.Execution.EffectiveStartupMode()
	prevTier := c.cfg.Execution.EffectiveApprovalTier()
	nextMode := execCfg.EffectiveStartupMode()
	nextTier := execCfg.EffectiveApprovalTier()
	if prevMode == nextMode && prevTier == nextTier {
		return c.cfg.Execution, false, false
	}
	c.cfg.Execution = execCfg
	return c.cfg.Execution, true, false
}

// ApplyEphemeralConfig updates in-memory configuration WITHOUT writing to config.json
// (used strictly by CLI overrides such as --smoke-exit / --provider so user configs are never clobbered; Pi P1-4).
func (c *SessionCore) ApplyEphemeralConfig(cfg config.Config) error {
	clean := cfg.Clone()
	if err := clean.Validate(); err != nil {
		return err
	}
	c.opMu.Lock()
	c.cfg = clean
	c.opMu.Unlock()
	c.echoGate.SetRoute(toMediaRoute(clean.Audio.OutputRoute), c.epochs.Current())
	c.applyRuntimePreferences(clean)
	c.syncMicSystemAudioPreference(clean)
	return nil
}

// SaveLanguage persists only UI.Language cleanly without disrupting or reauthorizing active sessions (Audit P1-10).
func (c *SessionCore) SaveLanguage(lang string) error {
	cleanLang := config.NormalizeLanguageCode(lang)
	if cleanLang == "" {
		cleanLang = "system"
	}
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return errors.New("session: core closed")
	}
	next := c.cfg.Clone()
	next.UI.Language = cleanLang
	if err := next.Validate(); err != nil {
		c.opMu.Unlock()
		return err
	}
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(next); err != nil {
			c.opMu.Unlock()
			return err
		}
	}
	c.cfg = next
	if cleanLang != "system" {
		c.effectiveLang.Store(Language(cleanLang))
	}
	c.opMu.Unlock()
	return nil
}

// SaveTheme persists only UI.Theme cleanly without disrupting or reauthorizing active sessions.
func (c *SessionCore) SaveTheme(theme string) error {
	cleanTheme := string(NormalizeThemeMode(theme))
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return errors.New("session: core closed")
	}
	next := c.cfg.Clone()
	next.UI.Theme = cleanTheme
	if err := next.Validate(); err != nil {
		c.opMu.Unlock()
		return err
	}
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(next); err != nil {
			c.opMu.Unlock()
			return err
		}
	}
	c.cfg = next
	c.opMu.Unlock()
	return nil
}

// SaveUIPatch validates and persists non-sensitive UI preferences (LiveBar collapse/anchor,
// EarconsEnabled, CustomInstructions, ShowInMode) cleanly under opMu without disrupting or
// reauthorizing active sessions.
func (c *SessionCore) SaveUIPatch(mutate func(ui *config.UIConfig)) error {
	if mutate == nil {
		return nil
	}
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return errors.New("session: core closed")
	}
	next := c.cfg.Clone()
	mutate(&next.UI)
	if err := next.Validate(); err != nil {
		c.opMu.Unlock()
		return err
	}
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(next); err != nil {
			c.opMu.Unlock()
			return err
		}
	}
	c.cfg = next
	c.opMu.Unlock()
	return nil
}

// applySecretsAtomic validates and commits multi-slot secret updates/deletes with pre-commit
// snapshot rollback when SessionCore has no config.Store (in-memory/test configuration).
func applySecretsAtomic(
	secrets config.SecretStore,
	secretUpdates map[config.SecretKey][]byte,
	secretDeletes []config.SecretKey,
) error {
	if len(secretUpdates) == 0 && len(secretDeletes) == 0 {
		return nil
	}
	if secrets == nil {
		return fmt.Errorf("%w: secret store is required for credential changes", config.ErrInvalidConfig)
	}
	updateKeys := make([]config.SecretKey, 0, len(secretUpdates))
	updateSet := make(map[config.SecretKey]struct{}, len(secretUpdates))
	for k, v := range secretUpdates {
		if err := config.ValidateSecretKey(k); err != nil {
			return fmt.Errorf("config: invalid secret update slot: %w", err)
		}
		if len(v) > config.MaxSecretSize {
			return fmt.Errorf("config: secret update slot %s: %w", k, config.ErrSecretTooLarge)
		}
		updateKeys = append(updateKeys, k)
		updateSet[k] = struct{}{}
	}
	slices.Sort(updateKeys)

	deleteSet := make(map[config.SecretKey]struct{}, len(secretDeletes))
	deleteKeys := make([]config.SecretKey, 0, len(secretDeletes))
	for _, k := range secretDeletes {
		if err := config.ValidateSecretKey(k); err != nil {
			return fmt.Errorf("config: invalid secret delete slot: %w", err)
		}
		if _, conflict := updateSet[k]; conflict {
			return fmt.Errorf("%w: secret slot %s appears in both updates and deletes", config.ErrInvalidConfig, k)
		}
		if _, dup := deleteSet[k]; dup {
			continue
		}
		deleteSet[k] = struct{}{}
		deleteKeys = append(deleteKeys, k)
	}
	slices.Sort(deleteKeys)

	type secretSnap struct {
		key     config.SecretKey
		existed bool
		value   []byte
	}
	allKeys := make([]config.SecretKey, 0, len(updateKeys)+len(deleteKeys))
	allKeys = append(allKeys, updateKeys...)
	allKeys = append(allKeys, deleteKeys...)
	slices.Sort(allKeys)

	snapshots := make(map[config.SecretKey]secretSnap, len(allKeys))
	defer func() {
		for k, snap := range snapshots {
			config.ZeroBytes(snap.value)
			snap.value = nil
			snapshots[k] = snap
		}
	}()
	for _, k := range allKeys {
		raw, err := secrets.Get(k)
		if err == nil {
			cp := bytes.Clone(raw)
			config.ZeroBytes(raw)
			snapshots[k] = secretSnap{key: k, existed: true, value: cp}
			continue
		}
		if config.IsSecretMissing(err) {
			snapshots[k] = secretSnap{key: k, existed: false}
			continue
		}
		return fmt.Errorf("config: snapshot secret slot %s failed: %w", k, err)
	}

	mutated := make([]secretSnap, 0, len(allKeys))
	rollback := func() {
		for i := len(mutated) - 1; i >= 0; i-- {
			snap := mutated[i]
			if snap.existed {
				_ = secrets.Set(snap.key, bytes.Clone(snap.value))
			} else {
				_ = secrets.Delete(snap.key)
			}
		}
	}
	for _, k := range updateKeys {
		if err := secrets.Set(k, bytes.Clone(secretUpdates[k])); err != nil {
			rollback()
			return err
		}
		mutated = append(mutated, snapshots[k])
	}
	for _, k := range deleteKeys {
		if err := secrets.Delete(k); err != nil && !config.IsSecretMissing(err) {
			rollback()
			return err
		}
		mutated = append(mutated, snapshots[k])
	}
	return nil
}

// CommitPlatformBundle atomically validates and commits a platform config patch together with
// multi-slot secret updates/deletes via config.TransactionalApplyPlatformBundle under the
// serialized lifecycle gate. On any failure, existing config and credentials remain intact.
func (c *SessionCore) CommitPlatformBundle(
	nextCfg config.Config,
	secretUpdates map[config.SecretKey][]byte,
	secretDeletes []config.SecretKey,
) (bool, []string, error) {
	return c.commitPlatformBundleInternal(nil, nextCfg, false, secretUpdates, secretDeletes)
}

// CommitPlatformBundleFromLatest acquires the serialized lifecycle gate, clones the latest
// SessionCore config (preserving concurrent updates such as AI consent revocations), applies
// mutate, validates, persists atomically together with secretUpdates/secretDeletes, and
// reconciles runtime preferences, audio route, and any active session.
// mutate must be a pure config transform and must not call back into SessionCore.
func (c *SessionCore) CommitPlatformBundleFromLatest(
	mutate func(latest config.Config) (config.Config, error),
	secretUpdates map[config.SecretKey][]byte,
	secretDeletes []config.SecretKey,
) (needReauth bool, err error) {
	reauth, _, err := c.commitPlatformBundleInternal(mutate, config.Config{}, true, secretUpdates, secretDeletes)
	return reauth, err
}

func (c *SessionCore) commitPlatformBundleInternal(
	mutate func(latest config.Config) (config.Config, error),
	providedCfg config.Config,
	useMutate bool,
	secretUpdates map[config.SecretKey][]byte,
	secretDeletes []config.SecretKey,
) (bool, []string, error) {
	var clean config.Config
	if !useMutate {
		clean = providedCfg.Clone()
		if err := clean.Validate(); err != nil {
			return false, nil, err
		}
	}

	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return false, nil, errors.New("session: core closed")
	}
	if c.transitioning {
		c.opMu.Unlock()
		return false, nil, ErrReauthInProgress
	}
	c.transitioning = true
	locked := true
	defer func() {
		if locked {
			c.transitioning = false
			c.opMu.Unlock()
			return
		}
		c.opMu.Lock()
		c.transitioning = false
		c.opMu.Unlock()
	}()

	if useMutate {
		latest := c.cfg.Clone()
		var err error
		nextCfg := latest
		if mutate != nil {
			nextCfg, err = mutate(latest)
			if err != nil {
				return false, nil, err
			}
		}
		clean = nextCfg.Clone()
		if err := clean.Validate(); err != nil {
			return false, nil, err
		}
	}
	if c.cfg.UI.OnboardingCompleted {
		clean.UI.OnboardingCompleted = true
	}

	// Reconcile dedicated mutable-URL role secret slots atomically under opMu against the true
	// latest c.cfg -> clean transition (eliminating pre-probe TOCTOU and covering all 7 role slots,
	// including DecisionOpenAIAPIKey and DecisionJevAPIKey; Kimi P1-1 & P1-2).
	mergedDeletes := slices.Clone(secretDeletes)
	prevOrigins := hostOriginsForConfig(c.cfg)
	nextOrigins := hostOriginsForConfig(clean)
	for _, roleSlot := range []config.SecretKey{
		config.SecretKeyPlannerAPIKey,
		config.SecretKeyGroundingAPIKey,
		config.SecretKeyDecisionCustomAPIKey,
		config.SecretKeyDecisionOpenAIAPIKey,
		config.SecretKeyDecisionJevAPIKey,
		config.SecretKeySTTAPIKey,
		config.SecretKeyTTSAPIKey,
	} {
		if _, updating := secretUpdates[roleSlot]; updating || slices.Contains(mergedDeletes, roleSlot) {
			continue
		}
		prevOrig := prevOrigins[roleSlot]
		nextOrig := nextOrigins[roleSlot]
		if prevOrig != "" && nextOrig != "" && prevOrig != nextOrig {
			mergedDeletes = append(mergedDeletes, roleSlot)
		}
	}

	// Keep opMu held through persistence so concurrent RevokeAllThirdPartyAIConsents / SaveUIPatch
	// / Close cannot interleave and have their disk updates clobbered by a stale snapshot.
	if c.cfgStore != nil {
		if err := config.TransactionalApplyPlatformBundle(c.cfgStore, c.secrets, clean, secretUpdates, mergedDeletes); err != nil {
			return false, nil, err
		}
	} else if err := applySecretsAtomic(c.secrets, secretUpdates, mergedDeletes); err != nil {
		return false, nil, err
	}
	c.InvalidateSecretCache()

	if c.closed {
		return false, nil, errors.New("session: core closed")
	}

	oldRoute := c.cfg.Audio.OutputRoute
	oldShare := c.cfg.Share
	c.cfg = clean
	c.rebuildDecisionRouterLocked()
	var oldEngine *tutor.TutorEngine
	var staleSandboxEngine *tutor.TutorEngine
	var stopGen uint64
	var reauthTriggered bool
	var diffs []string
	if c.activePolicy != nil && c.activeSandboxID == "" {
		pinned := ""
		if len(clean.Share.AuthorizedDisplayIDs) == 1 {
			pinned = clean.Share.AuthorizedDisplayIDs[0]
		} else if len(c.activePolicy.AuthorizedDisplayIDs()) > 0 {
			pinned = c.activePolicy.AuthorizedDisplayIDs()[0]
		}
		candPol, polErr := config.BuildSessionPolicy(config.SessionPolicyInput{
			Config:          clean,
			SessionID:       c.activePolicy.SessionID(),
			Epoch:           c.activePolicy.Epoch(),
			PinnedDisplayID: pinned,
			MicAllowed:      c.activePolicy.MicAllowed(),
		})
		if polErr != nil {
			reauthTriggered = true
			diffs = []string{"policy_invalidated"}
		} else {
			reauthTriggered, diffs = c.activePolicy.RequiresReauthorization(candPol)
		}
		if reauthTriggered {
			oldEngine = c.activeEngine
			c.activeEngine = nil
			c.activePolicy = nil
			c.activeResolvedSecretSlot = ""
			c.prevTargetRect = domain.Rect{}
			c.prevTargetWin = domain.WindowIdentity{}
			stopGen = c.sharingStateGen.Add(1)
		}
	} else if c.activePolicy != nil && c.activeSandboxID != "" && clean.Provider.Active != config.ProviderMock {
		staleSandboxEngine = c.activeEngine
		c.activeEngine = nil
		c.activePolicy = nil
		c.activeResolvedSecretSlot = ""
		c.activeSandboxID = ""
		c.prevTargetRect = domain.Rect{}
		c.prevTargetWin = domain.WindowIdentity{}
		stopGen = c.sharingStateGen.Add(1)
	}
	gate := c.echoGate
	c.opMu.Unlock()
	locked = false

	c.applyRuntimePreferences(clean)
	c.syncMicSystemAudioPreference(clean)
	if shareSelectionInvalidatesPortalToken(oldShare, clean.Share) {
		c.clearPortalRestoreTokenIfLinux()
	}
	if oldRoute != clean.Audio.OutputRoute && gate != nil {
		gate.SetRoute(toMediaRoute(clean.Audio.OutputRoute), c.epochs.Current())
	}
	if staleSandboxEngine != nil {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		rep := staleSandboxEngine.StopSession(control.StopSourceSettingsChange, "sandbox retired after platform bundle update")
		c.overlays.ClearAll(rep.NewEpoch)
		c.overlays.NotifySessionStopped()
		c.closeEngineAsync(staleSandboxEngine)
		c.notifyPhase(control.SessionPhaseStopped, rep.NewEpoch)
	}
	if reauthTriggered {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		c.teardownEngineForReauth(oldEngine, "platform bundle updated: "+strings.Join(diffs, ","))
		if clean.Share.DefaultShareMode == domain.ShareDisabled {
			c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
		} else {
			c.emitIssue(control.NewIssue(control.IssueReauthorizationRequired))
		}
	}
	return reauthTriggered, diffs, nil
}

// GrantThirdPartyAIConsents records explicit user data-sharing consent for the specified remote
// third-party AI provider IDs and persists config.json atomically.
func (c *SessionCore) GrantThirdPartyAIConsents(providerIDs []string) error {
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return errors.New("session: core closed")
	}
	next := c.cfg.Clone()
	for _, id := range providerIDs {
		next.Privacy.GrantAIProviderConsent(id)
	}
	if err := next.Validate(); err != nil {
		c.opMu.Unlock()
		return err
	}
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(next); err != nil {
			c.opMu.Unlock()
			return err
		}
	}
	c.cfg = next
	c.opMu.Unlock()
	return nil
}

// RevokeAllThirdPartyAIConsents clears all persisted third-party AI data-sharing consents,
// persists config.json atomically, and immediately stops any active live session that relies on
// a remote third-party cloud provider (offline sandboxes and local loopback sessions stay unaffected).
func (c *SessionCore) RevokeAllThirdPartyAIConsents() (int, error) {
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return 0, errors.New("session: core closed")
	}
	next := c.cfg.Clone()
	removed := next.Privacy.RevokeAllAIProviderConsent()
	if err := next.Validate(); err != nil {
		c.opMu.Unlock()
		return 0, err
	}
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(next); err != nil {
			c.opMu.Unlock()
			return 0, err
		}
	}
	c.cfg = next
	c.consentRev.Add(1)
	shouldStopLive := c.activeEngine != nil && c.activeSandboxID == "" && len(RequiredThirdPartyAIProviders(next)) > 0
	c.opMu.Unlock()

	if shouldStopLive {
		c.StopSession(control.StopSourceSettingsChange, "third-party AI consent revoked")
	}
	return removed, nil
}

// SaveAPIKey writes keyBytes into the OS SecretStore (zeroing the buffer immediately afterward)
// and triggers the ReauthGate if key belongs to the currently active cloud provider.
func (c *SessionCore) SaveAPIKey(key config.SecretKey, keyBytes []byte) error {
	defer config.ZeroBytes(keyBytes)

	if c.secrets == nil {
		c.emitIssue(control.NewIssue(control.IssueSecretStoreUnavailable))
		return config.ErrSecretStoreUnsupported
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
	c.opMu.Unlock()

	defer func() {
		c.opMu.Lock()
		c.transitioning = false
		c.opMu.Unlock()
	}()

	if err := c.secrets.Set(key, keyBytes); err != nil {
		c.emitIssue(control.ClassifyError(err))
		return err
	}

	c.opMu.Lock()
	if key == config.SecretKeyDecisionGeminiAPIKey || key == config.SecretKeyGeminiAPIKey ||
		key == config.SecretKeyDecisionClefAPIKey || key == config.SecretKeyDecisionCustomAPIKey ||
		key == config.SecretKeyDecisionOpenAIAPIKey || key == config.SecretKeyDecisionJevAPIKey ||
		key == config.SecretKeyOpenAIAPIKey || key == config.SecretKeyQwenAPIKey ||
		key == config.SecretKeyCustomAPIKey {
		c.rebuildDecisionRouterLocked()
	}
	c.opMu.Unlock()

	// If the updated/deleted key affects the active cloud session (primary, resolved fallback,
	// vendor fallback, decision, or active speech STT/TTS routes), revoke the live session via ReauthGate (Codex P1-7).
	c.opMu.Lock()
	needsReauth := c.activePolicy != nil && key != "" &&
		(key == c.activeResolvedSecretSlot || policyDependsOnSecretKey(*c.activePolicy, key) ||
			(key == config.SecretKeyCustomAPIKey &&
				c.activePolicy.Provider() != config.ProviderCustom &&
				c.activePolicy.Provider() != config.ProviderMock &&
				config.VendorFallbackSecretKeyForURL(c.cfg.Provider.CustomBaseURL) == c.activePolicy.SecretKey()))
	var oldEngine *tutor.TutorEngine
	if needsReauth {
		oldEngine = c.activeEngine
		c.activeEngine = nil
		c.activePolicy = nil
		c.activeResolvedSecretSlot = ""
		c.activeSandboxID = ""
	}
	c.opMu.Unlock()

	if needsReauth {
		c.teardownEngineForReauth(oldEngine, "api key updated or cleared for active provider")
		c.emitIssue(control.NewIssue(control.IssueReauthorizationRequired))
	}
	return nil
}

// TestProviderConnection performs a read-only, zero-secret connectivity and auth probe
// against the candidate provider configuration without mutating active sessions or persisted config.
// If draftKey is non-empty, it is used in-memory for the probe and zeroed before returning.
func (c *SessionCore) TestProviderConnection(ctx context.Context, cfg config.Config, draftKey []byte) (time.Duration, error) {
	return c.testProviderConnection(ctx, cfg, cfg.Provider.ActiveSecretKey(), draftKey, false)
}

func (c *SessionCore) testProviderConnection(ctx context.Context, cfg config.Config, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
	defer config.ZeroBytes(draftKey)

	clean := cfg.Clone()
	clean.Share.DefaultShareMode = domain.ShareDisabled
	clean.Share.AuthorizedDisplayIDs = []string{}
	if err := clean.Validate(); err != nil {
		return 0, err
	}
	if clean.Provider.Active == config.ProviderMock {
		return 0, nil
	}

	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Build a temporary SecretReader preserving credential provenance (draftSlot) and optional
	// dedicated-slot exclusion when the user edited BaseURL to a different host (Codex P0-1 / P1-1).
	pr := &probeSecretReader{
		base:    c.secrets,
		overlay: make(map[config.SecretKey][]byte, 1),
	}
	defer pr.zero()
	sk := clean.Provider.ActiveSecretKey()
	if excludeDedicated && sk != "" {
		pr.blockedKey = sk
	}
	trimmedDraft := bytes.TrimSpace(draftKey)
	if len(trimmedDraft) > 0 && draftSlot != "" {
		pr.overlay[draftSlot] = bytes.Clone(trimmedDraft)
	}
	var reader config.SecretReader = pr

	if clean.Provider.Active == config.ProviderCustom {
		var keyBytes []byte
		if config.IsLoopbackEndpoint(clean.Provider.CustomBaseURL) {
			// Strict loopback isolation: Loopback endpoints may ONLY use the configured embedded
			// runtime token or the matched isolated local slot (Lemonade/oMLX). NEVER send cloud secrets or cloud drafts!
			if localTok, lErr := resolveLoopbackToken(clean.LocalLLM, clean.Provider.CustomBaseURL, reader); lErr == nil {
				keyBytes = localTok
			} else {
				return 0, lErr
			}
		} else {
			primarySlot, fallbackSlots := config.CustomEndpointSecretKeys(clean.Provider.CustomBaseURL)
			if k, _, err := config.ResolveSecretWithFallback(
				reader,
				primarySlot,
				fallbackSlots...,
			); err == nil {
				keyBytes = k
			} else if !config.IsSecretMissing(err) && !config.IsKeylessLocalEndpoint(clean.Provider.CustomBaseURL, clean.Privacy.AllowLANPlaintextHTTP) {
				return 0, err
			}
		}
		defer config.ZeroBytes(keyBytes)
		return customprov.ProbeConnectionWithPolicy(probeCtx, clean.Provider.EffectiveCustomProtocol(), clean.Provider.CustomBaseURL, clean.Provider.CustomModel, keyBytes, clean.Privacy.AllowLANPlaintextHTTP)
	}

	keyOptional := clean.Provider.Active == config.ProviderMiniCPM && config.IsKeylessMiniCPMEndpoint(clean.Provider.MiniCPMEndpoint, clean.Privacy.AllowLANPlaintextHTTP)
	if c.secrets == nil && len(pr.overlay) == 0 && !keyOptional {
		return 0, config.ErrSecretStoreUnsupported
	}
	fallbacks := config.FallbackSecretKeysForPrimary(clean.Provider)
	if !keyOptional {
		if has, _, err := config.HasSecretWithFallback(reader, sk, fallbacks...); err != nil {
			return 0, err
		} else if !has {
			return 0, config.ErrSecretNotFound
		}
	}
	if len(fallbacks) > 0 {
		reader = primaryFallbackSecretReader{base: reader, primary: sk, fallbacks: fallbacks}
	}

	pol, err := config.BuildSessionPolicy(config.SessionPolicyInput{
		Config:    clean,
		SessionID: "probe-conn",
		Epoch:     1,
		CreatedAt: c.nowFn(),
	})
	if err != nil {
		return 0, err
	}
	prov, err := c.buildProv(pol, reader, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = prov.Close() }()

	start := time.Now()
	if err := prov.Connect(probeCtx, pol); err != nil {
		return time.Since(start), err
	}
	return time.Since(start), nil
}

// TestDecisionConnection runs a lightweight read-only single-predicate probe against the
// configured L1 Decision model without mutating active sessions or persisted config.
func (c *SessionCore) TestDecisionConnection(ctx context.Context, cfg config.Config, draftKey []byte) (time.Duration, error) {
	return c.testDecisionConnection(ctx, cfg, cfg.Decision.ActiveSecretKey(), draftKey, false)
}

func (c *SessionCore) testDecisionConnection(ctx context.Context, cfg config.Config, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
	defer config.ZeroBytes(draftKey)

	clean := cfg.Clone()
	if err := clean.Validate(); err != nil {
		return 0, err
	}
	if clean.Decision.EffectiveStrategy() == config.DecisionStrategyLocalOnly || clean.Decision.EffectiveBackend() == config.DecisionBackendLocal {
		return 0, nil
	}

	// Preserve exact draftSlot provenance so vendor drafts can NEVER be promoted into unrestricted
	// dedicated decision slots (Codex P0-1).
	pr := &probeSecretReader{
		base:    c.secrets,
		overlay: make(map[config.SecretKey][]byte, 1),
	}
	defer pr.zero()
	sk := clean.Decision.ActiveSecretKey()
	if excludeDedicated && sk != "" {
		pr.blockedKey = sk
	}
	trimmedDraft := bytes.TrimSpace(draftKey)
	if len(trimmedDraft) > 0 && draftSlot != "" {
		pr.overlay[draftSlot] = bytes.Clone(trimmedDraft)
	}
	var reader config.SecretReader = pr

	probeCfg := clean.Decision
	// Force Hybrid during explicit connectivity probe so L1/L2 backend is actually exercised!
	probeCfg.Strategy = config.DecisionStrategyHybrid
	router, err := BuildDecisionRouterWithPolicy(probeCfg, clean.LocalLLM, reader, clean.Privacy.AllowLANPlaintextHTTP)
	if err != nil {
		return 0, err
	}

	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	obs := &domain.ObservationSnapshot{
		ObservationID: "probe-obs-1",
		SessionID:     "probe-decision",
		Epoch:         1,
		CapturedAt:    c.nowFn(),
		ActiveWindow: domain.WindowIdentity{
			AppID:     "com.webcasa.divemakeup.probe",
			Title:     "Connectivity Health Check",
			Integrity: domain.IntegrityMedium,
		},
	}
	start := time.Now()
	_, err = router.Decide(probeCtx, obs, []decision.Question{
		{
			Name:         "probe_ready",
			Kind:         decision.KindPredicate,
			Instructions: "Is the observed window titled Connectivity Health Check?",
		},
	})
	return time.Since(start), err
}

// TestPlannerConnection runs a zero-secret read-only reachability & auth probe against the
// independent L3 General Planner LLM (e.g. DeepSeek, Claude, GPT, OpenRouter, local Ollama).
func (c *SessionCore) TestPlannerConnection(ctx context.Context, cfg config.Config, draftKey []byte) (time.Duration, error) {
	return c.testPlannerConnection(ctx, cfg, config.SecretKeyPlannerAPIKey, draftKey, false)
}

// TestRoleEndpointConnection runs a strictly origin-bound, zero-redirect, cancellable connectivity
// probe for optional roles (L2 Grounding / STT / TTS) using either an in-memory draft key or the
// matching slot/origin-bound vendor key (v0.5.1 Batch 2.2).
func (c *SessionCore) TestRoleEndpointConnection(
	ctx context.Context,
	slot config.SecretKey,
	protocol config.CustomProtocol,
	baseURL string,
	draftSlot config.SecretKey,
	draftKey []byte,
	excludeDedicated bool,
) (time.Duration, error) {
	return c.TestRoleEndpointConnectionWithPolicy(ctx, slot, protocol, baseURL, draftSlot, draftKey, excludeDedicated, c.Config().Privacy.AllowLANPlaintextHTTP)
}

// TestRoleEndpointConnectionWithPolicy runs a strictly origin-bound, zero-redirect, cancellable
// connectivity probe using an explicit allowLAN plaintext HTTP policy (supporting unsaved UI drafts).
func (c *SessionCore) TestRoleEndpointConnectionWithPolicy(
	ctx context.Context,
	slot config.SecretKey,
	protocol config.CustomProtocol,
	baseURL string,
	draftSlot config.SecretKey,
	draftKey []byte,
	excludeDedicated bool,
	allowLAN bool,
) (time.Duration, error) {
	defer config.ZeroBytes(draftKey)
	curCfg := c.Config()
	cleanURL, err := config.VerifyCustomHTTPEndpointWithPolicy(baseURL, allowLAN)
	if err != nil {
		return 0, err
	}
	pr := &probeSecretReader{
		base:    c.secrets,
		overlay: make(map[config.SecretKey][]byte, 1),
	}
	defer pr.zero()
	if excludeDedicated && slot != "" && (draftSlot != slot || len(draftKey) == 0) {
		pr.blockedKey = slot
	}
	if len(draftKey) > 0 && draftSlot != "" {
		pr.overlay[draftSlot] = bytes.Clone(draftKey)
	}
	var rawKey []byte
	if config.IsLoopbackEndpoint(cleanURL) {
		// Strict loopback isolation: NEVER send cloud drafts or cloud keychain secrets to loopback.
		localCfg := curCfg.LocalLLM
		if localTok, lErr := resolveLoopbackToken(localCfg, cleanURL, pr); lErr == nil {
			rawKey = localTok
		} else {
			return 0, lErr
		}
	} else {
		var fallbacks []config.SecretKey
		if vf := config.VendorFallbackSecretKeyForURL(cleanURL); vf != "" && vf != slot {
			fallbacks = append(fallbacks, vf)
		}
		k, _, kErr := config.ResolveSecretWithFallback(pr, slot, fallbacks...)
		if kErr != nil && !((config.IsSecretMissing(kErr) || errors.Is(kErr, config.ErrSecretStoreUnsupported)) && config.IsKeylessLocalEndpoint(cleanURL, allowLAN)) {
			return 0, kErr
		}
		rawKey = k
	}
	defer config.ZeroBytes(rawKey)
	if protocol == "" {
		protocol = config.CustomProtocolOpenAI
	}
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return customprov.ProbeConnectionWithPolicy(probeCtx, protocol, cleanURL, "", rawKey, allowLAN)
}

func (c *SessionCore) testPlannerConnection(ctx context.Context, cfg config.Config, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
	defer config.ZeroBytes(draftKey)

	clean := cfg.Clone()
	if err := clean.Validate(); err != nil {
		return 0, err
	}
	pr := &probeSecretReader{
		base:    c.secrets,
		overlay: make(map[config.SecretKey][]byte, 1),
	}
	defer pr.zero()
	if excludeDedicated {
		pr.blockedKey = config.SecretKeyPlannerAPIKey
	}
	trimmedDraft := bytes.TrimSpace(draftKey)
	if len(trimmedDraft) > 0 && draftSlot != "" {
		pr.overlay[draftSlot] = bytes.Clone(trimmedDraft)
	}
	var keyBytes []byte
	if config.IsLoopbackEndpoint(clean.Planner.BaseURL) {
		// Strict loopback isolation: NEVER send cloud drafts or cloud keychain secrets to loopback.
		if localTok, lErr := resolveLoopbackToken(clean.LocalLLM, clean.Planner.BaseURL, pr); lErr == nil {
			keyBytes = localTok
		} else {
			return 0, lErr
		}
	} else {
		if k, _, err := config.ResolveSecretWithFallback(
			pr,
			config.SecretKeyPlannerAPIKey,
			config.FallbackSecretKeyForPlanner(clean.Planner),
		); err == nil {
			keyBytes = k
		} else if !((config.IsSecretMissing(err) || errors.Is(err, config.ErrSecretStoreUnsupported)) && config.IsKeylessLocalEndpoint(clean.Planner.BaseURL, clean.Privacy.AllowLANPlaintextHTTP)) {
			return 0, err
		}
	}
	defer config.ZeroBytes(keyBytes)

	return customprov.ProbeConnectionWithPolicy(ctx, clean.Planner.EffectiveProtocol(), clean.Planner.BaseURL, clean.Planner.Model, keyBytes, clean.Privacy.AllowLANPlaintextHTTP)
}

func loopbackLocalSlotMatches(localCfg config.LocalLLMConfig, rawURL string, key config.SecretKey) bool {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || !config.IsLoopbackEndpoint(rawURL) {
		return false
	}
	if m, ok := localCfg.MatchManagedLocalEndpointURL(rawURL); ok {
		if localSlot := config.LocalSecretSlotForMode(m); localSlot != "" && key == localSlot {
			return true
		}
	}
	return false
}

func policyDependsOnSecretKey(pol config.SessionPolicy, key config.SecretKey) bool {
	if pol.SecretKey() == key {
		return true
	}
	if key == config.SecretKeyCustomAPIKey && pol.Provider() != config.ProviderCustom && pol.Provider() != config.ProviderMock {
		if pol.Endpoint() != "" && config.VendorFallbackSecretKeyForURL(pol.Endpoint()) == pol.SecretKey() {
			return true
		}
	}
	localCfg := pol.LocalLLM()
	if pol.Provider() == config.ProviderCustom {
		if loopbackLocalSlotMatches(localCfg, pol.Endpoint(), key) {
			return true
		}
		if fb := config.VendorFallbackSecretKeyForURL(pol.Endpoint()); fb == key {
			return true
		}
		sp := pol.Speech()
		if sp.CanTranscribeAudio() {
			if key == config.SecretKeySTTAPIKey || key == config.SecretKeyCustomAPIKey ||
				config.FallbackSecretKeyForSpeechSTT(sp) == key ||
				loopbackLocalSlotMatches(localCfg, sp.STTBaseURL, key) {
				return true
			}
		}
		if sp.TTSEnabled && sp.EffectiveTTSProvider() != config.SpeechTTSNone {
			if key == config.SecretKeyTTSAPIKey || key == config.SecretKeyCustomAPIKey ||
				config.FallbackSecretKeyForSpeechTTS(sp) == key ||
				loopbackLocalSlotMatches(localCfg, sp.TTSBaseURL, key) {
				return true
			}
		}
	}
	if pol.DecisionStrategy() != config.DecisionStrategyLocalOnly && pol.DecisionBackend() != config.DecisionBackendLocal {
		if dsk := pol.DecisionSecretKey(); dsk != "" && key == dsk {
			return true
		}
		if fb := pol.DecisionFallbackSecretKey(); fb != "" && key == fb {
			return true
		}
		if loopbackLocalSlotMatches(localCfg, pol.DecisionEndpoint(), key) {
			return true
		}
	}
	if pol.PlannerEnabled() {
		if key == config.SecretKeyPlannerAPIKey ||
			config.VendorFallbackSecretKeyForURL(pol.PlannerBaseURL()) == key ||
			loopbackLocalSlotMatches(localCfg, pol.PlannerBaseURL(), key) {
			return true
		}
	}
	if gr := pol.Grounding(); gr.Enabled && gr.EffectiveMode() != config.GroundingModeAXOnly {
		if loopbackLocalSlotMatches(localCfg, gr.BaseURL, key) {
			return true
		}
	}
	return false
}

// HasAPIKey reports whether key exists in the OS SecretStore (zeroing fetched bytes immediately).
func (c *SessionCore) HasAPIKey(key config.SecretKey) (bool, error) {
	if c.secrets == nil {
		return false, config.ErrSecretStoreUnsupported
	}
	return c.secrets.Has(key)
}

// HasPrimaryAPIKey reports whether the primary provider's active key slot or any strictly
// origin-verified same-vendor fallback slot exists in the OS SecretStore.
func (c *SessionCore) HasPrimaryAPIKey(p config.ProviderConfig) (bool, error) {
	sk := p.ActiveSecretKey()
	if sk == "" {
		return false, nil
	}
	if c.secrets == nil {
		return false, config.ErrSecretStoreUnsupported
	}
	has, _, err := config.HasSecretWithFallback(c.secrets, sk, config.FallbackSecretKeysForPrimary(p)...)
	return has, err
}

// InvalidateSecretCache clears any cached Keychain existence booleans so subsequent HasAPIKey calls
// re-query the OS credential store directly (e.g., after macOS runloop starts or Keychain unlocks).
func (c *SessionCore) InvalidateSecretCache() {
	if inv, ok := c.secrets.(interface{ InvalidateCache() }); ok {
		inv.InvalidateCache()
	}
}

// StagedKeyEntry holds a validated, transiently staged credential byte slice for
// atomic settings commits. Raw is wiped via config.ZeroBytes before CommitSettingsTransaction returns.
type StagedKeyEntry struct {
	Key    config.SecretKey
	Raw    []byte
	Digest [32]byte
}

// SavedKeyCommit records a credential slot and its SHA-256 digest after persisting
// successfully to the OS secret store (zero raw secret material retained).
type SavedKeyCommit struct {
	Key    config.SecretKey
	Digest [32]byte
}

// SettingsCommitRequest describes an atomic Settings transaction executed inside SessionCore.
// Validate (if non-nil) must be pure (e.g. hotkey conflict check) and MUST NOT call back into SessionCore.
// When KeyOnly is true, Config is not validated or saved; only ExpectedOrigins, DeleteKeys, and StagedKeys run.
type SettingsCommitRequest struct {
	Config          config.Config
	StaleHosts      map[config.SecretKey]string
	StagedKeys      []StagedKeyEntry
	DeleteKeys      []config.SecretKey
	ExpectedOrigins map[config.SecretKey]string
	KeyOnly         bool
	Validate        func(prevCfg, nextCfg config.Config) error
}

// SettingsCommitResult captures exact per-phase outcomes so the UI can safely advance
// lastHostBySlot, clear only committed draft digests, and keep drafts intact on failure.
type SettingsCommitResult struct {
	ConfigCommitted bool
	ClearedHosts    map[config.SecretKey]string
	SavedKeys       []SavedKeyCommit
	DeletedKeys     []config.SecretKey
	FailedKeySlot   config.SecretKey
	ReauthTriggered bool
	Diffs           []string
	Err             error
}

// CommitSettingsTransaction executes the transactional Settings commit inside SessionCore:
//  1. Pure in-memory validation (config.Validate + req.Validate + key slot checks) with zero mutations.
//  2. Transient backup + Delete for changed stale host-bound slots (restoring already-deleted slots on error).
//  3. Persist config.json; on save failure (disk still points to old host), restore backed-up old-host keys
//     and immediately zero all backup bytes.
//  4. Once config.json commits, immediately zero all old-host backup bytes, update c.cfg, and write staged keys.
//     If a new key write fails mid-way, keep committed config and digests of succeeded keys, report FailedKeySlot,
//     and NEVER restore an old key onto the new host.
func (c *SessionCore) CommitSettingsTransaction(req SettingsCommitRequest) SettingsCommitResult {
	var res SettingsCommitResult
	defer zeroStagedKeys(req.StagedKeys)
	if c == nil {
		res.Err = errors.New("session: core unavailable")
		return res
	}

	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		res.Err = errors.New("session: core closed")
		return res
	}
	if c.transitioning {
		c.opMu.Unlock()
		res.Err = ErrReauthInProgress
		return res
	}
	c.transitioning = true
	locked := true
	holdingTransition := true
	unlockOpMu := func() {
		if !locked {
			return
		}
		locked = false
		c.opMu.Unlock()
	}
	finishTransition := func() {
		if !holdingTransition {
			return
		}
		if locked {
			c.transitioning = false
			holdingTransition = false
			locked = false
			c.opMu.Unlock()
			return
		}
		c.opMu.Lock()
		c.transitioning = false
		holdingTransition = false
		c.opMu.Unlock()
	}
	defer finishTransition()

	prevCfg := c.cfg.Clone()
	prevOrigins := hostOriginsForConfig(prevCfg)
	var clean config.Config
	if !req.KeyOnly {
		clean = req.Config.Clone()
		// Never let a stale Settings snapshot silently regress OnboardingCompleted back to false (Pi P2-9).
		if prevCfg.UI.OnboardingCompleted {
			clean.UI.OnboardingCompleted = true
		}
		// Step 1: Full in-memory validation before ANY secret-store or disk mutation.
		if err := clean.Validate(); err != nil {
			finishTransition()
			c.emitIssue(control.ClassifyError(err))
			res.Err = err
			return res
		}
	}
	if req.Validate != nil {
		validateNext := clean
		if req.KeyOnly {
			validateNext = prevCfg.Clone()
		}
		if err := req.Validate(prevCfg.Clone(), validateNext); err != nil {
			res.Err = err
			return res
		}
	}
	for sk, expectedOrig := range req.ExpectedOrigins {
		if expectedOrig != "" && prevOrigins[sk] != "" && prevOrigins[sk] != expectedOrig {
			res.Err = config.ErrInvalidConfig
			return res
		}
	}
	if len(req.StagedKeys) > 0 || len(req.DeleteKeys) > 0 {
		if c.secrets == nil {
			finishTransition()
			c.emitIssue(control.NewIssue(control.IssueSecretStoreUnavailable))
			res.Err = config.ErrSecretStoreUnsupported
			return res
		}
	}
	for _, entry := range req.StagedKeys {
		if err := config.ValidateSecretKey(entry.Key); err != nil {
			res.Err = fmt.Errorf("config: invalid secret update slot: %w", err)
			return res
		}
		if len(entry.Raw) == 0 {
			res.Err = fmt.Errorf("config: secret update slot %s: %w", entry.Key, config.ErrInvalidConfig)
			return res
		}
		if len(entry.Raw) > config.MaxSecretSize {
			res.Err = fmt.Errorf("config: secret update slot %s: %w", entry.Key, config.ErrSecretTooLarge)
			return res
		}
	}
	for _, sk := range req.DeleteKeys {
		if err := config.ValidateSecretKey(sk); err != nil {
			res.Err = fmt.Errorf("config: invalid secret delete slot: %w", err)
			return res
		}
	}

	// KeyOnly fast path (instant per-slot save/clear without touching config.json).
	if req.KeyOnly {
		var mutatedKeys []config.SecretKey
		var keyErr error
		for _, sk := range req.DeleteKeys {
			if err := c.secrets.Delete(sk); err != nil && !config.IsSecretMissing(err) {
				keyErr = err
				res.FailedKeySlot = sk
				break
			}
			res.DeletedKeys = append(res.DeletedKeys, sk)
			mutatedKeys = append(mutatedKeys, sk)
		}
		savedKeys := make([]SavedKeyCommit, 0, len(req.StagedKeys))
		if keyErr == nil {
			for _, entry := range req.StagedKeys {
				digest := entry.Digest
				if digest == ([32]byte{}) {
					digest = sha256.Sum256(entry.Raw)
				}
				rawCopy := bytes.Clone(entry.Raw)
				err := c.secrets.Set(entry.Key, rawCopy)
				config.ZeroBytes(rawCopy)
				if err != nil {
					keyErr = err
					res.FailedKeySlot = entry.Key
					break
				}
				savedKeys = append(savedKeys, SavedKeyCommit{Key: entry.Key, Digest: digest})
				mutatedKeys = append(mutatedKeys, entry.Key)
			}
		}
		res.SavedKeys = savedKeys
		if len(mutatedKeys) > 0 {
			c.InvalidateSecretCache()
			c.rebuildDecisionRouterLocked()
		}
		var oldEngine *tutor.TutorEngine
		var reauthTriggered bool
		var diffs []string
		var stopGen uint64
		if c.activePolicy != nil {
			for _, sk := range mutatedKeys {
				if sk != "" && (sk == c.activeResolvedSecretSlot || policyDependsOnSecretKey(*c.activePolicy, sk) ||
					(sk == config.SecretKeyCustomAPIKey &&
						c.activePolicy.Provider() != config.ProviderCustom &&
						c.activePolicy.Provider() != config.ProviderMock &&
						config.VendorFallbackSecretKeyForURL(c.cfg.Provider.CustomBaseURL) == c.activePolicy.SecretKey())) {
					reauthTriggered = true
					diffs = append(diffs, "secret_updated:"+string(sk))
					oldEngine = c.activeEngine
					c.activeEngine = nil
					c.activePolicy = nil
					c.activeResolvedSecretSlot = ""
					c.activeSandboxID = ""
					stopGen = c.sharingStateGen.Add(1)
					break
				}
			}
		}
		unlockOpMu()
		res.ReauthTriggered = reauthTriggered
		res.Diffs = diffs
		if reauthTriggered {
			c.applySharingOverlayIfLatest(stopGen, false, nil)
			c.teardownEngineForReauth(oldEngine, "api key updated or cleared for active provider")
			c.emitIssue(control.NewIssue(control.IssueReauthorizationRequired))
		}
		if keyErr != nil {
			c.emitIssue(control.ClassifyError(keyErr))
			res.Err = keyErr
		}
		return res
	}

	// Step 2: Backup + Delete stale host-bound slots (never deleting slots whose origin is unchanged
	// or cloud-scoped slots switching to loopback). Abort & restore already-deleted slots on any error.
	type staleBackup struct {
		key     config.SecretKey
		existed bool
		value   []byte
	}
	var backups []staleBackup
	zeroBackups := func() {
		for i := range backups {
			config.ZeroBytes(backups[i].value)
			backups[i].value = nil
		}
	}
	defer zeroBackups()

	restoreBackups := func(deleted []staleBackup) error {
		var restoreErrs []error
		for i := len(deleted) - 1; i >= 0; i-- {
			b := deleted[i]
			if !b.existed || len(b.value) == 0 {
				continue
			}
			cp := bytes.Clone(b.value)
			if err := c.secrets.Set(b.key, cp); err != nil {
				restoreErrs = append(restoreErrs, fmt.Errorf("slot %s: %w", b.key, err))
			}
			config.ZeroBytes(cp)
		}
		return errors.Join(restoreErrs...)
	}

	clearedHosts := make(map[config.SecretKey]string, len(req.StaleHosts))
	if c.secrets != nil && len(req.StaleHosts) > 0 {
		nextOrigins := hostOriginsForConfig(clean)
		orderedStale := make([]config.SecretKey, 0, len(req.StaleHosts))
		seenStale := make(map[config.SecretKey]struct{}, len(req.StaleHosts))
		for _, sk := range hostBoundSecretSlotOrder {
			if _, ok := req.StaleHosts[sk]; ok {
				orderedStale = append(orderedStale, sk)
				seenStale[sk] = struct{}{}
			}
		}
		var extraStale []config.SecretKey
		for sk := range req.StaleHosts {
			if _, ok := seenStale[sk]; !ok {
				extraStale = append(extraStale, sk)
			}
		}
		slices.Sort(extraStale)
		orderedStale = append(orderedStale, extraStale...)

		var deleted []staleBackup
		for _, sk := range orderedStale {
			reqOrigin := req.StaleHosts[sk]
			targetOrigin := reqOrigin
			if targetOrigin == "" {
				targetOrigin = nextOrigins[sk]
			}
			if sk != config.SecretKeyLocalOMLXAPIKey && sk != config.SecretKeyLocalLemonadeAPIKey && config.IsLoopbackEndpoint(targetOrigin) {
				continue
			}
			if prevOrigins[sk] != "" && nextOrigins[sk] != "" && prevOrigins[sk] == nextOrigins[sk] {
				continue
			}
			if reqOrigin != "" && prevOrigins[sk] != "" && reqOrigin == prevOrigins[sk] {
				continue
			}
			if err := config.ValidateSecretKey(sk); err != nil {
				primaryErr := fmt.Errorf("config: invalid stale secret slot: %w", err)
				if restoreErr := restoreBackups(deleted); restoreErr != nil {
					primaryErr = errors.Join(primaryErr, fmt.Errorf("config: rollback secret restore failed: %w", restoreErr))
				}
				zeroBackups()
				res.Err = primaryErr
				return res
			}
			var snap staleBackup
			snap.key = sk
			raw, err := c.secrets.Get(sk)
			if err == nil {
				snap.existed = true
				snap.value = bytes.Clone(raw)
				config.ZeroBytes(raw)
			} else if !config.IsSecretMissing(err) {
				primaryErr := fmt.Errorf("config: backup secret slot %s failed: %w", sk, err)
				if restoreErr := restoreBackups(deleted); restoreErr != nil {
					primaryErr = errors.Join(primaryErr, fmt.Errorf("config: rollback secret restore failed: %w", restoreErr))
				}
				zeroBackups()
				res.Err = primaryErr
				return res
			}
			backups = append(backups, snap)
			if err := c.secrets.Delete(sk); err != nil && !config.IsSecretMissing(err) {
				primaryErr := err
				if restoreErr := restoreBackups(deleted); restoreErr != nil {
					primaryErr = errors.Join(primaryErr, fmt.Errorf("config: rollback secret restore failed: %w", restoreErr))
				}
				zeroBackups()
				res.Err = primaryErr
				return res
			}
			deleted = append(deleted, snap)
			clearedHosts[sk] = reqOrigin
		}
	}

	// Step 3: Persist config.json. If saving fails (disk STILL points to old host!),
	// safely restore transient backups of cleared old-host slots and immediately zero all backup bytes.
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(clean); err != nil {
			primaryErr := err
			if len(backups) > 0 && c.secrets != nil {
				if restoreErr := restoreBackups(backups); restoreErr != nil {
					primaryErr = errors.Join(primaryErr, fmt.Errorf("config: rollback secret restore failed: %w", restoreErr))
				}
			}
			zeroBackups()
			finishTransition()
			c.emitIssue(control.ClassifyError(err))
			res.Err = primaryErr
			return res
		}
	}

	// Step 4: config.json is committed! Immediately zero all old-host backup bytes so old keys
	// can NEVER be restored onto the new host, update c.cfg, then write each staged key.
	zeroBackups()
	res.ConfigCommitted = true
	res.ClearedHosts = clearedHosts

	oldRoute := c.cfg.Audio.OutputRoute
	oldShare := c.cfg.Share
	c.cfg = clean

	savedKeys := make([]SavedKeyCommit, 0, len(req.StagedKeys))
	var keyErr error
	for _, entry := range req.StagedKeys {
		digest := entry.Digest
		if digest == ([32]byte{}) {
			digest = sha256.Sum256(entry.Raw)
		}
		rawCopy := bytes.Clone(entry.Raw)
		err := c.secrets.Set(entry.Key, rawCopy)
		config.ZeroBytes(rawCopy)
		if err != nil {
			keyErr = err
			res.FailedKeySlot = entry.Key
			break
		}
		savedKeys = append(savedKeys, SavedKeyCommit{Key: entry.Key, Digest: digest})
	}
	res.SavedKeys = savedKeys
	if len(clearedHosts) > 0 || len(savedKeys) > 0 {
		c.InvalidateSecretCache()
	}

	c.rebuildDecisionRouterLocked()
	if c.activeEngine != nil {
		c.activeEngine.SetResponseStyle(config.ResponseStyleFor(clean.Audio.EffectiveTurnStyle(), clean.Decision.EffectiveVerifyMode()))
	}

	var reauthTriggered bool
	var diffs []string
	var oldEngine *tutor.TutorEngine
	var staleSandboxEngine *tutor.TutorEngine
	var stopGen uint64
	if c.activePolicy != nil && c.activeSandboxID == "" {
		pinned := ""
		if len(clean.Share.AuthorizedDisplayIDs) == 1 {
			pinned = clean.Share.AuthorizedDisplayIDs[0]
		} else if len(c.activePolicy.AuthorizedDisplayIDs()) > 0 {
			pinned = c.activePolicy.AuthorizedDisplayIDs()[0]
		}
		candPol, polErr := config.BuildSessionPolicy(config.SessionPolicyInput{
			Config:          clean,
			SessionID:       c.activePolicy.SessionID(),
			Epoch:           c.activePolicy.Epoch(),
			PinnedDisplayID: pinned,
			MicAllowed:      c.activePolicy.MicAllowed(),
		})
		if polErr != nil {
			reauthTriggered = true
			diffs = []string{"policy_invalidated"}
		} else {
			reauthTriggered, diffs = c.activePolicy.RequiresReauthorization(candPol)
		}
		if !reauthTriggered {
			for sk := range clearedHosts {
				if sk != "" && (sk == c.activeResolvedSecretSlot || policyDependsOnSecretKey(*c.activePolicy, sk) ||
					(sk == config.SecretKeyCustomAPIKey &&
						c.activePolicy.Provider() != config.ProviderCustom &&
						c.activePolicy.Provider() != config.ProviderMock &&
						config.VendorFallbackSecretKeyForURL(c.cfg.Provider.CustomBaseURL) == c.activePolicy.SecretKey())) {
					reauthTriggered = true
					diffs = append(diffs, "secret_cleared:"+string(sk))
					break
				}
			}
		}
		if !reauthTriggered {
			for _, saved := range savedKeys {
				sk := saved.Key
				if sk != "" && (sk == c.activeResolvedSecretSlot || policyDependsOnSecretKey(*c.activePolicy, sk) ||
					(sk == config.SecretKeyCustomAPIKey &&
						c.activePolicy.Provider() != config.ProviderCustom &&
						c.activePolicy.Provider() != config.ProviderMock &&
						config.VendorFallbackSecretKeyForURL(c.cfg.Provider.CustomBaseURL) == c.activePolicy.SecretKey())) {
					reauthTriggered = true
					diffs = append(diffs, "secret_updated:"+string(sk))
					break
				}
			}
		}
		if reauthTriggered {
			oldEngine = c.activeEngine
			c.activeEngine = nil
			c.activePolicy = nil
			c.activeResolvedSecretSlot = ""
			stopGen = c.sharingStateGen.Add(1)
		}
	} else if c.activePolicy != nil && c.activeSandboxID != "" && clean.Provider.Active != config.ProviderMock {
		staleSandboxEngine = c.activeEngine
		c.activeEngine = nil
		c.activePolicy = nil
		c.activeResolvedSecretSlot = ""
		c.activeSandboxID = ""
		stopGen = c.sharingStateGen.Add(1)
	}
	gate := c.echoGate
	unlockOpMu()

	res.ReauthTriggered = reauthTriggered
	res.Diffs = diffs

	c.applyRuntimePreferences(clean)
	c.syncMicSystemAudioPreference(clean)
	syncAudioSinkPlaybackRate(c.audio, clean.Provider.Active, clean.Speech.TTSSpeed)
	if shareSelectionInvalidatesPortalToken(oldShare, clean.Share) {
		c.clearPortalRestoreTokenIfLinux()
	}
	if oldRoute != clean.Audio.OutputRoute && gate != nil {
		gate.SetRoute(toMediaRoute(clean.Audio.OutputRoute), c.epochs.Current())
	}
	if staleSandboxEngine != nil {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		rep := staleSandboxEngine.StopSession(control.StopSourceSettingsChange, "sandbox retired after config update")
		c.overlays.ClearAll(rep.NewEpoch)
		c.overlays.NotifySessionStopped()
		c.closeEngineAsync(staleSandboxEngine)
		c.notifyPhase(control.SessionPhaseStopped, rep.NewEpoch)
	}
	if reauthTriggered {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		c.teardownEngineForReauth(oldEngine, "sensitive settings changed: "+strings.Join(diffs, ","))
		if clean.Share.DefaultShareMode == domain.ShareDisabled {
			c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
		} else {
			c.emitIssue(control.NewIssue(control.IssueReauthorizationRequired))
		}
	}
	if keyErr != nil {
		c.emitIssue(control.ClassifyError(keyErr))
		res.Err = keyErr
	}
	return res
}

// SaveConfig validates and atomically persists newCfg inside the serialized lifecycle gate (Pi P1-2, P1-3):
//   - Rejects with ErrReauthInProgress if another start/reauth transition is currently active.
//   - Preserves OnboardingCompleted=true once completed if not explicitly reset.
//   - If an active live session exists and ANY of the 12 security-sensitive SessionPolicy fields changed,
//     tears down the old session (draining async provider cancellations) and emits IssueReauthorizationRequired.
func (c *SessionCore) SaveConfig(newCfg config.Config) (reauthTriggered bool, diffs []string, err error) {
	clean := newCfg.Clone()
	if err := clean.Validate(); err != nil {
		c.emitIssue(control.ClassifyError(err))
		return false, nil, err
	}

	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return false, nil, errors.New("session: core closed")
	}
	if c.transitioning {
		c.opMu.Unlock()
		return false, nil, ErrReauthInProgress
	}
	c.transitioning = true
	return c.commitConfigWhileTransitioning(clean)
}

// SaveConfigPatch clones the latest SessionCore config under opMu, applies mutate, validates,
// persists, and runs full SaveConfig session reconciliation atomically without stale-snapshot races.
// mutate must be a pure config transform and must not call back into SessionCore.
func (c *SessionCore) SaveConfigPatch(mutate func(*config.Config)) (needReauth bool, err error) {
	c.opMu.Lock()
	if c.closed {
		c.opMu.Unlock()
		return false, errors.New("session: core closed")
	}
	if c.transitioning {
		c.opMu.Unlock()
		return false, ErrReauthInProgress
	}
	c.transitioning = true
	next := c.cfg.Clone()
	if mutate != nil {
		mutate(&next)
	}
	if err := next.Validate(); err != nil {
		c.transitioning = false
		c.opMu.Unlock()
		c.emitIssue(control.ClassifyError(err))
		return false, err
	}
	reauth, _, err := c.commitConfigWhileTransitioning(next)
	return reauth, err
}

// ResponseStyleAwaitsNewSession reports whether the running session will only fully use the
// chosen response style after it is restarted.
func (c *SessionCore) ResponseStyleAwaitsNewSession() bool {
	c.opMu.Lock()
	eng := c.activeEngine
	c.opMu.Unlock()
	return eng != nil && eng.StyleAwaitsNewSession()
}

// commitConfigWhileTransitioning MUST be called with c.opMu held and c.transitioning == true.
// It always releases c.opMu and resets c.transitioning = false before returning.
func (c *SessionCore) commitConfigWhileTransitioning(clean config.Config) (reauthTriggered bool, diffs []string, err error) {
	locked := true
	holdingTransition := true
	defer func() {
		if !holdingTransition {
			return
		}
		if locked {
			c.transitioning = false
			holdingTransition = false
			c.opMu.Unlock()
			return
		}
		c.opMu.Lock()
		c.transitioning = false
		holdingTransition = false
		c.opMu.Unlock()
	}()

	// Never let a stale Settings snapshot silently regress OnboardingCompleted back to false (Pi P2-9).
	if c.cfg.UI.OnboardingCompleted {
		clean.UI.OnboardingCompleted = true
	}
	if c.cfgStore != nil {
		if err := c.cfgStore.Save(clean); err != nil {
			locked = false
			holdingTransition = false
			c.transitioning = false
			c.opMu.Unlock()
			c.emitIssue(control.ClassifyError(err))
			return false, nil, err
		}
	}

	oldRoute := c.cfg.Audio.OutputRoute
	oldShare := c.cfg.Share
	c.cfg = clean
	c.rebuildDecisionRouterLocked()
	// The response style applies to the running session's next turn, without rebuilding it.
	if c.activeEngine != nil {
		c.activeEngine.SetResponseStyle(config.ResponseStyleFor(clean.Audio.EffectiveTurnStyle(), clean.Decision.EffectiveVerifyMode()))
	}

	var oldEngine *tutor.TutorEngine
	var staleSandboxEngine *tutor.TutorEngine
	var stopGen uint64
	if c.activePolicy != nil && c.activeSandboxID == "" {
		pinned := ""
		if len(clean.Share.AuthorizedDisplayIDs) == 1 {
			pinned = clean.Share.AuthorizedDisplayIDs[0]
		} else if len(c.activePolicy.AuthorizedDisplayIDs()) > 0 {
			pinned = c.activePolicy.AuthorizedDisplayIDs()[0]
		}
		candPol, polErr := config.BuildSessionPolicy(config.SessionPolicyInput{
			Config:          clean,
			SessionID:       c.activePolicy.SessionID(),
			Epoch:           c.activePolicy.Epoch(),
			PinnedDisplayID: pinned,
			MicAllowed:      c.activePolicy.MicAllowed(),
		})
		if polErr != nil {
			reauthTriggered = true
			diffs = []string{"policy_invalidated"}
		} else {
			reauthTriggered, diffs = c.activePolicy.RequiresReauthorization(candPol)
		}
		if reauthTriggered {
			oldEngine = c.activeEngine
			c.activeEngine = nil
			c.activePolicy = nil
			c.activeResolvedSecretSlot = ""
			stopGen = c.sharingStateGen.Add(1)
		}
	} else if c.activePolicy != nil && c.activeSandboxID != "" && clean.Provider.Active != config.ProviderMock {
		// Audit P0-5: When user switches from default offline mock sandbox to a real BYOK cloud provider,
		// retire the pre-started offline sandbox so subsequent prompts route to the configured cloud provider
		// instead of silently replying with mock sandbox output.
		staleSandboxEngine = c.activeEngine
		c.activeEngine = nil
		c.activePolicy = nil
		c.activeResolvedSecretSlot = ""
		c.activeSandboxID = ""
		stopGen = c.sharingStateGen.Add(1)
	}
	gate := c.echoGate
	c.opMu.Unlock()
	locked = false

	c.applyRuntimePreferences(clean)
	c.syncMicSystemAudioPreference(clean)
	syncAudioSinkPlaybackRate(c.audio, clean.Provider.Active, clean.Speech.TTSSpeed)
	if shareSelectionInvalidatesPortalToken(oldShare, clean.Share) {
		c.clearPortalRestoreTokenIfLinux()
	}
	if oldRoute != clean.Audio.OutputRoute && gate != nil {
		gate.SetRoute(toMediaRoute(clean.Audio.OutputRoute), c.epochs.Current())
	}

	if staleSandboxEngine != nil {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		rep := staleSandboxEngine.StopSession(control.StopSourceSettingsChange, "sandbox retired after config update")
		c.overlays.ClearAll(rep.NewEpoch)
		c.overlays.NotifySessionStopped()
		c.closeEngineAsync(staleSandboxEngine)
		c.notifyPhase(control.SessionPhaseStopped, rep.NewEpoch)
	}

	if reauthTriggered {
		c.applySharingOverlayIfLatest(stopGen, false, nil)
		c.teardownEngineForReauth(oldEngine, "sensitive settings changed: "+strings.Join(diffs, ","))
		if clean.Share.DefaultShareMode == domain.ShareDisabled {
			c.emitIssue(control.NewIssue(control.IssueNoAuthorizedDisplay))
		} else {
			c.emitIssue(control.NewIssue(control.IssueReauthorizationRequired))
		}
	}
	return reauthTriggered, diffs, nil
}

func (c *SessionCore) teardownEngineForReauth(oldEngine *tutor.TutorEngine, detail string) {
	c.AbortPTT(PTTSourceAny, 0, false)
	c.resetHandsFreeBuffers(c.epochs.Current())
	if oldEngine != nil {
		oldEngine.StopSession(control.StopSourceSettingsChange, detail)
		done := make(chan struct{})
		go func() {
			_ = oldEngine.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			c.logger.Warn("reauth teardown wait timed out; escalating to safety stop")
			ev := c.epochs.Revoke(domain.RevokeEscTerminate, "reauth teardown timeout")
			c.state.OnEpochRevoked(ev.NewEpoch)
			c.notifyPhase(control.SessionPhaseStoppedForSafety, ev.NewEpoch)
			c.overlays.ClearAll(ev.NewEpoch)
			return
		}
	}
	c.overlays.ClearAll(c.epochs.Current())
	c.notifyPhase(control.SessionPhaseStopped, c.epochs.Current())
}

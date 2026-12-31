package ui

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/web-casa/divemakeup/internal/buildflags"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/dsl"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
	"github.com/web-casa/divemakeup/internal/privacy"
	"github.com/web-casa/divemakeup/internal/skills"
	"github.com/web-casa/divemakeup/internal/uiclient"
)

// islandHandoffState coordinates focus transitions between the non-focusing LiveBar capsule
// and the pixel-flush focusable IslandSheet so handoff NEVER kills active listening or a
// microphone lease owned by LiveBar / GlobalToggle / HandsFree (Codex P1 #5).
type islandHandoffState struct {
	active        atomic.Bool
	transitioning atomic.Bool
	anchorMu      sync.RWMutex
	hasAnchor     bool
	anchorCenterX float64
	anchorY       float64
	anchorWork    domain.Rect
}

func (h *islandHandoffState) BeginOpen() {
	h.transitioning.Store(true)
	h.active.Store(true)
}

func (h *islandHandoffState) FinishOpen() {
	h.transitioning.Store(false)
}

func (h *islandHandoffState) BeginClose() {
	h.transitioning.Store(true)
	h.active.Store(false)
}

func (h *islandHandoffState) FinishClose() {
	h.transitioning.Store(false)
}

func (h *islandHandoffState) RecordAnchor(centerX, y float64, workArea domain.Rect) {
	h.anchorMu.Lock()
	h.hasAnchor = true
	h.anchorCenterX = centerX
	h.anchorY = y
	h.anchorWork = workArea
	h.anchorMu.Unlock()
}

func (h *islandHandoffState) PeekAnchor() (centerX, y float64, workArea domain.Rect, ok bool) {
	h.anchorMu.RLock()
	centerX = h.anchorCenterX
	y = h.anchorY
	workArea = h.anchorWork
	ok = h.hasAnchor
	h.anchorMu.RUnlock()
	return centerX, y, workArea, ok
}

func (h *islandHandoffState) TakeAnchor() (centerX, y float64, workArea domain.Rect, ok bool) {
	h.anchorMu.Lock()
	centerX = h.anchorCenterX
	y = h.anchorY
	workArea = h.anchorWork
	ok = h.hasAnchor
	h.hasAnchor = false
	h.anchorMu.Unlock()
	return centerX, y, workArea, ok
}

func (h *islandHandoffState) AnchoredIslandPos(desiredW, desiredH int, fallbackWork domain.Rect) (int, int, bool) {
	if !h.IsActive() {
		return 0, 0, false
	}
	h.anchorMu.RLock()
	ok := h.hasAnchor
	centerX := h.anchorCenterX
	anchorY := h.anchorY
	wa := h.anchorWork
	h.anchorMu.RUnlock()
	if !ok {
		return 0, 0, false
	}
	if !wa.Valid() {
		wa = fallbackWork
	}
	targetX := centerX - float64(desiredW)/2.0
	cx, cy, _ := SnapAnchorToWorkArea(targetX, anchorY, float64(desiredW), float64(desiredH), wa)
	return int(cx), int(cy), true
}

func (h *islandHandoffState) ShouldSkipLiveBarWindowOps() bool {
	return h.active.Load()
}

func (h *islandHandoffState) IsActive() bool {
	return h.active.Load()
}

func (h *islandHandoffState) ShouldIgnoreLiveBarBlur() bool {
	return h.active.Load() || h.transitioning.Load()
}

func (h *islandHandoffState) ShouldIgnoreInputBlur(quitting bool) bool {
	return quitting || h.transitioning.Load()
}

func (h *islandHandoffState) ShouldAbortMicOnInputHide(owner PTTSource) bool {
	return owner == PTTSourceQuickInput
}

func (h *islandHandoffState) ShouldAbortMicOnLiveBarBlur(owner PTTSource) bool {
	return !h.ShouldIgnoreLiveBarBlur() && owner == PTTSourceLiveBar
}

// wireSkillsPanel binds Control Center's Desktop Skills & Record a Skill UI panel to a live
// skills.Registry, M1 read-only SkillTutorBridge, and bounded SkillRecorder (Codex B3).
func (a *DesktopApp) wireSkillsPanel(smokeExit bool) {
	if a == nil || a.Settings == nil || a.Settings.Skills == nil {
		return
	}
	regOpts := skills.RegistryOptions{IncludeBuiltin: true}
	if !smokeExit {
		regOpts = skills.DefaultRegistryOptions()
	}
	reg, err := skills.NewRegistry(regOpts)
	if err != nil {
		a.Logger.Warn("load desktop skills registry failed, falling back to builtin starter pack", "err", err)
		reg, _ = skills.NewRegistry(skills.RegistryOptions{IncludeBuiltin: true})
	}
	a.skillsMu.Lock()
	a.skillsReg = reg
	a.skillsDir = regOpts.UserDir
	bridge := tutor.NewSkillTutorBridge(reg, dsl.NewWhiteboardCanvas(), nil)
	bridge.SetAppVersion(AppVersion)
	a.skillsBridge = bridge
	a.skillsMu.Unlock()

	a.skillCatalogMu.Lock()
	if a.skillRemoteClient == nil {
		a.skillRemoteClient = skills.NewDefaultRemoteRegistryClient()
	}
	a.skillCatalogMu.Unlock()

	if reg != nil {
		a.Settings.Skills.RefreshFromRegistry(reg, runtime.GOOS, domain.WindowIdentity{})
		if a.QuickInput != nil && a.QuickInput.QuickSettings != nil {
			items := quickSettingsSkillsFromRegistry(reg)
			a.QuickInput.QuickSettings.Skills.Set(items)
			a.QuickInput.QuickSettings.AvailableSkillCount.Set(len(items))
		}
	}

	makeRunStatus := func(snap *skills.StepSnapshot, dryRun bool, anchorSource string) *SkillRunStatus {
		if snap == nil || snap.Aborted {
			return nil
		}
		var trust skills.TrustTier
		var verified bool
		a.skillsMu.Lock()
		reg := a.skillsReg
		a.skillsMu.Unlock()
		if reg != nil {
			if doc, ok := reg.Get(snap.SkillName); ok && doc != nil {
				trust = doc.Trust
				verified = !doc.Unverified
			}
		}
		return &SkillRunStatus{
			SkillName:             snap.SkillName,
			Trust:                 trust,
			Verified:              verified,
			StepIndex:             snap.StepIndex,
			TotalSteps:            snap.TotalSteps,
			StepTitle:             snap.Title,
			Instruction:           snap.Instruction,
			EffectiveMode:         snap.EffectiveMode,
			DowngradedToGuideOnly: snap.DowngradedToGuideOnly,
			Completed:             snap.Completed,
			DryRun:                dryRun,
			CanGoBack:             snap.CanGoBack,
			StandardFallback:      snap.StandardFallback,
			LastAnchorSource:      anchorSource,
		}
	}

	postActiveSkill := func(snap *skills.StepSnapshot, dryRun bool, anchorSource string, gen uint64) {
		if a.skillRunGen.Load() != gen {
			return
		}
		settingsStatus := makeRunStatus(snap, dryRun, anchorSource)
		liveStatus := makeRunStatus(snap, dryRun, anchorSource)
		a.Dispatcher.Post(WindowRoleSettings, func() {
			if a.skillRunGen.Load() != gen {
				return
			}
			if a.Settings != nil && a.Settings.Skills != nil {
				a.Settings.Skills.SetActiveSessionStatus(settingsStatus)
			}
		})
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.skillRunGen.Load() != gen {
				return
			}
			if a.LiveBar != nil {
				a.LiveBar.SetActiveSkill(liveStatus)
			}
		})
	}

	clearActiveSkillUI := func(gen uint64, statusKey string, tone statusTone) {
		if a.skillRunGen.Load() != gen {
			return
		}
		a.Dispatcher.Post(WindowRoleSettings, func() {
			if a.skillRunGen.Load() != gen {
				return
			}
			if a.Settings != nil && a.Settings.Skills != nil {
				a.Settings.Skills.SetActiveSessionStatus(nil)
				if statusKey != "" {
					a.Settings.Skills.StatusTone.Set(tone)
					a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), statusKey))
				}
			}
		})
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.skillRunGen.Load() != gen {
				return
			}
			if a.LiveBar != nil {
				a.LiveBar.SetActiveSkill(nil)
			}
		})
	}

	captureOptionalStepObs := func(ctx context.Context, winBounds domain.Rect) (skills.RecordObservationInput, bool) {
		if a.Core != nil {
			if obs, cerr := a.Core.CaptureReadOnlySkillObservation(ctx); cerr == nil {
				return obs, true
			}
		}
		return skills.RecordObservationInput{
			ObservedAt: time.Now(),
			ActiveWindow: domain.WindowIdentity{
				Bounds: winBounds,
			},
		}, false
	}

	projectStepCue := func(ctx context.Context, b *tutor.SkillTutorBridge, recObs skills.RecordObservationInput, winBounds domain.Rect) (string, error) {
		if b == nil {
			return "", nil
		}
		activeWin := recObs.ActiveWindow
		if !activeWin.Bounds.Valid() {
			activeWin.Bounds = winBounds
		}
		cmds, source, cerr := b.RenderCurrentStepCue(
			ctx,
			skills.StepObservation{
				ObservedAt:     recObs.ObservedAt,
				ActiveWindow:   activeWin,
				AfterFrame:     recObs.FrameRGBA,
				OCRBlocks:      recObs.OCRBlocks,
				SensitiveRects: recObs.SensitiveRects,
			},
			winBounds,
			nil,
		)
		if cerr != nil {
			return source, cerr
		}
		if source == "text_card" || len(cmds) == 0 {
			if a.OverlayManager != nil && source == "text_card" {
				a.OverlayManager.ClearAll(a.Epochs.Current())
			}
			return source, nil
		}
		if a.OverlayManager != nil {
			ep := a.Epochs.Current()
			targetDisplay := a.primaryOverlayDisplayID()
			a.OverlayManager.ClearAll(ep)
			for _, cmd := range cmds {
				_ = a.OverlayManager.Apply(targetDisplay, ep, cmd)
			}
		}
		return source, nil
	}

	refreshRegistryUI := func(r *skills.Registry) {
		if r == nil {
			return
		}
		_ = r.Reload()
		a.skillCatalogMu.Lock()
		cat := a.skillCatalog
		a.skillCatalogMu.Unlock()
		var catSnap *RemoteCatalogSnapshot
		if cat != nil {
			catSnap = buildRemoteCatalogSnapshot(cat, r)
		}
		a.Dispatcher.Post(WindowRoleSettings, func() {
			if a.Settings != nil && a.Settings.Skills != nil {
				a.Settings.Skills.RefreshFromRegistry(r, runtime.GOOS, domain.WindowIdentity{})
				if catSnap != nil {
					a.Settings.Skills.CatalogItems.Set(catSnap)
				}
			}
		})
		items := quickSettingsSkillsFromRegistry(r)
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput != nil && a.QuickInput.QuickSettings != nil {
				a.QuickInput.QuickSettings.Skills.Set(items)
				a.QuickInput.QuickSettings.AvailableSkillCount.Set(len(items))
			}
		})
	}

	finalizeCompletedSkill := func(gen uint64, name, startSHA string, isDryRun, verifiedPersisted bool, runErr error, r *skills.Registry) {
		if a.OverlayManager != nil {
			a.OverlayManager.ClearAll(a.Epochs.Current())
		}
		a.skillsMu.Lock()
		if a.skillRunGen.Load() == gen {
			a.skillActiveName = ""
			a.skillStartSHA = ""
			a.skillAnchorSource = ""
		}
		a.skillsMu.Unlock()

		if errors.Is(runErr, skills.ErrFallbackNotAnchorVerifiable) {
			clearActiveSkillUI(gen, "status_walkthrough_done", toneOK)
			return
		}
		if runErr != nil {
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.skillRunGen.Load() != gen {
					return
				}
				if a.Settings != nil && a.Settings.Skills != nil {
					a.Settings.Skills.SetActiveSessionStatus(nil)
					a.Settings.Skills.StatusTone.Set(toneDanger)
					a.Settings.Skills.StatusText.Set(runErr.Error())
				}
			})
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.skillRunGen.Load() != gen {
					return
				}
				if a.LiveBar != nil {
					a.LiveBar.SetActiveSkill(nil)
				}
			})
			return
		}
		if isDryRun && verifiedPersisted {
			refreshRegistryUI(r)
			clearActiveSkillUI(gen, "status_dryrun_verified", toneOK)
			return
		}
		clearActiveSkillUI(gen, "status_skill_completed", toneOK)
		a.playEarcon(EarconDone)
	}

	startGuidedSkillWithResult := func(skillName string, dryRun bool, onStarted func(err error)) {
		gen := a.skillRunGen.Add(1)
		go func(myGen uint64, name string, isDryRun bool) {
			a.skillRunOpMu.Lock()
			defer a.skillRunOpMu.Unlock()
			a.stopSkillRunLoopLocked()
			if a.skillRunGen.Load() != myGen {
				if onStarted != nil {
					onStarted(errors.New("skill start superseded"))
				}
				return
			}

			a.skillsMu.Lock()
			b := a.skillsBridge
			r := a.skillsReg
			a.skillsMu.Unlock()
			if b == nil || r == nil {
				if onStarted != nil {
					onStarted(errors.New("skills registry unavailable"))
				}
				return
			}
			_ = r.Reload()
			var startSHA string
			if doc, ok := r.Get(name); ok {
				startSHA = doc.SourceSHA256
			}
			winBounds := a.Core.PrimaryDisplayBounds()
			ep := a.Epochs.Current()
			var snap *skills.StepSnapshot
			var serr error
			if isDryRun {
				snap, serr = b.StartDryRun("desktop-skill", ep, name, skills.SessionOptions{M1Only: true}, winBounds)
			} else {
				snap, serr = b.StartSkill("desktop-skill", ep, name, skills.SessionOptions{M1Only: true}, winBounds)
			}
			if serr != nil {
				if onStarted != nil {
					onStarted(serr)
				}
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.skillRunGen.Load() != myGen {
						return
					}
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneDanger)
						a.Settings.Skills.StatusText.Set(serr.Error())
					}
				})
				return
			}
			if onStarted != nil {
				onStarted(nil)
			}

			runCtx, runCancel := context.WithCancel(context.Background())
			initRecObs, hasRealObs := captureOptionalStepObs(runCtx, winBounds)
			anchorSource, _ := projectStepCue(runCtx, b, initRecObs, winBounds)

			a.skillsMu.Lock()
			a.skillActiveName = name
			a.skillStartSHA = startSHA
			a.skillAnchorSource = anchorSource
			a.skillRunCancel = runCancel
			a.skillsMu.Unlock()

			postActiveSkill(snap, isDryRun, anchorSource, myGen)
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.skillRunGen.Load() != myGen {
					return
				}
				if a.Settings != nil && a.Settings.Skills != nil {
					if isDryRun {
						a.Settings.Skills.StatusTone.Set(toneAccent)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "status_dryrun_started"))
					} else {
						a.Settings.Skills.StatusTone.Set(toneOK)
						a.Settings.Skills.StatusText.Set("")
					}
				}
			})

			// Bounded $0 local auto-advance polling loop (cancels cleanly on stop/replace/Close).
			// Tracks (prevStepIdx, prevStepEp) so manual Next/Prev ALWAYS resets the pixel/window
			// baseline before the next poll can evaluate Before/After (Codex P1-3).
			var prevFrame *image.RGBA
			var prevWin domain.WindowIdentity
			prevStepIdx := -1
			prevStepEp := a.skillStepEpoch.Add(1)
			if hasRealObs {
				prevFrame = initRecObs.FrameRGBA
				prevWin = initRecObs.ActiveWindow
				if snap != nil {
					prevStepIdx = snap.StepIndex
				}
			}
			a.skillRunWg.Add(1)
			go func() {
				defer a.skillRunWg.Done()
				ticker := time.NewTicker(1500 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-runCtx.Done():
						return
					case <-ticker.C:
						if a.skillRunGen.Load() != myGen || a.Core == nil {
							return
						}
						recObs, cerr := a.Core.CaptureReadOnlySkillObservation(runCtx)
						if cerr != nil {
							// Permission not granted or capture temporarily unavailable: stay idle cleanly.
							continue
						}
						if runCtx.Err() != nil || a.skillRunGen.Load() != myGen {
							return
						}
						curSnap, hasActive := b.ActiveSnapshot()
						if !hasActive || curSnap.Completed || curSnap.Aborted {
							return
						}
						curStepEp := a.skillStepEpoch.Load()
						if prevFrame == nil || curSnap.StepIndex != prevStepIdx || curStepEp != prevStepEp {
							prevFrame = recObs.FrameRGBA
							prevWin = recObs.ActiveWindow
							prevStepIdx = curSnap.StepIndex
							prevStepEp = curStepEp
							continue
						}
						stepObs := skills.StepObservation{
							ObservedAt:     recObs.ObservedAt,
							BeforeWindow:   prevWin,
							ActiveWindow:   recObs.ActiveWindow,
							BeforeFrame:    prevFrame,
							AfterFrame:     recObs.FrameRGBA,
							OCRBlocks:      recObs.OCRBlocks,
							SensitiveRects: recObs.SensitiveRects,
						}
						adv, aerr := b.EvaluateObservation("desktop-skill", a.Epochs.Current(), stepObs)
						if aerr != nil {
							if adv.PrivacyBlocked {
								prevFrame = nil
								prevWin = domain.WindowIdentity{}
								prevStepIdx = -1
							}
							continue
						}
						if !adv.Advanced {
							continue
						}
						prevFrame = recObs.FrameRGBA
						prevWin = recObs.ActiveWindow
						prevStepIdx = adv.NextIndex
						prevStepEp = a.skillStepEpoch.Load()
						if adv.AllDone {
							var verifiedPersisted bool
							var finErr error
							if isDryRun {
								verifiedPersisted, finErr = b.CompleteDryRun(AppVersion)
							}
							finalizeCompletedSkill(myGen, name, startSHA, isDryRun, verifiedPersisted, finErr, r)
							return
						}
						if nextSnap, ok := b.ActiveSnapshot(); ok {
							curBounds := a.Core.PrimaryDisplayBounds()
							src, _ := projectStepCue(runCtx, b, recObs, curBounds)
							a.skillsMu.Lock()
							if a.skillRunGen.Load() == myGen {
								a.skillAnchorSource = src
							}
							a.skillsMu.Unlock()
							postActiveSkill(&nextSnap, isDryRun, src, myGen)
						}
					}
				}
			}()
		}(gen, skillName, dryRun)
	}

	stopGuidedSkill := func() {
		a.stopSkillRunLoop()
		a.skillsMu.Lock()
		b := a.skillsBridge
		a.skillActiveName = ""
		a.skillStartSHA = ""
		a.skillAnchorSource = ""
		a.skillsMu.Unlock()
		if b != nil {
			b.Abort("desktop-skill", a.Epochs.Current(), "skill_user_cancel")
		}
		if a.OverlayManager != nil {
			a.OverlayManager.ClearAll(a.Epochs.Current())
		}
		gen := a.skillRunGen.Load()
		clearActiveSkillUI(gen, "status_skill_stopped", toneNeutral)
	}

	stepPrevSkill := func() {
		gen := a.skillRunGen.Load()
		go func(myGen uint64) {
			winBounds := a.Core.PrimaryDisplayBounds()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			recObs, _ := captureOptionalStepObs(ctx, winBounds)

			// Codex P2-4 & P1-3: Serialize against start/stop under skillRunOpMu and verify myGen
			// BEFORE mutating the shared bridge, then bump skillStepEpoch to reset polling baseline.
			a.skillRunOpMu.Lock()
			if a.skillRunGen.Load() != myGen {
				a.skillRunOpMu.Unlock()
				return
			}
			a.skillsMu.Lock()
			b := a.skillsBridge
			a.skillsMu.Unlock()
			if b == nil {
				a.skillRunOpMu.Unlock()
				return
			}
			snap, ok := b.StepBack("desktop-skill", a.Epochs.Current())
			if !ok {
				a.skillRunOpMu.Unlock()
				return
			}
			a.skillStepEpoch.Add(1)
			isDry := b.IsDryRun()
			a.skillRunOpMu.Unlock()

			src, _ := projectStepCue(ctx, b, recObs, winBounds)
			if a.skillRunGen.Load() != myGen {
				return
			}
			a.skillsMu.Lock()
			if a.skillRunGen.Load() == myGen {
				a.skillAnchorSource = src
			}
			a.skillsMu.Unlock()
			postActiveSkill(snap, isDry, src, myGen)
		}(gen)
	}

	stepNextSkill := func() {
		gen := a.skillRunGen.Load()
		go func(myGen uint64) {
			winBounds := a.Core.PrimaryDisplayBounds()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			recObs, _ := captureOptionalStepObs(ctx, winBounds)
			activeWin := recObs.ActiveWindow
			if !activeWin.Bounds.Valid() {
				activeWin.Bounds = winBounds
			}
			stepObs := skills.StepObservation{
				ObservedAt:     recObs.ObservedAt,
				ActiveWindow:   activeWin,
				AfterFrame:     recObs.FrameRGBA,
				OCRBlocks:      recObs.OCRBlocks,
				SensitiveRects: recObs.SensitiveRects,
			}

			// Codex P2-4 & P1-3: Serialize against start/stop under skillRunOpMu and verify myGen
			// BEFORE mutating the shared bridge, then bump skillStepEpoch to reset polling baseline.
			a.skillRunOpMu.Lock()
			if a.skillRunGen.Load() != myGen {
				a.skillRunOpMu.Unlock()
				return
			}
			a.skillsMu.Lock()
			b := a.skillsBridge
			r := a.skillsReg
			activeName := a.skillActiveName
			startSHA := a.skillStartSHA
			a.skillsMu.Unlock()
			if b == nil {
				a.skillRunOpMu.Unlock()
				return
			}
			isDryRun := b.IsDryRun()
			res, verifiedPersisted, cerr := b.ConfirmCurrentStep(ctx, "desktop-skill", a.Epochs.Current(), stepObs, AppVersion)
			if res.Advanced || res.AllDone {
				a.skillStepEpoch.Add(1)
			}
			a.skillRunOpMu.Unlock()

			if a.skillRunGen.Load() != myGen {
				return
			}
			if res.AllDone {
				a.stopSkillRunLoop()
				finalizeCompletedSkill(a.skillRunGen.Load(), activeName, startSHA, isDryRun, verifiedPersisted, cerr, r)
				return
			}
			if cerr != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.skillRunGen.Load() != myGen {
						return
					}
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(cerr.Error())
					}
				})
				return
			}
			if !res.Advanced {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.skillRunGen.Load() != myGen {
						return
					}
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneNeutral)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "status_step_waiting_verify"))
					}
				})
				return
			}
			if nextSnap, ok := b.ActiveSnapshot(); ok {
				src, _ := projectStepCue(ctx, b, recObs, winBounds)
				if a.skillRunGen.Load() != myGen {
					return
				}
				a.skillsMu.Lock()
				if a.skillRunGen.Load() == myGen {
					a.skillAnchorSource = src
				}
				a.skillsMu.Unlock()
				postActiveSkill(&nextSnap, isDryRun, src, myGen)
			}
		}(gen)
	}

	redrawSkillCue := func() {
		gen := a.skillRunGen.Load()
		go func(myGen uint64) {
			winBounds := a.Core.PrimaryDisplayBounds()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			recObs, _ := captureOptionalStepObs(ctx, winBounds)

			a.skillRunOpMu.Lock()
			if a.skillRunGen.Load() != myGen {
				a.skillRunOpMu.Unlock()
				return
			}
			a.skillsMu.Lock()
			b := a.skillsBridge
			a.skillsMu.Unlock()
			if b == nil {
				a.skillRunOpMu.Unlock()
				return
			}
			isDry := b.IsDryRun()
			a.skillRunOpMu.Unlock()

			src, cerr := projectStepCue(ctx, b, recObs, winBounds)
			if a.skillRunGen.Load() != myGen {
				return
			}
			if cerr != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.skillRunGen.Load() != myGen {
						return
					}
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(cerr.Error())
					}
				})
				return
			}
			a.skillsMu.Lock()
			if a.skillRunGen.Load() == myGen {
				a.skillAnchorSource = src
			}
			a.skillsMu.Unlock()
			if curSnap, ok := b.ActiveSnapshot(); ok {
				postActiveSkill(&curSnap, isDry, src, myGen)
			}
		}(gen)
	}

	startGuidedSkill := func(skillName string, dryRun bool) {
		startGuidedSkillWithResult(skillName, dryRun, nil)
	}
	a.startSkillWithCB = func(skillName string, onStarted func(err error)) {
		startGuidedSkillWithResult(skillName, false, onStarted)
	}
	a.Settings.Skills.OnStartSkill = func(skillName string) {
		a.skillsMu.Lock()
		r := a.skillsReg
		a.skillsMu.Unlock()
		var doc *skills.SkillDocument
		var ok bool
		if r != nil {
			_ = r.Reload()
			doc, ok = r.Get(skillName)
		}
		trust := skills.TrustWorkspaceUntrusted
		if ok && doc != nil {
			trust = doc.Trust
		}
		mode := skills.ExecModeGuideOnly
		if a.Settings != nil && a.Settings.Skills != nil {
			mode = a.Settings.Skills.SelectedRunMode(skillName, trust)
		}
		switch mode {
		case skills.ExecutionModeDryRun:
			startGuidedSkill(skillName, true)
		case skills.ExecutionModeAutoReplay:
			if !ok || doc == nil || doc.Trust != skills.TrustUserLocal || doc.Unverified {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "mode_auto_replay_requires_dryrun"))
					}
				})
				return
			}
			if !a.isExecModeActive() {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "mode_auto_replay_requires_exec"))
					}
				})
				return
			}
			replayPrompt := buildVerifiedLocalSkillReplayPrompt(doc)
			if strings.TrimSpace(replayPrompt) == "" {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "err_skill_unavailable"))
					}
				})
				return
			}
			go func(prompt string) {
				if _, err := a.SubmitActivePrompt(context.Background(), prompt); err != nil {
					if errors.Is(err, context.Canceled) {
						return
					}
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.Settings != nil && a.Settings.Skills != nil {
							a.Settings.Skills.StatusTone.Set(toneDanger)
							a.Settings.Skills.StatusText.Set(err.Error())
						}
					})
					return
				}
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneAccent)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "status_auto_replay_started"))
					}
				})
			}(replayPrompt)
		default:
			startGuidedSkill(skillName, false)
		}
	}
	a.Settings.Skills.OnStopSkill = stopGuidedSkill
	a.Settings.Skills.OnPrevStep = stepPrevSkill
	a.Settings.Skills.OnNextStep = stepNextSkill
	a.Settings.Skills.OnRedrawCue = redrawSkillCue
	if a.LiveBar != nil {
		a.LiveBar.OnSkillNextStep = stepNextSkill
		a.LiveBar.OnSkillStop = stopGuidedSkill
	}
	a.Settings.Skills.OnStartRecord = func() {
		gen := a.skillRecGen.Add(1)
		go func(myGen uint64) {
			a.skillRecOpMu.Lock()
			defer a.skillRecOpMu.Unlock()
			a.stopSkillRecordingLoopLocked()
			if a.skillRecGen.Load() != myGen {
				return
			}
			cfg := a.Core.Config()
			pol := privacy.Policy{
				AllowTerminals:    !cfg.Privacy.ProtectTerminals,
				SensitiveKeywords: append([]string(nil), cfg.Privacy.ExtraBlockedKeywords...),
			}
			rec := skills.NewSkillRecorder(skills.RecorderOptions{Policy: pol})
			rec.Start()
			recCtx, recCancel := context.WithCancel(context.Background())

			a.skillsMu.Lock()
			a.skillRecorder = rec
			a.skillRecCancel = recCancel
			a.skillsMu.Unlock()

			a.skillRecWg.Add(1)
			go func() {
				defer a.skillRecWg.Done()
				sampleOnce := func() {
					obs, err := a.Core.CaptureReadOnlySkillObservation(recCtx)
					if err != nil {
						return
					}
					if _, oerr := rec.ObserveFrame(obs); oerr != nil {
						return
					}
					stepsCount := rec.EventCount()
					rep := rec.PrivacyReport()
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.Settings != nil && a.Settings.Skills != nil {
							a.Settings.Skills.RecordedSteps.Set(stepsCount)
							a.Settings.Skills.PrivacyGaps.Set(rep.DroppedSensitiveFrames)
						}
					})
				}
				sampleOnce()
				ticker := time.NewTicker(time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-recCtx.Done():
						return
					case <-ticker.C:
						sampleOnce()
					}
				}
			}()
		}(gen)
	}
	a.Settings.Skills.OnStopRecord = func() {
		a.skillRecGen.Add(1)
		go func() {
			a.skillRecOpMu.Lock()
			a.stopSkillRecordingLoopLocked()
			a.skillsMu.Lock()
			rec := a.skillRecorder
			a.skillRecorder = nil
			a.skillsMu.Unlock()
			a.skillRecOpMu.Unlock()
			if rec == nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.Recording.Set(false)
					}
				})
				return
			}
			rec.Stop()
			slug := fmt.Sprintf("recorded-workflow-%s", time.Now().UTC().Format("20060102-150405"))
			draft, derr := rec.BuildDraft(slug, "Recorded M1 read-only desktop workflow")
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.Settings == nil || a.Settings.Skills == nil {
					return
				}
				if derr != nil {
					a.Settings.Skills.Recording.Set(false)
					a.Settings.Skills.StatusTone.Set(toneWarn)
					a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "err_record_empty"))
					return
				}
				_ = a.Settings.Skills.FinishRecording(draft)
			})
		}()
	}
	a.Settings.Skills.OnMarkRecordStep = func() {
		go func() {
			a.skillsMu.Lock()
			rec := a.skillRecorder
			a.skillsMu.Unlock()
			if rec == nil || a.Core == nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			obs, err := a.Core.CaptureReadOnlySkillObservation(ctx)
			if err != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "err_mark_step_unavailable"))
					}
				})
				return
			}
			obs.ManualBookmark = true
			if _, oerr := rec.ObserveFrame(obs); oerr != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.StatusTone.Set(toneWarn)
						a.Settings.Skills.StatusText.Set(oerr.Error())
					}
				})
				return
			}
			stepsCount := rec.EventCount()
			rep := rec.PrivacyReport()
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.Settings != nil && a.Settings.Skills != nil {
					a.Settings.Skills.RecordedSteps.Set(stepsCount)
					a.Settings.Skills.PrivacyGaps.Set(rep.DroppedSensitiveFrames)
					a.Settings.Skills.StatusTone.Set(toneOK)
					a.Settings.Skills.StatusText.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "status_step_marked"))
				}
			})
		}()
	}
	a.Settings.Skills.OnSaveDraft = func(draft skills.RecordedSkillDraft, approved bool) error {
		a.skillsMu.Lock()
		dir := a.skillsDir
		r := a.skillsReg
		a.skillsMu.Unlock()
		if strings.TrimSpace(dir) == "" {
			if opts := skills.DefaultRegistryOptions(); opts.UserDir != "" {
				dir = opts.UserDir
			} else {
				return errors.New("skills: user skills directory unavailable")
			}
		}
		if _, err := skills.SaveRecordedSkill(dir, draft, approved); err != nil {
			return err
		}
		refreshRegistryUI(r)
		return nil
	}
	a.Settings.Skills.OnSaveApprovedDraft = func(snap skills.ApprovedDraftSnapshot, approvedHash string, allowOverwrite bool) error {
		a.skillsMu.Lock()
		dir := a.skillsDir
		r := a.skillsReg
		a.skillsMu.Unlock()
		if strings.TrimSpace(dir) == "" {
			if opts := skills.DefaultRegistryOptions(); opts.UserDir != "" {
				dir = opts.UserDir
			} else {
				return errors.New("skills: user skills directory unavailable")
			}
		}
		if _, err := skills.SaveApprovedRecordedSkill(dir, snap, approvedHash, allowOverwrite); err != nil {
			return err
		}
		refreshRegistryUI(r)
		return nil
	}
	a.Settings.Skills.OnDryRunVerify = func(skillName string) {
		startGuidedSkill(skillName, true)
	}
	a.Settings.Skills.OnRefreshCatalog = func() {
		gen := a.skillCatalogGen.Add(1)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		a.skillCatalogMu.Lock()
		if a.skillCatalogCancel != nil {
			a.skillCatalogCancel()
		}
		a.skillCatalogCancel = cancel
		client := a.skillRemoteClient
		a.skillCatalogMu.Unlock()

		a.Dispatcher.Post(WindowRoleSettings, func() {
			if a.skillCatalogGen.Load() != gen {
				return
			}
			if a.Settings != nil && a.Settings.Skills != nil {
				a.Settings.Skills.CatalogLoading.Set(true)
				a.Settings.Skills.CatalogError.Set("")
				a.Settings.Skills.CatalogNotice.Set("")
			}
		})

		go func(myGen uint64, fetchCtx context.Context, c *skills.RemoteRegistryClient) {
			defer cancel()
			if c == nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.skillCatalogGen.Load() != myGen {
						return
					}
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.CatalogLoading.Set(false)
						a.Settings.Skills.CatalogError.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "err_catalog_unavailable"))
					}
				})
				return
			}
			a.skillsMu.Lock()
			r := a.skillsReg
			a.skillsMu.Unlock()
			var minSeq uint64
			if r != nil {
				minSeq = r.LastRegistryReleaseSeq()
			}
			cat, ferr := c.FetchCatalog(fetchCtx, minSeq)
			if a.skillCatalogGen.Load() != myGen {
				return
			}
			if ferr != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.skillCatalogGen.Load() != myGen {
						return
					}
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.CatalogLoading.Set(false)
						a.Settings.Skills.CatalogError.Set(ferr.Error())
					}
				})
				return
			}
			if r != nil {
				if seqErr := r.RecordRegistryReleaseSeq(cat.Release().ReleaseSeq); seqErr != nil {
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.skillCatalogGen.Load() != myGen {
							return
						}
						if a.Settings != nil && a.Settings.Skills != nil {
							a.Settings.Skills.CatalogLoading.Set(false)
							a.Settings.Skills.CatalogError.Set(seqErr.Error())
						}
					})
					return
				}
			}
			a.skillCatalogMu.Lock()
			a.skillCatalog = cat
			a.skillCatalogMu.Unlock()
			snap := buildRemoteCatalogSnapshot(cat, r)
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.skillCatalogGen.Load() != myGen {
					return
				}
				if a.Settings != nil && a.Settings.Skills != nil {
					a.Settings.Skills.CatalogLoading.Set(false)
					a.Settings.Skills.CatalogItems.Set(snap)
					lang := a.Settings.Skills.Lang.Get()
					a.Settings.Skills.CatalogNotice.Set(fmt.Sprintf(skillsLabel(lang, "status_catalog_refreshed_fmt"), snap.ReleaseSeq, len(snap.Items)))
				}
			})
		}(gen, ctx, client)
	}
	a.Settings.Skills.OnInstallRemoteSkill = func(cat *skills.VerifiedCatalog, entry skills.RegistrySkillEntry, overwrite bool) {
		a.Dispatcher.Post(WindowRoleSettings, func() {
			if a.Settings != nil && a.Settings.Skills != nil {
				a.Settings.Skills.InstallingName.Set(entry.Name)
				a.Settings.Skills.CatalogError.Set("")
				a.Settings.Skills.CatalogNotice.Set("")
			}
		})
		go func(catalog *skills.VerifiedCatalog, e skills.RegistrySkillEntry, allowOW bool) {
			a.skillCatalogMu.Lock()
			client := a.skillRemoteClient
			latestCat := a.skillCatalog
			a.skillCatalogMu.Unlock()
			a.skillsMu.Lock()
			dir := a.skillsDir
			r := a.skillsReg
			a.skillsMu.Unlock()
			if client == nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.InstallingName.Set("")
						a.Settings.Skills.CatalogError.Set(skillsLabel(a.Settings.Skills.Lang.Get(), "err_catalog_unavailable"))
					}
				})
				return
			}
			// Codex P1-1: Refuse installing from a stale catalog if a newer release_seq has already been accepted.
			var minSeq uint64
			if r != nil {
				minSeq = r.LastRegistryReleaseSeq()
			}
			if latestCat != nil && latestCat.Release().ReleaseSeq > minSeq {
				minSeq = latestCat.Release().ReleaseSeq
			}
			if strings.TrimSpace(dir) == "" {
				if opts := skills.DefaultRegistryOptions(); opts.UserDir != "" {
					dir = opts.UserDir
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			doc, _, ierr := client.InstallFromCatalog(ctx, catalog, minSeq, e.Name, e.Version, e.ManifestSHA256, dir, allowOW)
			if ierr != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil {
						a.Settings.Skills.InstallingName.Set("")
						a.Settings.Skills.CatalogError.Set(ierr.Error())
					}
				})
				return
			}
			if r != nil {
				if doc != nil {
					_ = r.RecordInstalledOrigin(e.Name, e.Version, doc.SourceSHA256)
				}
				_ = r.Reload()
			}
			a.skillCatalogMu.Lock()
			curCat := a.skillCatalog
			a.skillCatalogMu.Unlock()
			var snap *RemoteCatalogSnapshot
			if curCat != nil {
				snap = buildRemoteCatalogSnapshot(curCat, r)
			}
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.Settings != nil && a.Settings.Skills != nil {
					a.Settings.Skills.InstallingName.Set("")
					if r != nil {
						a.Settings.Skills.RefreshFromRegistry(r, runtime.GOOS, domain.WindowIdentity{})
					}
					if snap != nil {
						a.Settings.Skills.CatalogItems.Set(snap)
					}
					lang := a.Settings.Skills.Lang.Get()
					a.Settings.Skills.CatalogNotice.Set(fmt.Sprintf(skillsLabel(lang, "discover_installed_ok_fmt"), e.Name, e.Version))
				}
			})
		}(cat, entry, overwrite)
	}
}

func buildRemoteCatalogSnapshot(cat *skills.VerifiedCatalog, reg *skills.Registry) *RemoteCatalogSnapshot {
	if cat == nil {
		return nil
	}
	rel := cat.Release()
	entries := cat.Entries()
	items := make([]RemoteSkillItem, 0, len(entries))
	for _, entry := range entries {
		var installed bool
		var instVer string
		var updateAvail bool
		if reg != nil {
			if doc, ok := reg.Get(entry.Name); ok && doc.Trust == skills.TrustUserLocal {
				installed = true
				if st, ok := reg.LocalVerificationState(entry.Name); ok {
					instVer = st.OriginRegistryVersion
				}
				if instVer != "" && instVer != entry.Version {
					updateAvail = true
				}
			}
		}
		items = append(items, RemoteSkillItem{
			Entry:            entry,
			Installed:        installed,
			InstalledVersion: instVer,
			UpdateAvailable:  updateAvail,
			Revoked:          cat.IsRevoked(entry.Name, entry.Version, entry.ManifestSHA256, entry.SkillSHA256),
		})
	}
	return &RemoteCatalogSnapshot{
		ReleaseSeq:     rel.ReleaseSeq,
		GeneratedAtUTC: rel.GeneratedAtUTC,
		Catalog:        cat,
		Items:          items,
	}
}

func (a *DesktopApp) stopSkillRunLoop() {
	if a == nil {
		return
	}
	a.skillRunGen.Add(1)
	a.skillRunOpMu.Lock()
	defer a.skillRunOpMu.Unlock()
	a.stopSkillRunLoopLocked()
}

func (a *DesktopApp) stopSkillRunLoopLocked() {
	a.skillsMu.Lock()
	cancel := a.skillRunCancel
	a.skillRunCancel = nil
	a.skillsMu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.skillRunWg.Wait()
}

func (a *DesktopApp) cancelSkillCatalogFetch() {
	if a == nil {
		return
	}
	a.skillCatalogGen.Add(1)
	a.skillCatalogMu.Lock()
	cancel := a.skillCatalogCancel
	a.skillCatalogCancel = nil
	a.skillCatalogMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (a *DesktopApp) stopSkillRecordingLoop() {
	if a == nil {
		return
	}
	a.skillRecGen.Add(1)
	a.skillRecOpMu.Lock()
	defer a.skillRecOpMu.Unlock()
	a.stopSkillRecordingLoopLocked()
}

func (a *DesktopApp) stopSkillRecordingLoopLocked() {
	a.skillsMu.Lock()
	cancel := a.skillRecCancel
	a.skillRecCancel = nil
	a.skillsMu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.skillRecWg.Wait()
}

func (a *DesktopApp) broadcastTheme(mode ThemeMode) {
	if a.Dispatcher == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar != nil && a.LiveBar.Theme != nil {
			a.LiveBar.Theme.Set(mode)
		}
	})
	a.Dispatcher.Post(WindowRoleQuickInput, func() {
		if a.QuickInput != nil && a.QuickInput.Theme != nil {
			a.QuickInput.Theme.Set(mode)
		}
		if a.QuickInput != nil && a.QuickInput.QuickSettings != nil && a.QuickInput.QuickSettings.Theme != nil {
			a.QuickInput.QuickSettings.Theme.Set(mode)
		}
	})
	a.Dispatcher.Post(WindowRoleOnboarding, func() {
		if a.Onboarding != nil && a.Onboarding.Theme != nil {
			a.Onboarding.Theme.Set(mode)
		}
	})
	a.Dispatcher.Post(WindowRoleSandbox, func() {
		if a.SandboxPreview != nil && a.SandboxPreview.Theme != nil {
			a.SandboxPreview.Theme.Set(mode)
		}
	})
	a.Dispatcher.Post(WindowRoleReplay, func() {
		if a.Replay != nil && a.Replay.Theme != nil {
			a.Replay.Theme.Set(mode)
		}
	})
}

func (a *DesktopApp) broadcastReduceMotion(on bool) {
	if a.Dispatcher == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar != nil && a.LiveBar.ReduceMotion != nil {
			a.LiveBar.ReduceMotion.Set(on)
		}
	})
	a.Dispatcher.Post(WindowRoleOnboarding, func() {
		if a.Onboarding != nil && a.Onboarding.ReduceMotion != nil {
			a.Onboarding.ReduceMotion.Set(on)
		}
	})
	a.Dispatcher.Post(WindowRoleReplay, func() {
		if a.Replay != nil && a.Replay.ReduceMotion != nil {
			a.Replay.ReduceMotion.Set(on)
		}
	})
	a.Dispatcher.Post(WindowRoleSandbox, func() {
		if a.SandboxPreview != nil && a.SandboxPreview.ReduceMotion != nil {
			a.SandboxPreview.ReduceMotion.Set(on)
		}
	})
}

func (a *DesktopApp) syncOnboardingLocalDownload(snap LocalLLMSnapshot) {
	if a == nil || a.Dispatcher == nil || a.Onboarding == nil {
		return
	}
	busy := strings.TrimSpace(snap.DownloadingID) != ""
	pct := snap.DownloadPercent
	if pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}
	downloaded := slices.Clone(snap.DownloadedModels)
	errTxt := strings.TrimSpace(snap.ErrorText)
	dlSelSeq := a.onboardingLocalDLSeq.Load()
	a.Dispatcher.Post(WindowRoleOnboarding, func() {
		if a.Onboarding == nil {
			return
		}
		wasBusy := a.Onboarding.LocalDownloadBusy != nil && a.Onboarding.LocalDownloadBusy.Peek()
		if a.Onboarding.LocalDownloadBusy != nil {
			a.Onboarding.LocalDownloadBusy.Set(busy)
		}
		if a.Onboarding.LocalDownloadPct != nil {
			a.Onboarding.LocalDownloadPct.Set(pct)
		}
		if busy || errTxt != "" || !wasBusy {
			return
		}
		if dlSelSeq != 0 && !a.isCurrentProviderSelectionSeq(dlSelSeq) {
			return
		}
		if a.Onboarding.SelectedLocalBackend == nil || !strings.EqualFold(strings.TrimSpace(a.Onboarding.SelectedLocalBackend.Peek()), string(config.LocalRuntimeEmbedded)) {
			return
		}
		cleanModel := effectiveModelDraftPeek(a.Onboarding.CustomLocalModelDraft, a.Onboarding.SelectedLocalModel)
		targetID := config.DefaultLocalModelID
		servedModel := config.DefaultOllamaVisionModel
		if spec, found := config.LookupLocalModel(cleanModel); found {
			targetID = spec.ID
			servedModel = spec.ServedModelName
		} else if cleanModel != "" {
			targetID = cleanModel
			servedModel = cleanModel
		}
		if !slices.Contains(downloaded, targetID) {
			return
		}
		if dlSelSeq != 0 {
			a.onboardingLocalDLSeq.CompareAndSwap(dlSelSeq, 0)
		}
		lang := a.currentLangSnapshot()
		if a.Onboarding.Lang != nil {
			lang = a.Onboarding.Lang.Get()
		}
		if a.Onboarding.ProviderReady != nil {
			a.Onboarding.ProviderReady.Set(true)
		}
		if a.Onboarding.LocalStatusError != nil {
			a.Onboarding.LocalStatusError.Set(false)
		}
		if a.Onboarding.LocalStatusText != nil {
			a.Onboarding.LocalStatusText.Set(v050Label(lang, "local_connected") + " · " + servedModel)
		}
	})
}

func (a *DesktopApp) shouldKeepIslandOpenOnBlur() bool {
	if a == nil {
		return false
	}
	return a.barDodging.Load() || a.islandBusy.Load() || a.turnBusy.Load() || a.isExecTaskActiveOrSubmitting()
}

func (a *DesktopApp) setLastSubmittedDraft(s string) {
	if a == nil {
		return
	}
	a.execTaskMu.Lock()
	a.lastSubmittedDraft = strings.TrimSpace(s)
	if a.lastSubmittedDraft != "" {
		a.lastSubmittedDraftGen = a.execTaskGen
	} else {
		a.lastSubmittedDraftGen = 0
	}
	a.execTaskMu.Unlock()
}

func (a *DesktopApp) takeLastSubmittedDraftForGen(gen uint64) string {
	if a == nil {
		return ""
	}
	a.execTaskMu.Lock()
	defer a.execTaskMu.Unlock()
	if a.lastSubmittedDraftGen == gen && a.lastSubmittedDraft != "" {
		out := a.lastSubmittedDraft
		a.lastSubmittedDraft = ""
		a.lastSubmittedDraftGen = 0
		return out
	}
	if a.lastSubmittedDraftGen == gen {
		a.lastSubmittedDraft = ""
		a.lastSubmittedDraftGen = 0
	}
	return ""
}

func (a *DesktopApp) clearLastSubmittedDraft() {
	if a == nil {
		return
	}
	a.execTaskMu.Lock()
	a.lastSubmittedDraft = ""
	a.lastSubmittedDraftGen = 0
	a.execTaskMu.Unlock()
}

func (a *DesktopApp) clearLastSubmittedDraftAndUI() {
	if a == nil {
		return
	}
	a.clearLastSubmittedDraft()
	if a.Dispatcher != nil && a.QuickInput != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput != nil && a.QuickInput.LastSubmittedText != nil {
				a.QuickInput.LastSubmittedText.Set("")
			}
		})
	}
}

func (a *DesktopApp) cancelIslandDoneTimer() {
	if a == nil {
		return
	}
	a.islandDoneTimerMu.Lock()
	a.islandDoneSeq++
	tm := a.islandDoneTimer
	a.islandDoneTimer = nil
	a.islandDoneTimerMu.Unlock()
	if tm != nil {
		tm.Stop()
	}
}

func (a *DesktopApp) scheduleIslandDoneAutoCollapse(expectedGen uint64) {
	if a == nil {
		return
	}
	capturedOpenGen := a.islandOpenGen.Load()
	a.islandDoneTimerMu.Lock()
	a.islandDoneSeq++
	mySeq := a.islandDoneSeq
	prev := a.islandDoneTimer
	var tm *time.Timer
	tm = time.AfterFunc(2*time.Second, func() {
		a.islandDoneTimerMu.Lock()
		if a.islandDoneSeq != mySeq {
			a.islandDoneTimerMu.Unlock()
			return
		}
		a.islandDoneTimer = nil
		a.islandDoneTimerMu.Unlock()
		if a.islandOpenGen.Load() != capturedOpenGen {
			return
		}
		if a.isExecTaskActiveOrSubmitting() || a.turnBusy.Load() || a.islandBusy.Load() {
			return
		}
		if expectedGen != 0 && !a.isExecTaskGenCurrent(expectedGen, "") {
			return
		}
		if fn, ok := a.onCollapseIslandSheetFunc.Load().(func()); ok && fn != nil {
			fn()
		}
	})
	a.islandDoneTimer = tm
	a.islandDoneTimerMu.Unlock()
	if prev != nil {
		prev.Stop()
	}
}

func (a *DesktopApp) cancelBarDodgeTimer() {
	if a == nil {
		return
	}
	a.barDodgeMu.Lock()
	a.barDodgeGen++
	tm := a.barDodgeTimer
	a.barDodgeTimer = nil
	a.barDodgeMu.Unlock()
	if tm != nil {
		tm.Stop()
	}
	a.barDodging.Store(false)
}

func (a *DesktopApp) handleLiveBarBlur(ignoreBlur bool) {
	if a == nil {
		return
	}
	leaseSource := PTTSourceNone
	if a.Core != nil {
		leaseSource = a.Core.PTTLeaseSnapshot().Source
	}
	// Codex P1 #5 + Shard B P1-4 + v0.7.11 Tap-to-Toggle:
	// Handing focus from LiveBar -> IslandSheet, losing focus during PTTSourceGlobalToggle,
	// OR clicking target apps while LiveBar voice is latched MUST NOT kill active listening!
	if !ignoreBlur && a.islandHandoff.ShouldAbortMicOnLiveBarBlur(leaseSource) && !a.isLiveBarLatched() {
		if a.LiveBar != nil {
			a.LiveBar.AbortListening()
		}
		if a.Core != nil {
			a.Core.AbortMicIfOwnedBy(PTTSourceLiveBar)
		}
	}
	if a.LiveBar != nil && a.LiveBar.MenuOpen != nil {
		a.LiveBar.MenuOpen.Set(false)
	}
}

func (a *DesktopApp) handleInputHide() {
	if a == nil {
		return
	}
	if a.barDodging.Load() {
		return
	}
	a.silenceVAD.Reset()
	a.islandHandoff.active.Store(false)
	leaseSource := PTTSourceNone
	if a.Core != nil {
		leaseSource = a.Core.PTTLeaseSnapshot().Source
	}
	a.pttStateMu.Lock()
	a.quickInputPTTSeq++
	a.quickInputOpening = false
	a.quickInputToken = 0
	autoCancel := a.quickInputAutoCancel
	a.quickInputAutoCancel = nil
	a.pttStateMu.Unlock()
	a.setVoiceConnecting(PTTSourceQuickInput, false)
	if autoCancel != nil {
		autoCancel()
	}
	if a.Core != nil && a.islandHandoff.ShouldAbortMicOnInputHide(leaseSource) {
		a.Core.AbortMicIfOwnedBy(PTTSourceQuickInput)
	}
	a.releasePTTOnset(PTTSourceQuickInput)
}

var errStalePlatformVerify = errors.New("platform verification superseded")

func (a *DesktopApp) verifyAndApplyOnboardingPlatform(
	seq uint64,
	plat config.PlatformID,
	pKey, sKey, reg, wsID, cURL, selectedModel string,
	syncQS func(),
	refreshTrayFn func(),
) {
	if a == nil {
		return
	}
	a.verifyAndApplyOnboardingPlatformWithGen(seq, a.providerSelectionSeq.Load(), plat, pKey, sKey, reg, wsID, cURL, selectedModel, syncQS, refreshTrayFn)
}

func (a *DesktopApp) verifyAndApplyOnboardingPlatformWithGen(
	seq, selSeq uint64,
	plat config.PlatformID,
	pKey, sKey, reg, wsID, cURL, selectedModel string,
	syncQS func(),
	refreshTrayFn func(),
) {
	if a == nil || a.Core == nil {
		return
	}
	pRaw := []byte(strings.TrimSpace(pKey))
	sRaw := []byte(strings.TrimSpace(sKey))
	defer config.ZeroBytes(pRaw)
	defer config.ZeroBytes(sRaw)

	isStale := func() bool {
		return a.platformVerifySeq.Load() != seq || !a.isCurrentProviderSelectionSeq(selSeq)
	}
	postErr := func(buildMsg func(Language) string) {
		if isStale() || a.Dispatcher == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil {
				return
			}
			lang := a.currentLangSnapshot()
			if a.Onboarding.Lang != nil {
				lang = a.Onboarding.Lang.Get()
			}
			a.Onboarding.ProbeBusy.Set(false)
			a.Onboarding.SetActivatedRoles(nil)
			a.Onboarding.SetProbeStatus(buildMsg(lang), true)
		})
	}

	spec, ok := config.LookupPlatform(plat)
	if !ok {
		postErr(func(lang Language) string {
			return localizedOnboardingVerifyStatus(lang, "unknown_platform", string(plat), "", 0)
		})
		return
	}
	effectiveLang := a.currentLangSnapshot()
	curCfg := a.Core.Config()
	previewCfg, _, err := buildPlatformPatchForEffectiveLang(curCfg, effectiveLang, plat, reg, cURL, wsID, selectedModel)
	if err != nil {
		postErr(func(lang Language) string {
			return localizedOnboardingVerifyStatus(lang, "verify_failed", spec.DisplayName, localizedSettingsError(lang, err), 0)
		})
		return
	}
	primarySlot := spec.PrimaryKey
	isRawCustomHost := false
	if plat == config.PlatformCustomGateway {
		if !isVercelAIGatewayURL(previewCfg.Provider.CustomBaseURL) && spec.FallbackKey != "" {
			primarySlot = spec.FallbackKey
			isRawCustomHost = true
		}
	}
	if !spec.KeyOptional && len(pRaw) == 0 {
		postErr(func(lang Language) string {
			return localizedOnboardingVerifyStatus(lang, "key_required", spec.DisplayName, "", 0)
		})
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	// Probe and commit MUST use the exact same real primarySlot (never override to SecretKeyCustomAPIKey).
	latency, probeErr := a.Core.testProviderConnection(ctx, previewCfg, primarySlot, bytes.Clone(pRaw), true)
	if isStale() {
		return
	}
	if probeErr != nil {
		postErr(func(lang Language) string {
			return localizedOnboardingVerifyStatus(lang, "verify_failed", spec.DisplayName, localizedSettingsError(lang, probeErr), 0)
		})
		return
	}
	updates := make(map[config.SecretKey][]byte, 2)
	if len(pRaw) > 0 && primarySlot != "" {
		updates[primarySlot] = bytes.Clone(pRaw)
	}
	if spec.RequiresDualKey && spec.SecondaryKey != "" && len(sRaw) > 0 {
		updates[spec.SecondaryKey] = bytes.Clone(sRaw)
	}
	defer func() {
		for k, v := range updates {
			config.ZeroBytes(v)
			delete(updates, k)
		}
	}()
	var secretDeletes []config.SecretKey
	// Remove any stale custom.api_key when committing an official platform (including Vercel AI Gateway)
	// so StartLiveSession can never pick up a leftover custom key ahead of the new platform slot.
	// Also clear stale custom.api_key when switching CustomGateway between distinct non-Vercel hosts
	// without providing a new key.
	if !isRawCustomHost && primarySlot != config.SecretKeyCustomAPIKey && (!spec.RequiresDualKey || spec.SecondaryKey != config.SecretKeyCustomAPIKey) {
		secretDeletes = append(secretDeletes, config.SecretKeyCustomAPIKey)
	} else if isRawCustomHost && len(pRaw) == 0 {
		prevOrigin := normalizedOriginFromURL(curCfg.Provider.CustomBaseURL)
		nextOrigin := normalizedOriginFromURL(previewCfg.Provider.CustomBaseURL)
		if prevOrigin != "" && nextOrigin != "" && prevOrigin != nextOrigin && !isVercelAIGatewayURL(curCfg.Provider.CustomBaseURL) {
			secretDeletes = append(secretDeletes, config.SecretKeyCustomAPIKey)
		}
	}

	var finalRoleCodes []config.ActivatedRoleCode
	a.providerCommitMu.Lock()
	if isStale() {
		a.providerCommitMu.Unlock()
		return
	}
	_, err = a.Core.CommitPlatformBundleFromLatest(func(latest config.Config) (config.Config, error) {
		if isStale() {
			return latest, errStalePlatformVerify
		}
		next, roleCodes, patchErr := buildPlatformPatchForEffectiveLang(latest, effectiveLang, plat, reg, cURL, wsID, selectedModel)
		if patchErr != nil {
			return latest, patchErr
		}
		finalRoleCodes = roleCodes
		return next, nil
	}, updates, secretDeletes)
	a.providerCommitMu.Unlock()
	if err != nil {
		if errors.Is(err, errStalePlatformVerify) || isStale() {
			return
		}
		postErr(func(lang Language) string {
			return localizedOnboardingVerifyStatus(lang, "save_failed", spec.DisplayName, localizedSettingsError(lang, err), 0)
		})
		return
	}
	if isStale() {
		return
	}
	if a.Dispatcher != nil {
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil {
				return
			}
			lang := a.currentLangSnapshot()
			if a.Onboarding.Lang != nil {
				lang = a.Onboarding.Lang.Get()
			}
			roleLabels := make([]string, 0, len(finalRoleCodes))
			for _, code := range finalRoleCodes {
				roleLabels = append(roleLabels, localizedActivatedRole(lang, code))
			}
			a.Onboarding.ProbeBusy.Set(false)
			a.Onboarding.ProviderReady.Set(true)
			a.Onboarding.SetActivatedRoles(roleLabels)
			a.Onboarding.APIKeyDraft.Set("")
			a.Onboarding.SecondaryKeyDraft.Set("")
			a.Onboarding.SetProbeStatus(localizedOnboardingVerifyStatus(lang, "connected", spec.DisplayName, "", latency.Milliseconds()), false)
		})
		a.Dispatcher.Post(WindowRoleSettings, func() {
			if a.Settings != nil {
				latest := a.Core.Config()
				a.Settings.SyncFromConfig(latest, true)
				if a.Settings.V030 != nil {
					a.Settings.V030.SyncFromConfig(latest)
				}
				a.Settings.refreshAllKeyStatuses()
			}
		})
	}
	if syncQS != nil {
		syncQS()
	}
	if refreshTrayFn != nil {
		refreshTrayFn()
	}
}

func (a *DesktopApp) setCLIAgentsAcrossUI(seq uint64, agents []OnboardingCLIAgent) {
	if a == nil || a.Dispatcher == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleOnboarding, func() {
		if a.cliDiscoverSeq.Load() != seq || a.Onboarding == nil {
			return
		}
		a.Onboarding.SetCLIAgents(agents)
	})
	a.Dispatcher.Post(WindowRoleSettings, func() {
		if a.cliDiscoverSeq.Load() != seq || a.Settings == nil || a.Settings.V030 == nil {
			return
		}
		a.Settings.V030.SetCLIAgents(agents)
	})
}

func upsertCLIAgentSlice(existing []OnboardingCLIAgent, conv OnboardingCLIAgent) []OnboardingCLIAgent {
	out := slices.Clone(existing)
	for i := range out {
		if strings.EqualFold(out[i].ID, conv.ID) {
			out[i] = conv
			return out
		}
	}
	return append(out, conv)
}

func (a *DesktopApp) syncSettingsConfigAndKeys(latest config.Config) {
	if a == nil || a.Dispatcher == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleSettings, func() {
		if a.Settings == nil {
			return
		}
		keySet := a.Settings.KeyConfigured != nil && a.Settings.KeyConfigured.Peek()
		a.Settings.SyncFromConfig(latest, keySet)
		if a.Settings.V030 != nil {
			a.Settings.V030.SyncFromConfig(latest)
		}
		a.Settings.refreshAllKeyStatuses()
	})
}

func (a *DesktopApp) postCLIBridgeModelInvalidError() {
	if a == nil || a.Dispatcher == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleOnboarding, func() {
		if a.Onboarding == nil || a.Onboarding.StatusMessage == nil {
			return
		}
		lang := a.currentLangSnapshot()
		if a.Onboarding.Lang != nil {
			lang = a.Onboarding.Lang.Get()
		}
		a.Onboarding.StatusMessage.Set(v050Label(lang, "cli_bridge_model_invalid"))
	})
	a.Dispatcher.Post(WindowRoleSettings, func() {
		if a.Settings == nil {
			return
		}
		lang := a.currentLangSnapshot()
		if a.Settings.Lang != nil {
			lang = a.Settings.Lang.Get()
		}
		a.Settings.setFeedback(v050Label(lang, "cli_bridge_model_invalid"), true)
	})
}

func (a *DesktopApp) discoverCLIAgents(allowTier2 bool) {
	if a == nil || buildflags.IsStoreBuild() {
		return
	}
	a.ipcMu.Lock()
	lc := a.launcherClient
	a.ipcMu.Unlock()
	if lc == nil {
		return
	}
	seq := a.cliDiscoverSeq.Add(1)
	go func(mySeq uint64, client *uiclient.LauncherClient) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		snap, err := client.CLIBridgeDiscover(ctx, allowTier2)
		if a.cliDiscoverSeq.Load() != mySeq {
			return
		}
		if err != nil {
			a.Logger.Warn("CLI bridge discover failed", "err", err)
			return
		}
		agents := make([]OnboardingCLIAgent, 0, len(snap.Agents))
		for _, ag := range snap.Agents {
			agents = append(agents, OnboardingCLIAgent{
				ID:               ag.ID,
				DisplayName:      ag.DisplayName,
				Tier:             ag.Tier,
				Installed:        ag.Installed,
				Version:          ag.Version,
				SupportsVision:   ag.SupportsVision,
				ReadOnlyVerified: ag.ReadOnlyVerified,
				AuthHint:         ag.AuthHint,
			})
		}
		a.setCLIAgentsAcrossUI(mySeq, agents)
	}(seq, lc)
}

func (a *DesktopApp) commitVerifiedCLIBridgeSelection(mySeq uint64, conv OnboardingCLIAgent, allowTier2 bool, cleanModel string, refreshTrayFn func()) {
	if a == nil {
		return
	}
	a.commitVerifiedCLIBridgeSelectionWithGen(mySeq, a.providerSelectionSeq.Load(), conv, allowTier2, cleanModel, refreshTrayFn)
}

func (a *DesktopApp) commitVerifiedCLIBridgeSelectionWithGen(mySeq, selSeq uint64, conv OnboardingCLIAgent, allowTier2 bool, cleanModel string, refreshTrayFn func()) {
	if a == nil || a.Core == nil || buildflags.IsStoreBuild() {
		return
	}
	isStale := func() bool {
		return a.cliProbeSeq.Load() != mySeq || !a.isCurrentProviderSelectionSeq(selSeq)
	}
	if err := config.ValidateCLIBridgeModelID(cleanModel); err != nil {
		if !isStale() {
			a.postCLIBridgeModelInvalidError()
		}
		return
	}
	if !conv.ReadOnlyVerified {
		return
	}
	kind := config.CLIBridgeKind(strings.ToLower(strings.TrimSpace(conv.ID)))
	if !kind.Valid() || !kind.IsEnabled() || (kind.IsTier2() && !allowTier2) {
		return
	}
	a.providerCommitMu.Lock()
	if isStale() {
		a.providerCommitMu.Unlock()
		return
	}
	if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
		c.Planner.CLIBridge = kind
		c.Planner.CLIBridgeTier2OptIn = allowTier2
		c.Planner.CLIBridgeModel = cleanModel
	}); err != nil {
		a.providerCommitMu.Unlock()
		a.Logger.Warn("persist selected CLI bridge failed", "agent", conv.ID, "err", err)
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleOnboarding, func() {
				if isStale() || a.Onboarding == nil || a.Onboarding.CLIProbing == nil {
					return
				}
				a.Onboarding.CLIProbing.Set(false)
			})
		}
		return
	}
	a.providerCommitMu.Unlock()
	if isStale() {
		return
	}
	latest := a.Core.Config()
	a.syncSettingsConfigAndKeys(latest)
	if a.Dispatcher != nil {
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil {
				return
			}
			if a.Onboarding.SelectedCLIID != nil {
				a.Onboarding.SelectedCLIID.Set(string(kind))
			}
			if a.Onboarding.CLITier2OptIn != nil {
				a.Onboarding.CLITier2OptIn.Set(allowTier2)
			}
			if a.Onboarding.SelectedCLIModel != nil {
				a.Onboarding.SelectedCLIModel.Set(cleanModel)
			}
			if a.Onboarding.AppliedCLIModel != nil {
				a.Onboarding.AppliedCLIModel.Set(cleanModel)
			}
			if a.Onboarding.CLIProbing != nil {
				a.Onboarding.CLIProbing.Set(false)
			}
			if a.Onboarding.ProviderReady != nil {
				a.Onboarding.ProviderReady.Set(true)
			}
		})
	}
	if refreshTrayFn != nil {
		refreshTrayFn()
	}
}

func (a *DesktopApp) selectCLIAgent(agentID string, allowTier2 bool, modelID string, refreshTrayFn func()) {
	if a == nil || buildflags.IsStoreBuild() {
		return
	}
	cleanModel := strings.TrimSpace(modelID)
	if err := config.ValidateCLIBridgeModelID(cleanModel); err != nil {
		a.postCLIBridgeModelInvalidError()
		return
	}
	cleanID := strings.TrimSpace(agentID)
	if cleanID == "" || strings.EqualFold(cleanID, string(config.CLIBridgeNone)) {
		if a.Core == nil {
			return
		}
		seq := a.cliProbeSeq.Add(1)
		selSeq := a.nextProviderSelectionSeq()
		isStale := func() bool {
			return a.cliProbeSeq.Load() != seq || !a.isCurrentProviderSelectionSeq(selSeq)
		}
		go func() {
			a.providerCommitMu.Lock()
			if isStale() {
				a.providerCommitMu.Unlock()
				return
			}
			if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
				c.Planner.CLIBridge = config.CLIBridgeNone
				c.Planner.CLIBridgeModel = ""
				c.Planner.CLIBridgeTier2OptIn = allowTier2
			}); err != nil {
				a.providerCommitMu.Unlock()
				a.Logger.Warn("disable CLI bridge failed", "err", err)
				return
			}
			a.providerCommitMu.Unlock()
			if isStale() {
				return
			}
			latest := a.Core.Config()
			a.syncSettingsConfigAndKeys(latest)
			if a.Dispatcher != nil {
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					if isStale() || a.Onboarding == nil {
						return
					}
					if a.Onboarding.SelectedCLIID != nil {
						a.Onboarding.SelectedCLIID.Set("")
					}
					if a.Onboarding.SelectedCLIModel != nil {
						a.Onboarding.SelectedCLIModel.Set("")
					}
					if a.Onboarding.AppliedCLIModel != nil {
						a.Onboarding.AppliedCLIModel.Set("")
					}
					if a.Onboarding.CustomCLIModelDraft != nil {
						a.Onboarding.CustomCLIModelDraft.Set("")
					}
					if a.Onboarding.CLIProbing != nil {
						a.Onboarding.CLIProbing.Set(false)
					}
				})
			}
			if refreshTrayFn != nil {
				refreshTrayFn()
			}
		}()
		return
	}
	kind := config.CLIBridgeKind(strings.ToLower(cleanID))
	if !kind.Valid() || !kind.IsEnabled() || (kind.IsTier2() && !allowTier2) {
		return
	}
	a.ipcMu.Lock()
	lc := a.launcherClient
	a.ipcMu.Unlock()
	if lc == nil {
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.Settings != nil {
					lang := a.currentLangSnapshot()
					if a.Settings.Lang != nil {
						lang = a.Settings.Lang.Get()
					}
					a.Settings.setFeedback(v071Label(lang, "cli_bridge_no_launcher"), true)
				}
			})
			a.Dispatcher.Post(WindowRoleOnboarding, func() {
				if a.Onboarding != nil {
					if a.Onboarding.CLIProbing != nil {
						a.Onboarding.CLIProbing.Set(false)
					}
					if a.Onboarding.StatusMessage != nil {
						lang := a.currentLangSnapshot()
						if a.Onboarding.Lang != nil {
							lang = a.Onboarding.Lang.Get()
						}
						a.Onboarding.StatusMessage.Set(v071Label(lang, "cli_bridge_no_launcher"))
					}
				}
			})
		}
		return
	}
	seq := a.cliProbeSeq.Add(1)
	selSeq := a.nextProviderSelectionSeq()
	isStale := func() bool {
		return a.cliProbeSeq.Load() != seq || !a.isCurrentProviderSelectionSeq(selSeq)
	}
	if a.Dispatcher != nil {
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil || a.Onboarding.CLIProbing == nil {
				return
			}
			a.Onboarding.CLIProbing.Set(true)
		})
	}
	go func(mySeq, mySelSeq uint64, client *uiclient.LauncherClient, id string, tier2 bool, mdl string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		info, err := client.CLIBridgeProbe(ctx, id, tier2)
		if isStale() {
			return
		}
		if err != nil {
			a.Logger.Warn("CLI bridge probe failed", "agent", id, "err", err)
			if a.Dispatcher != nil {
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if isStale() || a.Settings == nil {
						return
					}
					lang := a.currentLangSnapshot()
					if a.Settings.Lang != nil {
						lang = a.Settings.Lang.Get()
					}
					a.Settings.setFeedback(v071Label(lang, "cli_bridge_unverified_feedback"), true)
				})
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					if isStale() || a.Onboarding == nil {
						return
					}
					if a.Onboarding.CLIProbing != nil {
						a.Onboarding.CLIProbing.Set(false)
					}
					if a.Onboarding.StatusMessage != nil {
						lang := a.currentLangSnapshot()
						if a.Onboarding.Lang != nil {
							lang = a.Onboarding.Lang.Get()
						}
						a.Onboarding.StatusMessage.Set(v071Label(lang, "cli_bridge_unverified_feedback"))
					}
				})
			}
			return
		}
		conv := OnboardingCLIAgent{
			ID:               info.ID,
			DisplayName:      info.DisplayName,
			Tier:             info.Tier,
			Installed:        info.Installed,
			Version:          info.Version,
			SupportsVision:   info.SupportsVision,
			ReadOnlyVerified: info.ReadOnlyVerified,
			AuthHint:         info.AuthHint,
		}
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleOnboarding, func() {
				if isStale() || a.Onboarding == nil {
					return
				}
				a.Onboarding.SetCLIAgents(upsertCLIAgentSlice(a.Onboarding.CLIAgents.Peek(), conv))
				if a.Onboarding.SelectedCLIID != nil {
					a.Onboarding.SelectedCLIID.Set(conv.ID)
				}
				if !conv.ReadOnlyVerified {
					if a.Onboarding.CLIProbing != nil {
						a.Onboarding.CLIProbing.Set(false)
					}
					if a.Onboarding.StatusMessage != nil {
						lang := a.currentLangSnapshot()
						if a.Onboarding.Lang != nil {
							lang = a.Onboarding.Lang.Get()
						}
						a.Onboarding.StatusMessage.Set(v071Label(lang, "cli_bridge_unverified_feedback"))
					}
				}
			})
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if isStale() || a.Settings == nil || a.Settings.V030 == nil {
					return
				}
				var cur []OnboardingCLIAgent
				if a.Settings.V030.CLIAgents != nil {
					cur = a.Settings.V030.CLIAgents.Peek()
				}
				a.Settings.V030.SetCLIAgents(upsertCLIAgentSlice(cur, conv))
				if !conv.ReadOnlyVerified {
					lang := a.currentLangSnapshot()
					if a.Settings.Lang != nil {
						lang = a.Settings.Lang.Get()
					}
					a.Settings.setFeedback(v071Label(lang, "cli_bridge_unverified_feedback"), true)
				}
			})
		}
		a.commitVerifiedCLIBridgeSelectionWithGen(mySeq, mySelSeq, conv, tier2, mdl, refreshTrayFn)
	}(seq, selSeq, lc, string(kind), allowTier2, cleanModel)
}

func parseOnboardingLocalMode(backend string) (config.LocalRuntimeMode, bool) {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "", string(config.LocalRuntimeEmbedded):
		return config.LocalRuntimeEmbedded, true
	case string(config.LocalRuntimeOllama):
		return config.LocalRuntimeOllama, true
	case string(config.LocalRuntimeLMStudio):
		return config.LocalRuntimeLMStudio, true
	case string(config.LocalRuntimeLemonade):
		return config.LocalRuntimeLemonade, true
	case string(config.LocalRuntimeOMLX):
		return config.LocalRuntimeOMLX, true
	default:
		return "", false
	}
}

func validateOnboardingLoopbackEndpoint(mode config.LocalRuntimeMode, raw string) (string, error) {
	ep := strings.TrimSpace(raw)
	if ep == "" {
		ep = (config.LocalLLMConfig{}).LoopbackBaseURLForMode(mode)
	}
	if !config.IsLoopbackEndpoint(ep) {
		return "", config.ErrDisallowedEndpoint
	}
	u, err := url.Parse(ep)
	if err != nil || u == nil || !strings.EqualFold(u.Scheme, "http") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", config.ErrDisallowedEndpoint
	}
	switch mode {
	case config.LocalRuntimeOMLX:
		norm, ok := config.NormalizeOMLXLoopbackURL(ep)
		if !ok {
			return "", config.ErrInvalidConfig
		}
		return norm, nil
	case config.LocalRuntimeLemonade:
		clean := strings.TrimRight(ep, "/")
		if !strings.HasSuffix(clean, "/v1") && !strings.HasSuffix(clean, "/api/v1") {
			clean += "/v1"
		}
		testCfg := config.LocalLLMConfig{LemonadeBaseURL: clean}
		if err := testCfg.Validate(); err != nil {
			return "", err
		}
		return clean, nil
	case config.LocalRuntimeOllama:
		norm, ok := config.NormalizeOllamaLoopbackURL(ep)
		if !ok {
			return "", config.ErrInvalidConfig
		}
		return norm, nil
	case config.LocalRuntimeLMStudio:
		norm, ok := config.NormalizeLMStudioLoopbackURL(ep)
		if !ok {
			return "", config.ErrInvalidConfig
		}
		return norm, nil
	default:
		return strings.TrimRight(ep, "/"), nil
	}
}

func (a *DesktopApp) runOnboardingLocalLoopbackProbe(ctx context.Context, targetMode config.LocalRuntimeMode, cleanEP string, draftTok []byte) (reachable, authReq bool, models []string, emptyKey string) {
	tok := draftTok
	if len(tok) == 0 && a.Core != nil {
		var slot config.SecretKey
		savedEP := ""
		curLocal := a.Core.Config().LocalLLM
		switch targetMode {
		case config.LocalRuntimeLemonade:
			slot = config.SecretKeyLocalLemonadeAPIKey
			savedEP = curLocal.EffectiveLemonadeBaseURL()
		case config.LocalRuntimeOMLX:
			slot = config.SecretKeyLocalOMLXAPIKey
			savedEP = curLocal.EffectiveOMLXBaseURL()
		}
		if slot != "" && normalizedOriginFromURL(cleanEP) == normalizedOriginFromURL(savedEP) {
			if stored, sErr := a.Core.ReadLocalToken(slot); sErr == nil && len(stored) > 0 {
				defer config.ZeroBytes(stored)
				tok = stored
			}
		}
	}
	client := &http.Client{
		Timeout: 1200 * time.Millisecond,
		Transport: &http.Transport{
			Proxy: nil,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	switch targetMode {
	case config.LocalRuntimeOllama:
		origin := strings.TrimSuffix(strings.TrimRight(cleanEP, "/"), "/v1")
		reachable, models = probeOllamaLoopbackURL(ctx, client, origin+"/api/tags")
		emptyKey = "local_ollama_empty"
	case config.LocalRuntimeLMStudio:
		reachable, authReq, models, _ = probeOpenAIModelsLoopbackDetailed(ctx, client, strings.TrimRight(cleanEP, "/")+"/models", nil)
		emptyKey = "local_lmstudio_empty"
	case config.LocalRuntimeLemonade:
		origin := strings.TrimSuffix(strings.TrimSuffix(strings.TrimRight(cleanEP, "/"), "/api/v1"), "/v1")
		reachable, authReq, models, _ = probeLemonadeLoopback(ctx, client, origin, tok)
		emptyKey = "local_lemonade_empty"
	case config.LocalRuntimeOMLX:
		reachable, authReq, models, _ = probeOpenAIModelsLoopbackDetailed(ctx, client, strings.TrimRight(cleanEP, "/")+"/models", tok)
		emptyKey = "local_omlx_empty"
	}
	return reachable, authReq, models, emptyKey
}

func (a *DesktopApp) probeOnboardingLocalBackend(backend, endpoint, apiKey string) {
	if a == nil || a.Dispatcher == nil {
		return
	}
	mode, ok := parseOnboardingLocalMode(backend)
	if !ok || mode == config.LocalRuntimeEmbedded {
		return
	}
	seq := a.localProbeSeq.Add(1)
	selSeq := a.providerSelectionSeq.Load()
	isStale := func() bool {
		return a.localProbeSeq.Load() != seq || !a.isCurrentProviderSelectionSeq(selSeq)
	}
	postStatus := func(models []string, isErr bool, buildMsg func(Language) string) {
		if isStale() {
			return
		}
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil {
				return
			}
			lang := a.currentLangSnapshot()
			if a.Onboarding.Lang != nil {
				lang = a.Onboarding.Lang.Get()
			}
			if a.Onboarding.LocalDiscoveredModels != nil {
				a.Onboarding.LocalDiscoveredModels.Set(slices.Clone(models))
			}
			if len(models) > 0 && a.Onboarding.SelectedLocalModel != nil {
				cur := strings.TrimSpace(a.Onboarding.SelectedLocalModel.Peek())
				if cur == "" || !slices.Contains(models, cur) {
					a.Onboarding.SelectedLocalModel.Set(models[0])
				}
			}
			if a.Onboarding.LocalStatusError != nil {
				a.Onboarding.LocalStatusError.Set(isErr)
			}
			if a.Onboarding.LocalStatusText != nil {
				a.Onboarding.LocalStatusText.Set(buildMsg(lang))
			}
		})
	}
	ep, err := validateOnboardingLoopbackEndpoint(mode, endpoint)
	if err != nil {
		postStatus(nil, true, func(lang Language) string {
			return v071Label(lang, "local_err_bad_endpoint")
		})
		return
	}
	tokCopy := []byte(strings.TrimSpace(apiKey))
	go func(mySeq uint64, targetMode config.LocalRuntimeMode, cleanEP string, draftTok []byte) {
		defer config.ZeroBytes(draftTok)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		reachable, authReq, models, emptyKey := a.runOnboardingLocalLoopbackProbe(ctx, targetMode, cleanEP, draftTok)
		if isStale() {
			return
		}
		switch {
		case reachable && len(models) > 0:
			postStatus(models, false, func(lang Language) string {
				return fmt.Sprintf("%s · %d", v050Label(lang, "local_connected"), len(models))
			})
		case authReq:
			postStatus(nil, true, func(lang Language) string {
				return v050Label(lang, "local_auth_required")
			})
		case reachable:
			postStatus(nil, false, func(lang Language) string {
				return v050Label(lang, emptyKey)
			})
		default:
			postStatus(nil, true, func(lang Language) string {
				return v050Label(lang, "local_offline_hint")
			})
		}
	}(seq, mode, ep, tokCopy)
}

func (a *DesktopApp) applyOnboardingLocalBackend(backend, endpoint, apiKey, modelID string, syncQS func(), refreshTrayFn func()) {
	if a == nil || a.Core == nil {
		return
	}
	mode, ok := parseOnboardingLocalMode(backend)
	if !ok {
		return
	}
	selSeq := a.nextProviderSelectionSeq()
	a.localProbeSeq.Add(1)
	isStale := func() bool {
		return !a.isCurrentProviderSelectionSeq(selSeq)
	}
	cleanModel := strings.TrimSpace(modelID)
	rawKey := []byte(strings.TrimSpace(apiKey))
	postLocalStatus := func(isErr bool, markReady bool, clearDraft bool, buildMsg func(Language) string) {
		if isStale() || a.Dispatcher == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil {
				return
			}
			lang := a.currentLangSnapshot()
			if a.Onboarding.Lang != nil {
				lang = a.Onboarding.Lang.Get()
			}
			if markReady && a.Onboarding.ProviderReady != nil {
				a.Onboarding.ProviderReady.Set(true)
			}
			if clearDraft && a.Onboarding.LocalAPIKeyDraft != nil {
				a.Onboarding.LocalAPIKeyDraft.Set("")
			}
			if a.Onboarding.LocalStatusError != nil {
				a.Onboarding.LocalStatusError.Set(isErr)
			}
			if a.Onboarding.LocalStatusText != nil {
				a.Onboarding.LocalStatusText.Set(buildMsg(lang))
			}
		})
	}
	syncOnboardingAfterLocalCommit := func(latest config.Config) {
		if isStale() || a.Dispatcher == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleOnboarding, func() {
			if isStale() || a.Onboarding == nil {
				return
			}
			a.Onboarding.SyncLocalEndpointsFromConfig(latest.LocalLLM)
			if a.Onboarding.SelectedCLIID != nil {
				a.Onboarding.SelectedCLIID.Set("")
			}
			if a.Onboarding.SelectedCLIModel != nil {
				a.Onboarding.SelectedCLIModel.Set("")
			}
			if a.Onboarding.AppliedCLIModel != nil {
				a.Onboarding.AppliedCLIModel.Set("")
			}
			if a.Onboarding.CustomCLIModelDraft != nil {
				a.Onboarding.CustomCLIModelDraft.Set("")
			}
			if a.Onboarding.CLIProbing != nil {
				a.Onboarding.CLIProbing.Set(false)
			}
		})
	}

	if mode == config.LocalRuntimeEmbedded {
		// Store / disabled-download builds fail closed BEFORE touching existing configuration.
		if buildflags.DisableExternalRuntimeDownload || buildflags.IsStoreBuild() {
			config.ZeroBytes(rawKey)
			postLocalStatus(true, false, false, func(lang Language) string {
				return storeLabel(lang, "local_err_store_disabled")
			})
			return
		}
		activeModelID := config.DefaultLocalModelID
		servedModel := config.DefaultOllamaVisionModel
		customGGUF := ""
		if spec, found := config.LookupLocalModel(cleanModel); found {
			activeModelID = spec.ID
			servedModel = spec.ServedModelName
		} else if strings.HasSuffix(strings.ToLower(cleanModel), ".gguf") {
			customGGUF = cleanModel
		} else if cleanModel != "" {
			activeModelID = cleanModel
			servedModel = cleanModel
		}
		commitEmbeddedConfig := func() (config.Config, error) {
			a.providerCommitMu.Lock()
			if isStale() {
				a.providerCommitMu.Unlock()
				return config.Config{}, errStalePlatformVerify
			}
			if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
				c.Profile = config.ProfileCustom
				c.Provider.Active = config.ProviderCustom
				c.Provider.CustomProtocol = config.CustomProtocolOpenAI
				c.Provider.OpenRouterRealtime = false
				c.Provider.OpenAIResponsesWS = false
				c.LocalLLM.Enabled = true
				c.LocalLLM.RuntimeMode = config.LocalRuntimeEmbedded
				c.LocalLLM.ActiveModelID = activeModelID
				if customGGUF != "" {
					c.LocalLLM.CustomGGUFPath = customGGUF
				}
				c.Provider.CustomBaseURL = c.LocalLLM.LoopbackBaseURLForMode(config.LocalRuntimeEmbedded)
				c.Provider.CustomModel = servedModel
				c.Decision.Strategy = config.DecisionStrategyLocalOnly
				c.Decision.Backend = config.DecisionBackendLocal
				c.Grounding.Enabled = false
				c.Planner.Enabled = false
				c.Planner.CLIBridge = config.CLIBridgeNone
				c.Planner.CLIBridgeModel = ""
				c.Planner.CLIBridgeTier2OptIn = false
				c.Fallback.Enabled = false
			}); err != nil {
				a.providerCommitMu.Unlock()
				return config.Config{}, err
			}
			a.providerCommitMu.Unlock()
			if isStale() {
				return config.Config{}, errStalePlatformVerify
			}
			latest := a.Core.Config()
			a.syncSettingsConfigAndKeys(latest)
			syncOnboardingAfterLocalCommit(latest)
			if syncQS != nil {
				syncQS()
			}
			if refreshTrayFn != nil {
				refreshTrayFn()
			}
			return latest, nil
		}
		go func() {
			defer config.ZeroBytes(rawKey)
			if a.Settings == nil || a.Settings.LocalLLM == nil {
				postLocalStatus(true, false, false, func(lang Language) string {
					return v050Label(lang, "local_no_launcher")
				})
				return
			}
			sec := a.Settings.LocalLLM
			statusCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			snap := LocalLLMSnapshot{PackageFlavor: "thin"}
			if sec.OnRefreshStatus != nil {
				if s, err := sec.OnRefreshStatus(statusCtx); err == nil {
					snap = s
				}
			}
			if isStale() {
				return
			}
			if snap.RuntimeInstalled && (customGGUF != "" || slices.Contains(snap.DownloadedModels, activeModelID)) {
				if _, err := commitEmbeddedConfig(); err != nil {
					if errors.Is(err, errStalePlatformVerify) || isStale() {
						return
					}
					postLocalStatus(true, false, false, func(lang Language) string {
						return localizedSettingsError(lang, err)
					})
					return
				}
				a.onboardingLocalDLSeq.CompareAndSwap(selSeq, 0)
				a.syncOnboardingLocalDownload(LocalLLMSnapshot{})
				postLocalStatus(false, true, false, func(lang Language) string {
					return v050Label(lang, "local_connected") + " · " + servedModel
				})
				return
			}
			a.ipcMu.Lock()
			lc := a.launcherClient
			a.ipcMu.Unlock()
			if lc == nil || sec.OnDownloadModel == nil {
				postLocalStatus(true, false, false, func(lang Language) string {
					return v050Label(lang, "local_no_launcher")
				})
				return
			}
			mirrorEnabled := a.Core.Config().LocalLLM.MirrorEnabled
			a.onboardingLocalDLSeq.Store(selSeq)
			a.syncOnboardingLocalDownload(LocalLLMSnapshot{DownloadingID: activeModelID, DownloadPercent: 0})
			dlCtx, dlCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dlCancel()
			dlSnap, dlErr := sec.OnDownloadModel(dlCtx, activeModelID, mirrorEnabled)
			if isStale() {
				return
			}
			if dlErr != nil {
				a.onboardingLocalDLSeq.CompareAndSwap(selSeq, 0)
				a.syncOnboardingLocalDownload(LocalLLMSnapshot{})
				postLocalStatus(true, false, false, func(lang Language) string {
					return localizeLocalLLMError(lang, dlErr.Error())
				})
				return
			}
			if dlSnap.ErrorText != "" {
				a.onboardingLocalDLSeq.CompareAndSwap(selSeq, 0)
				a.syncOnboardingLocalDownload(dlSnap)
				postLocalStatus(true, false, false, func(lang Language) string {
					return localizeLocalLLMError(lang, dlSnap.ErrorText)
				})
				return
			}
			// Only persist embedded config AFTER runtime/model is ready or download started cleanly.
			if _, err := commitEmbeddedConfig(); err != nil {
				a.onboardingLocalDLSeq.CompareAndSwap(selSeq, 0)
				if errors.Is(err, errStalePlatformVerify) || isStale() {
					return
				}
				a.syncOnboardingLocalDownload(LocalLLMSnapshot{})
				postLocalStatus(true, false, false, func(lang Language) string {
					return localizedSettingsError(lang, err)
				})
				return
			}
			a.syncOnboardingLocalDownload(dlSnap)
			if dlSnap.DownloadingID != "" && a.Dispatcher != nil {
				sec.StartDownloadPolling(func(fn func()) {
					a.Dispatcher.Post(WindowRoleSettings, fn)
				})
			} else if dlSnap.ErrorText == "" {
				a.onboardingLocalDLSeq.CompareAndSwap(selSeq, 0)
				postLocalStatus(false, true, false, func(lang Language) string {
					return v050Label(lang, "local_connected") + " · " + servedModel
				})
			}
		}()
		return
	}

	ep, err := validateOnboardingLoopbackEndpoint(mode, endpoint)
	if err != nil {
		config.ZeroBytes(rawKey)
		postLocalStatus(true, false, false, func(lang Language) string {
			return v071Label(lang, "local_err_bad_endpoint")
		})
		return
	}
	effModel := cleanModel
	if effModel == "" {
		effModel = config.DefaultOllamaVisionModel
	}
	go func(targetMode config.LocalRuntimeMode, cleanEP, mdl string, tok []byte) {
		defer config.ZeroBytes(tok)
		// Verify loopback reachability before committing config or marking ProviderReady=true.
		probeCtx, probeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		reachable, authReq, _, _ := a.runOnboardingLocalLoopbackProbe(probeCtx, targetMode, cleanEP, tok)
		probeCancel()
		if isStale() {
			return
		}
		if authReq {
			postLocalStatus(true, false, false, func(lang Language) string {
				return v050Label(lang, "local_auth_required")
			})
			return
		}
		if !reachable {
			postLocalStatus(true, false, false, func(lang Language) string {
				return v050Label(lang, "local_offline_hint")
			})
			return
		}
		curLocal := a.Core.Config().LocalLLM
		var keySlot config.SecretKey
		savedEP := ""
		switch targetMode {
		case config.LocalRuntimeLemonade:
			keySlot = config.SecretKeyLocalLemonadeAPIKey
			savedEP = curLocal.EffectiveLemonadeBaseURL()
		case config.LocalRuntimeOMLX:
			keySlot = config.SecretKeyLocalOMLXAPIKey
			savedEP = curLocal.EffectiveOMLXBaseURL()
		}
		var updates map[config.SecretKey][]byte
		var deletes []config.SecretKey
		if keySlot != "" {
			if len(tok) > 0 {
				updates = map[config.SecretKey][]byte{keySlot: bytes.Clone(tok)}
			} else if prevOrig, nextOrig := normalizedOriginFromURL(savedEP), normalizedOriginFromURL(cleanEP); prevOrig != "" && nextOrig != "" && prevOrig != nextOrig {
				deletes = []config.SecretKey{keySlot}
			}
		}
		defer func() {
			for k, v := range updates {
				config.ZeroBytes(v)
				delete(updates, k)
			}
		}()
		a.providerCommitMu.Lock()
		if isStale() {
			a.providerCommitMu.Unlock()
			return
		}
		_, err := a.Core.CommitPlatformBundleFromLatest(func(latest config.Config) (config.Config, error) {
			if isStale() {
				return latest, errStalePlatformVerify
			}
			next := latest.Clone()
			next.Profile = config.ProfileCustom
			next.Provider.Active = config.ProviderCustom
			next.Provider.CustomProtocol = config.CustomProtocolOpenAI
			next.Provider.OpenRouterRealtime = false
			next.Provider.OpenAIResponsesWS = false
			next.LocalLLM.Enabled = true
			next.LocalLLM.RuntimeMode = targetMode
			switch targetMode {
			case config.LocalRuntimeOllama:
				next.LocalLLM.OllamaModel = mdl
				next.LocalLLM.OllamaBaseURL = cleanEP
				next.Provider.CustomBaseURL = next.LocalLLM.EffectiveOllamaBaseURL()
			case config.LocalRuntimeLMStudio:
				next.LocalLLM.LMStudioModel = mdl
				next.LocalLLM.LMStudioBaseURL = cleanEP
				next.Provider.CustomBaseURL = next.LocalLLM.EffectiveLMStudioBaseURL()
			case config.LocalRuntimeLemonade:
				next.LocalLLM.LemonadeModel = mdl
				next.LocalLLM.LemonadeBaseURL = cleanEP
				next.Provider.CustomBaseURL = next.LocalLLM.EffectiveLemonadeBaseURL()
			case config.LocalRuntimeOMLX:
				next.LocalLLM.OMLXModel = mdl
				next.LocalLLM.OMLXBaseURL = cleanEP
				next.Provider.CustomBaseURL = next.LocalLLM.EffectiveOMLXBaseURL()
			}
			next.Provider.CustomModel = mdl
			next.Decision.Strategy = config.DecisionStrategyLocalOnly
			next.Decision.Backend = config.DecisionBackendLocal
			next.Grounding.Enabled = false
			next.Planner.Enabled = false
			next.Planner.CLIBridge = config.CLIBridgeNone
			next.Planner.CLIBridgeModel = ""
			next.Planner.CLIBridgeTier2OptIn = false
			next.Fallback.Enabled = false
			return next, nil
		}, updates, deletes)
		a.providerCommitMu.Unlock()
		if err != nil {
			if errors.Is(err, errStalePlatformVerify) || isStale() {
				return
			}
			postLocalStatus(true, false, false, func(lang Language) string {
				return localizedSettingsError(lang, err)
			})
			return
		}
		if isStale() {
			return
		}
		latest := a.Core.Config()
		a.syncSettingsConfigAndKeys(latest)
		syncOnboardingAfterLocalCommit(latest)
		postLocalStatus(false, true, len(tok) > 0, func(lang Language) string {
			return v050Label(lang, "local_connected") + " · " + mdl
		})
		if syncQS != nil {
			syncQS()
		}
		if refreshTrayFn != nil {
			refreshTrayFn()
		}
	}(mode, ep, effModel, rawKey)
}

func summarizeActiveProvider(cfg config.Config) string {
	switch cfg.Provider.Active {
	case config.ProviderQwen:
		return "Bailian · " + cfg.Provider.ActiveModel()
	case config.ProviderGemini:
		return "Gemini · " + cfg.Provider.ActiveModel()
	case config.ProviderOpenAI:
		return "OpenAI · " + cfg.Provider.ActiveModel()
	case config.ProviderDoubao:
		return "Doubao · " + cfg.Provider.ActiveModel()
	case config.ProviderMiniCPM:
		return "MiniCPM-o · " + cfg.Provider.ActiveModel()
	case config.ProviderCustom:
		if config.IsKeylessLocalEndpoint(cfg.Provider.CustomBaseURL, cfg.Privacy.AllowLANPlaintextHTTP) {
			return "Local · " + cfg.Provider.ActiveModel()
		}
		return "Custom · " + cfg.Provider.ActiveModel()
	default:
		return ""
	}
}

func isProviderReadyForConfig(cfg config.Config, hasActiveKey bool) bool {
	if cfg.Provider.Active == config.ProviderMock {
		return false
	}
	if cfg.Provider.Active == config.ProviderCustom && config.IsKeylessLocalEndpoint(cfg.Provider.CustomBaseURL, cfg.Privacy.AllowLANPlaintextHTTP) {
		return true
	}
	if cfg.Provider.Active == config.ProviderMiniCPM && config.IsKeylessMiniCPMEndpoint(cfg.Provider.MiniCPMEndpoint, cfg.Privacy.AllowLANPlaintextHTTP) {
		return true
	}
	return hasActiveKey
}

func (a *DesktopApp) switchAIModel(cardID string, openSetup func(config.PlatformID), syncQS func(), refreshTrayFn func()) {
	if a == nil || a.Core == nil || a.QuickInput == nil || a.QuickInput.QuickSettings == nil {
		return
	}
	qs := a.QuickInput.QuickSettings
	var targetPlatform config.PlatformID
	switch cardID {
	case "deepseek_flash":
		targetPlatform = config.PlatformDeepSeek
	case "bailian_qwen38":
		targetPlatform = config.PlatformBailian
	case "gemini_4_live":
		targetPlatform = config.PlatformGemini
	case "openai_realtime":
		targetPlatform = config.PlatformOpenAI
	default:
		return
	}
	spec, ok := config.LookupPlatform(targetPlatform)
	if !ok {
		return
	}
	if syncQS == nil {
		syncQS = a.triggerQuickSettingsSync
	}
	if refreshTrayFn == nil {
		refreshTrayFn = a.triggerTrayRefresh
	}
	postNotice := func(msg string) {
		if a.Dispatcher == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if qs.ActiveSwitchNotice != nil {
				qs.ActiveSwitchNotice.Set(msg)
			}
		})
	}
	postLocalizedNotice := func(build func(lang Language) string) {
		if a.Dispatcher == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if qs.ActiveSwitchNotice == nil {
				return
			}
			lang := a.currentLangSnapshot()
			if qs.Lang != nil {
				lang = qs.Lang.Get()
			}
			qs.ActiveSwitchNotice.Set(build(lang))
		})
	}
	hasKey, _ := a.Core.HasAPIKey(spec.PrimaryKey)
	if !hasKey {
		postLocalizedNotice(func(lang Language) string {
			return fmt.Sprintf(v071Label(lang, "err_need_api_key_fmt"), spec.DisplayName)
		})
		if openSetup != nil {
			openSetup(targetPlatform)
		}
		return
	}
	curCfg := a.Core.Config()
	nextCfg, err := quickSettingsCardConfig(curCfg, targetPlatform)
	if err != nil {
		postLocalizedNotice(func(lang Language) string {
			return localizedSettingsError(lang, err)
		})
		syncQS()
		return
	}
	// Validate and probe target candidate config BEFORE mutating persisted config or tearing down any live session.
	probeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// For a dedicated vendor card running over ProviderCustom, exclude custom.api_key during probing
	// without ever deleting the user's stored custom.api_key from the OS Keychain.
	excludeCustomKey := nextCfg.Provider.Active == config.ProviderCustom && spec.PrimaryKey != config.SecretKeyCustomAPIKey
	if _, probeErr := a.Core.testProviderConnection(probeCtx, nextCfg, spec.PrimaryKey, nil, excludeCustomKey); probeErr != nil {
		postLocalizedNotice(func(lang Language) string {
			sanitized := localizedSettingsError(lang, probeErr)
			return fmt.Sprintf(v071Label(lang, "err_switch_failed_fmt"), sanitized)
		})
		syncQS()
		return
	}

	needReauth, saveErr := a.Core.CommitPlatformBundleFromLatest(func(latest config.Config) (config.Config, error) {
		patched, patchErr := quickSettingsCardConfig(latest, targetPlatform)
		if patchErr != nil {
			return latest, patchErr
		}
		return patched, nil
	}, nil, nil)
	if saveErr != nil {
		postLocalizedNotice(func(lang Language) string {
			sanitized := localizedSettingsError(lang, saveErr)
			return fmt.Sprintf(v071Label(lang, "err_switch_failed_fmt"), sanitized)
		})
		if syncQS != nil {
			syncQS()
		}
		return
	}
	if needReauth {
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.LiveBar != nil && a.LiveBar.Phase != nil && a.LiveBar.Phase.Get() != control.SessionPhaseStoppedForSafety {
					a.LiveBar.SetPhase(control.SessionPhaseStopped)
				}
			})
		}
		postLocalizedNotice(func(lang Language) string {
			return fmt.Sprintf(v071Label(lang, "status_switched_reconnect_fmt"), spec.DisplayName)
		})
		if syncQS != nil {
			syncQS()
		}
		if refreshTrayFn != nil {
			refreshTrayFn()
		}
		return
	}
	postNotice("")
	if syncQS != nil {
		syncQS()
	}
	if refreshTrayFn != nil {
		refreshTrayFn()
	}
}

func isVercelAIGatewayURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	if !strings.EqualFold(u.Hostname(), "ai-gateway.vercel.sh") {
		return false
	}
	p := u.Port()
	return p == "" || p == "443"
}

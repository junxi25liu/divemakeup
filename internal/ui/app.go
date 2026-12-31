package ui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/egoist/mygo"
	mygoui "github.com/egoist/mygo/ui"

	mygoadapter "github.com/web-casa/divemakeup/internal/adapters/mygo"
	"github.com/web-casa/divemakeup/internal/buildflags"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/dsl"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
	"github.com/web-casa/divemakeup/internal/media"
	"github.com/web-casa/divemakeup/internal/media/speech"
	"github.com/web-casa/divemakeup/internal/platform/observe"
	"github.com/web-casa/divemakeup/internal/privacy"
	"github.com/web-casa/divemakeup/internal/skills"
	"github.com/web-casa/divemakeup/internal/telemetry"
	"github.com/web-casa/divemakeup/internal/uiclient"
)

const (
	// DefaultTogglePTTHotkey registers via Carbon RegisterEventHotKey (macOS) / Win32 RegisterHotKey
	// (Windows) with zero Input Monitoring or Accessibility TCC prompts.
	DefaultTogglePTTHotkey = "CmdOrCtrl+Shift+Space"
	// DefaultEmergencyStopHotkey immediately ends the active session and clears overlays/audio.
	// Uses CmdOrCtrl+Alt+Shift+E so Windows never collides with Task Manager (Ctrl+Shift+Esc) (Audit P1-7).
	DefaultEmergencyStopHotkey = "CmdOrCtrl+Alt+Shift+E"
	maxMicBufferedFrames       = 6000 // ~120s @ 20ms safety ceiling
)

// DesktopAppOptions configures the M1 read-only Tutor desktop application.
type DesktopAppOptions struct {
	Lang                      Language
	LangExplicit              bool // True when -lang was explicitly passed on CLI; otherwise config.json UI.Language wins (Audit P1-10).
	ConfigPath                string
	AfterTCCRestart           bool
	ProviderOverride          string // Ephemeral CLI override (mock/qwen/gemini); NEVER written to config.json.
	SandboxID                 string // Optional startup offline sandbox (flyer_annotate/guide_finder/mock_form).
	EnableSelfPollutionMarker bool
	SmokeExit                 bool   // Strictly offline ProviderMock smoke check (zero disk/network touch) -> clean App.Quit.
	LauncherTicketPath        string // Optional one-shot RoleUI launcher control ticket (ADR-0004).
	LauncherTicketPointer     string // Optional non-secret pointer file to RoleUI launcher control ticket (zero-race).
	OnReadyUI                 func() // Optional hook invoked inside mygo.App.WhenReady after language/theme setup, before showing windows.
	OnBeforeQuit              func() // Optional hook invoked inside mygo.App.OnBeforeQuit for in-process controller teardown.
	Logger                    *slog.Logger
	secretsOverride           config.SecretStore // Optional test-only override; ignored when SmokeExit is true.
}

// mygoPermissionAdapter narrows mygoadapter M1-only permission queries to SessionCore's interface.
type mygoPermissionAdapter struct{}

func (mygoPermissionAdapter) CheckAll() (control.PermissionSnapshot, error) {
	rep, err := mygoadapter.CheckAllM1Permissions()
	if err != nil {
		return control.PermissionSnapshot{
			ScreenRecording: string(mygoadapter.PermissionUnknown),
			Microphone:      string(mygoadapter.PermissionUnknown),
		}, err
	}
	return control.PermissionSnapshot{
		ScreenRecording: string(rep.ScreenRecording),
		Microphone:      string(rep.Microphone),
	}, nil
}

// DesktopApp wires the M1 read-only Tutor desktop surfaces (LiveBar + per-display GPU ScreenOverlay +
// QuickInput + Settings + Onboarding + Tray + Carbon/Win32 GlobalShortcut) together with SessionCore.
// By design, this package NEVER imports internal/broker or any OS write-execution handle.
type DesktopApp struct {
	Epochs         *domain.EpochController
	State          *control.StateMachine
	LiveBar        *LiveBarState
	Overlay        *OverlayStore
	OverlayManager *OverlayManager
	QuickInput     *QuickInputState
	Settings       *SettingsState
	Onboarding     *OnboardingUIState
	Replay         *ReplayUIState
	SandboxPreview *SandboxPreviewState
	CircleAsk      *CircleAskState
	ResultCard     *ResultCardState
	DoneToast      *DoneToastState
	CopilotNotes   *CopilotNotesController
	CopilotNotesUI *CopilotNotesUIState
	Dispatcher     *UIDispatcher
	Core           *SessionCore
	Parser         *dsl.StreamingCommandParser
	Tutor          *tutor.TutorEngine // Retained for offline FlyerAnnotate direct callers & backward compat.
	Logger         *slog.Logger

	circleAskMu           sync.Mutex
	pendingCircleAsk      *PendingCircleAsk
	activeCircleObs       *domain.ObservationSnapshot
	activeCircleDispID    string
	activeCircleAt        time.Time
	hideCircleAskIfGen    atomic.Value // func(gen uint64)
	parallelQA            *ParallelQAController
	specObsCache          *SpeculativeObsCache
	specModelCache        *SpeculativeModelCache
	specPrefillMu         sync.Mutex
	specPrefillGen        atomic.Uint64
	specPrefillCancel     context.CancelFunc
	specWinMu             sync.Mutex
	specLastWinID         string
	streamPartMu          sync.Mutex
	streamPartEpoch       uint64
	streamPartTurnID      string
	streamPartText        string
	streamPartGen         uint64
	streamPartTimer       *time.Timer
	parallelQARunner      func(ctx context.Context, text string) (string, error)
	cliBridgeTurnOverride func(ctx context.Context, req uiclient.CLIBridgeTurnRequest) (uiclient.CLIBridgeTurnResponse, error)
	specObsCaptureFn      func(ctx context.Context) (domain.ObservationSnapshot, []observe.UIElement, error)
	specModelPrefillFn    func(ctx context.Context, partial string, obs domain.ObservationSnapshot, els []observe.UIElement) (string, error)

	opts             DesktopAppOptions
	primaryDisplayID string
	sandboxDisplayID string
	sandboxMu        sync.RWMutex
	sandboxInset     domain.Point
	displayMetas     map[string]overlayDisplayMeta
	lastDisplaysMu   sync.RWMutex
	lastDisplays     []DisplayChoice

	ipcMu               sync.Mutex
	launcherClient      *uiclient.LauncherClient
	brokerClient        *uiclient.BrokerReadClient
	player              *mygoadapter.StreamingPlayer
	micAdapter          *mygoMicAdapter
	islandHandoff       islandHandoffState
	liveBarVisible      atomic.Bool
	circleAskVisible    atomic.Bool
	circleAskHadLiveBar atomic.Bool
	replayLoadGen       atomic.Uint64
	onboardingVisible   atomic.Bool
	settingsVisible     atomic.Bool
	replayVisible       atomic.Bool
	sandboxVisible      atomic.Bool

	transcriptMu     sync.Mutex
	transcriptTurnID string
	transcriptBuf    strings.Builder
	lastDoneTurnID   string

	// Codex P1-2 & P1-3: Single mutex serializing async mic open/release/abort/global-toggle transitions.
	pttStateMu               sync.Mutex
	liveBarPTTSeq            uint64
	liveBarOpening           bool
	liveBarLatched           bool
	liveBarToken             uint64
	liveBarAutoCancel        context.CancelFunc
	togglePTTSeq             uint64
	toggleOpening            bool
	toggleToken              uint64
	toggleAutoCancel         context.CancelFunc
	quickInputPTTSeq         uint64
	quickInputOpening        bool
	quickInputToken          uint64
	quickInputAutoCancel     context.CancelFunc
	handsFreeOpening         bool
	pttOnsetTokens           map[PTTSource]uint64
	handsFreeSeq             uint64
	handsFreeMutedByLocalCmd atomic.Bool

	// Opensky unified one-bar UX runtime state (v0.7.8 Wave-C / v0.9.2).
	silenceVAD                 SilenceEndpointTracker
	vadPrestartActive          atomic.Bool
	vadPrestartGen             atomic.Uint64
	vadPrestartMu              sync.Mutex
	vadPrestartCancel          context.CancelFunc
	explicitPTTMu              sync.Mutex
	explicitPTTCommitSessionID string
	explicitPTTCommitEpoch     uint64
	pttPointerMu               sync.Mutex
	pttPointerPt               domain.Point
	pttPointerHas              bool
	pttPointerSessionID        string
	pttPointerEpoch            uint64
	numberBadges               NumberBadgeStore
	numberBadgeReqSeq          atomic.Uint64
	numberBadgeTimerMu         sync.Mutex
	numberBadgeTimer           *time.Timer
	scrollFollowUp             ScrollFollowUpTracker
	islandBusy                 atomic.Bool
	barDodging                 atomic.Bool
	lastSubmittedDraft         string
	lastSubmittedDraftGen      uint64
	islandOpenGen              atomic.Uint64
	islandDoneTimerMu          sync.Mutex
	islandDoneSeq              uint64
	islandDoneTimer            *time.Timer
	barDodgeMu                 sync.Mutex
	barDodgeGen                uint64
	barDodgeTimer              *time.Timer
	onCollapseIslandSheetFunc  atomic.Value // func()
	onBarDodgeClickFunc        atomic.Value // func(targetX, targetY float64)

	slowConnMu     sync.Mutex
	slowConn       *telemetry.SlowConnectionDetector
	slowConnTimer  *time.Timer
	slowConnGen    atomic.Uint64
	slowConnActive atomic.Bool

	guidedToScreen atomic.Bool
	smokeErr       atomic.Value

	// Desktop Skills & M1 Read-Only Record a Skill runtime state (Codex B3 / Option B Track 2).
	skillsMu           sync.Mutex
	skillRecOpMu       sync.Mutex
	skillRecGen        atomic.Uint64
	skillRunOpMu       sync.Mutex
	skillRunGen        atomic.Uint64
	skillStepEpoch     atomic.Uint64
	skillRunCancel     context.CancelFunc
	skillRunWg         sync.WaitGroup
	skillActiveName    string
	skillStartSHA      string
	skillAnchorSource  string
	skillCatalogMu     sync.Mutex
	skillCatalogGen    atomic.Uint64
	skillCatalogCancel context.CancelFunc
	skillCatalog       *skills.VerifiedCatalog
	skillRemoteClient  *skills.RemoteRegistryClient
	skillsReg          *skills.Registry
	skillsBridge       *tutor.SkillTutorBridge
	skillRecorder      *skills.SkillRecorder
	skillRecCancel     context.CancelFunc
	skillRecWg         sync.WaitGroup
	skillsDir          string

	// Ordered latest-wins persistence for rapid UI preference switches (Codex P2-2).
	prefSaveMu                 sync.Mutex
	langSeq                    atomic.Uint64
	themeSeq                   atomic.Uint64
	mouseTakeoverSeq           atomic.Uint64
	liveBarAnchorSeq           atomic.Uint64
	routingPresetSeq           atomic.Uint64
	voiceEnabledSeq            atomic.Uint64
	autoListenSeq              atomic.Uint64
	systemAudioSeq             atomic.Uint64
	earconsSeq                 atomic.Uint64
	actionMotionSeq            atomic.Uint64
	showInSeq                  atomic.Uint64
	cliDiscoverSeq             atomic.Uint64
	cliProbeSeq                atomic.Uint64
	localProbeSeq              atomic.Uint64
	providerSelectionSeq       atomic.Uint64
	providerCommitMu           sync.Mutex
	onboardingLocalDLSeq       atomic.Uint64
	customInstrSeq             atomic.Uint64
	customInstrTimerMu         sync.Mutex
	customInstrTimer           *time.Timer
	platformVerifySeq          atomic.Uint64
	onboardingCloudDiscoverSeq atomic.Uint64
	settingsCloudDiscoverSeq   atomic.Uint64
	orbDoneSeq                 atomic.Uint64
	orbDoneTimerMu             sync.Mutex
	orbDoneTimer               *time.Timer
	liveBarGlide               WindowGlideController
	liveBarGlideMu             sync.Mutex
	liveBarGlideStop           chan struct{}

	// M1.5 read-only execution visual feedback poller (broker -> sanitized uiclient -> OverlayManager).
	// execVisualLifeMu serializes start/stop/close transitions so wg.Add(1) never races wg.Wait()
	// and poller cannot restart after DesktopApp.Close().
	execVisualLifeMu         sync.Mutex
	execVisualClosed         bool
	execVisualMu             sync.Mutex
	execVisualCancel         context.CancelFunc
	execVisualBrokerEpoch    uint64
	execVisualSeq            uint64
	execVisualClearTimer     *time.Timer
	execVisualClearGen       uint64
	execVisualConsecFailures int
	execVisualWg             sync.WaitGroup
	// v0.7.5 controlled-execution task poller (launcher -> sanitized uiclient -> LiveBar/QuickInput).
	// execTaskLifeMu serializes start/stop/close transitions so wg.Add(1) never races wg.Wait().
	execModeActive         atomic.Bool
	execTierAtomic         atomic.Value // string: normalized active/configured approval tier
	execPermAtomic         atomic.Value // string: "", "accessibility", "input_monitoring", or "both"
	execPolicySeq          atomic.Uint64
	execPolicyMu           sync.Mutex
	configSyncMu           sync.Mutex
	configSyncCancel       context.CancelFunc
	configSyncWg           sync.WaitGroup
	configSyncModTime      time.Time
	configSyncSize         int64
	configSyncHasBaseline  bool
	execTaskLifeMu         sync.Mutex
	execTaskClosed         bool
	execTaskMu             sync.Mutex
	execTaskGen            uint64
	execTaskSubmitting     bool
	execTaskIsResume       bool
	execTaskSubmitCancel   context.CancelFunc
	execTaskCancel         context.CancelFunc
	execTaskDone           chan struct{}
	execTaskJobID          string
	execResumableTaskID    string
	execTaskLastPrompt     string
	execTaskStepSummaries  []string
	execTaskCostMu         sync.Mutex
	execTaskCostByJob      map[string]execTaskCostSnapshot
	execTaskWg             sync.WaitGroup
	execTaskClientOverride execTaskClient
	execThinkingToken      atomic.Uint64
	execVerifyingToken     atomic.Uint64
	execCancelWasVoice     atomic.Bool
	execCancelVoiceGen     atomic.Uint64
	execClarifyMu          sync.Mutex
	execClarifyGoal        string
	execClarifyQuestion    string
	execClarifyAt          time.Time
	pendingConsentMu       sync.Mutex
	pendingConsentExec     string
	execTaskStatusMu       sync.Mutex
	execTaskRunning        bool
	execTaskStartedAt      time.Time
	execTaskLastStatus     uiclient.ExecTaskStatus
	execTaskTrayLabel      string
	execTaskTickCancel     context.CancelFunc
	execTaskDoneClearSeq   uint64
	execTaskDoneTimer      *time.Timer
	execVoiceMu            sync.Mutex
	execVoiceEpoch         uint64
	execVoiceTurnID        string
	execVoiceText          string
	execVoiceTimer         *time.Timer
	execVoiceGen           uint64
	execVoiceCancelGen     uint64
	execVoiceThinkingToken uint64
	execVoiceSettleDelay   time.Duration
	systemFluidMu          sync.Mutex
	systemFluidCtrl        *SystemFluidCursorController
	// v0.7.9 Opensky/Freefall 60fps task-active mouse-following AI cursor companion (Option 1A).
	cursorPointMu                      sync.RWMutex
	cursorPointFn                      func() (domain.Point, bool)
	execVisualLastExecEp               uint64
	execVisualLastExecSeq              uint64
	execVisualLastExecKind             string
	execVisualLastExecPt               domain.Point
	execVisualSynthTimer               *time.Timer
	companionQuitting                  atomic.Bool
	execCompanionLifeMu                sync.Mutex
	execCompanionClosed                bool
	execCompanionMu                    sync.Mutex
	execCompanionCancel                context.CancelFunc
	execCompanionGen                   uint64
	execCompanionKeepGen               uint64
	execCompanionHoldUntil             time.Time
	execCompanionTrail                 []fluidTrailSample
	execCompanionLastPt                domain.Point
	execCompanionLastDisp              string
	execCompanionHasLast               bool
	execCompanionLastMove              time.Time
	execCompanionSpinDeg               float64
	execCompanionLastTick              time.Time
	execCompanionWg                    sync.WaitGroup
	liveBarGlideSeq                    atomic.Uint64
	startSkillWithCB                   func(skillName string, onStarted func(err error))
	lastProgrammaticMoveNs             atomic.Int64
	lastPerms                          atomic.Value // control.PermissionSnapshot for lock-free Tray/QuickSettings sync
	lastLang                           atomic.Value // Language snapshot for lock-free Tray/QuickSettings sync
	turnBusy                           atomic.Bool
	readOnlyTurnMu                     sync.Mutex
	readOnlyTurnID                     string
	readOnlyTurnGen                    uint64
	readOnlyTurnPending                bool
	duckSink                           *duckingAudioSink
	windowLockEnabled                  atomic.Bool
	lockedAppLabel                     atomic.Value // string
	brokerMonitorHealthy               atomic.Bool
	brokerLockdownMode                 atomic.Bool
	selfCheckRunning                   atomic.Bool
	visionProbeRunning                 atomic.Bool
	micTestRunning                     atomic.Bool
	screenPermDeniedNoAutoPrompt       atomic.Bool
	sttCoalesceMu                      sync.Mutex
	sttCoalescer                       *speech.SegmentCoalescer
	sttCoalesceTimer                   *time.Timer
	sttCoalesceEpoch                   uint64
	sttCoalesceTurnID                  string
	sttCoalesceCancelGen               uint64
	sttCoalesceGen                     uint64
	sttCoalesceWindow                  time.Duration
	voiceReplyWaitGen                  atomic.Uint64
	voiceReplyWaitMu                   sync.Mutex
	voiceReplyWaitTimer                *time.Timer
	voiceReplyLastText                 string
	voiceReplyWaitTimeout              time.Duration // optional test override; defaults to voiceReplyWaitLimit
	forceSTTCoalescer                  atomic.Bool
	hoverMu                            sync.Mutex
	hoverAnchor                        hoverAnchor
	hideFromScreenShare                atomic.Bool
	liveSharingActive                  atomic.Bool
	livePreProbeActive                 atomic.Bool
	protectedWindows                   protectedWindowRegistry
	phaseProtEpoch                     atomic.Uint64
	onProtectionChangeFunc             atomic.Value // func(hide, liveAct bool) scheduled async on main thread
	onPrepareLiveCaptureProtectionFunc atomic.Value // func(active bool) bool synced before StartLiveSession capture probe
	onLiveBarDockChangeFunc            atomic.Value // func(config.LiveBarDock) invoked on main thread when UI.LiveBarDock changes
	onShowAINotConnectedFunc           atomic.Value // func()
	onShowQuickInputWithDraftFunc      atomic.Value // func(string) invoked on main thread for opt-in short-utterance confirmation (v0.5.3)
	onShowQuickInputForClarifyFunc     atomic.Value // func(question string) invoked on main thread to collect clarification reply (v0.7.8)
	onOpenLocalVoiceFallbackFunc       atomic.Value // func() invoked on main thread when text-only provider needs local voice (v0.7.8)
	onOpenLocalVoiceSetupFunc          atomic.Value // func() invoked on main thread to open Models -> Speech local voice setup (v0.7.8)
	onVisualDodgeActionFunc            atomic.Value // func(string, domain.Point, []dsl.AnnotationCommand) invoked on main thread for LiveBar visual anti-occlusion (v0.5.3)
	onRefreshTrayFunc                  atomic.Value // func() invoked when AI/busy/permission/shortcut state changes
	onSyncQuickSettingsFunc            atomic.Value // func() invoked when config/keys/permissions/skills change
	onDestroyAuxWindowsFunc            atomic.Value // func() invoked on quit to unregister/destroy ResultCard/DoneToast/CopilotNotes
	onCopilotThemeChangeFunc           atomic.Value // func(ThemeMode) invoked when theme changes
	copilotNotesCtx                    atomic.Pointer[mygoui.Context]
	copilotNotesOpen                   atomic.Bool
	approvalWindowOpen                 atomic.Bool
	dictationMu                        sync.Mutex
	dictationOpening                   bool
	dictationAwaiting                  bool
	dictationSeq                       uint64
	dictationToken                     uint64
	dictationAutoCancel                context.CancelFunc
	dictationAppID                     string
	dictationAppTitle                  string
	dictationPolishSeq                 uint64
	dictationPolishCancel              context.CancelFunc
	dictationPolishFn                  func(context.Context, string) (string, error)
	dictationAppMetaFn                 func() (string, string)

	sessionActionOnce sync.Once
	sessionActionMu   sync.Mutex
	sessionActionCh   chan func()
	sessionActionDone chan struct{}
	sessionActionStop bool

	stopOnce  sync.Once
	unsub     func()
	done      chan struct{}
	closeDone chan struct{}
}

// detectEnvLocales reads standard POSIX/Windows locale env vars without touching MyGo's main thread.
// Follows GNU gettext precedence (LC_ALL > LANGUAGE > LC_MESSAGES > LANG; Issue #11).
func detectEnvLocales() []string {
	var out []string
	for _, key := range []string{"LC_ALL", "LANGUAGE", "LC_MESSAGES", "LANG"} {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			for _, part := range strings.Split(v, ":") {
				if p := strings.TrimSpace(part); p != "" {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

// NewDesktopApp creates the M0/M1 read-only desktop assembly with default options.
func NewDesktopApp(lang Language, enableSelfPollutionMarker bool, logger *slog.Logger) *DesktopApp {
	return NewDesktopAppWithOptions(DesktopAppOptions{
		Lang:                      lang,
		LangExplicit:              lang != "" && lang != LangSystem,
		EnableSelfPollutionMarker: enableSelfPollutionMarker,
		Logger:                    logger,
	})
}

// NewDesktopAppWithOptions constructs the full M1 Step 6A desktop application shell.
func NewDesktopAppWithOptions(opts DesktopAppOptions) *DesktopApp {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	initLang := ResolveEffectiveLanguage(opts.Lang, detectEnvLocales()...)
	if opts.LangExplicit {
		initLang = ResolveEffectiveLanguage(opts.Lang, detectEnvLocales()...)
	}

	epochs := domain.NewEpochController()
	initialEpoch := epochs.Current()
	sm := control.NewStateMachine(initialEpoch)
	disp := NewUIDispatcher()

	// --smoke-exit MUST NEVER read or overwrite user config.json / onboarding.json (Pi P1-4).
	var cfgStore *config.Store
	var onbStore *config.OnboardingStore
	if !opts.SmokeExit {
		if st, err := config.NewStore(opts.ConfigPath); err == nil {
			cfgStore = st
		}
		if p, err := config.OnboardingPathForConfig(opts.ConfigPath); err == nil {
			if st, err := config.NewOnboardingStore(p); err == nil {
				onbStore = st
			}
		}
	}

	// --smoke-exit MUST NEVER read or write the real OS Keychain (Codex P1-8).
	var secrets config.SecretStore
	if opts.SmokeExit {
		secrets = config.NewMemorySecretStore()
	} else if opts.secretsOverride != nil {
		secrets = opts.secretsOverride
	} else {
		secrets = mygoadapter.NewSecretStore(config.DefaultServiceID)
	}

	// Production self-pollution scan mode (Pi P0-1, Codex P1-1):
	// When --self-pollution-marker=false on platforms with OS-level exclusion (macOS/Windows), use
	// MarkerScanOSExclusionOnly so normal desktop magenta content never causes false SafetyStop.
	// On Linux Wayland (no OS-level capture exclusion or OwnWindowRegions masking), keep
	// MarkerScanDefault enabled for real 2D self-pollution marker detection.
	markerMode := privacy.MarkerScanOSExclusionOnly
	if opts.EnableSelfPollutionMarker || (runtime.GOOS == "linux" && strings.HasPrefix(string(observe.DetectLinuxDesktopSession(nil)), "wayland")) {
		markerMode = privacy.MarkerScanDefault
	}
	var portalTokenStore *observe.PortalTokenStore
	if !opts.SmokeExit && runtime.GOOS == "linux" {
		if tokPath, err := config.DefaultPortalRestoreTokenPath(); err == nil && tokPath != "" {
			portalTokenStore = &observe.PortalTokenStore{
				Load: func() (string, error) {
					return config.LoadPortalRestoreToken(tokPath)
				},
				Save: func(token string) error {
					return config.SavePortalRestoreToken(tokPath, token)
				},
				Clear: func() error {
					return config.RemovePortalRestoreToken(tokPath)
				},
			}
		}
	}
	obs := observe.New(observe.Options{
		Privacy: privacy.Policy{
			MarkerScanMode: markerMode,
		},
		PortalTokenStore: portalTokenStore,
	})

	var audioSink tutor.AudioSink
	var player *mygoadapter.StreamingPlayer
	var duckSink *duckingAudioSink
	var playbackClock *media.PlaybackClock
	var playbackRef *media.PlaybackReference
	if sp, err := mygoadapter.NewStreamingPlayer(24000, 1, 60*time.Second, initialEpoch); err == nil {
		player = sp
		duckSink = newDuckingAudioSink(sp)
		audioSink = duckSink
		playbackClock = sp.Clock()
		playbackRef = sp.PlaybackReference()
	}
	// Lazy mic adapter: does NOT open audio hardware until first BeginPTT (Pi P2-4).
	var appRef atomic.Pointer[DesktopApp]
	var micHandle MicCaptureHandle
	var micAdapter *mygoMicAdapter
	if !opts.SmokeExit {
		ma := newMyGoMicAdapter(func(err error) {
			if a := appRef.Load(); a != nil && a.Core != nil {
				a.Core.HandleMicHardwareError(err)
			}
		})
		if playbackClock != nil {
			clk := playbackClock
			ma.shouldGateSystemAudio = func() bool {
				return clk.IsSpeechEchoSuppressedWithExtraTail(120 * time.Millisecond)
			}
		}
		micAdapter = ma
		micHandle = ma
	}

	ovMgr := NewOverlayManager(initialEpoch, opts.EnableSelfPollutionMarker)
	// Codex P2-8: Pre-bind ALL 3 canonical sandboxes at startup so SandboxPreview subscribes cleanly on mount.
	var ov *OverlayStore
	for _, sb := range tutor.AllSandboxes() {
		st, _ := ovMgr.BindDisplay(sb.DisplayID, sb.LogicalSize, domain.Point{}, 0)
		if sb.DisplayID == tutor.SandboxFlyerDisplayID {
			ov = st
		}
	}

	sharedLang := mygoui.NewSignal(initLang)
	lb := NewCompactLiveBarStateWithLang(sharedLang, initialEpoch)
	qi := NewQuickInputStateWithLang(sharedLang)
	circleAsk := NewCircleAskState(sharedLang)
	rc := NewResultCardState(initLang)
	dt := NewDoneToastState(initLang)
	notesDataDir := ""
	if !opts.SmokeExit {
		cfgPath := strings.TrimSpace(opts.ConfigPath)
		if cfgPath == "" {
			if defPath, err := config.DefaultConfigPath(); err == nil {
				cfgPath = defPath
			}
		}
		if cfgPath != "" {
			notesDataDir = filepath.Dir(cfgPath)
		}
	}
	cn, cnErr := NewCopilotNotesController(CopilotNotesOptions{
		DataDir:    notesDataDir,
		StoreBuild: buildflags.IsStoreBuild(),
	})
	if cnErr != nil && opts.Logger != nil {
		opts.Logger.Warn("copilot notes repository unavailable", "err", cnErr)
	}
	cnUI := NewCopilotNotesUIState(cn.Snapshot())

	app := &DesktopApp{
		Epochs:           epochs,
		State:            sm,
		LiveBar:          lb,
		Overlay:          ov,
		OverlayManager:   ovMgr,
		QuickInput:       qi,
		CircleAsk:        circleAsk,
		ResultCard:       rc,
		DoneToast:        dt,
		CopilotNotes:     cn,
		CopilotNotesUI:   cnUI,
		parallelQA:       &ParallelQAController{},
		specObsCache:     &SpeculativeObsCache{},
		specModelCache:   &SpeculativeModelCache{},
		Dispatcher:       disp,
		Parser:           dsl.NewStreamingCommandParser(dsl.ModeTutorOnly),
		Logger:           opts.Logger,
		opts:             opts,
		player:           player,
		duckSink:         duckSink,
		micAdapter:       micAdapter,
		sandboxDisplayID: tutor.SandboxFlyerDisplayID,
		done:             make(chan struct{}),
		closeDone:        make(chan struct{}),
	}
	app.dictationPolishFn = func(ctx context.Context, prompt string) (string, error) {
		if app.Core == nil {
			return "", errAINotConnected
		}
		return RunReadOnlyTextCompletion(
			ctx,
			app.Core.Config(),
			app.Core.secrets,
			"Return only the polished dictation text verbatim without quotes, explanations, or markdown formatting.",
			prompt,
			384,
			nil,
		)
	}
	app.CopilotNotes.SetSummarizer(func(ctx context.Context, transcript string) (CopilotSummaryResult, error) {
		if app.Core == nil {
			return fallbackCopilotSummary(transcript), nil
		}
		raw, err := RunReadOnlyTextCompletion(
			ctx,
			app.Core.Config(),
			app.Core.secrets,
			`Summarize the transcript into concise JSON strictly matching {"key_points":["..."],"action_items":["..."]}. Never fabricate speaker labels or extra prose.`,
			transcript,
			512,
			nil,
		)
		if err != nil {
			return fallbackCopilotSummary(transcript), nil
		}
		return parseCopilotSummaryResponse(raw, transcript), nil
	})
	appRef.Store(app)
	rc.OnInsert = func(text string) {
		go func(payload string) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			outcome := RouteDictationInsert(context.Background(), lc, payload, strings.Contains(payload, "\n"))
			if outcome.Route == DictationRouteToast {
				app.showDoneToastForDictation(outcome.Text)
				if app.ResultCard != nil {
					app.ResultCard.Hide()
				}
			}
		}(text)
	}
	if cn != nil && !opts.SmokeExit {
		if hist, err := cn.ListHistory(); err == nil {
			cnUI.SetHistory(hist)
		}
	}
	if micAdapter != nil {
		// Wire lock-free atomic RMS side-tap onto BOTH LiveBar and IslandSheet UI threads,
		// discarding stale queued callbacks cleanly on Stop or epoch switches.
		micAdapter.onRMSNotify = func(ep uint64) {
			meter := micAdapter.RMSMeter()
			if meter == nil {
				return
			}
			curEpochFn := app.currentActiveMicEpoch
			if app.LiveBar != nil && app.LiveBar.MicRMS != nil {
				meter.PostCoalesced(func(fn func()) {
					app.Dispatcher.Post(WindowRoleLiveBar, fn)
				}, ep, curEpochFn, app.LiveBar.MicRMS)
			}
			if bands := micAdapter.SeaBands(); bands != nil && app.LiveBar != nil && app.LiveBar.MicBands != nil && app.LiveBar.MicHasBands != nil {
				bands.PostCoalesced(func(fn func()) {
					app.Dispatcher.Post(WindowRoleLiveBar, fn)
				}, ep, curEpochFn, app.LiveBar.MicBands, app.LiveBar.MicHasBands)
			}
			if app.QuickInput != nil && app.QuickInput.MicRMS != nil {
				meter.PostCoalesced(func(fn func()) {
					app.Dispatcher.Post(WindowRoleQuickInput, fn)
				}, ep, curEpochFn, app.QuickInput.MicRMS)
			}
		}
		micAdapter.onRawRMS = func(ep uint64, rms float64) {
			app.handleRawMicRMS(ep, rms)
		}
		micAdapter.onSystemAudioNotice = func(err error) {
			if a := appRef.Load(); a != nil {
				a.handleSystemAudioNotice(err)
			}
		}
		micAdapter.onAudioStateChange = func() {
			if a := appRef.Load(); a != nil {
				a.syncLiveBarAudioBadgeFromCurrent()
			}
		}
	}

	core := NewSessionCore(SessionCoreOptions{
		ConfigStore:     cfgStore,
		OnboardingStore: onbStore,
		Secrets:         secrets,
		Observer:        obs,
		Mic:             micHandle,
		Audio:           audioSink,
		PlaybackClock:   playbackClock,
		PlaybackRef:     playbackRef,
		Permissions:     mygoPermissionAdapter{},
		OverlayManager:  ovMgr,
		Epochs:          epochs,
		State:           sm,
		Logger:          opts.Logger,
		HostOS:          runtime.GOOS,
		MarkerEnabled:   opts.EnableSelfPollutionMarker,
		Callbacks: SessionCoreCallbacks{
			OnVoiceRetryAvailable: func(available bool) {
				app.setVoiceRetryUI(available)
			},
			OnLocalSTTInFlight: func(inFlight bool) {
				app.setLocalSTTInFlight(inFlight)
			},
			OnPTTAudioCommitted: func(_ PTTSource) {
				app.playEarcon(EarconAck)
			},
			OnHandsFreeAutoPaused: func() {
				if app.Dispatcher != nil && app.LiveBar != nil {
					app.Dispatcher.Post(WindowRoleLiveBar, func() {
						if app.LiveBar == nil {
							return
						}
						lang := app.currentLangSnapshot()
						if app.LiveBar.Lang != nil {
							lang = app.LiveBar.Lang.Get()
						}
						app.LiveBar.SetTranscript(v092Label(lang, "handsfree_silence_auto_paused"))
					})
				}
				app.triggerTrayRefresh()
			},
			OnIssue: func(iss control.Issue) {
				app.setVoiceConnecting(PTTSourceAny, false)
				isErr := iss.Severity == control.IssueSeverityError || iss.Severity == control.IssueSeverityCritical
				if isErr {
					app.clearExplicitPTTCommit()
					app.cancelVADPrestart(true)
					app.clearDictationPending()
				}
				if !app.turnBusy.Load() || isErr {
					app.setVoiceTranscribing(false)
				}
				if isErr && !app.isExecModeActive() {
					app.turnBusy.Store(false)
					app.islandBusy.Store(false)
					app.cancelSlowConnRequest()
					app.resetLiveBarOrb()
					app.triggerTrayRefresh()
					cpErr := iss
					if app.Dispatcher != nil {
						app.Dispatcher.Post(WindowRoleQuickInput, func() {
							if app.QuickInput == nil {
								return
							}
							if app.QuickInput.Busy != nil {
								app.QuickInput.Busy.Set(false)
							}
							inReply := app.QuickInput.Mode != nil && app.QuickInput.Mode.Peek() == IslandModeReply
							if app.islandHandoff.IsActive() || inReply {
								if app.QuickInput.ErrorText != nil {
									lang := app.currentLangSnapshot()
									if app.QuickInput.Lang != nil {
										lang = app.QuickInput.Lang.Get()
									}
									app.QuickInput.ErrorText.Set(cpErr.Title(string(lang)))
								}
								if inReply && (app.QuickInput.ReplyParagraphs == nil || len(app.QuickInput.ReplyParagraphs.Peek()) == 0) {
									app.QuickInput.Mode.Set(IslandModePrompt)
								}
							}
						})
					}
				}
				// Avoid popping a redundant floating LiveBar guidance card directly over the
				// Onboarding wizard or Control Center while keeping safety/privacy alerts visible.
				if (app.onboardingVisible.Load() || app.settingsVisible.Load()) && isConfigOrPermissionGuidanceIssue(&iss) {
					return
				}
				cp := iss
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					app.LiveBar.SetIssue(&cp)
				})
			},
			OnIssueCleared: func() {
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					app.LiveBar.SetIssue(nil)
				})
			},
			OnPrepareLiveCaptureProtection: func(active bool) bool {
				if fn, ok := app.onPrepareLiveCaptureProtectionFunc.Load().(func(bool) bool); ok && fn != nil {
					return fn(active)
				}
				return true
			},
			OnPhaseChanged: func(phase control.SessionPhase, ep uint64) {
				stopped := phase == control.SessionPhaseStopped || phase == control.SessionPhaseStoppedForSafety
				shouldUpdateProt := ep == 0
				if ep > 0 {
					for {
						cur := app.phaseProtEpoch.Load()
						if ep < cur {
							break
						}
						if cur == ep || app.phaseProtEpoch.CompareAndSwap(cur, ep) {
							shouldUpdateProt = true
							break
						}
					}
				}
				if stopped {
					app.turnBusy.Store(false)
					app.clearExplicitPTTCommit()
					app.cancelVADPrestart(true)
					app.cancelPendingRealtimeVoiceExec()
					app.cancelTransientV0102State()
					app.clearDictationPending()
					if !app.isExecTaskActiveOrSubmitting() {
						app.clearLastSubmittedDraftAndUI()
					}
					if shouldUpdateProt {
						if app.Core != nil {
							app.liveSharingActive.Store(app.Core.IsLiveSharingSessionActive())
						} else {
							app.liveSharingActive.Store(false)
						}
					}
					app.cancelOrbDoneTimer()
					app.transcriptMu.Lock()
					app.transcriptTurnID = ""
					app.transcriptBuf.Reset()
					app.lastDoneTurnID = ""
					app.transcriptMu.Unlock()
				} else if phase == control.SessionPhasePaused {
					app.turnBusy.Store(false)
					app.clearExplicitPTTCommit()
					app.cancelVADPrestart(true)
					app.cancelOrbDoneTimer()
					if shouldUpdateProt && app.Core != nil {
						app.liveSharingActive.Store(app.Core.IsLiveSharingSessionActive())
					}
				} else if phase == control.SessionPhaseActive && shouldUpdateProt && app.Core != nil {
					actualLive := app.Core.IsLiveSharingSessionActive()
					app.liveSharingActive.Store(actualLive)
					if actualLive {
						app.livePreProbeActive.Store(false)
					}
				}
				if shouldUpdateProt {
					if fn, ok := app.onProtectionChangeFunc.Load().(func(bool, bool)); ok && fn != nil {
						fn(app.hideFromScreenShare.Load(), app.effectiveLiveCaptureActive())
					}
				}
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					if ep > app.LiveBar.Epoch.Get() {
						app.LiveBar.Epoch.Set(ep)
					}
					if stopped {
						app.cancelVoiceReplyWait()
						app.LiveBar.SetTranscript("")
						if app.LiveBar.VoiceConnecting != nil {
							app.pttStateMu.Lock()
							wantConn := app.liveBarOpening || app.toggleOpening
							app.pttStateMu.Unlock()
							app.LiveBar.VoiceConnecting.Set(wantConn)
						}
						if app.LiveBar.VoiceTranscribing != nil {
							app.LiveBar.VoiceTranscribing.Set(false)
						}
						if app.LiveBar.AwaitingReply != nil {
							app.LiveBar.AwaitingReply.Set(false)
						}
						if app.LiveBar.Busy != nil {
							app.LiveBar.Busy.Set(false)
						}
						if app.LiveBar.Speaking != nil {
							app.LiveBar.Speaking.Set(false)
						}
						if app.LiveBar.OrbOverride != nil {
							app.LiveBar.OrbOverride.Set(OrbIdle)
						}
					} else if phase == control.SessionPhasePaused {
						app.cancelVoiceReplyWait()
						if app.LiveBar.VoiceConnecting != nil {
							app.pttStateMu.Lock()
							wantConn := app.liveBarOpening || app.toggleOpening
							app.pttStateMu.Unlock()
							app.LiveBar.VoiceConnecting.Set(wantConn)
						}
						if app.LiveBar.VoiceTranscribing != nil {
							app.LiveBar.VoiceTranscribing.Set(false)
						}
						if app.LiveBar.AwaitingReply != nil {
							app.LiveBar.AwaitingReply.Set(false)
						}
						if app.LiveBar.Busy != nil {
							app.LiveBar.Busy.Set(false)
						}
						if app.LiveBar.Speaking != nil {
							app.LiveBar.Speaking.Set(false)
						}
						if app.LiveBar.OrbOverride != nil {
							app.LiveBar.OrbOverride.Set(OrbIdle)
						}
					}
					app.LiveBar.SetPhase(phase)
				})
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput == nil {
						return
					}
					if stopped {
						if app.QuickInput.VoiceConnecting != nil {
							app.pttStateMu.Lock()
							wantConn := app.quickInputOpening || app.toggleOpening
							app.pttStateMu.Unlock()
							app.QuickInput.VoiceConnecting.Set(wantConn)
						}
						if app.QuickInput.VoiceTranscribing != nil {
							app.QuickInput.VoiceTranscribing.Set(false)
						}
						if app.QuickInput.Busy != nil {
							app.QuickInput.Busy.Set(false)
						}
						if app.QuickInput.MicRMS != nil {
							app.QuickInput.MicRMS.Set(0)
						}
						app.QuickInput.UpdateStreamingReply("")
					} else if phase == control.SessionPhasePaused {
						if app.QuickInput.VoiceConnecting != nil {
							app.pttStateMu.Lock()
							wantConn := app.quickInputOpening || app.toggleOpening
							app.pttStateMu.Unlock()
							app.QuickInput.VoiceConnecting.Set(wantConn)
						}
						if app.QuickInput.VoiceTranscribing != nil {
							app.QuickInput.VoiceTranscribing.Set(false)
						}
						if app.QuickInput.Busy != nil {
							app.QuickInput.Busy.Set(false)
						}
					}
				})
				app.triggerTrayRefresh()
			},
			OnPTTChanged: func(active bool, src PTTSource) {
				if active {
					app.clearExplicitPTTCommit()
					app.cancelVADPrestart(true)
					if app.Core != nil {
						tok := app.Core.HandleSpeechOnset()
						app.recordPTTOnset(src, tok)
					}
					if src == PTTSourceQuickInput || src == PTTSourceGlobalToggle || (src == PTTSourceLiveBar && app.isLiveBarLatched()) {
						app.silenceVAD.Start(time.Now())
					}
					app.playEarcon(EarconListening)
				} else {
					app.silenceVAD.Reset()
					app.vadPrestartGen.Add(1)
					app.vadPrestartActive.Store(false)
					app.releasePTTOnset(src)
					app.pttStateMu.Lock()
					switch src {
					case PTTSourceLiveBar:
						app.liveBarToken = 0
						app.liveBarLatched = false
					case PTTSourceGlobalToggle:
						app.toggleToken = 0
					case PTTSourceQuickInput:
						app.quickInputToken = 0
					default:
						app.liveBarToken = 0
						app.liveBarLatched = false
						app.toggleToken = 0
						app.quickInputToken = 0
					}
					app.pttStateMu.Unlock()
				}
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					if app.LiveBar.VoiceConnecting != nil {
						app.pttStateMu.Lock()
						wantConn := app.liveBarOpening || app.toggleOpening
						app.pttStateMu.Unlock()
						if app.LiveBar.VoiceConnecting.Get() != wantConn {
							app.LiveBar.VoiceConnecting.Set(wantConn)
						}
					}
					if active && app.LiveBar.VoiceTranscribing != nil && app.LiveBar.VoiceTranscribing.Get() {
						app.LiveBar.VoiceTranscribing.Set(false)
					}
					if app.LiveBar.Listening.Get() != active {
						if active {
							app.LiveBar.SetHeard("", "")
						}
						app.LiveBar.Listening.Set(active)
					}
					if !active && app.LiveBar.MicRMS != nil {
						app.LiveBar.MicRMS.Set(0)
					}
				})
				app.postLiveBarAudioBadge(active)
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput == nil {
						return
					}
					if app.QuickInput.VoiceConnecting != nil {
						app.pttStateMu.Lock()
						wantConn := app.quickInputOpening || app.toggleOpening
						app.pttStateMu.Unlock()
						if app.QuickInput.VoiceConnecting.Get() != wantConn {
							app.QuickInput.VoiceConnecting.Set(wantConn)
						}
					}
					if active && app.QuickInput.VoiceTranscribing != nil && app.QuickInput.VoiceTranscribing.Get() {
						app.QuickInput.VoiceTranscribing.Set(false)
					}
					if app.QuickInput.Listening != nil && app.QuickInput.Listening.Get() != active {
						app.QuickInput.Listening.Set(active)
					}
					if !active && app.QuickInput.MicRMS != nil {
						app.QuickInput.MicRMS.Set(0)
					}
				})
				app.triggerTrayRefresh()
			},
			OnTranscriptDelta: func(_ uint64, turnID, delta string) {
				if delta == "" {
					return
				}
				app.markSlowConnFirstResponse()
				app.setVoiceTranscribing(false)
				if app.turnBusy.CompareAndSwap(false, true) {
					app.triggerTrayRefresh()
				}
				app.transcriptMu.Lock()
				if app.transcriptTurnID != turnID {
					app.transcriptTurnID = turnID
					app.transcriptBuf.Reset()
				}
				app.transcriptBuf.WriteString(delta)
				cur := app.transcriptBuf.String()
				app.transcriptMu.Unlock()
				app.cancelOrbDoneTimer()
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					app.LiveBar.SetTranscript(cur)
					if app.LiveBar.Speaking != nil {
						app.LiveBar.Speaking.Set(true)
					}
					if app.LiveBar.OrbOverride != nil {
						app.LiveBar.OrbOverride.Set(OrbSpeaking)
					}
				})
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput != nil {
						app.QuickInput.UpdateStreamingReply(cur)
					}
				})
			},
			OnTranscriptDone: func(ep uint64, turnID, full string) {
				app.Logger.Info("tutor turn transcript done", "epoch", ep, "turn", turnID)
				app.markSlowConnFirstResponse()
				app.setVoiceTranscribing(false)
				app.turnBusy.Store(false)
				if strings.TrimSpace(full) != "" {
					playDone := false
					app.transcriptMu.Lock()
					app.transcriptTurnID = turnID
					app.transcriptBuf.Reset()
					app.transcriptBuf.WriteString(full)
					if turnID == "" || app.lastDoneTurnID != turnID {
						app.lastDoneTurnID = turnID
						playDone = true
					}
					app.transcriptMu.Unlock()
					if playDone && (app.Core == nil || app.Core.ActiveSandboxID() == "") {
						app.playEarcon(EarconDone)
					}
					app.setLiveBarOrbDone(full)
					if !app.opts.SmokeExit && !app.isExecModeActive() {
						app.showResultCard(v092Label(app.currentLangSnapshot(), "qa_result_title"), full, "", false)
					}
					app.Dispatcher.Post(WindowRoleQuickInput, func() {
						if app.QuickInput != nil {
							app.QuickInput.UpdateStreamingReply(full)
							if app.QuickInput.Busy != nil {
								app.QuickInput.Busy.Set(false)
							}
						}
					})
					app.triggerTrayRefresh()
				} else {
					app.resetLiveBarOrb()
					app.Dispatcher.Post(WindowRoleQuickInput, func() {
						if app.QuickInput != nil && app.QuickInput.Busy != nil {
							app.QuickInput.Busy.Set(false)
						}
					})
					app.triggerTrayRefresh()
				}
			},
			OnUserTranscript: func(ep uint64, turnID string, text string) {
				if app.tryConsumeDictationTranscript(text) {
					return
				}
				if app.tryConsumeCopilotNotesTranscript(text) {
					return
				}
				app.handleUserTranscript(ep, turnID, text)
			},
			OnUserPartialTranscript: func(ep uint64, turnID string, text string) {
				app.handleUserPartialTranscript(ep, turnID, text)
			},
			OnTurnComplete: func(ep uint64, turnID string) {
				app.flushStreamingPartialOnTurnComplete(ep, turnID)
				if app.isExecModeActive() {
					return
				}
				app.readOnlyTurnMu.Lock()
				if app.readOnlyTurnPending {
					app.readOnlyTurnMu.Unlock()
					return
				}
				curTurnID := app.readOnlyTurnID
				myGen := app.readOnlyTurnGen
				if curTurnID != "" && turnID != "" && curTurnID != turnID {
					app.readOnlyTurnMu.Unlock()
					return
				}
				app.readOnlyTurnID = ""
				app.readOnlyTurnMu.Unlock()
				app.turnBusy.Store(false)
				app.islandBusy.Store(false)
				app.cancelSlowConnRequest()
				if app.Dispatcher != nil {
					app.Dispatcher.Post(WindowRoleQuickInput, func() {
						app.readOnlyTurnMu.Lock()
						stale := app.readOnlyTurnGen != myGen || app.readOnlyTurnPending
						app.readOnlyTurnMu.Unlock()
						if stale || app.QuickInput == nil {
							return
						}
						if app.QuickInput.Busy != nil {
							app.QuickInput.Busy.Set(false)
						}
						if app.QuickInput.Mode != nil && app.QuickInput.Mode.Peek() == IslandModeReply &&
							(app.QuickInput.ReplyParagraphs == nil || len(app.QuickInput.ReplyParagraphs.Peek()) == 0) {
							app.QuickInput.Mode.Set(IslandModePrompt)
						}
					})
				}
			},
			OnAudioDuck: func(_ bool, gain float32) {
				if app.duckSink != nil {
					app.duckSink.SetGain(gain)
				}
			},
			OnHonestActionNotice: func(notice string) {
				msg := strings.TrimSpace(notice)
				if msg == "" {
					return
				}
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					if app.LiveBar != nil {
						app.LiveBar.SetTranscript(msg)
					}
				})
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput != nil && app.QuickInput.StatusHint != nil {
						app.QuickInput.StatusHint.Set(msg)
					}
				})
			},
			OnShortUtterance: func(transcript string) {
				app.clearExplicitPTTCommit()
				app.setVoiceTranscribing(false)
				app.turnBusy.Store(false)
				app.triggerTrayRefresh()
				app.resetLiveBarOrb()
				trimmed := strings.TrimSpace(transcript)
				if trimmed == "" {
					return
				}
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput != nil && app.QuickInput.Busy != nil {
						app.QuickInput.Busy.Set(false)
					}
				})
				if fn, ok := app.onShowQuickInputWithDraftFunc.Load().(func(string)); ok && fn != nil {
					fn(trimmed)
					return
				}
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput == nil {
						return
					}
					if app.QuickInput.Draft != nil && strings.TrimSpace(app.QuickInput.Draft.Peek()) == "" {
						app.QuickInput.Draft.Set(trimmed)
					} else if app.QuickInput.StatusHint != nil {
						app.QuickInput.StatusHint.Set(trimmed)
					}
				})
			},
			OnEmptyUtterance: func() {
				app.clearExplicitPTTCommit()
				app.clearDictationPending()
				app.setVoiceTranscribing(false)
				app.turnBusy.Store(false)
				app.triggerTrayRefresh()
				app.cancelOrbDoneTimer()
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					if app.LiveBar != nil {
						app.LiveBar.SetTranscript(emptyVoiceHintLabel(app.LiveBar.Lang.Get()))
						if app.LiveBar.Busy != nil {
							app.LiveBar.Busy.Set(false)
						}
						if app.LiveBar.Speaking != nil {
							app.LiveBar.Speaking.Set(false)
						}
						if app.LiveBar.OrbOverride != nil {
							app.LiveBar.OrbOverride.Set(OrbIdle)
						}
					}
				})
				app.Dispatcher.Post(WindowRoleQuickInput, func() {
					if app.QuickInput != nil && app.QuickInput.Busy != nil {
						app.QuickInput.Busy.Set(false)
					}
				})
			},
			OnSandboxVerified: func(res tutor.SandboxResult) {
				if res.Passed {
					app.playEarcon(EarconDone)
				}
				st := app.Core.OnboardingState()
				app.Dispatcher.Post(WindowRoleOnboarding, func() {
					if app.Onboarding != nil {
						app.Onboarding.SetCompletedSandboxes(st.CompletedSandboxes)
						if res.Passed {
							switch res.SandboxID {
							case tutor.SandboxFlyerAnnotateID:
								if app.Onboarding.CoachTaskCircleDone != nil {
									app.Onboarding.CoachTaskCircleDone.Set(true)
								}
							case tutor.SandboxGuideFinderID:
								if app.Onboarding.CoachTaskSkillDone != nil {
									app.Onboarding.CoachTaskSkillDone.Set(true)
								}
							case tutor.SandboxMockFormID:
								if app.Onboarding.CoachTaskSafetyDone != nil {
									app.Onboarding.CoachTaskSafetyDone.Set(true)
								}
							}
						}
					}
				})
				app.Dispatcher.Post(WindowRoleSettings, func() {
					if app.Settings != nil {
						app.Settings.SetCompletedSandboxes(st.CompletedSandboxes)
					}
				})
				app.Dispatcher.Post(WindowRoleSandbox, func() {
					if app.SandboxPreview != nil && app.SandboxPreview.SandboxID.Get() == res.SandboxID && res.Passed {
						app.SandboxPreview.PassedText.Set("✓ " + copyFor(app.SandboxPreview.Lang.Get()).OnbSandboxPassed)
					}
				})
			},
			OnAIConsentRequired: func(missing []ThirdPartyAIProviderInfo) {
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					if app.LiveBar != nil {
						app.LiveBar.SetAIConsentPending(missing)
					}
					if app.Settings != nil && app.Settings.OnShowLiveBar != nil {
						app.Settings.OnShowLiveBar()
					}
				})
			},
		},
	})
	app.Core = core
	core.SetSpeculativeObsCache(app.specObsCache)
	app.bindPrivacyPauseCallback()

	// Apply ephemeral CLI overrides in memory ONLY (never overwriting user's config.json; Pi P1-4).
	initCfg := core.Config()
	if cn != nil {
		cn.UpdateAudioSource(initCfg.Audio.EffectiveSystemAudioEnabled())
		cnUI.SetSnapshot(cn.Snapshot())
	}
	core.SetExecTaskActiveFn(app.isExecTaskActiveOrSubmitting)
	if micAdapter != nil {
		micAdapter.SetDeviceID(initCfg.Audio.MicDeviceID)
	}
	app.hideFromScreenShare.Store(initCfg.Privacy.HideWindowsFromScreenShare)
	// Honor persisted UI.Language from config.json unless CLI explicitly passed -lang (Audit P1-10).
	if !opts.LangExplicit && !opts.SmokeExit {
		savedPref := NormalizeLanguagePref(initCfg.UI.Language)
		resolvedLang := ResolveEffectiveLanguage(savedPref, detectEnvLocales()...)
		sharedLang.Set(resolvedLang)
		lb.StatusText.Set(lb.effectiveStatusText(resolvedLang, lb.Phase.Get()))
	}
	if opts.SmokeExit {
		initCfg.Provider.Active = config.ProviderMock
		initCfg.Share.DefaultShareMode = domain.ShareDisabled
		initCfg.Share.AuthorizedDisplayIDs = []string{}
		_ = core.ApplyEphemeralConfig(initCfg)
	} else if opts.ProviderOverride != "" {
		cand := initCfg.Clone()
		cand.Provider.Active = config.ProviderID(strings.ToLower(strings.TrimSpace(opts.ProviderOverride)))
		if cand.Validate() == nil {
			initCfg = cand
			_ = core.ApplyEphemeralConfig(initCfg)
		}
	}

	// Always run ApplyStartupResume on non-smoke startup so stale PendingTCCRestart markers are consumed/expired (Pi P2-6).
	if !opts.SmokeExit {
		_, _ = core.ApplyStartupResume(opts.AfterTCCRestart)
	}

	keyConfigured := false
	if has, err := core.HasPrimaryAPIKey(initCfg.Provider); err == nil {
		keyConfigured = has
	}
	perms := control.PermissionSnapshot{
		ScreenRecording: string(mygoadapter.PermissionUnknown),
		Microphone:      string(mygoadapter.PermissionUnknown),
	}
	if !opts.SmokeExit {
		perms, _ = mygoPermissionAdapter{}.CheckAll()
	}
	app.lastPerms.Store(perms)
	app.lastLang.Store(sharedLang.Peek())
	app.Core.SetEffectiveLanguage(sharedLang.Peek())
	app.Settings = NewSettingsState(sharedLang, initCfg, keyConfigured, nil)
	if !opts.SmokeExit {
		if instrPath := config.DefaultInstructionsPath(opts.ConfigPath); instrPath != "" {
			app.Settings.SetUserInstructionsPath(instrPath)
		}
	}
	if siblingLauncher := resolveSiblingLauncherExe(); siblingLauncher != "" {
		app.Settings.MCPLauncherPath = siblingLauncher
		if app.Settings.MCPLauncherPathSig != nil {
			app.Settings.MCPLauncherPathSig.Set(siblingLauncher)
		}
	}
	if opts.LangExplicit {
		app.Settings.LangPref.Set(NormalizeLanguagePref(string(opts.Lang)))
	}
	app.Onboarding = NewOnboardingUIState(sharedLang, core.OnboardingState(), perms)
	app.Onboarding.SyncLocalEndpointsFromConfig(initCfg.LocalLLM)
	app.Onboarding.syncHelpModeFromConfig(initCfg.Execution)
	providerReadyInit := initCfg.Provider.Active != config.ProviderMock &&
		(keyConfigured ||
			(initCfg.Provider.Active == config.ProviderCustom && config.IsKeylessLocalEndpoint(initCfg.Provider.CustomBaseURL, initCfg.Privacy.AllowLANPlaintextHTTP)) ||
			(initCfg.Provider.Active == config.ProviderMiniCPM && config.IsKeylessMiniCPMEndpoint(initCfg.Provider.MiniCPMEndpoint, initCfg.Privacy.AllowLANPlaintextHTTP)))
	app.Onboarding.ProviderReady.Set(providerReadyInit)
	app.Onboarding.TextOnlyMode.Set(!initCfg.Audio.MicEnabled)
	app.Onboarding.ShortcutLabel.Set(formatShortcutDisplayLabel(initCfg.UI.EffectiveTogglePTTHotkey()))
	app.SandboxPreview = NewSandboxPreviewState(sharedLang, ovMgr)
	app.Replay = NewReplayUIState(sharedLang, NewReplayStore())

	// Initialize per-window Glacier ThemeMode & ReduceMotion signals independently (never share
	// mutable Signal pointers across window owners; broadcast updates via UIDispatcher; Codex P1-1).
	initTheme := NormalizeThemeMode(initCfg.UI.Theme)
	app.LiveBar.Theme.Set(initTheme)
	app.LiveBar.ReduceMotion.Set(initCfg.UI.ReduceMotion)
	if !opts.SmokeExit && app.LiveBar.CollapsedMini != nil {
		app.LiveBar.CollapsedMini.Set(initCfg.UI.LiveBarCollapsed)
	}
	app.QuickInput.Theme.Set(initTheme)
	app.Onboarding.Theme.Set(initTheme)
	app.Onboarding.ReduceMotion.Set(initCfg.UI.ReduceMotion)
	app.SandboxPreview.Theme.Set(initTheme)
	app.Replay.Theme.Set(initTheme)
	app.Replay.ReduceMotion.Set(initCfg.UI.ReduceMotion)
	app.SandboxPreview.ReduceMotion.Set(initCfg.UI.ReduceMotion)
	if app.QuickInput.QuickSettings != nil {
		qs := app.QuickInput.QuickSettings
		qs.Theme.Set(initTheme)
		qs.AppVersionLabel.Set(AppVersion)
		qs.AIConfigured.Set(providerReadyInit)
		qs.AISummary.Set(summarizeActiveProvider(initCfg))
		qs.VoiceEnabled.Set(initCfg.Audio.MicEnabled)
		qs.AutoListen.Set(initCfg.Audio.HandsFreeEnabled)
		qs.EarconsEnabled.Set(initCfg.UI.EffectiveEarconsEnabled())
		qs.ScreenPermissionOK.Set(perms.ScreenGranted())
		qs.MicPermissionOK.Set(perms.MicGranted())
		reqProvidersInit := RequiredThirdPartyAIProviders(initCfg)
		qs.CloudConsentActive.Set(len(reqProvidersInit) > 0)
		qs.CloudConsentSummary.Set(formatQuickSettingsCloudSummary(sharedLang.Peek(), reqProvidersInit))
		qs.RoutingPreset.Set(routingPresetForConfig(initCfg))
		qs.SessionBudgetSummary.Set(formatSessionBudgetSummary(sharedLang.Peek(), initCfg.Budget))
		qs.ShortcutLabel.Set(formatShortcutDisplayLabel(initCfg.UI.EffectiveTogglePTTHotkey()))
		qs.ShowIn.Set(QuickSettingsShowIn(initCfg.UI.EffectiveShowInMode()))
		qs.CustomInstructions.Set(initCfg.UI.CustomInstructions)
		qs.lastAppliedInstructions = initCfg.UI.CustomInstructions
		qs.ModelCards.Set(buildQuickSettingsAIModelCards(sharedLang.Peek(), initCfg, func(sk config.SecretKey) bool {
			has, err := core.HasAPIKey(sk)
			return err == nil && has
		}))
	}
	if core.RecoveredFromCorrupt() {
		notice := firstRunLabel(sharedLang.Peek(), "config_recovered_readonly")
		app.Settings.setFeedback(notice, true)
		if app.QuickInput != nil && app.QuickInput.StatusHint != nil {
			app.QuickInput.StatusHint.Set(notice)
		}
	}
	app.Settings.ScreenPermStatus.Set(perms.ScreenRecording)
	app.Settings.MicPermStatus.Set(perms.Microphone)
	app.Settings.ShowRestartButton.Set(runtime.GOOS == "darwin" && !perms.ScreenGranted())
	app.Settings.SetCompletedSandboxes(core.OnboardingState().CompletedSandboxes)
	app.Replay.IsSharingActive = core.IsLiveSharingActive
	app.Replay.ExclusionVerifier = core.IsExclusionVerified
	app.Replay.OnSuspendSharing = core.SuspendSharingForReplay
	app.Replay.OnClearOverlay = func() {
		app.OverlayManager.ClearAll(app.Epochs.Current())
	}
	app.Replay.OnProjectAnnotations = func(cmds []dsl.AnnotationCommand) {
		ep := app.Epochs.Current()
		app.OverlayManager.ClearAll(ep)
		if len(cmds) == 0 {
			return
		}
		targetDisplay := app.primaryOverlayDisplayID()
		for _, cmd := range cmds {
			_ = app.OverlayManager.Apply(targetDisplay, ep, cmd)
		}
	}

	// Wire per-window UI context registration into UIDispatcher.
	lb.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleLiveBar, ctx) }
	qi.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleQuickInput, ctx) }
	app.Settings.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleSettings, ctx) }
	app.Onboarding.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleOnboarding, ctx) }
	app.Replay.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleReplay, ctx) }
	app.SandboxPreview.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleSandbox, ctx) }
	if app.CircleAsk != nil {
		app.CircleAsk.OnContext = func(ctx *mygoui.Context) { app.Dispatcher.RegisterContext(WindowRoleCircleAsk, ctx) }
	}

	// Pre-start offline sandbox when requested, in SmokeExit, or when user config is still default ProviderMock.
	if opts.SmokeExit || opts.SandboxID != "" || initCfg.Provider.Active == config.ProviderMock {
		startSandbox := opts.SandboxID
		if startSandbox == "" {
			startSandbox = tutor.SandboxFlyerAnnotateID
		}
		if _, ok := tutor.SandboxByID(startSandbox); !ok {
			startSandbox = tutor.SandboxFlyerAnnotateID
		}
		if err := core.StartSandboxSession(context.Background(), startSandbox); err == nil {
			core.opMu.Lock()
			app.Tutor = core.activeEngine
			core.opMu.Unlock()
		}
	}

	// Non-blocking coalesced epoch revocation consumer.
	evCh, unsub := epochs.Subscribe()
	app.unsub = unsub
	go func() {
		defer close(app.closeDone)
		for {
			select {
			case <-app.done:
				return
			case ev, ok := <-evCh:
				if !ok {
					return
				}
				sm.OnEpochRevoked(ev.NewEpoch)
				ovMgr.ClearAll(ev.NewEpoch)
				app.cancelVoiceReplyWait()
				app.Dispatcher.Post(WindowRoleLiveBar, func() {
					if ev.NewEpoch <= lb.Epoch.Get() {
						return
					}
					lb.Epoch.Set(ev.NewEpoch)
					lb.AbortListening()
				})
			}
		}
	}()

	lb.OnStartLive = func() {
		if app.aiNotConnected() {
			app.showAINotConnected()
			return
		}
		app.cancelVoiceReplyWait()
		app.enqueueSessionAction(func() {
			if err := app.Core.StartLiveSession(context.Background()); err != nil {
				app.Logger.Warn("start live session failed", "err", err)
			}
		})
	}
	lb.OnAgreeAIConsent = func(providerIDs []string) {
		ids := append([]string(nil), providerIDs...)
		app.enqueueSessionAction(func() {
			if err := app.Core.GrantThirdPartyAIConsents(ids); err != nil {
				app.Logger.Warn("persist third-party AI consent failed", "err", err)
				return
			}
			consented := app.Core.Config().Privacy.ConsentedAIProviders
			app.Dispatcher.Post(WindowRoleSettings, func() {
				if app.Settings != nil {
					app.Settings.SetConsentedAIProviders(consented)
					if app.Settings.AIConsentRevokeMsg != nil {
						app.Settings.AIConsentRevokeMsg.Set("")
					}
				}
			})
			if pendingPrompt := app.takePendingConsentExec(); pendingPrompt != "" && app.isExecModeActive() {
				go func(prompt string) {
					if _, err := app.submitControlledExecTask(context.Background(), prompt); err != nil && !errors.Is(err, context.Canceled) {
						app.turnBusy.Store(false)
						app.resetLiveBarOrb()
						app.triggerTrayRefresh()
						if app.Logger != nil {
							app.Logger.Warn("resume controlled execution after AI consent failed", "err", err)
						}
					}
				}(pendingPrompt)
				return
			}
			app.cancelVoiceReplyWait()
			if err := app.Core.StartLiveSession(context.Background()); err != nil {
				app.Logger.Warn("start live session after AI consent failed", "err", err)
			}
		})
	}
	lb.OnCancelAIConsent = func() {
		app.clearPendingConsentExec()
		app.turnBusy.Store(false)
		app.resetLiveBarOrb()
		app.clearPreExecutionThinkingVisual()
		app.clearPreExecutionLiveBarThinking()
		app.triggerTrayRefresh()
		app.Logger.Info("user declined third-party AI data sharing consent; no remote data transmitted")
	}
	lb.OnInterrupt = func() {
		app.cancelVoiceReplyWait()
		app.clearLastSubmittedDraftAndUI()
		rep := app.Core.InterruptReply(control.StopSourceLiveBarButton, "user clicked Interrupt in LiveBar")
		app.Logger.Info("tutor reply interrupted", "epoch", rep.NewEpoch, "phase", rep.ResultPhase)
	}
	lb.OnCancelExecTask = func() {
		app.cancelVoiceReplyWait()
		app.cancelControlledExecTask()
	}
	lb.OnResumeExecTask = func(resumeTaskID string) {
		rid := strings.TrimSpace(resumeTaskID)
		if rid == "" {
			rid = app.peekResumableExecTaskID()
		}
		if rid == "" {
			return
		}
		app.cancelVoiceReplyWait()
		app.clearPendingClarification()
		go func(id string) {
			if _, err := app.resumeControlledExecTask(context.Background(), id, "", nil, ""); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errExecTaskBusy) && app.Logger != nil {
				app.Logger.Warn("resume controlled execution task failed", "err", err)
			}
		}(rid)
	}
	lb.OnRetryLastVoice = func() {
		app.retryLastVoiceTakeAsync()
	}
	lb.OnStop = func() {
		app.cancelVoiceReplyWait()
		app.playEarcon(EarconStop)
		app.clearLastSubmittedDraftAndUI()
		app.propagateEmergencyStop("LiveBar Stop button")
		app.cancelControlledExecTaskIfActive()
		app.enqueueSessionAction(func() {
			rep := app.Core.StopSession(control.StopSourceLiveBarButton, "user clicked Stop in LiveBar")
			app.Logger.Info("tutor session stopped", "epoch", rep.NewEpoch, "phase", rep.ResultPhase)
			app.triggerTrayRefresh()
		})
	}
	lb.OnTogglePTT = func(listening bool) {
		if listening && app.aiNotConnected() {
			lb.Listening.Set(false)
			app.showAINotConnected()
			return
		}
		app.handleLiveBarTogglePTT(lb, listening)
	}
	lb.OnLatchPTT = func() {
		app.handleLiveBarLatchPTT()
	}
	lb.OnAbortPTT = func() {
		app.handleLiveBarAbortPTT()
	}

	refreshOnboardingProviderReady := func() {
		cfg := app.Core.Config()
		ready := false
		if cfg.Provider.Active != config.ProviderMock {
			if cfg.Provider.Active == config.ProviderCustom && config.IsKeylessLocalEndpoint(cfg.Provider.CustomBaseURL, cfg.Privacy.AllowLANPlaintextHTTP) {
				ready = true
			} else if cfg.Provider.Active == config.ProviderMiniCPM && config.IsKeylessMiniCPMEndpoint(cfg.Provider.MiniCPMEndpoint, cfg.Privacy.AllowLANPlaintextHTTP) {
				ready = true
			} else if cfg.Provider.ActiveSecretKey() != "" {
				if has, err := app.Core.HasPrimaryAPIKey(cfg.Provider); err == nil && has {
					ready = true
				}
			}
		}
		app.Dispatcher.Post(WindowRoleOnboarding, func() {
			if app.Onboarding != nil {
				app.Onboarding.ProviderReady.Set(ready)
			}
		})
	}

	// Wire Settings callbacks to SessionCore ReauthGate, Connectivity Probes & write-only SecretStore.
	app.Settings.OnTestConnection = func(cfg config.Config, draftKey []byte) (time.Duration, error) {
		return app.Core.TestProviderConnection(context.Background(), cfg, draftKey)
	}
	app.Settings.OnTestConnectionWithDraft = func(cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.testProviderConnection(context.Background(), cfg, slot, draftKey, excludeDedicated)
	}
	app.Settings.OnTestConnectionCtx = func(ctx context.Context, cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.testProviderConnection(ctx, cfg, slot, draftKey, excludeDedicated)
	}
	app.Settings.OnTestDecisionConnection = func(cfg config.Config, draftKey []byte) (time.Duration, error) {
		return app.Core.TestDecisionConnection(context.Background(), cfg, draftKey)
	}
	app.Settings.OnTestDecisionConnectionWithDraft = func(cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.testDecisionConnection(context.Background(), cfg, slot, draftKey, excludeDedicated)
	}
	app.Settings.OnTestDecisionConnectionCtx = func(ctx context.Context, cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.testDecisionConnection(ctx, cfg, slot, draftKey, excludeDedicated)
	}
	app.Settings.OnTestPlannerConnectionCtx = func(ctx context.Context, cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.testPlannerConnection(ctx, cfg, slot, draftKey, excludeDedicated)
	}
	app.Settings.OnTestRoleEndpointCtx = func(ctx context.Context, slot config.SecretKey, protocol config.CustomProtocol, baseURL string, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.TestRoleEndpointConnection(ctx, slot, protocol, baseURL, draftSlot, draftKey, excludeDedicated)
	}
	app.Settings.OnTestRoleEndpointWithPolicyCtx = func(ctx context.Context, slot config.SecretKey, protocol config.CustomProtocol, baseURL string, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool, allowLAN bool) (time.Duration, error) {
		return app.Core.TestRoleEndpointConnectionWithPolicy(ctx, slot, protocol, baseURL, draftSlot, draftKey, excludeDedicated, allowLAN)
	}
	app.Settings.OnTestPlannerConnection = func(cfg config.Config, draftKey []byte) (time.Duration, error) {
		return app.Core.TestPlannerConnection(context.Background(), cfg, draftKey)
	}
	app.Settings.OnTestPlannerConnectionWithDraft = func(cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error) {
		return app.Core.testPlannerConnection(context.Background(), cfg, slot, draftKey, excludeDedicated)
	}
	app.Settings.OnSaveKey = func(key config.SecretKey, rawBytes []byte) error {
		err := app.Core.SaveAPIKey(key, rawBytes)
		if err == nil {
			go refreshOnboardingProviderReady()
			app.triggerQuickSettingsSync()
			app.triggerTrayRefresh()
		}
		return err
	}
	app.Settings.OnClearKey = func(key config.SecretKey) error {
		err := app.Core.SaveAPIKey(key, nil)
		if err == nil {
			go refreshOnboardingProviderReady()
			app.triggerQuickSettingsSync()
			app.triggerTrayRefresh()
		}
		return err
	}
	app.Settings.OnCheckKey = func(key config.SecretKey) (bool, error) {
		if key == "" {
			return false, nil
		}
		return app.Core.HasAPIKey(key)
	}
	app.Settings.OnRefreshKeychain = func() {
		app.Core.InvalidateSecretCache()
	}
	app.Settings.OnProviderChanged = func(key config.SecretKey) bool {
		if key == "" {
			return false
		}
		has, err := app.Core.HasAPIKey(key)
		return err == nil && has
	}
	if !opts.SmokeExit {
		app.Settings.refreshAllKeyStatuses()
	}
	app.Settings.OnRevokeAIConsents = func() (int, error) {
		n, err := app.Core.RevokeAllThirdPartyAIConsents()
		if err == nil {
			app.Dispatcher.Post(WindowRoleLiveBar, func() {
				if app.LiveBar != nil {
					app.LiveBar.SetAIConsentPending(nil)
				}
			})
			app.triggerQuickSettingsSync()
			app.triggerTrayRefresh()
		}
		return n, err
	}
	app.Settings.OnClearDataScope = func(ctx context.Context, scope string, userConfirmed bool) (int64, error) {
		app.ipcMu.Lock()
		bc := app.brokerClient
		app.ipcMu.Unlock()
		if bc == nil {
			if scope == dataClearScopeMeetingNotes && userConfirmed && app.CopilotNotes != nil {
				n, err := app.CopilotNotes.ClearHistory(ctx, nil)
				if err == nil {
					app.syncCopilotNotesUI()
				}
				return int64(n), err
			}
			return 0, errBrokerUnavailableForClear
		}
		deleted, err := bc.ClearDataScope(ctx, scope, userConfirmed)
		if err == nil && scope == dataClearScopeMeetingNotes {
			if userConfirmed && app.CopilotNotes != nil {
				if _, cErr := app.CopilotNotes.ClearHistory(ctx, nil); errors.Is(cErr, ErrCopilotRepoUnavailable) {
					app.CopilotNotes.resetInMemoryState()
				}
			}
			app.syncCopilotNotesUI()
		}
		return deleted, err
	}
	app.Settings.OnPruneCompletedCheckpoints = func(ctx context.Context) error {
		app.ipcMu.Lock()
		lc := app.launcherClient
		app.ipcMu.Unlock()
		if lc == nil {
			return nil
		}
		return lc.PruneCompletedCheckpoints(ctx)
	}
	applyCommittedConfigSideEffects := func(cfg config.Config) {
		if !app.opts.LangExplicit {
			if savedPref := NormalizeLanguagePref(cfg.UI.Language); savedPref != LangSystem {
				app.Core.SetEffectiveLanguage(savedPref)
				app.lastLang.Store(savedPref)
			}
		}
		app.broadcastTheme(NormalizeThemeMode(cfg.UI.Theme))
		if app.OverlayManager != nil {
			app.OverlayManager.SetActionMotionMode(cfg.UI.EffectiveActionFeedbackMotion())
		}
		if resolveEffectiveActionMotion(cfg.UI.EffectiveActionFeedbackMotion(), cfg.UI.ReduceMotion) == "off" {
			app.cancelCursorCompanionAsync()
		}
		app.broadcastReduceMotion(cfg.UI.ReduceMotion)
		app.hideFromScreenShare.Store(cfg.Privacy.HideWindowsFromScreenShare)
		if app.micAdapter != nil {
			app.micAdapter.SetDeviceID(cfg.Audio.MicDeviceID)
		}
		if app.CopilotNotes != nil {
			app.CopilotNotes.UpdateAudioSource(cfg.Audio.EffectiveSystemAudioEnabled())
			app.syncCopilotNotesUI()
		}
		if fn, ok := app.onProtectionChangeFunc.Load().(func(bool, bool)); ok && fn != nil {
			fn(cfg.Privacy.HideWindowsFromScreenShare, app.effectiveLiveCaptureActive())
		}
		if fn, ok := app.onLiveBarDockChangeFunc.Load().(func(config.LiveBarDock)); ok && fn != nil {
			fn(cfg.UI.EffectiveLiveBarDock())
		}
		app.syncSystemFluidCursor()
		go refreshOnboardingProviderReady()
		app.triggerQuickSettingsSync()
		app.triggerTrayRefresh()
	}
	app.Settings.OnSaveConfig = func(cfg config.Config) error {
		_, _, err := app.Core.SaveConfig(cfg)
		if err == nil {
			applyCommittedConfigSideEffects(cfg)
		}
		return err
	}
	app.Settings.OnCommitSettings = func(req SettingsCommitRequest) SettingsCommitResult {
		res := app.Core.CommitSettingsTransaction(req)
		if res.ConfigCommitted {
			applyCommittedConfigSideEffects(req.Config)
		} else if len(res.ClearedHosts) > 0 || len(res.SavedKeys) > 0 || len(res.DeletedKeys) > 0 {
			go refreshOnboardingProviderReady()
			app.triggerQuickSettingsSync()
			app.triggerTrayRefresh()
		}
		return res
	}
	if app.Settings.LocalLLM != nil {
		toSnap := func(st uiclient.LocalLLMStatus) LocalLLMSnapshot {
			return LocalLLMSnapshot{
				PackageFlavor:     st.PackageFlavor,
				RuntimeInstalled:  st.RuntimeInstalled,
				Running:           st.Running,
				LoopbackBaseURL:   st.LoopbackBaseURL,
				LoadedModelID:     st.LoadedModelID,
				ServedAlias:       st.ServedAlias,
				AcceleratorLabel:  st.AcceleratorLabel,
				DownloadedModels:  st.DownloadedModels,
				DownloadingID:     st.DownloadingID,
				DownloadPercent:   st.DownloadPercent,
				DownloadStatus:    st.DownloadStatus,
				ErrorText:         st.ErrorText,
				LauncherConnected: true,
			}
		}
		app.Settings.LocalLLM.OnReadLocalToken = app.Core.ReadLocalToken
		app.Settings.LocalLLM.OnRefreshStatus = func(ctx context.Context) (LocalLLMSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalLLMSnapshot{PackageFlavor: "thin", LauncherConnected: false}, nil
			}
			st, err := lc.LocalLLMStatus(ctx)
			if err != nil {
				return LocalLLMSnapshot{PackageFlavor: "thin", LauncherConnected: true}, err
			}
			snap := toSnap(st)
			app.syncOnboardingLocalDownload(snap)
			return snap, nil
		}
		app.Settings.LocalLLM.OnDownloadModel = func(ctx context.Context, modelID string, useMirror bool) (LocalLLMSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				if buildflags.DisableExternalRuntimeDownload {
					return LocalLLMSnapshot{PackageFlavor: "thin"}, errors.New("local_llm_err:store_external_binary_disabled")
				}
				return LocalLLMSnapshot{PackageFlavor: "thin"}, errors.New("dive-launcher is required to download managed local models")
			}
			st, err := lc.LocalLLMDownload(ctx, modelID, useMirror)
			if err != nil {
				return LocalLLMSnapshot{PackageFlavor: "thin", LauncherConnected: true}, err
			}
			snap := toSnap(st)
			app.syncOnboardingLocalDownload(snap)
			return snap, nil
		}
		app.Settings.LocalLLM.OnCancelDownload = func(ctx context.Context) (LocalLLMSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalLLMSnapshot{PackageFlavor: "thin"}, nil
			}
			st, err := lc.LocalLLMCancelDownload(ctx)
			if err != nil {
				return LocalLLMSnapshot{PackageFlavor: "thin", LauncherConnected: true}, err
			}
			snap := toSnap(st)
			app.syncOnboardingLocalDownload(snap)
			return snap, nil
		}
		app.Settings.LocalLLM.OnStartEngine = func(ctx context.Context, modelID, customGGUF, customMMProj string, accel config.LocalAccelerator, port, contextSize int) (LocalLLMSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalLLMSnapshot{PackageFlavor: "thin"}, errors.New("dive-launcher is required to launch managed local llama-server")
			}
			st, err := lc.LocalLLMStart(ctx, modelID, customGGUF, customMMProj, string(accel), port, contextSize)
			if err != nil {
				return LocalLLMSnapshot{PackageFlavor: "thin", LauncherConnected: true}, err
			}
			snap := toSnap(st)
			app.syncOnboardingLocalDownload(snap)
			return snap, nil
		}
		app.Settings.LocalLLM.OnStopEngine = func(ctx context.Context) (LocalLLMSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalLLMSnapshot{PackageFlavor: "thin"}, nil
			}
			st, err := lc.LocalLLMStop(ctx)
			if err != nil {
				return LocalLLMSnapshot{PackageFlavor: "thin", LauncherConnected: true}, err
			}
			snap := toSnap(st)
			app.syncOnboardingLocalDownload(snap)
			return snap, nil
		}
	}

	if app.Settings.LocalSTT != nil {
		app.Settings.LocalSTT.OnRefresh = func(ctx context.Context) (LocalSTTSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: false}, nil
			}
			st, err := lc.Status(ctx)
			if err != nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: true}, err
			}
			return app.applyLauncherLocalSTT(st), nil
		}
		app.Settings.LocalSTT.OnDownload = func(ctx context.Context, modelID string) (LocalSTTSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: false}, errors.New("local_stt_err:manager_closed")
			}
			st, err := lc.LocalSTTDownload(ctx, modelID)
			if err != nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: true, ErrorCode: classifyLocalSTTUIError(err)}, err
			}
			return app.applyLauncherLocalSTT(st), nil
		}
		app.Settings.LocalSTT.OnCancelDownload = func(ctx context.Context) (LocalSTTSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: false}, nil
			}
			st, err := lc.LocalSTTCancelDownload(ctx)
			if err != nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: true, ErrorCode: classifyLocalSTTUIError(err)}, err
			}
			return app.applyLauncherLocalSTT(st), nil
		}
		app.Settings.LocalSTT.OnStart = func(ctx context.Context, modelID string) (LocalSTTSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: false}, errors.New("local_stt_err:manager_closed")
			}
			st, err := lc.LocalSTTStart(ctx, modelID)
			if err != nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: true, ErrorCode: classifyLocalSTTUIError(err)}, err
			}
			return app.applyLauncherLocalSTT(st), nil
		}
		app.Settings.LocalSTT.OnStop = func(ctx context.Context) (LocalSTTSnapshot, error) {
			app.ipcMu.Lock()
			lc := app.launcherClient
			app.ipcMu.Unlock()
			if lc == nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: false}, nil
			}
			st, err := lc.LocalSTTStop(ctx)
			if err != nil {
				return LocalSTTSnapshot{Supported: !buildflags.IsStoreBuild(), LauncherConnected: true, ErrorCode: classifyLocalSTTUIError(err)}, err
			}
			return app.applyLauncherLocalSTT(st), nil
		}
	}

	app.wireSkillsPanel(opts.SmokeExit)

	return app
}

// StartOfflineSandbox starts the wired offline FlyerAnnotate TutorEngine session (idempotent).
func (a *DesktopApp) StartOfflineSandbox(ctx context.Context) error {
	return a.StartSandbox(ctx, tutor.SandboxFlyerAnnotateID)
}

// StartSandbox activates any of the 3 canonical offline sandboxes (flyer_annotate, guide_finder, mock_form).
func (a *DesktopApp) StartSandbox(ctx context.Context, sandboxID string) error {
	if a.Core.ActiveSandboxID() == sandboxID {
		a.Core.opMu.Lock()
		eng := a.Core.activeEngine
		a.Core.opMu.Unlock()
		if eng != nil && eng.Phase() != control.SessionPhaseStopped {
			return nil
		}
	}
	if err := a.Core.StartSandboxSession(ctx, sandboxID); err != nil {
		return err
	}
	a.Core.opMu.Lock()
	a.Tutor = a.Core.activeEngine
	a.Core.opMu.Unlock()
	if spec, ok := tutor.SandboxByID(sandboxID); ok {
		a.sandboxMu.Lock()
		a.sandboxDisplayID = spec.DisplayID
		a.sandboxMu.Unlock()
		if st, ok := a.OverlayManager.StoreFor(spec.DisplayID); ok {
			a.Overlay = st
		}
	}
	return nil
}

// SubmitSandboxPrompt submits a text prompt paired with a fresh synthetic sandbox observation
// using zero overlay inset so standalone sandbox preview annotations stay aligned with the canvas.
func (a *DesktopApp) SubmitSandboxPrompt(ctx context.Context, text string) (string, error) {
	sandboxID := a.Core.ActiveSandboxID()
	if sandboxID == "" {
		sandboxID = tutor.SandboxFlyerAnnotateID
	}
	if err := a.StartSandbox(ctx, sandboxID); err != nil {
		return "", err
	}
	return a.Core.SubmitTextTurn(ctx, text, domain.Point{})
}

// SubmitActivePrompt routes QuickInput prompts cleanly to whichever mode/session is active:
//   - Controlled Execution Mode -> dive-launcher RunExecTask (strictly via uiclient MsgUserIntent);
//   - Active live desktop session -> Core.SubmitTextTurn (physical capture + cloud/mock provider);
//   - Active offline sandbox -> Core.SubmitTextTurn (synthetic sandbox observation, zero inset);
//   - No AI connected and no practice window open -> errAINotConnected, never a canned practice reply;
//   - Stopped session -> starts configured live session if BYOK provider is active, else offline sandbox (Pi P1-3).
func (a *DesktopApp) SubmitActivePrompt(ctx context.Context, text string) (string, error) {
	return a.submitActivePromptWithOrigin(ctx, text, "")
}

func (a *DesktopApp) submitActivePromptWithOrigin(ctx context.Context, text, quickInputDraft string) (string, error) {
	if a.aiNotConnected() {
		return "", errAINotConnected
	}
	pending := a.peekPendingCircleAsk()
	if strings.TrimSpace(text) == "" && pending != nil {
		text = circleAskLabel(a.currentLangSnapshot(), "default_prompt")
	}
	if a.isExecModeActive() {
		a.clearPTTPointer()
		if blocked, hint := a.peekClarifyInterrogativeGuard(text); blocked {
			a.postWindowLockHint(hint)
			return "", nil
		}
		if a.isExecTaskActiveOrSubmitting() && !a.hasPendingClarify() && isReadOnlyScreenQuestion(text) {
			go a.runParallelScreenQA(ctx, text)
			return "", nil
		}
		if a.hasPendingClarify() {
			if rid := a.peekResumableExecTaskID(); rid != "" {
				a.clearPendingClarification()
				return a.resumeControlledExecTask(ctx, rid, text, nil, quickInputDraft)
			}
			prompt, _ := a.consumeClarifyResumePrompt(text)
			a.setResumableExecTaskID("")
			return a.submitControlledExecTaskWithOrigin(ctx, prompt, nil, quickInputDraft)
		}
		a.clearPendingClarification()
		a.setResumableExecTaskID("")
		if pending != nil {
			taken := a.takePendingCircleAsk()
			var ann *domain.RedInkAnnotation
			if taken != nil {
				cp := taken.Annotation.Clone()
				ann = &cp
			}
			turnID, err := a.launchControlledExecTask(ctx, "", text, nil, quickInputDraft, nil, ann)
			if err != nil && taken != nil && isPendingCircleAskFresh(taken, time.Now()) && (errors.Is(err, errExecTaskBusy) || errors.Is(err, ErrThirdPartyAIConsentRequired) || errors.Is(err, errExecNoLauncher) || errors.Is(err, errExecShareDisabled)) {
				a.setPendingCircleAsk(taken)
			}
			return turnID, err
		}
		return a.submitControlledExecTaskWithOrigin(ctx, text, nil, quickInputDraft)
	}
	if pending == nil {
		if ans, ok := a.tryConsumeSpeculativeModelReply(ctx, text, time.Now()); ok {
			if a.Dispatcher != nil {
				if a.QuickInput != nil {
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput != nil {
							a.QuickInput.UpdateStreamingReply(ans)
							if a.QuickInput.Busy != nil {
								a.QuickInput.Busy.Set(false)
							}
						}
					})
				}
				if a.LiveBar != nil {
					a.Dispatcher.Post(WindowRoleLiveBar, func() {
						if a.LiveBar != nil {
							a.LiveBar.SetTranscript(ans)
						}
					})
				}
			}
			return "speculative-hit", nil
		}
	}
	cfg := a.Core.Config()
	if cfg.Provider.Active == config.ProviderMock && a.Core.ActiveSandboxID() == "" && !a.sandboxVisible.Load() && hasActiveDirectCLIBridge(cfg) {
		var frameJPEG []byte
		if pending != nil {
			taken := a.takePendingCircleAsk()
			if taken != nil && taken.CleanObs != nil {
				frameJPEG = taken.CleanObs.EncodedJPEG
			}
			ans, err := a.runReadOnlyCLIBridgePrompt(ctx, cfg, frameJPEG, text)
			if err != nil {
				if isPendingCircleAskFresh(taken, time.Now()) {
					a.setPendingCircleAsk(taken)
				}
				return "", err
			}
			return ans, nil
		}
		return a.runReadOnlyCLIBridgePrompt(ctx, cfg, nil, text)
	}
	if pending != nil {
		taken := a.takePendingCircleAsk()
		var ann *domain.RedInkAnnotation
		var preObs *domain.ObservationSnapshot
		var capturedAt time.Time
		if taken != nil {
			cp := taken.Annotation.Clone()
			ann = &cp
			preObs = taken.CleanObs
			capturedAt = taken.CapturedAt
		}
		if _, active := a.Core.ActivePolicy(); !active {
			cfg := a.Core.Config()
			if cfg.Provider.Active != config.ProviderMock {
				if err := a.Core.StartLiveSession(ctx); err != nil {
					if isPendingCircleAskFresh(taken, time.Now()) {
						a.setPendingCircleAsk(taken)
					}
					return "", err
				}
			} else if err := a.StartSandbox(ctx, tutor.SandboxFlyerAnnotateID); err != nil {
				if isPendingCircleAskFresh(taken, time.Now()) {
					a.setPendingCircleAsk(taken)
				}
				return "", err
			}
		}
		turnID, err := a.Core.SubmitPreCapturedTextTurn(ctx, text, preObs, capturedAt, ann)
		if err != nil && taken != nil && isPendingCircleAskFresh(taken, time.Now()) && (errors.Is(err, ErrSessionNotActive) || errors.Is(err, tutor.ErrStaleTurnEpoch) || errors.Is(err, errExecTaskBusy) || errors.Is(err, ErrThirdPartyAIConsentRequired) || errors.Is(err, errExecNoLauncher) || errors.Is(err, errExecShareDisabled)) {
			a.setPendingCircleAsk(taken)
		}
		return turnID, err
	}
	if _, active := a.Core.ActivePolicy(); active {
		if a.Core.ActiveSandboxID() != "" {
			return a.Core.SubmitTextTurn(ctx, text, domain.Point{})
		}
		a.sandboxMu.RLock()
		inset := a.sandboxInset
		a.sandboxMu.RUnlock()
		return a.Core.SubmitTextTurn(ctx, text, inset)
	}
	cfg = a.Core.Config()
	if cfg.Provider.Active != config.ProviderMock {
		if err := a.Core.StartLiveSession(ctx); err != nil {
			return "", err
		}
		a.sandboxMu.RLock()
		inset := a.sandboxInset
		a.sandboxMu.RUnlock()
		return a.Core.SubmitTextTurn(ctx, text, inset)
	}
	return a.SubmitSandboxPrompt(ctx, text)
}

func (a *DesktopApp) effectiveLiveCaptureActive() bool {
	return a.liveSharingActive.Load() || a.livePreProbeActive.Load()
}

type protectedWindowEntry struct {
	window    *mygo.Window
	isOverlay bool
}

type protectedWindowRegistry struct {
	mu      sync.Mutex
	windows map[*mygo.Window]bool // value = isOverlay
}

func (r *protectedWindowRegistry) register(w *mygo.Window, isOverlay bool) bool {
	if w == nil {
		return false
	}
	r.mu.Lock()
	if r.windows == nil {
		r.windows = make(map[*mygo.Window]bool)
	}
	_, existed := r.windows[w]
	r.windows[w] = isOverlay
	r.mu.Unlock()
	return !existed
}

func (r *protectedWindowRegistry) unregister(w *mygo.Window) bool {
	if w == nil {
		return false
	}
	r.mu.Lock()
	_, existed := r.windows[w]
	delete(r.windows, w)
	r.mu.Unlock()
	return existed
}

func (r *protectedWindowRegistry) snapshot() []protectedWindowEntry {
	r.mu.Lock()
	if len(r.windows) == 0 {
		r.mu.Unlock()
		return nil
	}
	out := make([]protectedWindowEntry, 0, len(r.windows))
	for w, isOverlay := range r.windows {
		out = append(out, protectedWindowEntry{window: w, isOverlay: isOverlay})
	}
	r.mu.Unlock()
	return out
}

func (a *DesktopApp) applyWindowProtection(w *mygo.Window, isOverlay bool, hide, liveAct bool) {
	if w == nil {
		return
	}
	if isOverlay {
		applyOverlayWindowProtection(w, hide)
		return
	}
	applyNormalWindowProtection(w, hide, liveAct)
}

func (a *DesktopApp) registerProtectedWindow(w *mygo.Window, isOverlay bool) {
	if a == nil || w == nil {
		return
	}
	if a.protectedWindows.register(w, isOverlay) {
		// Clear any stale latch entry if this *mygo.Window address was previously freed and reused.
		clearWindowProtectionCache(w)
	}
	a.applyWindowProtection(w, isOverlay, a.hideFromScreenShare.Load(), a.effectiveLiveCaptureActive())
}

func (a *DesktopApp) unregisterProtectedWindow(w *mygo.Window) {
	if a == nil || w == nil {
		return
	}
	a.protectedWindows.unregister(w)
	clearWindowProtectionCache(w)
}

func (a *DesktopApp) ensureSessionActionWorker() chan func() {
	a.sessionActionOnce.Do(func() {
		a.sessionActionMu.Lock()
		if a.sessionActionStop {
			a.sessionActionMu.Unlock()
			return
		}
		ch := make(chan func(), 64)
		done := make(chan struct{})
		a.sessionActionCh = ch
		a.sessionActionDone = done
		a.sessionActionMu.Unlock()
		go func() {
			defer close(done)
			for fn := range ch {
				if fn != nil {
					fn()
				}
			}
		}()
	})
	a.sessionActionMu.Lock()
	ch := a.sessionActionCh
	stopped := a.sessionActionStop
	a.sessionActionMu.Unlock()
	if stopped {
		return nil
	}
	return ch
}

// enqueueSessionAction runs UI-triggered Start/Stop actions strictly FIFO on a single
// background worker so rapid Stop -> Start clicks execute in user order without blocking
// the UI main thread. Emergency stop paths bypass this queue so Esc cuts inputs immediately.
func (a *DesktopApp) enqueueSessionAction(fn func()) {
	if fn == nil {
		return
	}
	ch := a.ensureSessionActionWorker()
	if ch == nil {
		return
	}
	a.sessionActionMu.Lock()
	defer a.sessionActionMu.Unlock()
	if a.sessionActionStop || a.sessionActionCh == nil {
		return
	}
	select {
	case a.sessionActionCh <- fn:
	default:
		a.Logger.Warn("dropping UI session action: queue full")
	}
}

// enqueueSessionActionErr runs a cancellable Start/Stop action strictly FIFO on the session
// action worker while unblocking immediately if ctx is canceled by the initiating gesture.
func (a *DesktopApp) enqueueSessionActionErr(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ch := a.ensureSessionActionWorker()
	if ch == nil {
		return errors.New("session: core closed")
	}
	resCh := make(chan error, 1)
	work := func() {
		if err := ctx.Err(); err != nil {
			resCh <- err
			return
		}
		resCh <- fn(ctx)
	}
	a.sessionActionMu.Lock()
	if a.sessionActionStop || a.sessionActionCh == nil {
		a.sessionActionMu.Unlock()
		return errors.New("session: core closed")
	}
	select {
	case a.sessionActionCh <- work:
		a.sessionActionMu.Unlock()
	case <-ctx.Done():
		a.sessionActionMu.Unlock()
		return ctx.Err()
	default:
		a.sessionActionMu.Unlock()
		if a.Logger != nil {
			a.Logger.Warn("dropping UI session action: queue full")
		}
		return ErrReauthInProgress
	}
	select {
	case err := <-resCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *DesktopApp) stopSessionActionWorker() {
	a.sessionActionMu.Lock()
	if a.sessionActionStop {
		a.sessionActionMu.Unlock()
		return
	}
	a.sessionActionStop = true
	ch := a.sessionActionCh
	done := a.sessionActionDone
	a.sessionActionCh = nil
	a.sessionActionMu.Unlock()
	if ch != nil {
		close(ch)
		<-done
	}
}

// Close shuts down SessionCore, Dispatcher, read-only IPC clients, and epoch listeners cleanly.
func (a *DesktopApp) Close() {
	a.stopOnce.Do(func() {
		a.cancelSlowConnRequest()
		a.cancelCustomInstrTimer()
		a.cancelOrbDoneTimer()
		a.cancelIslandDoneTimer()
		a.cancelBarDodgeTimer()
		a.silenceVAD.Reset()
		a.clearExplicitPTTCommit()
		a.cancelVADPrestart(true)
		a.clearNumberBadges()
		a.scrollFollowUp.Clear()
		a.clearLastSubmittedDraft()
		a.cancelPendingRealtimeVoiceExec()
		a.cancelTransientV0102State()
		a.clearDictationPending()
		if a.ResultCard != nil {
			a.ResultCard.Hide()
		}
		if a.DoneToast != nil {
			a.DoneToast.Hide()
		}
		a.clearPendingClarification()
		a.clearPendingConsentExec()
		a.stopExecTrayTimer("")
		a.companionQuitting.Store(true)
		a.closeCursorCompanion()
		a.stopSystemFluidCursor()
		a.stopConfigSyncWatcher()
		a.cancelLiveBarGlide()
		a.stopSkillRunLoop()
		a.stopSkillRecordingLoop()
		a.cancelSkillCatalogFetch()
		a.closeExecTaskPoller()
		a.closeExecutionVisualPoller()
		if a.OverlayManager != nil {
			a.OverlayManager.ClearExecutionVisual()
		}
		a.skillsMu.Lock()
		bridge := a.skillsBridge
		a.skillsMu.Unlock()
		if bridge != nil {
			bridge.Abort("desktop-skill", a.Epochs.Current(), "app_close")
		}
		a.ipcMu.Lock()
		bc := a.brokerClient
		lc := a.launcherClient
		a.brokerClient = nil
		a.launcherClient = nil
		a.ipcMu.Unlock()
		if bc != nil {
			_ = bc.Close()
		}
		if lc != nil {
			_ = lc.Close()
		}
		if a.Core != nil {
			a.Core.SetExtraExcludePIDs(nil)
		}
		a.pttStateMu.Lock()
		lbAutoCancel := a.liveBarAutoCancel
		a.liveBarAutoCancel = nil
		a.liveBarOpening = false
		qiAutoCancel := a.quickInputAutoCancel
		a.quickInputAutoCancel = nil
		a.quickInputOpening = false
		tgAutoCancel := a.toggleAutoCancel
		a.toggleAutoCancel = nil
		a.toggleOpening = false
		a.pttStateMu.Unlock()
		if lbAutoCancel != nil {
			lbAutoCancel()
		}
		if qiAutoCancel != nil {
			qiAutoCancel()
		}
		if tgAutoCancel != nil {
			tgAutoCancel()
		}
		a.stopSessionActionWorker()
		if a.Settings != nil && a.Settings.LocalSTT != nil {
			a.Settings.LocalSTT.StopPolling()
		}
		a.Dispatcher.Close()
		if a.Core != nil {
			a.Core.Close()
		}
		if a.OverlayManager != nil {
			a.OverlayManager.Close()
		}
		if a.unsub != nil {
			a.unsub()
		}
		close(a.done)
		<-a.closeDone
	})
}

func (a *DesktopApp) lastLanguageOrDefault() Language {
	if a == nil {
		return LangEN
	}
	if lang, ok := a.lastLang.Load().(Language); ok && lang != "" {
		return lang
	}
	if a.Core != nil {
		if lang := a.Core.EffectiveLanguage(); lang != "" {
			return lang
		}
	}
	return LangEN
}

// relaunchArgs preserves user flags compatible with BOTH dive-launcher and dive across macOS TCC relaunches,
// intentionally omitting stale single-use launcher IPC tickets and dive-only debug flags (Audit P1-2).
func (a *DesktopApp) relaunchArgs() []string {
	args := []string{"-after-tcc-restart"}
	if a.opts.LangExplicit && a.opts.Lang != "" {
		args = append(args, "-lang", string(a.opts.Lang))
	}
	if strings.TrimSpace(a.opts.ConfigPath) != "" {
		args = append(args, "-config", a.opts.ConfigPath)
	}
	if strings.TrimSpace(a.opts.ProviderOverride) != "" {
		args = append(args, "-provider", a.opts.ProviderOverride)
	}
	if strings.TrimSpace(a.opts.SandboxID) != "" {
		args = append(args, "-sandbox", a.opts.SandboxID)
	}
	return args
}

func buildOfflineSandboxReplaySteps(lang Language) (string, string, []ReplayStep) {
	sandboxes := tutor.AllSandboxes()
	steps := make([]ReplayStep, 0, len(sandboxes)*2)
	seq := 1
	for _, sb := range sandboxes {
		var cmds []dsl.AnnotationCommand
		for i, tgt := range sb.Targets {
			cx := tgt.LogicalRect.X + tgt.LogicalRect.Width/2
			cy := tgt.LogicalRect.Y + tgt.LogicalRect.Height/2
			cmds = append(cmds, dsl.AnnotationCommand{
				Op:     dsl.AnnotCircle,
				Points: []domain.Point{{X: cx, Y: cy}},
				Radius: 24,
				Color:  "blue",
				ID:     fmt.Sprintf("replay_%s_%d", sb.ID, i),
			})
		}
		sbTitle := localizedSandboxTitle(sb.ID, lang)
		if sbTitle == "" {
			sbTitle = sb.TitleEN
		}
		steps = append(steps, ReplayStep{
			Seq:         seq,
			ActionID:    "sandbox-" + sb.ID,
			ActionKind:  "annotate",
			Summary:     fmt.Sprintf("%s (%d)", sbTitle, len(sb.Targets)),
			Outcome:     "verified",
			Verified:    true,
			LatencyMS:   1.2,
			Annotations: cmds,
		})
		seq++
	}
	return "offline-sandboxes", copyFor(lang).ReplayOfflineTitle, steps
}

// setStyleSessionNotice shows, or withdraws, the note that a changed response style takes
// full effect in the next session. It never replaces another notice in the same spot.
func setStyleSessionNotice(qs *QuickSettingsState, pending bool) {
	if qs.ActiveSwitchNotice == nil {
		return
	}
	note := v070For(qs.effectiveLang()).QSStyleNextSession
	switch cur := qs.ActiveSwitchNotice.Peek(); {
	case pending && cur == "":
		qs.ActiveSwitchNotice.Set(note)
	case !pending && cur == note:
		qs.ActiveSwitchNotice.Set("")
	}
}

func routingPresetForConfig(cfg config.Config) string {
	return string(config.ResponseStyleFor(cfg.Audio.EffectiveTurnStyle(), cfg.Decision.EffectiveVerifyMode()))
}

func formatSessionBudgetSummary(lang Language, b config.BudgetConfig) string {
	return localizedBudgetSummary(lang, b)
}

func (a *DesktopApp) cancelCustomInstrTimer() {
	if a == nil {
		return
	}
	a.customInstrSeq.Add(1)
	a.customInstrTimerMu.Lock()
	if a.customInstrTimer != nil {
		a.customInstrTimer.Stop()
		a.customInstrTimer = nil
	}
	a.customInstrTimerMu.Unlock()
}

func (a *DesktopApp) cancelOrbDoneTimer() {
	if a == nil {
		return
	}
	a.orbDoneSeq.Add(1)
	a.orbDoneTimerMu.Lock()
	if a.orbDoneTimer != nil {
		a.orbDoneTimer.Stop()
		a.orbDoneTimer = nil
	}
	a.orbDoneTimerMu.Unlock()
}

func (a *DesktopApp) setLiveBarOrbThinking() {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil {
		return
	}
	a.cancelOrbDoneTimer()
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar == nil {
			return
		}
		if a.LiveBar.Speaking != nil {
			a.LiveBar.Speaking.Set(false)
		}
		if a.LiveBar.Busy != nil {
			a.LiveBar.Busy.Set(true)
		}
		if a.LiveBar.OrbOverride != nil {
			a.LiveBar.OrbOverride.Set(OrbThinking)
		}
	})
}

func (a *DesktopApp) resetLiveBarOrb() {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil {
		return
	}
	a.cancelVoiceReplyWait()
	a.cancelOrbDoneTimer()
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar == nil {
			return
		}
		if a.LiveBar.VoiceTranscribing != nil {
			a.LiveBar.VoiceTranscribing.Set(false)
		}
		if a.LiveBar.AwaitingReply != nil {
			a.LiveBar.AwaitingReply.Set(false)
		}
		if a.LiveBar.Speaking != nil {
			a.LiveBar.Speaking.Set(false)
		}
		if a.LiveBar.Busy != nil {
			a.LiveBar.Busy.Set(false)
		}
		if a.LiveBar.OrbOverride != nil {
			a.LiveBar.OrbOverride.Set(OrbIdle)
		}
	})
}

func (a *DesktopApp) setLiveBarOrbDone(full string) {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil {
		return
	}
	doneSeq := a.orbDoneSeq.Add(1)
	a.orbDoneTimerMu.Lock()
	if a.orbDoneTimer != nil {
		a.orbDoneTimer.Stop()
	}
	a.orbDoneTimer = time.AfterFunc(2*time.Second, func() {
		if a.orbDoneSeq.Load() != doneSeq {
			return
		}
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.orbDoneSeq.Load() != doneSeq || a.LiveBar == nil || a.LiveBar.OrbOverride == nil {
				return
			}
			if a.LiveBar.OrbOverride.Peek() == OrbDone {
				a.LiveBar.OrbOverride.Set(OrbIdle)
			}
		})
	})
	a.orbDoneTimerMu.Unlock()
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar == nil {
			return
		}
		a.LiveBar.SetTranscript(full)
		if a.LiveBar.Busy != nil {
			a.LiveBar.Busy.Set(false)
		}
		if a.LiveBar.Speaking != nil {
			a.LiveBar.Speaking.Set(false)
		}
		if a.LiveBar.OrbOverride != nil && a.orbDoneSeq.Load() == doneSeq {
			a.LiveBar.OrbOverride.Set(OrbDone)
		}
	})
}

func (a *DesktopApp) cancelLiveBarGlide() {
	if a == nil {
		return
	}
	a.liveBarGlideSeq.Add(1)
	a.liveBarGlide.Cancel()
	a.liveBarGlideMu.Lock()
	ch := a.liveBarGlideStop
	a.liveBarGlideStop = nil
	a.liveBarGlideMu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (a *DesktopApp) nextProviderSelectionSeq() uint64 {
	if a == nil {
		return 0
	}
	return a.providerSelectionSeq.Add(1)
}

func (a *DesktopApp) isCurrentProviderSelectionSeq(seq uint64) bool {
	if a == nil {
		return false
	}
	return a.providerSelectionSeq.Load() == seq
}

func (a *DesktopApp) hasActiveSkillRun() bool {
	if a == nil {
		return false
	}
	a.skillsMu.Lock()
	b := a.skillsBridge
	activeName := a.skillActiveName
	a.skillsMu.Unlock()
	if b == nil || activeName == "" {
		return false
	}
	snap, ok := b.ActiveSnapshot()
	return ok && !snap.Completed && !snap.Aborted
}

func (a *DesktopApp) currentLangSnapshot() Language {
	if v, ok := a.lastLang.Load().(Language); ok && v != "" {
		return v
	}
	return LangEN
}

func (a *DesktopApp) persistLiveBarState(anchorX, anchorY float64, edge string, collapsed bool) {
	if a == nil || a.Core == nil || a.opts.SmokeExit {
		return
	}
	if !isFiniteFloat64(anchorX) || !isFiniteFloat64(anchorY) {
		return
	}
	switch edge {
	case "", "top", "left", "right", "bottom":
	default:
		edge = ""
	}
	seq := a.liveBarAnchorSeq.Add(1)
	go func(mySeq uint64, x, y float64, e string, col bool) {
		a.prefSaveMu.Lock()
		defer a.prefSaveMu.Unlock()
		if a.liveBarAnchorSeq.Load() != mySeq {
			return
		}
		if err := a.Core.SaveUIPatch(func(u *config.UIConfig) {
			u.LiveBarAnchorX = x
			u.LiveBarAnchorY = y
			u.LiveBarAnchorSet = true
			u.LiveBarAnchorEdge = e
			u.LiveBarCollapsed = col
		}); err != nil {
			a.Logger.Warn("persist livebar anchor failed", "err", err)
		}
	}(seq, anchorX, anchorY, edge, collapsed)
}

func (a *DesktopApp) persistCustomInstructions(text string) {
	if a == nil || a.Core == nil || a.opts.SmokeExit {
		return
	}
	clamped := clampRunes(text, MaxCustomInstructionsRunes)
	seq := a.customInstrSeq.Add(1)
	a.customInstrTimerMu.Lock()
	if a.customInstrTimer != nil {
		a.customInstrTimer.Stop()
		a.customInstrTimer = nil
	}
	a.customInstrTimer = time.AfterFunc(400*time.Millisecond, func() {
		a.prefSaveMu.Lock()
		defer a.prefSaveMu.Unlock()
		if a.customInstrSeq.Load() != seq {
			return
		}
		if err := a.Core.SaveUIPatch(func(u *config.UIConfig) {
			u.CustomInstructions = clamped
		}); err != nil {
			a.Logger.Warn("persist custom instructions failed", "err", err)
			return
		}
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.customInstrSeq.Load() != seq {
					return
				}
				if a.QuickInput != nil && a.QuickInput.QuickSettings != nil {
					a.QuickInput.QuickSettings.MarkCustomInstructionsApplied(clamped)
				}
			})
		}
	})
	a.customInstrTimerMu.Unlock()
}

// Run launches the MyGo native GPU desktop event loop wired to all protected windows,
// dynamic multi-display Overlay rebuild, System Tray, and Carbon/Win32 GlobalShortcut.
func (a *DesktopApp) Run() error {
	defer a.Close()

	// Declare all 8 supported languages before native OS locale lookup / Run() (Issue #11).
	mygo.App.SetLanguages("en", "zh-Hans", "zh-Hant", "ja", "de", "ko", "es", "fr")

	if !a.opts.SmokeExit {
		// Audit P1-1: Honor persisted ShowInMode ("menubar" -> Accessory, "dock"/"both" -> Regular)
		// while dive-launcher stays LSUIElement and dive-approval runs as ActivationPolicyAccessory.
		initShowIn := QuickSettingsShowIn(a.Core.Config().UI.EffectiveShowInMode())
		if initShowIn == ShowInMenuBar {
			mygo.App.SetActivationPolicy(mygo.ActivationPolicyAccessory)
		} else {
			mygo.App.SetActivationPolicy(mygo.ActivationPolicyRegular)
		}
		// Audit P1-2: Enforce single desktop instance; secondary launches forward focus to the existing window.
		if !mygo.App.RequestSingleInstanceLock() {
			a.Logger.Info("another Dive Makeup desktop instance is already running; handing off focus")
			return nil
		}
	}

	var quitting atomic.Bool
	offBeforeQuit := mygo.App.OnBeforeQuit(func(_ *mygo.QuitEvent) {
		quitting.Store(true)
		a.companionQuitting.Store(true)
		a.cancelCursorCompanionAsync()
		a.Settings.ClearDraft()
		mygo.GlobalShortcut.UnregisterAll()
		if fn, ok := a.onDestroyAuxWindowsFunc.Load().(func()); ok && fn != nil {
			fn()
		}
		if a.opts.OnBeforeQuit != nil {
			a.opts.OnBeforeQuit()
		}
	})
	defer offBeforeQuit()
	offQuitCanceled := mygo.App.OnQuitCanceled(func() {
		quitting.Store(false)
		a.companionQuitting.Store(false)
	})
	defer offQuitCanceled()

	mygo.App.WhenReady(func() {
		if runtime.GOOS == "linux" {
			if err := mygo.Theme.SetGTKCSS(LinuxTransparentWindowGTKCSS); err != nil && a.Logger != nil {
				a.Logger.Debug("SetGTKCSS skipped", "err", err)
			}
		}
		// Wire live OS cursor screen-point source for the Option 1A 60fps mouse-following AI cursor
		// companion. MyGo's Screen.CursorScreenPoint dispatches safely via onMainValue and returns
		// logical DIPs on macOS, Windows, and Linux X11; Wayland forbids global pointer queries.
		if runtime.GOOS == "linux" && strings.EqualFold(os.Getenv("XDG_SESSION_TYPE"), "wayland") {
			a.setCursorPointFn(nil)
		} else {
			a.setCursorPointFn(func() (domain.Point, bool) {
				if quitting.Load() || a.companionQuitting.Load() {
					return domain.Point{}, false
				}
				pt := mygo.Screen.CursorScreenPoint()
				p := domain.Point{X: float64(pt.X), Y: float64(pt.Y)}
				if !p.Valid() {
					return domain.Point{}, false
				}
				return p, true
			})
		}
		// Declare all 8 supported languages to MyGo so native OS locale matching works cross-platform.
		mygo.App.SetLanguages("en", "zh-Hans", "zh-Hant", "ja", "de", "ko", "es", "fr")
		queryOSLocales := func() []string {
			locs := mygo.App.PreferredLanguages()
			if cur := strings.TrimSpace(mygo.App.Locale()); cur != "" {
				locs = append(locs, cur)
			}
			locs = append(locs, detectEnvLocales()...)
			return locs
		}
		// Immediately sync UI language to OS preferred language whenever effective preference is "system"
		// (either persisted "system" when no -lang override, OR explicit "-lang system"; Astra R11/P3-1).
		if !a.opts.SmokeExit {
			followSystem := (!a.opts.LangExplicit && NormalizeLanguagePref(a.Core.Config().UI.Language) == LangSystem) ||
				(a.opts.LangExplicit && a.opts.Lang == LangSystem)
			if followSystem {
				osLang := ResolveSystemLanguage(queryOSLocales()...)
				a.lastLang.Store(osLang)
				a.Core.SetEffectiveLanguage(osLang)
				a.LiveBar.Lang.Set(osLang)
				a.LiveBar.StatusText.Set(a.LiveBar.effectiveStatusText(osLang, a.LiveBar.Phase.Get()))
				a.triggerQuickSettingsSync()
				a.triggerTrayRefresh()
			}
		}

		// Set native Dock icon (macOS dev/bundled runs) and initialize window protection mode.
		if rawIcon := appIconPNGBytes(); len(rawIcon) > 0 {
			_ = mygo.App.Dock.SetIcon(rawIcon)
		}
		hideFromShare := a.Core.Config().Privacy.HideWindowsFromScreenShare
		a.hideFromScreenShare.Store(hideFromShare)
		if a.opts.OnReadyUI != nil {
			a.opts.OnReadyUI()
		}

		activeWorkAreaForPoint := func(x, y int) domain.Rect {
			displays := mygo.Screen.Displays()
			if len(displays) == 0 {
				return domain.Rect{X: 0, Y: 0, Width: 1280, Height: 720}
			}
			target := displays[0]
			found := false
			for _, d := range displays {
				if d.Primary && !found {
					target = d
				}
				if x >= d.Bounds.X && x < d.Bounds.X+d.Bounds.Width && y >= d.Bounds.Y && y < d.Bounds.Y+d.Bounds.Height {
					target = d
					found = true
					break
				}
			}
			wa := domain.Rect{
				X: float64(target.WorkArea.X), Y: float64(target.WorkArea.Y),
				Width: float64(target.WorkArea.Width), Height: float64(target.WorkArea.Height),
			}
			if !wa.Valid() {
				wa = domain.Rect{
					X: float64(target.Bounds.X), Y: float64(target.Bounds.Y),
					Width: float64(target.Bounds.Width), Height: float64(target.Bounds.Height),
				}
			}
			if !wa.Valid() {
				return domain.Rect{X: 0, Y: 0, Width: 1280, Height: 720}
			}
			return wa
		}
		activeWorkAreaForRect := func(x, y, w, h int) domain.Rect {
			displays := mygo.Screen.Displays()
			if len(displays) == 0 {
				return domain.Rect{X: 0, Y: 0, Width: 1280, Height: 720}
			}
			if w <= 0 || h <= 0 {
				return activeWorkAreaForPoint(x, y)
			}
			bestIdx := -1
			bestArea := 0.0
			winRect := domain.Rect{X: float64(x), Y: float64(y), Width: float64(w), Height: float64(h)}
			for i, d := range displays {
				b := domain.Rect{
					X: float64(d.Bounds.X), Y: float64(d.Bounds.Y),
					Width: float64(d.Bounds.Width), Height: float64(d.Bounds.Height),
				}
				inter := intersectRect(winRect, b)
				if inter.Valid() {
					area := inter.Width * inter.Height
					if area > bestArea {
						bestArea = area
						bestIdx = i
					}
				}
			}
			if bestIdx < 0 {
				return activeWorkAreaForPoint(x+w/2, y+h/2)
			}
			target := displays[bestIdx]
			wa := domain.Rect{
				X: float64(target.WorkArea.X), Y: float64(target.WorkArea.Y),
				Width: float64(target.WorkArea.Width), Height: float64(target.WorkArea.Height),
			}
			if !wa.Valid() {
				wa = domain.Rect{
					X: float64(target.Bounds.X), Y: float64(target.Bounds.Y),
					Width: float64(target.Bounds.Width), Height: float64(target.Bounds.Height),
				}
			}
			if !wa.Valid() {
				return domain.Rect{X: 0, Y: 0, Width: 1280, Height: 720}
			}
			return wa
		}

		// 1. LiveBar (compact 260×44 non-focusing floating island, 44×44 mini-orb collapsible)
		// anchored cleanly via saved anchor or ComputeLiveBarAnchor respecting WorkArea-first semantics.
		liveOpts := LiveBarWindowOptions(a.LiveBar)
		computePrimaryLiveBarPos := func(dock config.LiveBarDock, w, h int) *mygo.Point {
			initDisplays := mygo.Screen.Displays()
			if len(initDisplays) == 0 {
				return nil
			}
			prim := initDisplays[0]
			for _, d := range initDisplays {
				if d.Primary {
					prim = d
					break
				}
			}
			waRect := domain.Rect{
				X: float64(prim.WorkArea.X), Y: float64(prim.WorkArea.Y),
				Width: float64(prim.WorkArea.Width), Height: float64(prim.WorkArea.Height),
			}
			boundsRect := domain.Rect{
				X: float64(prim.Bounds.X), Y: float64(prim.Bounds.Y),
				Width: float64(prim.Bounds.Width), Height: float64(prim.Bounds.Height),
			}
			pt := ComputeLiveBarAnchor(dock, float64(w), float64(h), waRect, boundsRect, runtime.GOOS)
			return &mygo.Point{X: int(pt.X), Y: int(pt.Y)}
		}
		startUICfg := a.Core.Config().UI
		if !a.opts.SmokeExit && startUICfg.LiveBarAnchorSet {
			wa := activeWorkAreaForPoint(int(startUICfg.LiveBarAnchorX), int(startUICfg.LiveBarAnchorY))
			cx, cy, _ := SnapLiveBarAnchorWithInset(startUICfg.LiveBarAnchorX, startUICfg.LiveBarAnchorY, float64(liveOpts.Width), float64(liveOpts.Height), wa, liveBarSnapEdgeInsetPx)
			liveOpts.Position = &mygo.Point{X: int(cx), Y: int(cy)}
		} else if pos := computePrimaryLiveBarPos(startUICfg.EffectiveLiveBarDock(), liveOpts.Width, liveOpts.Height); pos != nil {
			liveOpts.Position = pos
		}
		liveWin := mygo.NewWindow(liveOpts)
		applyWindowAppIcon(liveWin)
		a.registerProtectedWindow(liveWin, false)
		liveWin.SetVisibleOnAllWorkspaces(true)
		a.liveBarVisible.Store(!liveOpts.Hidden)

		var inputWin *mygo.Window
		var handleFileDrop func(paths []string, expandFromLiveBar bool)
		liveWin.OnFileDrop(func(e *mygo.FileDropEvent) {
			if e != nil && handleFileDrop != nil {
				handleFileDrop(e.Paths, true)
			}
		})
		setLiveBarPos := func(x, y int) {
			if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				return
			}
			a.lastProgrammaticMoveNs.Store(time.Now().UnixNano())
			liveWin.SetPosition(x, y)
		}
		a.LiveBar.DisableManualPointerDrag = isWaylandSession()
		a.LiveBar.OnGetCursorScreenPoint = func() mygo.Point {
			return mygo.Screen.CursorScreenPoint()
		}
		a.LiveBar.OnGetWindowPos = func() (int, int) {
			return liveWin.Position()
		}
		a.LiveBar.OnMoveWindow = func(x, y int) {
			if quitting.Load() || a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				return
			}
			a.cancelLiveBarGlide()
			lw, lh := liveWin.Size()
			if lw <= 0 || lh <= 0 {
				lw, lh = a.LiveBar.DesiredSize()
			}
			wa := activeWorkAreaForRect(x, y, lw, lh)
			cx, cy := float64(x), float64(y)
			maxX := wa.X + wa.Width - float64(lw)
			if maxX < wa.X {
				cx = wa.X
			} else {
				cx = math.Max(wa.X, math.Min(cx, maxX))
			}
			maxY := wa.Y + wa.Height - float64(lh)
			if maxY < wa.Y {
				cy = wa.Y
			} else {
				cy = math.Max(wa.Y, math.Min(cy, maxY))
			}
			setLiveBarPos(int(math.Round(cx)), int(math.Round(cy)))
		}
		a.LiveBar.OnCommitWindowDrag = func(x, y int) {
			if quitting.Load() || a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				return
			}
			a.cancelLiveBarGlide()
			lw, lh := liveWin.Size()
			if lw <= 0 || lh <= 0 {
				lw, lh = a.LiveBar.DesiredSize()
			}
			wa := activeWorkAreaForRect(x, y, lw, lh)
			cx, cy, edge := SnapLiveBarAnchorWithInset(float64(x), float64(y), float64(lw), float64(lh), wa, liveBarSnapEdgeInsetPx)
			curX, curY := liveWin.Position()
			if int(cx) != curX || int(cy) != curY {
				setLiveBarPos(int(cx), int(cy))
			}
			collapsed := a.LiveBar.CollapsedMini != nil && a.LiveBar.CollapsedMini.Peek()
			a.persistLiveBarState(cx, cy, edge, collapsed)
		}
		showLiveBar := func() {
			if a.islandHandoff.ShouldSkipLiveBarWindowOps() || a.circleAskVisible.Load() {
				return
			}
			liveWin.Show()
			a.liveBarVisible.Store(true)
			a.triggerTrayRefresh()
		}
		hideLiveBar := func() {
			liveWin.Hide()
			a.liveBarVisible.Store(false)
			a.triggerTrayRefresh()
		}
		positionIslandFlushWithLiveBar := func(iw, ih int) {
			if inputWin == nil {
				return
			}
			if iw <= 0 || ih <= 0 {
				iw, ih = a.QuickInput.DesiredSize()
			}
			fallbackWA := activeWorkAreaForPoint(0, 0)
			if cx, cy, ok := a.islandHandoff.AnchoredIslandPos(iw, ih, fallbackWA); ok {
				inputWin.SetPosition(cx, cy)
				return
			}
			lx, ly := liveWin.Position()
			lw, lh := liveWin.Size()
			if lw <= 0 || lh <= 0 {
				lw, lh = a.LiveBar.DesiredSize()
			}
			wa := activeWorkAreaForPoint(lx+lw/2, ly+lh/2)
			iw, ih = clampIslandSizeToWorkArea(iw, ih, wa)
			targetX := float64(lx) + float64(lw-iw)/2.0
			cx, cy, _ := SnapAnchorToWorkArea(targetX, float64(ly), float64(iw), float64(ih), wa)
			inputWin.SetPosition(int(cx), int(cy))
		}
		reclampLiveBarAndIsland := func() {
			a.cancelLiveBarGlide()
			refreshIslandAnchor := func(iw, ih int) {
				if centerX, anchorY, _, ok := a.islandHandoff.PeekAnchor(); ok {
					wa := activeWorkAreaForPoint(int(centerX), int(anchorY))
					a.islandHandoff.RecordAnchor(centerX, anchorY, wa)
					return
				}
				if inputWin != nil {
					ix, iy := inputWin.Position()
					wa := activeWorkAreaForPoint(ix+iw/2, iy+ih/2)
					a.islandHandoff.RecordAnchor(float64(ix)+float64(iw)/2.0, float64(iy), wa)
				}
			}
			if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				if inputWin != nil {
					iw, ih := a.QuickInput.DesiredSize()
					refreshIslandAnchor(iw, ih)
					positionIslandFlushWithLiveBar(iw, ih)
				}
				return
			}
			lx, ly := liveWin.Position()
			lw, lh := liveWin.Size()
			if lw <= 0 || lh <= 0 {
				lw, lh = a.LiveBar.DesiredSize()
			}
			wa := activeWorkAreaForPoint(lx+lw/2, ly+lh/2)
			cx, cy, _ := SnapLiveBarAnchorWithInset(float64(lx), float64(ly), float64(lw), float64(lh), wa, liveBarSnapEdgeInsetPx)
			if int(cx) != lx || int(cy) != ly {
				setLiveBarPos(int(cx), int(cy))
			}
			if a.islandHandoff.IsActive() && inputWin != nil {
				iw, ih := a.QuickInput.DesiredSize()
				a.islandHandoff.RecordAnchor(cx+float64(lw)/2.0, cy, wa)
				positionIslandFlushWithLiveBar(iw, ih)
			}
		}

		a.onLiveBarDockChangeFunc.Store(func(dock config.LiveBarDock) {
			mygo.RunOnMain(func() {
				a.cancelLiveBarGlide()
				if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
					w, h := a.LiveBar.DesiredSize()
					if pos := computePrimaryLiveBarPos(dock, w, h); pos != nil {
						wa := activeWorkAreaForPoint(pos.X+w/2, pos.Y+h/2)
						cx, cy, edge := SnapLiveBarAnchorWithInset(float64(pos.X), float64(pos.Y), float64(w), float64(h), wa, liveBarSnapEdgeInsetPx)
						a.islandHandoff.RecordAnchor(cx+float64(w)/2.0, cy, wa)
						if inputWin != nil {
							iw, ih := a.QuickInput.DesiredSize()
							positionIslandFlushWithLiveBar(iw, ih)
						}
						collapsed := a.LiveBar.CollapsedMini != nil && a.LiveBar.CollapsedMini.Peek()
						a.persistLiveBarState(cx, cy, edge, collapsed)
					}
					return
				}
				w, h := liveWin.Size()
				if w <= 0 || h <= 0 {
					w, h = a.LiveBar.DesiredSize()
				}
				if pos := computePrimaryLiveBarPos(dock, w, h); pos != nil {
					wa := activeWorkAreaForPoint(pos.X+w/2, pos.Y+h/2)
					cx, cy, edge := SnapLiveBarAnchorWithInset(float64(pos.X), float64(pos.Y), float64(w), float64(h), wa, liveBarSnapEdgeInsetPx)
					setLiveBarPos(int(cx), int(cy))
					collapsed := a.LiveBar.CollapsedMini != nil && a.LiveBar.CollapsedMini.Peek()
					a.persistLiveBarState(cx, cy, edge, collapsed)
					if a.islandHandoff.IsActive() && inputWin != nil {
						iw, ih := a.QuickInput.DesiredSize()
						positionIslandFlushWithLiveBar(iw, ih)
					}
				}
			})
		})
		startLiveBarGlide := func(fromX, fromY, toX, toY float64) {
			if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				return
			}
			a.cancelLiveBarGlide()
			reduceMotion := a.LiveBar.ReduceMotion != nil && a.LiveBar.ReduceMotion.Peek()
			glideGen := a.liveBarGlide.Start(fromX, fromY, toX, toY, 220*time.Millisecond, reduceMotion, time.Now())
			if glideGen == 0 {
				return
			}
			mySeq := a.liveBarGlideSeq.Add(1)
			x, y, active := a.liveBarGlide.Step(time.Now())
			setLiveBarPos(int(math.Round(x)), int(math.Round(y)))
			if a.islandHandoff.IsActive() && inputWin != nil {
				iw, ih := a.QuickInput.DesiredSize()
				positionIslandFlushWithLiveBar(iw, ih)
			}
			if !active {
				return
			}
			stopCh := make(chan struct{})
			a.liveBarGlideMu.Lock()
			a.liveBarGlideStop = stopCh
			a.liveBarGlideMu.Unlock()
			go func(seq uint64, ch chan struct{}) {
				ticker := time.NewTicker(16 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-ch:
						return
					case <-ticker.C:
						if quitting.Load() || a.liveBarGlideSeq.Load() != seq || a.islandHandoff.ShouldSkipLiveBarWindowOps() {
							return
						}
						doneCh := make(chan bool, 1)
						mygo.RunOnMain(func() {
							if quitting.Load() || a.liveBarGlideSeq.Load() != seq || a.islandHandoff.ShouldSkipLiveBarWindowOps() {
								doneCh <- true
								return
							}
							nx, ny, stillActive := a.liveBarGlide.Step(time.Now())
							setLiveBarPos(int(math.Round(nx)), int(math.Round(ny)))
							if a.islandHandoff.IsActive() && inputWin != nil {
								iw, ih := a.QuickInput.DesiredSize()
								positionIslandFlushWithLiveBar(iw, ih)
							}
							doneCh <- !stillActive
						})
						select {
						case <-ch:
							return
						case finished := <-doneCh:
							if finished {
								a.liveBarGlideMu.Lock()
								if a.liveBarGlideStop == ch {
									a.liveBarGlideStop = nil
								}
								a.liveBarGlideMu.Unlock()
								return
							}
						}
					}
				}
			}(mySeq, stopCh)
		}
		a.onVisualDodgeActionFunc.Store(func(displayID string, inset domain.Point, cmds []dsl.AnnotationCommand) {
			mygo.RunOnMain(func() {
				if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
					return
				}
				displays := mygo.Screen.Displays()
				if len(displays) == 0 {
					return
				}
				target := displays[0]
				matched := false
				for _, d := range displays {
					if d.Primary && !matched {
						target = d
					}
					if displayID != "" && canonicalDisplayID(runtime.GOOS, d.ID, d.Label) == displayID {
						target = d
						matched = true
						break
					}
				}
				origin := domain.Point{X: float64(target.Bounds.X), Y: float64(target.Bounds.Y)}
				acts := annotationVisualDodgeActions(origin, inset, cmds)
				if len(acts) == 0 {
					return
				}
				lx, ly := liveWin.Position()
				lw, lh := liveWin.Size()
				if lw <= 0 || lh <= 0 {
					lw, lh = a.LiveBar.DesiredSize()
				}
				panelRect := domain.Rect{X: float64(lx), Y: float64(ly), Width: float64(lw), Height: float64(lh)}
				waRect := domain.Rect{
					X: float64(target.WorkArea.X), Y: float64(target.WorkArea.Y),
					Width: float64(target.WorkArea.Width), Height: float64(target.WorkArea.Height),
				}
				if !waRect.Valid() {
					waRect = domain.Rect{
						X: float64(target.Bounds.X), Y: float64(target.Bounds.Y),
						Width: float64(target.Bounds.Width), Height: float64(target.Bounds.Height),
					}
				}
				if newPos, dodged := ComputeDodgePositionForActions(panelRect, acts, waRect, waRect); dodged {
					startLiveBarGlide(float64(lx), float64(ly), newPos.X, newPos.Y)
				}
			})
		})
		a.OverlayManager.SetOnBatchApplied(func(displayID string, inset domain.Point, cmds []dsl.AnnotationCommand) {
			if len(cmds) == 0 {
				return
			}
			if fn, ok := a.onVisualDodgeActionFunc.Load().(func(string, domain.Point, []dsl.AnnotationCommand)); ok && fn != nil {
				fn(displayID, inset, cmds)
			}
		})
		a.LiveBar.OnDesiredSize = func(w, h int) {
			if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				return
			}
			a.cancelLiveBarGlide()
			if w < liveBarMiniSize {
				w = liveBarMiniSize
			}
			if h < liveBarMiniSize {
				h = liveBarMiniSize
			}
			lx, ly := liveWin.Position()
			oldW, oldH := liveWin.Size()
			if oldW <= 0 {
				oldW = w
			}
			if oldH <= 0 {
				oldH = h
			}
			wa := activeWorkAreaForRect(lx, ly, oldW, oldH)
			targetX := float64(lx) + float64(oldW-w)/2.0
			cx, cy, edge := SnapLiveBarAnchorWithInset(targetX, float64(ly), float64(w), float64(h), wa, liveBarSnapEdgeInsetPx)
			liveWin.SetSize(w, h)
			setLiveBarPos(int(cx), int(cy))
			collapsed := a.LiveBar.CollapsedMini != nil && a.LiveBar.CollapsedMini.Peek()
			a.persistLiveBarState(cx, cy, edge, collapsed)
		}
		a.LiveBar.OnDesiredHeight = func(h int) {
			if a.islandHandoff.ShouldSkipLiveBarWindowOps() {
				return
			}
			w, _ := a.LiveBar.DesiredSize()
			if a.LiveBar.OnDesiredSize != nil {
				a.LiveBar.OnDesiredSize(w, h)
				return
			}
			if h < liveBarCompactHeight {
				h = liveBarCompactHeight
			}
			liveWin.SetSize(w, h)
		}
		liveWin.OnMove(func() {
			if quitting.Load() || a.islandHandoff.ShouldSkipLiveBarWindowOps() || a.LiveBar.IsManualDragging() {
				return
			}
			lastProg := a.lastProgrammaticMoveNs.Load()
			if lastProg != 0 && time.Now().UnixNano()-lastProg < int64(150*time.Millisecond) {
				return
			}
			a.cancelLiveBarGlide()
			lx, ly := liveWin.Position()
			lw, lh := liveWin.Size()
			if lw <= 0 || lh <= 0 {
				lw, lh = a.LiveBar.DesiredSize()
			}
			wa := activeWorkAreaForRect(lx, ly, lw, lh)
			cx, cy, edge := SnapLiveBarAnchorWithInset(float64(lx), float64(ly), float64(lw), float64(lh), wa, liveBarSnapEdgeInsetPx)
			collapsed := a.LiveBar.CollapsedMini != nil && a.LiveBar.CollapsedMini.Peek()
			a.persistLiveBarState(cx, cy, edge, collapsed)
		})
		a.LiveBar.OnHide = hideLiveBar
		a.LiveBar.OnQuit = func() {
			mygo.App.Quit()
		}
		liveWin.OnShow(func() {
			a.liveBarVisible.Store(true)
			a.triggerTrayRefresh()
		})
		liveWin.OnBlur(func() {
			if a.barDodging.Load() {
				return
			}
			a.LiveBar.CancelActiveDrag()
			ignoreBlur := a.islandHandoff.ShouldIgnoreLiveBarBlur()
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				a.handleLiveBarBlur(ignoreBlur)
			})
		})
		liveWin.OnHide(func() {
			if a.barDodging.Load() {
				return
			}
			a.LiveBar.CancelActiveDrag()
			a.cancelLiveBarGlide()
			ignoreHide := a.islandHandoff.ShouldIgnoreLiveBarBlur() || a.circleAskVisible.Load()
			if !ignoreHide {
				a.liveBarVisible.Store(false)
				a.triggerTrayRefresh()
			}
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				a.handleLiveBarBlur(ignoreHide)
			})
		})

		// 2. Compact pixel-flush focusable IslandSheet window (QuickInput + Streaming Reply + 8-row QuickSettings).
		inputWin = mygo.NewWindow(IslandSheetWindowOptions(a.QuickInput))
		// Keep frameless HUD sheet free of any injected app menu bar on Linux/Windows while
		// preserving the application menu & shortcuts on standard titled windows (Issue #47).
		if runtime.GOOS != "darwin" {
			inputWin.SetMenu(mygo.NewMenu(nil))
		}
		applyWindowAppIcon(inputWin)
		a.registerProtectedWindow(inputWin, false)
		inputWin.OnFileDrop(func(e *mygo.FileDropEvent) {
			if e != nil && handleFileDrop != nil {
				handleFileDrop(e.Paths, false)
			}
		})
		closeIslandSheetWithMode := func(hideBar bool) {
			wasActive := a.islandHandoff.IsActive()
			a.islandHandoff.BeginClose()
			centerX, anchorY, anchorWA, hasAnchor := a.islandHandoff.TakeAnchor()
			a.cancelQuickInputPTT()
			inputWin.Hide()
			if hideBar {
				a.liveBarVisible.Store(false)
				a.triggerTrayRefresh()
			} else if wasActive && !quitting.Load() {
				lw, lh := a.LiveBar.DesiredSize()
				if lw < liveBarMiniSize {
					lw = liveBarMiniSize
				}
				if lh < liveBarMiniSize {
					lh = liveBarMiniSize
				}
				liveWin.SetSize(lw, lh)
				if hasAnchor {
					wa := anchorWA
					if !wa.Valid() {
						wa = activeWorkAreaForPoint(int(centerX), int(anchorY))
					}
					targetX := centerX - float64(lw)/2.0
					cx, cy, _ := SnapLiveBarAnchorWithInset(targetX, anchorY, float64(lw), float64(lh), wa, liveBarSnapEdgeInsetPx)
					setLiveBarPos(int(cx), int(cy))
				}
				liveWin.ShowInactive()
				a.liveBarVisible.Store(true)
				a.triggerTrayRefresh()
			}
			a.islandHandoff.FinishClose()
		}
		closeIslandSheet := func() {
			closeIslandSheetWithMode(false)
		}
		openIslandSheetWithOptions := func(initialMode IslandSheetMode, clearTransient bool) {
			a.islandOpenGen.Add(1)
			a.cancelIslandDoneTimer()
			wasActive := a.islandHandoff.IsActive()
			if !wasActive {
				a.cancelLiveBarGlide()
				lx, ly := liveWin.Position()
				lw, lh := liveWin.Size()
				if lw <= 0 || lh <= 0 {
					lw, lh = a.LiveBar.DesiredSize()
				}
				wa := activeWorkAreaForPoint(lx+lw/2, ly+lh/2)
				a.islandHandoff.RecordAnchor(float64(lx)+float64(lw)/2.0, float64(ly), wa)
			}
			a.islandHandoff.BeginOpen()
			a.LiveBar.CancelActiveDrag()
			if !wasActive {
				liveWin.Hide()
			}
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if clearTransient {
					if a.QuickInput.ErrorText != nil {
						a.QuickInput.ErrorText.Set("")
					}
					if a.QuickInput.StatusHint != nil {
						a.QuickInput.StatusHint.Set("")
					}
					if a.QuickInput.AINotConnected != nil {
						a.QuickInput.AINotConnected.Set(false)
					}
				}
				if a.QuickInput.Mode != nil {
					a.QuickInput.Mode.Set(initialMode)
				}
				if initialMode == IslandModeSettings && a.QuickInput.QuickSettings != nil && a.QuickInput.QuickSettings.Page != nil {
					a.QuickInput.QuickSettings.Page.Set(QSRoot)
				}
				if initialMode == IslandModePrompt {
					a.QuickInput.FocusInput()
				}
			})
			if initialMode == IslandModeSettings {
				a.triggerQuickSettingsSync()
			}
			iw, ih := a.QuickInput.DesiredSizePeek()
			var wa domain.Rect
			if cx, ay, anchorWA, ok := a.islandHandoff.PeekAnchor(); ok && anchorWA.Valid() {
				wa = anchorWA
			} else if ok {
				wa = activeWorkAreaForPoint(int(cx), int(ay))
			} else {
				wa = activeWorkAreaForPoint(0, 0)
			}
			iw, ih = clampIslandSizeToWorkArea(iw, ih, wa)
			inputWin.SetSize(iw, ih)
			positionIslandFlushWithLiveBar(iw, ih)
			inputWin.SetTitle(copyFor(a.QuickInput.Lang.Peek()).InputTitle)
			inputWin.Show()
			inputWin.Focus()
			a.liveBarVisible.Store(true)
			a.islandHandoff.FinishOpen()
			if !wasActive {
				a.triggerTrayRefresh()
			}
		}
		openIslandSheet := func(initialMode IslandSheetMode) {
			openIslandSheetWithOptions(initialMode, true)
		}
		handleFileDrop = func(paths []string, expandFromLiveBar bool) {
			if len(paths) == 0 || quitting.Load() || a.QuickInput == nil {
				return
			}
			existingCount, existingBytes := a.QuickInput.DroppedAttachmentsUsage()
			go func(rawPaths []string, baseCount, baseBytes int, expand bool) {
				staged, rejects := StageDroppedFilePaths(rawPaths, baseCount, baseBytes)
				if len(staged) == 0 && len(rejects) == 0 {
					return
				}
				if a.Dispatcher != nil {
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput == nil {
							return
						}
						addedCount := 0
						allRejects := slices.Clone(rejects)
						if len(staged) > 0 {
							excess := a.QuickInput.AppendDroppedAttachments(staged)
							addedCount = len(staged) - len(excess)
							if addedCount < 0 {
								addedCount = 0
							}
							allRejects = append(allRejects, excess...)
						}
						lang := a.currentLangSnapshot()
						if a.QuickInput.Lang != nil {
							lang = a.QuickInput.Lang.Get()
						}
						var hints []string
						if addedCount > 0 {
							hints = append(hints, fmt.Sprintf(v092Label(lang, "file_drop_staged_fmt"), addedCount))
						}
						if len(allRejects) > 0 {
							hints = append(hints, fmt.Sprintf(v092Label(lang, "file_drop_rejected_fmt"), len(allRejects), strings.Join(allRejects, "; ")))
						}
						if a.QuickInput.StatusHint != nil && len(hints) > 0 {
							a.QuickInput.StatusHint.Set(strings.Join(hints, " "))
						}
						if HasUnconfirmedSensitive(a.QuickInput.DroppedAttachmentsSnapshot()) && a.QuickInput.ErrorText != nil {
							a.QuickInput.ErrorText.Set(v092Label(lang, "file_drop_sensitive_block"))
						}
					})
				}
				if expand {
					mygo.RunOnMain(func() {
						if !quitting.Load() {
							openIslandSheetWithOptions(IslandModePrompt, false)
						}
					})
				}
			}(slices.Clone(paths), existingCount, existingBytes, expandFromLiveBar)
		}
		a.QuickInput.OnDropPaths = func(paths []string) {
			handleFileDrop(paths, false)
		}
		a.QuickInput.OnConfirmAttachment = func(id string) {
			a.QuickInput.ConfirmDroppedAttachmentRisk(id)
		}
		a.QuickInput.OnRemoveAttachment = func(id string) {
			a.QuickInput.RemoveDroppedAttachment(id)
		}
		a.QuickInput.OnDesiredSize = func(w, h int) {
			var wa domain.Rect
			if cx, ay, anchorWA, ok := a.islandHandoff.PeekAnchor(); ok && anchorWA.Valid() {
				wa = anchorWA
			} else if ok {
				wa = activeWorkAreaForPoint(int(cx), int(ay))
			} else {
				lx, ly := liveWin.Position()
				lw, lh := liveWin.Size()
				wa = activeWorkAreaForPoint(lx+lw/2, ly+lh/2)
			}
			w, h = clampIslandSizeToWorkArea(w, h, wa)
			inputWin.SetSize(w, h)
			if a.islandHandoff.IsActive() {
				positionIslandFlushWithLiveBar(w, h)
			}
		}
		inputWin.OnFocus(func() {
			a.cancelIslandDoneTimer()
		})
		inputWin.OnBlur(func() {
			if a.islandHandoff.ShouldIgnoreInputBlur(quitting.Load()) || a.shouldKeepIslandOpenOnBlur() {
				return
			}
			closeIslandSheet()
		})
		a.onCollapseIslandSheetFunc.Store(func() {
			myOpenGen := a.islandOpenGen.Load()
			mygo.RunOnMain(func() {
				if quitting.Load() || !a.islandHandoff.IsActive() || a.islandOpenGen.Load() != myOpenGen {
					return
				}
				if a.isExecTaskActiveOrSubmitting() || a.turnBusy.Load() || a.islandBusy.Load() {
					return
				}
				if a.QuickInput != nil {
					if a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Peek()) != "" {
						return
					}
					if a.QuickInput.Listening != nil && a.QuickInput.Listening.Peek() {
						return
					}
					if a.QuickInput.ErrorText != nil && strings.TrimSpace(a.QuickInput.ErrorText.Peek()) != "" {
						return
					}
					if a.QuickInput.Mode != nil && a.QuickInput.Mode.Peek() == IslandModeSettings {
						return
					}
				}
				closeIslandSheet()
			})
		})
		a.onBarDodgeClickFunc.Store(func(tx, ty float64) {
			mygo.RunOnMain(func() {
				if quitting.Load() {
					return
				}
				var win *mygo.Window
				if a.islandHandoff.IsActive() && inputWin != nil {
					win = inputWin
				} else if a.liveBarVisible.Load() && liveWin != nil {
					win = liveWin
				}
				if win == nil {
					return
				}
				wx, wy := win.Position()
				ww, wh := win.Size()
				if !ShouldDodgeBarForPoint(tx, ty, wx, wy, ww, wh, BarClickDodgeMarginPx) {
					return
				}
				a.barDodgeMu.Lock()
				a.barDodgeGen++
				myGen := a.barDodgeGen
				prev := a.barDodgeTimer
				a.barDodgeMu.Unlock()
				if prev != nil {
					prev.Stop()
				}
				a.barDodging.Store(true)
				win.Hide()
				var tm *time.Timer
				tm = time.AfterFunc(BarClickDodgeDuration, func() {
					mygo.RunOnMain(func() {
						a.barDodgeMu.Lock()
						if a.barDodgeGen != myGen {
							a.barDodgeMu.Unlock()
							return
						}
						a.barDodgeTimer = nil
						a.barDodgeMu.Unlock()
						a.barDodging.Store(false)
						if quitting.Load() {
							return
						}
						if win == inputWin && a.islandHandoff.IsActive() {
							win.ShowInactive()
						} else if win == liveWin && !a.islandHandoff.IsActive() && a.liveBarVisible.Load() {
							win.ShowInactive()
						}
					})
				})
				a.barDodgeMu.Lock()
				if a.barDodgeGen == myGen {
					a.barDodgeTimer = tm
				} else {
					tm.Stop()
				}
				a.barDodgeMu.Unlock()
			})
		})
		inputWin.OnHide(func() {
			a.handleInputHide()
		})
		inputWin.OnClose(func(e *mygo.CloseEvent) {
			if quitting.Load() {
				a.islandHandoff.active.Store(false)
				a.cancelQuickInputPTT()
				return
			}
			e.PreventDefault()
			if a.islandHandoff.IsActive() {
				closeIslandSheet()
				return
			}
			a.islandHandoff.active.Store(false)
			a.cancelQuickInputPTT()
			inputWin.Hide()
		})

		// 3. Settings window (Password(true) key inputs + explicit SetContentProtection(true) + draft clear on close; Pi P1-5, P2-5).
		// Anchor cleanly below the always-on-top LiveBar on compact laptop displays (e.g. 1280x800) so LiveBar never overlaps Settings.
		settingsOpts := SettingsWindowOptions(a.Settings)
		if initDisplays := mygo.Screen.Displays(); len(initDisplays) > 0 {
			prim := initDisplays[0]
			for _, d := range initDisplays {
				if d.Primary {
					prim = d
					break
				}
			}
			wa := selectOverlayBounds(prim)
			topClearance := wa.Y + 96
			availH := (wa.Y + wa.Height) - topClearance - 16
			if availH >= 420 && settingsOpts.Height > availH {
				settingsOpts.Height = availH
			}
			sx := wa.X + (wa.Width-settingsOpts.Width)/2
			if sx < wa.X+12 {
				sx = wa.X + 12
			}
			sy := wa.Y + (wa.Height-settingsOpts.Height)/2
			if sy < topClearance {
				sy = topClearance
			}
			settingsOpts.Position = &mygo.Point{X: sx, Y: sy}
		}
		settingsWin := mygo.NewWindow(settingsOpts)
		applyWindowAppIcon(settingsWin)
		a.registerProtectedWindow(settingsWin, false)
		settingsWin.OnHide(func() {
			a.settingsVisible.Store(false)
			if a.Core != nil {
				a.Core.AbortMicIfOwnedBy(PTTSourceSettings)
			}
			if a.Settings != nil {
				if a.Settings.V041 != nil {
					lang := LangEN
					if a.Settings.Lang != nil {
						lang = a.Settings.Lang.Get()
					}
					a.Settings.V041.CancelShortcutTest(lang)
					a.Settings.V041.CancelPendingUpdateCheck()
				}
				if a.Settings.DataClear != nil {
					a.Settings.DataClear.ResetConfirmation()
				}
				if a.Settings.LocalLLM != nil {
					a.Settings.LocalLLM.StopPolling()
				}
				if a.Settings.LocalSTT != nil {
					a.Settings.LocalSTT.StopPolling()
				}
				a.Settings.ClearDraft()
			}
		})
		settingsWin.OnClose(func(e *mygo.CloseEvent) {
			a.settingsVisible.Store(false)
			if a.Core != nil {
				a.Core.AbortMicIfOwnedBy(PTTSourceSettings)
			}
			if a.Settings != nil {
				if a.Settings.V041 != nil {
					lang := LangEN
					if a.Settings.Lang != nil {
						lang = a.Settings.Lang.Get()
					}
					a.Settings.V041.CancelShortcutTest(lang)
					a.Settings.V041.CancelPendingUpdateCheck()
				}
				if a.Settings.DataClear != nil {
					a.Settings.DataClear.ResetConfirmation()
				}
				if a.Settings.LocalLLM != nil {
					a.Settings.LocalLLM.StopPolling()
				}
				if a.Settings.LocalSTT != nil {
					a.Settings.LocalSTT.StopPolling()
				}
				a.Settings.ClearDraft()
			}
			if quitting.Load() {
				return
			}
			e.PreventDefault()
			settingsWin.Hide()
		})

		// 4. Onboarding wizard window with explicit SetContentProtection(true) (Pi P1-5).
		// Anchor cleanly below LiveBar on compact displays (1280x800) so LiveBar never covers the title bar.
		onbOpts := OnboardingWindowOptions(a.Onboarding)
		if initDisplays := mygo.Screen.Displays(); len(initDisplays) > 0 {
			prim := initDisplays[0]
			for _, d := range initDisplays {
				if d.Primary {
					prim = d
					break
				}
			}
			wa := selectOverlayBounds(prim)
			topClearance := wa.Y + 96
			ox := wa.X + (wa.Width-onbOpts.Width)/2
			if ox < wa.X+12 {
				ox = wa.X + 12
			}
			oy := wa.Y + (wa.Height-onbOpts.Height)/2
			if oy < topClearance {
				oy = topClearance
			}
			onbOpts.Position = &mygo.Point{X: ox, Y: oy}
		}
		onbWin := mygo.NewWindow(onbOpts)
		applyWindowAppIcon(onbWin)
		a.registerProtectedWindow(onbWin, false)
		onbWin.OnHide(func() {
			a.onboardingVisible.Store(false)
		})
		onbWin.OnClose(func(e *mygo.CloseEvent) {
			a.onboardingVisible.Store(false)
			if quitting.Load() {
				return
			}
			e.PreventDefault()
			onbWin.Hide()
		})

		// 4b. Built-in 100% Native GPU Replay timeline window (capture-side exclusion + optional stealth).
		replayWin := NewReplayWindow(a.Replay)
		a.registerProtectedWindow(replayWin, false)
		closeReplay := func() {
			a.replayVisible.Store(false)
			a.replayLoadGen.Add(1) // Invalidate any in-flight async Replay load (Codex P2-07).
			a.Core.SetReplayVisible(false)
			a.OverlayManager.ClearAll(a.Epochs.Current())
			replayWin.Hide()
		}
		replayWin.OnHide(func() {
			a.replayVisible.Store(false)
		})
		replayWin.OnClose(func(e *mygo.CloseEvent) {
			if quitting.Load() {
				return
			}
			e.PreventDefault()
			closeReplay()
		})
		a.Replay.OnClose = closeReplay

		// 4c. Interactive offline visual Sandbox Preview window (Audit P0-6).
		sandboxWin := mygo.NewWindow(SandboxWindowOptions(a.SandboxPreview))
		applyWindowAppIcon(sandboxWin)
		a.registerProtectedWindow(sandboxWin, false)
		sandboxWin.OnHide(func() {
			a.sandboxVisible.Store(false)
		})
		sandboxWin.OnClose(func(e *mygo.CloseEvent) {
			a.sandboxVisible.Store(false)
			if quitting.Load() {
				return
			}
			e.PreventDefault()
			sandboxWin.Hide()
		})
		a.SandboxPreview.OnClose = func() {
			a.sandboxVisible.Store(false)
			sandboxWin.Hide()
		}

		// 4d. Full-screen transparent Circle-to-Ask red-ink annotation window (v0.10.2).
		if a.CircleAsk == nil {
			a.CircleAsk = NewCircleAskState(a.LiveBar.Lang)
		}
		circleAskInitBounds := mygo.Rectangle{X: 0, Y: 0, Width: 1280, Height: 720}
		circleAskInitID := ""
		if displays := mygo.Screen.Displays(); len(displays) > 0 {
			target := displays[0]
			for _, d := range displays {
				if d.Primary {
					target = d
					break
				}
			}
			circleAskInitBounds = target.Bounds
			circleAskInitID = displayIDString(target)
		}
		circleAskWin := mygo.NewWindow(CircleAskWindowOptions(a.CircleAsk, circleAskInitID, circleAskInitBounds))
		restoreLiveBarAfterCircleCancel := func() {
			wasShown := a.circleAskHadLiveBar.Swap(false)
			a.circleAskVisible.Store(false)
			if quitting.Load() || liveWin == nil {
				return
			}
			if !a.islandHandoff.IsActive() && (wasShown || a.liveBarVisible.Load()) {
				a.liveBarVisible.Store(true)
				liveWin.ShowInactive()
			}
		}
		a.hideCircleAskIfGen.Store(func(gen uint64) {
			mygo.RunOnMain(func() {
				if quitting.Load() || circleAskWin == nil {
					return
				}
				if a.CircleAsk != nil && a.CircleAsk.CurrentGen() != gen {
					return
				}
				if a.CircleAsk != nil {
					a.CircleAsk.ResetSignalsIfGen(gen)
				}
				circleAskWin.Hide()
				restoreLiveBarAfterCircleCancel()
			})
		})
		a.registerProtectedWindow(circleAskWin, true)
		circleAskWin.SetVisibleOnAllWorkspaces(true)
		circleAskWin.OnClose(func(e *mygo.CloseEvent) {
			if quitting.Load() {
				return
			}
			e.PreventDefault()
			a.CircleAsk.Reset()
			a.clearPendingCircleAsk()
			circleAskWin.Hide()
			restoreLiveBarAfterCircleCancel()
		})
		a.CircleAsk.OnComplete = func(ann domain.RedInkAnnotation) {
			if err := ann.Validate(); err != nil {
				a.CircleAsk.Reset()
				a.clearPendingCircleAsk()
				circleAskWin.Hide()
				restoreLiveBarAfterCircleCancel()
				return
			}
			a.circleAskMu.Lock()
			cleanObs := a.activeCircleObs
			dispID := a.activeCircleDispID
			capAt := a.activeCircleAt
			a.activeCircleObs = nil
			a.activeCircleDispID = ""
			a.activeCircleAt = time.Time{}
			a.circleAskMu.Unlock()
			if cleanObs != nil && dispID != "" && ann.DisplayID != "" && ann.DisplayID != dispID {
				a.clearPendingCircleAsk()
				circleAskWin.Hide()
				restoreLiveBarAfterCircleCancel()
				return
			}
			if dispID == "" {
				dispID = ann.DisplayID
			}
			var obsCopy *domain.ObservationSnapshot
			if cleanObs != nil {
				cp := cloneObservationSnapshot(*cleanObs)
				obsCopy = &cp
			}
			a.setPendingCircleAsk(&PendingCircleAsk{
				Annotation: ann.Clone(),
				CleanObs:   obsCopy,
				DisplayID:  dispID,
				CapturedAt: capAt,
			})
			wasShown := a.circleAskHadLiveBar.Swap(false)
			a.circleAskVisible.Store(false)
			if wasShown {
				a.liveBarVisible.Store(true)
			}
			circleAskWin.Hide()
			openIslandSheetWithOptions(IslandModePrompt, false)
		}
		a.CircleAsk.OnCancel = func() {
			a.clearPendingCircleAsk()
			circleAskWin.Hide()
			restoreLiveBarAfterCircleCancel()
		}
		triggerCircleAsk := func() {
			if quitting.Load() || a.opts.SmokeExit {
				return
			}
			// Hide QuickInput before capturing so the clean snapshot never includes Dive's prompt sheet.
			if a.islandHandoff.IsActive() {
				closeIslandSheet()
			}
			go func() {
				capCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
				defer cancel()

				type circleTarget struct {
					dispID string
					bounds mygo.Rectangle
				}
				pickCh := make(chan circleTarget, 1)
				mygo.RunOnMain(func() {
					if quitting.Load() {
						pickCh <- circleTarget{}
						return
					}
					displays := mygo.Screen.Displays()
					bounds := mygo.Rectangle{X: 0, Y: 0, Width: 1280, Height: 720}
					dispID := ""
					if len(displays) > 0 {
						target := displays[0]
						cursor := mygo.Screen.CursorScreenPoint()
						foundCursor := false
						for _, d := range displays {
							if d.Primary && !foundCursor {
								target = d
							}
							if cursor.X >= d.Bounds.X && cursor.X < d.Bounds.X+d.Bounds.Width &&
								cursor.Y >= d.Bounds.Y && cursor.Y < d.Bounds.Y+d.Bounds.Height {
								target = d
								foundCursor = true
							}
						}
						bounds = target.Bounds
						dispID = displayIDString(target)
					}
					pickCh <- circleTarget{dispID: dispID, bounds: bounds}
				})
				var pick circleTarget
				select {
				case pick = <-pickCh:
				case <-capCtx.Done():
					return
				}
				if quitting.Load() || pick.bounds.Width <= 0 || pick.bounds.Height <= 0 {
					return
				}

				if !a.isExecModeActive() && !a.aiNotConnected() && a.Core != nil {
					if _, active := a.Core.ActivePolicy(); !active {
						cfg := a.Core.Config()
						var startErr error
						if cfg.Provider.Active != config.ProviderMock {
							if cfg.Share.DefaultShareMode == domain.SharePinnedDisplay && len(cfg.Share.AuthorizedDisplayIDs) == 0 {
								pinID := strings.TrimSpace(pick.dispID)
								defID, obsDisplays := a.Core.resolveDefaultObserverDisplayID(capCtx)
								if pinID == "" {
									pinID = defID
								} else if len(obsDisplays) == 1 && defID != "" &&
									!slices.ContainsFunc(obsDisplays, func(d domain.DisplayInfo) bool {
										return strings.TrimSpace(d.ID) == pinID
									}) {
									pinID = defID
								}
								if pinID == "" {
									pinID = a.resolveDefaultPinnedDisplayID(capCtx)
								}
								if pinID != "" {
									cfg.Share.AuthorizedDisplayIDs = []string{pinID}
									_ = a.Core.ApplyEphemeralConfig(cfg)
								}
							}
							startErr = a.Core.StartLiveSession(capCtx)
						} else {
							startErr = a.StartSandbox(capCtx, tutor.SandboxFlyerAnnotateID)
						}
						if startErr != nil {
							a.clearPendingCircleAsk()
							return
						}
					}
				}

				var cleanObs *domain.ObservationSnapshot
				var capAt time.Time
				resolvedDispID := pick.dispID
				if a.Core != nil {
					obs, err := a.Core.CaptureCleanObservationForDisplay(capCtx, pick.dispID)
					if err != nil {
						isPrivacyBlock := errors.Is(err, privacy.ErrCaptureBlockedSensitive) ||
							errors.Is(err, privacy.ErrSelfPollutedCapture) ||
							errors.Is(err, privacy.ErrExclusionFailed)
						key := "capture_unavailable"
						if isPrivacyBlock {
							key = "privacy_blocked"
						} else if a.Logger != nil {
							a.Logger.Warn("circle_ask pre-capture failed", "disp_id", pick.dispID, "err", err)
						}
						msg := circleAskLabel(a.currentLangSnapshot(), key)
						if a.Dispatcher != nil {
							if a.QuickInput != nil {
								a.Dispatcher.Post(WindowRoleQuickInput, func() {
									if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
										a.QuickInput.StatusHint.Set(msg)
									}
								})
							}
							if a.LiveBar != nil {
								a.Dispatcher.Post(WindowRoleLiveBar, func() {
									if a.LiveBar != nil {
										a.LiveBar.SetTranscript(msg)
									}
								})
							}
						}
						a.clearPendingCircleAsk()
						return
					}
					if len(obs.Layout.Tiles) == 1 && strings.TrimSpace(obs.Layout.Tiles[0].DisplayID) != "" {
						resolvedDispID = strings.TrimSpace(obs.Layout.Tiles[0].DisplayID)
					}
					cp := cloneObservationSnapshot(obs)
					cleanObs = &cp
					capAt = time.Now()
				}
				mygo.RunOnMain(func() {
					if quitting.Load() || circleAskWin == nil {
						return
					}
					wasShown := a.liveBarVisible.Load() || (liveWin != nil && liveWin.IsVisible())
					a.circleAskHadLiveBar.Store(wasShown)
					a.circleAskVisible.Store(true)
					if liveWin != nil {
						a.cancelLiveBarGlide()
						if a.LiveBar != nil {
							a.LiveBar.CancelActiveDrag()
						}
						liveWin.Hide()
					}
					a.circleAskMu.Lock()
					a.activeCircleObs = cleanObs
					a.activeCircleDispID = resolvedDispID
					a.activeCircleAt = capAt
					a.circleAskMu.Unlock()
					adj := adjustOverlayBoundsForOS(runtime.GOOS, pick.bounds)
					circleAskWin.SetPosition(adj.X, adj.Y)
					circleAskWin.SetSize(adj.Width, adj.Height)
					circleAskWin.Show()
					circleAskWin.Focus()
					wx, wy := circleAskWin.Position()
					offX := float64(wx - pick.bounds.X)
					offY := float64(wy - pick.bounds.Y)
					if offX < 0 || offX > float64(pick.bounds.Width)*0.25 {
						offX = 0
					}
					if offY < 0 || offY > float64(pick.bounds.Height)*0.25 {
						offY = 0
					}
					a.CircleAsk.BeginDisplayWithOffset(resolvedDispID, float64(pick.bounds.Width), float64(pick.bounds.Height), offX, offY)
				})
			}()
		}
		a.LiveBar.OnCircleAsk = triggerCircleAsk
		a.QuickInput.OnCircleAsk = triggerCircleAsk
		a.QuickInput.OnClearCircleAsk = a.clearPendingCircleAsk

		// 4e. Lazy/reusable ResultCard, DoneToast & CopilotNotes windows registered in dynamic content-protection registry.
		var (
			auxWinMu        sync.Mutex
			resultCardWin   *mygo.Window
			doneToastWin    *mygo.Window
			copilotNotesWin *mygo.Window
			copilotThemeSig = mygoui.NewSignal(NormalizeThemeMode(a.Core.Config().UI.Theme))
			copilotLangSig  = mygoui.NewSignal(a.currentLangSnapshot())
		)
		a.onCopilotThemeChangeFunc.Store(func(mode ThemeMode) {
			if ctx := a.copilotNotesCtx.Load(); ctx != nil {
				ctx.Post(func() {
					copilotThemeSig.Set(mode)
				})
			}
		})
		ensureResultCardWin := func() *mygo.Window {
			auxWinMu.Lock()
			if resultCardWin != nil {
				w := resultCardWin
				auxWinMu.Unlock()
				return w
			}
			auxWinMu.Unlock()
			cursor := mygo.Screen.CursorScreenPoint()
			wa := activeWorkAreaForPoint(cursor.X, cursor.Y)
			bounds := ComputeResultCardBounds(wa, ResultCardDefaultWidth, ResultCardDefaultHeight)
			opts := ResultCardWindowOptions(bounds)
			opts.Hidden = true
			opts.Content = mygoui.View(func() { renderResultCardView(a.ResultCard) })
			w := mygo.NewWindow(opts)
			applyWindowAppIcon(w)
			a.registerProtectedWindow(w, false)
			w.SetVisibleOnAllWorkspaces(true)
			w.OnClose(func(e *mygo.CloseEvent) {
				if quitting.Load() {
					return
				}
				e.PreventDefault()
				if a.ResultCard != nil {
					a.ResultCard.Hide()
				}
				w.Hide()
			})
			auxWinMu.Lock()
			resultCardWin = w
			auxWinMu.Unlock()
			return w
		}
		ensureDoneToastWin := func() *mygo.Window {
			auxWinMu.Lock()
			if doneToastWin != nil {
				w := doneToastWin
				auxWinMu.Unlock()
				return w
			}
			auxWinMu.Unlock()
			cursor := mygo.Screen.CursorScreenPoint()
			wa := activeWorkAreaForPoint(cursor.X, cursor.Y)
			bounds := ComputeDoneToastBounds(wa, DoneToastDefaultWidth, DoneToastDefaultHeight)
			opts := DoneToastWindowOptions(bounds)
			opts.Hidden = true
			opts.Content = mygoui.View(func() { renderDoneToastView(a.DoneToast) })
			w := mygo.NewWindow(opts)
			applyWindowAppIcon(w)
			a.registerProtectedWindow(w, false)
			w.SetVisibleOnAllWorkspaces(true)
			w.OnClose(func(e *mygo.CloseEvent) {
				if quitting.Load() {
					return
				}
				e.PreventDefault()
				w.Hide()
			})
			auxWinMu.Lock()
			doneToastWin = w
			auxWinMu.Unlock()
			return w
		}
		ensureCopilotNotesWin := func() *mygo.Window {
			auxWinMu.Lock()
			if copilotNotesWin != nil {
				w := copilotNotesWin
				auxWinMu.Unlock()
				return w
			}
			auxWinMu.Unlock()
			opts := mygo.WindowOptions{
				Title:         v092Label(a.currentLangSnapshot(), "copilot_window_title"),
				Width:         560,
				Height:        680,
				MinWidth:      440,
				MinHeight:     420,
				Hidden:        true,
				DisableResize: false,
				Vibrancy:      mygo.VibrancyNone,
				CornerRadius:  0,
				Content: mygoui.View(func() {
					ctx := mygoui.Current()
					a.copilotNotesCtx.Store(ctx)
					applyGlacierTheme(ctx, copilotThemeSig.Peek(), false)
					mygoui.Watch(copilotThemeSig.Get, func(next, _ ThemeMode) {
						applyGlacierTheme(ctx, next, false)
					})
					mygoui.ScrollView().Style(ccContentScroll).Children(func() {
						mygoui.Column().Style(ccContentInner).Children(func() {
							mygoui.Dynamic(func() {
								curLang := copilotLangSig.Get()
								cbs := CopilotNotesCallbacks{
									OnToggleStart: func() {
										if a.CopilotNotes != nil {
											a.CopilotNotes.Start()
											a.syncCopilotNotesUI()
											if !a.opts.SmokeExit && a.Core != nil {
												go func() {
													if err := a.Core.StartHandsFreeAtomic(); err != nil && a.Logger != nil {
														a.Logger.Debug("copilot notes hands-free start skipped", "err", err)
													}
												}()
											}
										}
									},
									OnTogglePause: func() {
										if a.CopilotNotes == nil {
											return
										}
										if a.CopilotNotes.Snapshot().Paused {
											a.CopilotNotes.Resume()
											if !a.opts.SmokeExit && a.Core != nil {
												go func() {
													if err := a.Core.StartHandsFreeAtomic(); err != nil && a.Logger != nil {
														a.Logger.Debug("copilot notes hands-free resume skipped", "err", err)
													}
												}()
											}
										} else {
											a.CopilotNotes.Pause()
											if !a.opts.SmokeExit && a.Core != nil {
												a.Core.StopListening(PTTSourceHandsFree)
											}
										}
										a.syncCopilotNotesUI()
									},
									OnSummarizeNow: func() {
										if a.CopilotNotes == nil {
											return
										}
										go func() {
											sCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
											defer cancel()
											_, err := a.CopilotNotes.RequestSummary(sCtx)
											a.syncCopilotNotesUI()
											if c := a.copilotNotesCtx.Load(); c != nil && a.CopilotNotesUI != nil {
												c.Post(func() {
													if err != nil {
														a.CopilotNotesUI.StatusIsError.Set(true)
														a.CopilotNotesUI.StatusMessage.Set(err.Error())
														return
													}
													a.CopilotNotesUI.StatusIsError.Set(false)
													a.CopilotNotesUI.StatusMessage.Set("")
												})
											}
										}()
									},
									OnSaveNote: func() {
										if a.CopilotNotes == nil {
											return
										}
										go func() {
											_, err := a.CopilotNotes.SaveNote(v0120Text(curLang, "copilot_default_title"))
											a.syncCopilotNotesUI()
											if c := a.copilotNotesCtx.Load(); c != nil && a.CopilotNotesUI != nil {
												c.Post(func() {
													if err != nil {
														a.CopilotNotesUI.StatusIsError.Set(true)
														a.CopilotNotesUI.StatusMessage.Set(err.Error())
														return
													}
													a.CopilotNotesUI.StatusIsError.Set(false)
													a.CopilotNotesUI.StatusMessage.Set(v0120Text(curLang, "copilot_save_success"))
												})
											}
										}()
									},
									OnClearHistory: func() {
										if a.CopilotNotes == nil {
											return
										}
										go func() {
											cCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
											defer cancel()
											a.ipcMu.Lock()
											bc := a.brokerClient
											a.ipcMu.Unlock()
											var remoteClear func(context.Context) (int, error)
											if bc != nil {
												remoteClear = func(ctx context.Context) (int, error) {
													n, err := bc.ClearDataScope(ctx, dataClearScopeMeetingNotes, true)
													return int(n), err
												}
											}
											deleted, err := a.CopilotNotes.ClearHistory(cCtx, remoteClear)
											a.syncCopilotNotesUI()
											if c := a.copilotNotesCtx.Load(); c != nil && a.CopilotNotesUI != nil {
												c.Post(func() {
													if err != nil {
														a.CopilotNotesUI.StatusIsError.Set(true)
														a.CopilotNotesUI.StatusMessage.Set(err.Error())
														return
													}
													a.CopilotNotesUI.StatusIsError.Set(false)
													a.CopilotNotesUI.StatusMessage.Set(fmt.Sprintf(v0120Text(curLang, "copilot_clear_success_fmt"), deleted))
												})
											}
										}()
									},
								}
								renderCopilotNotesContent(ctx, copyFor(curLang), curLang, a.CopilotNotesUI, cbs)
							})
						})
					})
				}),
			}
			w := mygo.NewWindow(opts)
			applyWindowAppIcon(w)
			a.registerProtectedWindow(w, false)
			w.OnHide(func() {
				a.copilotNotesOpen.Store(false)
			})
			w.OnClose(func(e *mygo.CloseEvent) {
				a.copilotNotesOpen.Store(false)
				if quitting.Load() {
					return
				}
				e.PreventDefault()
				w.Hide()
			})
			auxWinMu.Lock()
			copilotNotesWin = w
			auxWinMu.Unlock()
			return w
		}
		a.onDestroyAuxWindowsFunc.Store(func() {
			auxWinMu.Lock()
			rcW, dtW, cnW := resultCardWin, doneToastWin, copilotNotesWin
			resultCardWin, doneToastWin, copilotNotesWin = nil, nil, nil
			auxWinMu.Unlock()
			a.copilotNotesCtx.Store(nil)
			if rcW != nil {
				a.unregisterProtectedWindow(rcW)
				rcW.Destroy()
			}
			if dtW != nil {
				a.unregisterProtectedWindow(dtW)
				dtW.Destroy()
			}
			if cnW != nil {
				a.unregisterProtectedWindow(cnW)
				cnW.Destroy()
			}
		})
		if a.ResultCard != nil {
			a.ResultCard.OnVisibilityChange = func(visible bool) {
				mygo.RunOnMain(func() {
					if quitting.Load() {
						return
					}
					if !visible {
						auxWinMu.Lock()
						w := resultCardWin
						auxWinMu.Unlock()
						if w != nil {
							w.Hide()
						}
						return
					}
					w := ensureResultCardWin()
					cursor := mygo.Screen.CursorScreenPoint()
					wa := activeWorkAreaForPoint(cursor.X, cursor.Y)
					bounds := ComputeResultCardBounds(wa, ResultCardDefaultWidth, ResultCardDefaultHeight)
					w.SetPosition(int(bounds.X), int(bounds.Y))
					w.SetSize(int(bounds.Width), int(bounds.Height))
					w.ShowInactive()
				})
			}
		}
		if a.DoneToast != nil {
			a.DoneToast.OnVisibilityChange = func(visible bool) {
				mygo.RunOnMain(func() {
					if quitting.Load() {
						return
					}
					if !visible {
						auxWinMu.Lock()
						w := doneToastWin
						auxWinMu.Unlock()
						if w != nil {
							w.Hide()
						}
						return
					}
					w := ensureDoneToastWin()
					cursor := mygo.Screen.CursorScreenPoint()
					wa := activeWorkAreaForPoint(cursor.X, cursor.Y)
					bounds := ComputeDoneToastBounds(wa, DoneToastDefaultWidth, DoneToastDefaultHeight)
					w.SetPosition(int(bounds.X), int(bounds.Y))
					w.SetSize(int(bounds.Width), int(bounds.Height))
					w.ShowInactive()
				})
			}
		}
		openCopilotNotes := func() {
			if quitting.Load() {
				return
			}
			mygo.RunOnMain(func() {
				w := ensureCopilotNotesWin()
				if a.copilotNotesOpen.Load() {
					a.copilotNotesOpen.Store(false)
					w.Hide()
					return
				}
				if a.CopilotNotes != nil {
					a.CopilotNotes.UpdateAudioSource(a.Core.Config().Audio.EffectiveSystemAudioEnabled())
					a.syncCopilotNotesUI()
				}
				w.SetTitle(v092Label(a.currentLangSnapshot(), "copilot_window_title"))
				a.copilotNotesOpen.Store(true)
				w.Show()
				w.Focus()
			})
		}
		a.LiveBar.OnOpenCopilotNotes = openCopilotNotes
		a.QuickInput.OnOpenCopilotNotes = func() {
			closeIslandSheet()
			openCopilotNotes()
		}

		// 5. Dynamic per-display Overlay windows with complete destroy + security-flag rebuild (Pi P1-7)
		// and on-demand Show/Hide so idle startup NEVER places a full-screen window over user apps.
		overlayWins := make(map[string]*mygo.Window)
		var overlayUnsubs []func()
		clearOverlaySubscriptions := func() {
			for _, unsub := range overlayUnsubs {
				if unsub != nil {
					unsub()
				}
			}
			overlayUnsubs = nil
		}
		bindOverlayWindow := func(did string, bounds mygo.Rectangle, st *OverlayStore) *mygo.Window {
			w := mygo.NewWindow(OverlayWindowOptions(did, bounds, st))
			a.registerProtectedWindow(w, true)
			w.SetVisibleOnAllWorkspaces(true)
			w.SetIgnoreMouseEvents(true)
			overlayWins[did] = w

			var shown atomic.Bool
			if st.ShouldShow() {
				applyOverlayWindowProtection(w, a.hideFromScreenShare.Load())
				w.SetVisibleOnAllWorkspaces(true)
				w.SetIgnoreMouseEvents(true)
				w.Show()
				shown.Store(true)
			}
			var syncQueued atomic.Bool
			var scheduleSync func()
			scheduleSync = func() {
				if quitting.Load() {
					return
				}
				if !syncQueued.CompareAndSwap(false, true) {
					return
				}
				go func() {
					mygo.RunOnMain(func() {
						if quitting.Load() || overlayWins[did] != w {
							syncQueued.Store(false)
							return
						}
						curWant := st.ShouldShow()
						if curWant != shown.Load() {
							if curWant {
								applyOverlayWindowProtection(w, a.hideFromScreenShare.Load())
								w.SetVisibleOnAllWorkspaces(true)
								w.SetIgnoreMouseEvents(true)
								w.Show()
								shown.Store(true)
							} else {
								w.Hide()
								shown.Store(false)
							}
						}
						syncQueued.Store(false)
						if !quitting.Load() && overlayWins[did] == w && st.ShouldShow() != shown.Load() {
							scheduleSync()
						}
					})
				}()
			}
			unsub := st.Subscribe(scheduleSync)
			overlayUnsubs = append(overlayUnsubs, unsub)
			if shown.Load() {
				st.notifySubscribers()
			}
			return w
		}

		// Broadcast Privacy.HideWindowsFromScreenShare / live-sharing protection changes live,
		// deduplicated on (hide, liveAct) and skipped once quitting starts (ZCode P2-1 / Pi S2 P2-9).
		// Read lock-free atomics inside RunOnMain so the UI thread never acquires SessionCore.opMu.
		var protMu sync.Mutex
		lastProtInit := false
		lastProtHide := hideFromShare
		lastProtLive := false
		applyProtectionOnMain := func(hide, liveAct bool) {
			if quitting.Load() {
				return
			}
			for _, entry := range a.protectedWindows.snapshot() {
				a.applyWindowProtection(entry.window, entry.isOverlay, hide, liveAct)
			}
		}
		updateProtectionState := func(hide, liveAct bool) bool {
			protMu.Lock()
			if lastProtInit && lastProtHide == hide && lastProtLive == liveAct {
				protMu.Unlock()
				return false
			}
			lastProtInit = true
			lastProtHide = hide
			lastProtLive = liveAct
			protMu.Unlock()
			return true
		}
		a.onProtectionChangeFunc.Store(func(hide, liveAct bool) {
			if quitting.Load() {
				return
			}
			if !updateProtectionState(hide, liveAct) {
				return
			}
			go func() {
				mygo.RunOnMain(func() {
					applyProtectionOnMain(a.hideFromScreenShare.Load(), a.effectiveLiveCaptureActive())
				})
			}()
		})
		a.onPrepareLiveCaptureProtectionFunc.Store(func(active bool) bool {
			if quitting.Load() {
				return false
			}
			a.livePreProbeActive.Store(active)
			hide := a.hideFromScreenShare.Load()
			updateProtectionState(hide, a.effectiveLiveCaptureActive())
			done := make(chan struct{})
			var once sync.Once
			go func() {
				mygo.RunOnMain(func() {
					defer once.Do(func() { close(done) })
					applyProtectionOnMain(a.hideFromScreenShare.Load(), a.effectiveLiveCaptureActive())
				})
			}()
			select {
			case <-done:
				return !quitting.Load()
			case <-time.After(2 * time.Second):
				a.Logger.Warn("timed out applying window capture protection before live capture", "active", active)
				return false
			}
		})

		// Post-runloop Keychain refresh: ensures macOS Keychain is queried AFTER Cocoa NSApplication
		// has finished launching so saved API keys never falsely report "Not Set" on reopen.
		if !a.opts.SmokeExit {
			go func() {
				a.Core.InvalidateSecretCache()
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil {
						a.Settings.refreshAllKeyStatuses()
					}
				})
			}()
		}

		rebuildOverlaysOnMain := func() {
			clearOverlaySubscriptions()
			for id, w := range overlayWins {
				if w != nil {
					a.unregisterProtectedWindow(w)
					w.Destroy()
				}
				delete(overlayWins, id)
			}

			displays := mygo.Screen.Displays()
			geoms := make([]tutor.OverlayGeometry, 0, len(displays)+3)
			choices := make([]DisplayChoice, 0, len(displays))

			var primaryBounds mygo.Rectangle
			var primaryInset domain.Point
			if len(displays) > 0 {
				prim := displays[0]
				for _, d := range displays {
					if d.Primary {
						prim = d
						break
					}
				}
				primaryBounds = selectOverlayBounds(prim)
				primaryInset = domain.Point{
					X: float64(primaryBounds.X - prim.Bounds.X),
					Y: float64(primaryBounds.Y - prim.Bounds.Y),
				}
				a.sandboxMu.Lock()
				a.sandboxInset = primaryInset
				a.primaryDisplayID = displayIDString(prim)
				a.sandboxMu.Unlock()
			} else {
				primaryBounds = mygo.Rectangle{X: 0, Y: 0, Width: tutor.SandboxFlyerWidth, Height: tutor.SandboxFlyerHeight}
				a.sandboxMu.Lock()
				a.primaryDisplayID = ""
				a.sandboxMu.Unlock()
			}

			for _, sb := range tutor.AllSandboxes() {
				geoms = append(geoms, tutor.OverlayGeometry{
					DisplayID:    sb.DisplayID,
					LogicalSize:  sb.LogicalSize,
					OverlayInset: domain.Point{},
				})
			}

			metas := make(map[string]overlayDisplayMeta, len(displays))
			for _, d := range displays {
				did := displayIDString(d)
				ovBounds := selectOverlayBounds(d)
				inset := domain.Point{
					X: float64(ovBounds.X - d.Bounds.X),
					Y: float64(ovBounds.Y - d.Bounds.Y),
				}
				scale := d.ScaleFactor
				if !isFiniteFloat64(scale) || scale <= 0 {
					scale = 1.0
				}
				metas[did] = overlayDisplayMeta{
					Origin: domain.Point{X: float64(d.Bounds.X), Y: float64(d.Bounds.Y)},
					Size:   domain.Size{Width: float64(d.Bounds.Width), Height: float64(d.Bounds.Height)},
					Scale:  scale,
					Inset:  inset,
				}
				geoms = append(geoms, tutor.OverlayGeometry{
					DisplayID:    did,
					LogicalSize:  domain.Size{Width: float64(d.Bounds.Width), Height: float64(d.Bounds.Height)},
					OverlayInset: inset,
				})
				lbl := strings.TrimSpace(d.Label)
				if lbl == "" {
					lbl = fmt.Sprintf("Display %s", did)
				}
				choices = append(choices, DisplayChoice{
					ID:      did,
					Label:   lbl,
					Primary: d.Primary,
					Width:   d.Bounds.Width,
					Height:  d.Bounds.Height,
				})
			}
			a.sandboxMu.Lock()
			a.displayMetas = metas
			a.sandboxMu.Unlock()

			a.Core.HandleDisplaysChanged(geoms)
			a.lastDisplaysMu.Lock()
			a.lastDisplays = slices.Clone(choices)
			a.lastDisplaysMu.Unlock()
			a.Settings.SetDisplays(choices)

			if len(displays) == 0 {
				if st, ok := a.OverlayManager.StoreFor(tutor.SandboxFlyerDisplayID); ok {
					a.Overlay = st
					bindOverlayWindow(tutor.SandboxFlyerDisplayID, primaryBounds, st)
				}
				reclampLiveBarAndIsland()
				return
			}
			for _, d := range displays {
				did := displayIDString(d)
				st, ok := a.OverlayManager.StoreFor(did)
				if !ok {
					continue
				}
				ovBounds := selectOverlayBounds(d)
				bindOverlayWindow(did, ovBounds, st)
				if d.Primary {
					a.Overlay = st
					a.sandboxMu.Lock()
					a.primaryDisplayID = did
					a.sandboxMu.Unlock()
				}
			}
			reclampLiveBarAndIsland()
		}

		rebuildOverlaysOnMain()
		a.syncSystemFluidCursor()
		_ = mygo.Screen.OnDisplaysChanged(func() {
			rebuildOverlaysOnMain()
			a.syncSystemFluidCursor()
		})

		var refreshPermissionsUI func(explicitRecheck bool)
		openControlCenter := func(tab SettingsTab) {
			cfg := a.Core.Config()
			keySet := a.Settings.KeyConfigured != nil && a.Settings.KeyConfigured.Get()
			a.Settings.SyncFromConfig(cfg, keySet)
			a.Settings.SetTab(tab)
			a.Settings.SetCompletedSandboxes(a.Core.OnboardingState().CompletedSandboxes)
			if tab == TabScreenPerms && refreshPermissionsUI != nil {
				refreshPermissionsUI(false)
			}
			// Async Keychain cache invalidation & refresh so opening Settings never blocks UI thread (Pi S2 P2-8).
			if !a.opts.SmokeExit {
				go func() {
					a.Core.InvalidateSecretCache()
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.Settings != nil {
							a.Settings.refreshAllKeyStatuses()
						}
					})
				}()
			}
			if tab == TabModels && a.Settings != nil && a.Settings.LocalLLM != nil && !a.opts.SmokeExit {
				sec := a.Settings.LocalLLM
				prevSnap := sec.Snapshot()
				gen := sec.NextSnapshotGen()
				omlxURL := signalStr(sec.OMLXBaseURL)
				savedOMLX := sec.SavedOMLXBaseURL
				embPort := sec.Port
				go func() {
					pCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					snap := prevSnap
					if sec.OnRefreshStatus != nil {
						if s, err := sec.OnRefreshStatus(pCtx); err == nil {
							snap = s
						}
					}
					ext := ProbeExternalLocalServersWithOptions(pCtx, omlxURL, savedOMLX, embPort, sec.OnReadLocalToken)
					ApplyExternalProbes(&snap, ext)
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.Settings != nil && a.Settings.LocalLLM != nil {
							if a.Settings.LocalLLM.SetSnapshotIfLatest(gen, snap) {
								a.syncOnboardingLocalDownload(snap)
								if strings.TrimSpace(ext.LemonadeBaseURL) != "" && a.Settings.LocalLLM.LemonadeBaseURL != nil {
									a.Settings.LocalLLM.LemonadeBaseURL.Set(ext.LemonadeBaseURL)
								}
								if snap.DownloadingID != "" {
									a.Settings.LocalLLM.StartDownloadPolling(func(fn func()) {
										a.Dispatcher.Post(WindowRoleSettings, fn)
									})
								}
							}
						}
					})
				}()
			}
			settingsWin.SetTitle(copyFor(a.Settings.Lang.Get()).SettingsTitle)
			a.settingsVisible.Store(true)
			a.dismissLiveBarGuidanceIssue()
			settingsWin.Show()
			settingsWin.Focus()
		}
		openSettings := func() {
			openControlCenter(TabModels)
		}
		openAbout := func() {
			openControlCenter(TabAbout)
		}
		openOnboarding := func() {
			alreadyOpen := a.onboardingVisible.Swap(true)
			a.dismissLiveBarGuidanceIssue()
			if a.Core != nil {
				cfg := a.Core.Config()
				localCfg := cfg.LocalLLM
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					if a.Onboarding != nil {
						a.Onboarding.SyncLocalEndpointsFromConfig(localCfg)
						if !alreadyOpen {
							a.Onboarding.syncHelpModeFromConfig(cfg.Execution)
						}
					}
				})
			}
			onbWin.SetTitle(copyFor(a.Onboarding.Lang.Get()).OnbTitle)
			onbWin.Show()
			onbWin.Focus()
		}
		openReplay := func() {
			gen := a.replayLoadGen.Add(1)
			a.ipcMu.Lock()
			bc := a.brokerClient
			a.ipcMu.Unlock()
			showReplayOnUI := func(taskID, title string, steps []ReplayStep) {
				if a.replayLoadGen.Load() != gen {
					return
				}
				// Codex P1-1 / P1-25 / P2-07: Mark Replay visible under opMu FIRST so no concurrent
				// StartLiveSession can begin while RefreshFromStore validates capture exclusion.
				// If RefreshFromStore fails closed, roll back replayVisible to false and keep hidden!
				a.Core.SetReplayVisible(true)
				a.Replay.Store.Load(taskID, title, steps)
				if !a.Replay.RefreshFromStore() {
					a.Core.SetReplayVisible(false)
					replayWin.Hide()
					return
				}
				a.Replay.TaskHeader.Set(title)
				a.replayVisible.Store(true)
				replayWin.Show()
				replayWin.Focus()
			}
			if bc == nil {
				tid, title, steps := buildOfflineSandboxReplaySteps(a.Replay.Lang.Get())
				a.Dispatcher.Post(WindowRoleReplay, func() { showReplayOnUI(tid, title, steps) })
				return
			}
			go func(client *uiclient.BrokerReadClient) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				tasks, err := client.ListTasks(ctx, 20)
				if err != nil {
					a.Logger.Warn("load broker tasks for replay failed", "err", err)
					a.Dispatcher.Post(WindowRoleReplay, func() {
						showReplayOnUI("error", copyFor(a.Replay.Lang.Get()).ReplayBrokerUnavail, nil)
					})
					return
				}
				if len(tasks) == 0 {
					tid, title, steps := buildOfflineSandboxReplaySteps(a.Replay.Lang.Get())
					a.Dispatcher.Post(WindowRoleReplay, func() { showReplayOnUI(tid, title, steps) })
					return
				}
				latest := tasks[0]
				page, err := client.ListTaskSteps(ctx, latest.ID, 0, 50)
				if err != nil {
					a.Logger.Warn("load broker task steps for replay failed", "err", err)
					a.Dispatcher.Post(WindowRoleReplay, func() {
						showReplayOnUI("error", copyFor(a.Replay.Lang.Get()).ReplayLoadFailed, nil)
					})
					return
				}
				steps := make([]ReplayStep, 0, len(page.Steps))
				for _, st := range page.Steps {
					steps = append(steps, ReplayStep{
						Seq:         st.Seq,
						ActionID:    st.ActionID,
						ActionKind:  st.ActionKind,
						Summary:     st.Summary,
						Outcome:     st.Outcome,
						Verified:    st.Verified,
						LatencyMS:   st.LatencyMS,
						Annotations: st.Annotations,
					})
				}
				a.Dispatcher.Post(WindowRoleReplay, func() {
					header := formatReplayTaskHeader(a.Replay.Lang.Get(), latest.Title, latest.Status, page.HasMore)
					showReplayOnUI(latest.ID, header, steps)
				})
			}(bc)
		}
		refreshPermissionsUI = func(explicitRecheck bool) {
			go func() {
				perms, _ := mygoPermissionAdapter{}.CheckAll()
				a.lastPerms.Store(perms)
				if perms.ScreenGranted() {
					a.screenPermDeniedNoAutoPrompt.Store(false)
				} else if strings.EqualFold(strings.TrimSpace(perms.ScreenRecording), "denied") {
					a.screenPermDeniedNoAutoPrompt.Store(true)
				}
				ts := time.Now().Format("15:04:05")
				needsRestart := runtime.GOOS == "darwin" && !perms.ScreenGranted()
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					a.Onboarding.ScreenPermStatus.Set(perms.ScreenRecording)
					a.Onboarding.MicPermStatus.Set(perms.Microphone)
					// Always show macOS "Restart to Apply" when Screen Recording is ungranted
					// so users who already toggled the switch in System Settings are NEVER stuck.
					a.Onboarding.ShowRestartButton.Set(needsRestart)
					c := copyFor(a.Onboarding.Lang.Get())
					if perms.ScreenGranted() {
						if explicitRecheck || strings.TrimSpace(a.Onboarding.StatusMessage.Get()) != "" {
							a.Onboarding.StatusMessage.Set(fmt.Sprintf("[%s] %s", ts, c.OnbRecheckGranted))
						}
					} else if explicitRecheck {
						if runtime.GOOS == "darwin" {
							a.Onboarding.StatusMessage.Set(fmt.Sprintf("[%s] %s", ts, c.OnbRecheckNeedsRestart))
						} else {
							a.Onboarding.StatusMessage.Set(fmt.Sprintf("[%s] %s", ts, c.OnbRecheckStillDenied))
						}
					}
				})
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings == nil {
						return
					}
					a.Settings.ScreenPermStatus.Set(perms.ScreenRecording)
					a.Settings.MicPermStatus.Set(perms.Microphone)
					a.Settings.ShowRestartButton.Set(needsRestart)
					c := copyFor(a.Settings.Lang.Get())
					if perms.ScreenGranted() {
						if explicitRecheck || strings.TrimSpace(a.Settings.PermStatusMsg.Get()) != "" {
							a.Settings.PermStatusMsg.Set(fmt.Sprintf("[%s] %s", ts, c.OnbRecheckGranted))
						}
					} else if explicitRecheck {
						if runtime.GOOS == "darwin" {
							a.Settings.PermStatusMsg.Set(fmt.Sprintf("[%s] %s", ts, c.OnbRecheckNeedsRestart))
						} else {
							a.Settings.PermStatusMsg.Set(fmt.Sprintf("[%s] %s", ts, c.OnbRecheckStillDenied))
						}
					}
				})
				// Auto-clear stale Screen Recording issue banners once permission is granted.
				if perms.ScreenGranted() {
					a.Dispatcher.Post(WindowRoleLiveBar, func() {
						if cur := a.LiveBar.ActiveIssue.Get(); cur != nil &&
							(cur.Code == control.IssueScreenPermissionRequired || cur.Code == control.IssueScreenPermissionRestartNeeded) {
							a.LiveBar.SetIssue(nil)
						}
					})
				}
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					if a.QuickInput != nil && a.QuickInput.QuickSettings != nil {
						a.QuickInput.QuickSettings.ScreenPermissionOK.Set(perms.ScreenGranted())
						a.QuickInput.QuickSettings.MicPermissionOK.Set(perms.MicGranted())
					}
				})
				a.triggerTrayRefresh()
			}()
		}
		// Auto-refresh permission statuses whenever Onboarding or Control Center regains focus.
		onbWin.OnFocus(func() {
			refreshPermissionsUI(false)
		})
		settingsWin.OnFocus(func() {
			if a.Settings.ActiveTab != nil && a.Settings.ActiveTab.Get() == TabScreenPerms {
				refreshPermissionsUI(false)
			}
		})
		runTogglePTT := func() {
			// Guaranteed LiveBar restore on global hotkey (Way 3 of 4-way recovery).
			a.handleTogglePTTHotkey(
				func() { mygo.RunOnMain(func() { showLiveBar() }) },
				func() { mygo.RunOnMain(func() { openIslandSheet(IslandModePrompt) }) },
			)
		}

		executeIssueAction := func(action control.IssueActionKind) {
			switch action {
			case control.ActionOpenScreenSettings:
				a.guidedToScreen.Store(true)
				a.Core.RecordScreenPermissionPrompt()
				go func() {
					// Audit P0-1 & P0-3: On macOS, invoke CGRequestScreenCaptureAccess first so Dive Makeup
					// registers in System Settings -> Screen Recording before deep-linking to the pane.
					if runtime.GOOS == "darwin" {
						curPerm := string(mygoadapter.PermissionUnknown)
						if v, ok := a.lastPerms.Load().(control.PermissionSnapshot); ok {
							curPerm = v.ScreenRecording
						}
						if shouldAutoPromptScreenPermission(curPerm, a.screenPermDeniedNoAutoPrompt.Load()) {
							ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							res, _ := mygoadapter.RequestM1Permission(ctx, mygoadapter.PermissionScreenRecording)
							cancel()
							if res == mygoadapter.PermissionDenied {
								a.screenPermDeniedNoAutoPrompt.Store(true)
							}
						}
					}
					_ = mygoadapter.OpenM1PermissionSettings(mygoadapter.PermissionScreenRecording)
					a.Dispatcher.Post(WindowRoleOnboarding, func() {
						a.Onboarding.StatusMessage.Set(copyFor(a.Onboarding.Lang.Get()).OnbScreenRequestedHint)
					})
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.Settings != nil {
							a.Settings.PermStatusMsg.Set(copyFor(a.Settings.Lang.Get()).OnbScreenRequestedHint)
						}
					})
					refreshPermissionsUI(false)
				}()
			case control.ActionOpenMicSettings:
				a.Core.RecordMicPermissionPrompt()
				go func() {
					requested, err := openMicPermissionSettings(
						runtime.GOOS,
						func() (mygoadapter.PermissionStatus, error) {
							return mygoadapter.CheckM1Permission(mygoadapter.PermissionMicrophone)
						},
						func(ctx context.Context) error {
							_, err := mygoadapter.RequestM1Permission(ctx, mygoadapter.PermissionMicrophone)
							return err
						},
						func() error {
							err := mygoadapter.OpenM1PermissionSettings(mygoadapter.PermissionMicrophone)
							if err != nil && runtime.GOOS == "windows" {
								a.ipcMu.Lock()
								lc := a.launcherClient
								a.ipcMu.Unlock()
								if lc != nil {
									ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
									defer cancel()
									if fallbackErr := lc.OpenOSExecutionSettings(ctx, "microphone"); fallbackErr == nil {
										return nil
									}
								}
							}
							return err
						},
					)
					if err != nil && a.Logger != nil {
						a.Logger.Warn("open microphone permission settings failed", "goos", runtime.GOOS, "err", err)
					}
					if requested {
						a.Dispatcher.Post(WindowRoleOnboarding, func() {
							a.Onboarding.StatusMessage.Set(copyFor(a.Onboarding.Lang.Get()).OnbMicRequestedHint)
						})
						a.Dispatcher.Post(WindowRoleSettings, func() {
							if a.Settings != nil {
								a.Settings.PermStatusMsg.Set(copyFor(a.Settings.Lang.Get()).OnbMicRequestedHint)
							}
						})
					}
					refreshPermissionsUI(false)
				}()
			case control.ActionRecheckPermissions:
				refreshPermissionsUI(true)
			case control.ActionRestartAfterTCC:
				// Audit P0-1 & P1-2: Explicit user clicks on "Restart to Apply" persist pending_tcc_restart
				// without permanent single-use lockout, and preserve user flags cleanly on Relaunch.
				// Inside macOS App Sandbox (MAS-12), /usr/bin/open -n self-relaunch is unreliable;
				// cleanly quit so the user can reopen Dive Makeup from Applications.
				if a.Core.PrepareManualTCCRestart() {
					if buildflags.DisableSelfRelaunch {
						mygo.App.Quit()
					} else {
						mygo.App.Relaunch(a.relaunchArgs()...)
					}
				}
			case control.ActionOpenSettings, control.ActionSwitchProvider:
				openSettings()
			case control.ActionTryOfflineSandbox:
				go func() { _ = a.StartSandbox(context.Background(), tutor.SandboxFlyerAnnotateID) }()
			case control.ActionRetrySession, control.ActionResumeWhenSafe:
				a.enqueueSessionAction(func() {
					a.retryLiveSessionWithDraftSync(context.Background(), func() {
						a.Dispatcher.Post(WindowRoleSettings, openSettings)
					})
				})
			case control.ActionEndSession:
				a.clearLastSubmittedDraftAndUI()
				a.propagateEmergencyStop("Issue Banner End Session")
				a.cancelControlledExecTaskIfActive()
				a.enqueueSessionAction(func() {
					a.Core.StopSession(control.StopSourceLiveBarButton, "user clicked issue End Session")
				})
			case control.ActionContinueTextOnly, control.ActionDismiss:
				a.LiveBar.SetIssue(nil)
			}
		}

		var tray *mygo.Tray
		var refreshTray func()
		trayCB := TrayCallbacks{
			OnShowLiveBar: func() {
				if a.islandHandoff.IsActive() {
					closeIslandSheet()
					return
				}
				showLiveBar()
			},
			OnHideLiveBar: func() {
				if a.islandHandoff.IsActive() {
					closeIslandSheetWithMode(true)
					return
				}
				hideLiveBar()
			},
			OnStartLive: func() {
				if a.aiNotConnected() {
					a.showAINotConnected()
					return
				}
				a.enqueueSessionAction(func() { _ = a.Core.StartLiveSession(context.Background()) })
			},
			OnTogglePTT: runTogglePTT,
			OnInterrupt: func() {
				a.clearLastSubmittedDraftAndUI()
				a.Core.InterruptReply(control.StopSourceTrayInterrupt, "tray interrupt")
			},
			OnStopSession: func() {
				a.playEarcon(EarconStop)
				a.clearLastSubmittedDraftAndUI()
				a.propagateEmergencyStop("Tray Stop Session")
				a.cancelControlledExecTaskIfActive()
				a.enqueueSessionAction(func() {
					a.Core.StopSession(control.StopSourceTrayQuit, "tray end session")
					if refreshTray != nil {
						refreshTray()
					}
				})
			},
			OnOpenSettings:   openSettings,
			OnOpenOnboarding: openOnboarding,
			OnOpenReplay:     openReplay,
			OnOpenAbout:      openAbout,
			OnQuit:           func() { mygo.App.Quit() },
		}
		buildTrayState := func(lang Language) TrayState {
			st := a.currentTrayState(lang)
			st.OnOpenSetup = func() {
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					a.Onboarding.Step.Set(control.OnboardingStepProviderSetup)
				})
				openOnboarding()
			}
			st.OnFixPermissions = func() {
				openControlCenter(TabScreenPerms)
			}
			st.OnOpenQuickSettings = func() {
				openIslandSheet(IslandModeSettings)
			}
			return st
		}
		var lastAppMenuLang Language
		var lastAppMenuVis atomic.Int32 // 0=unset, 1=hidden, 2=shown
		applyNativeMenus := func(lang Language, force bool) {
			if a.opts.SmokeExit {
				return
			}
			vis := a.liveBarVisible.Load()
			visCode := int32(1)
			if vis {
				visCode = 2
			}
			if !force && lastAppMenuLang == lang && lastAppMenuVis.Load() == visCode {
				return
			}
			lastAppMenuLang = lang
			lastAppMenuVis.Store(visCode)
			mygo.App.SetMenu(BuildAppMenuWithVisibility(lang, &vis, trayCB))
			if force {
				mygo.App.Dock.SetMenu(BuildDockMenu(lang, trayCB))
			}
		}
		refreshTray = func() {
			if tray == nil {
				return
			}
			mygo.RunOnMain(func() {
				if quitting.Load() || tray == nil {
					return
				}
				lang := a.currentLangSnapshot()
				RefreshTrayMenu(tray, buildTrayState(lang), trayCB)
				applyNativeMenus(lang, false)
			})
		}
		a.onRefreshTrayFunc.Store(refreshTray)
		if t, err := SetupTrayWithState(buildTrayState(a.LiveBar.Lang.Get()), trayCB); err == nil {
			tray = t
			if !a.opts.SmokeExit {
				initMode := QuickSettingsShowIn(a.Core.Config().UI.EffectiveShowInMode())
				tray.SetVisible(shouldShowTrayForShowInMode(runtime.GOOS, initMode))
			}
		} else {
			a.Logger.Warn("system tray unavailable on host", "err", err)
		}

		applyNativeMenus(a.LiveBar.Lang.Get(), true)

		// Declare all 8 supported languages before native OS locale lookup / Run() (Issue #11).
		// (kept once at top of Run() and inside WhenReady)
		if !a.opts.SmokeExit {
			// 4-way LiveBar recovery: Dock click, App activation with no secondary window open,
			// Dock right-click menu, Native App Menu Bar, Global Hotkey, Control Center General tab, and System Tray.
			mygo.App.OnActivate(func(_ bool) {
				showLiveBar()
			})
			mygo.App.OnDidBecomeActive(func() {
				if !a.settingsVisible.Load() && !a.onboardingVisible.Load() && !a.replayVisible.Load() && !a.sandboxVisible.Load() && !a.circleAskVisible.Load() {
					showLiveBar()
				}
			})
			mygo.App.OnSecondInstance(func(args []string, _ string) {
				showLiveBar()
				for _, arg := range args {
					if arg == "-after-tcc-restart" || arg == "--after-tcc-restart" {
						refreshPermissionsUI(true)
						openOnboarding()
						break
					}
				}
			})
		}

		applyResolvedLanguage := func(lang Language, persistPref Language, shouldPersist bool) {
			a.lastLang.Store(lang)
			a.Core.SetEffectiveLanguage(lang)
			c := copyFor(lang)
			a.LiveBar.Lang.Set(lang)
			a.LiveBar.StatusText.Set(a.LiveBar.effectiveStatusText(lang, a.LiveBar.Phase.Get()))
			// Clear stale localized transient feedback banners so switching language never leaves old-locale text behind.
			if a.Settings != nil {
				a.Settings.setFeedback("", false)
				a.Settings.setConnResult("", false)
				a.Settings.setDecisionConnResult("", false)
				a.Settings.setPlannerConnResult("", false)
				if a.Settings.PermStatusMsg != nil {
					a.Settings.PermStatusMsg.Set("")
				}
				if a.Settings.V041 != nil {
					if a.Settings.V041.ShortcutStatusText != nil {
						a.Settings.V041.ShortcutStatusText.Set("")
					}
					if a.Settings.V041.UpdateStatusText != nil {
						a.Settings.V041.UpdateStatusText.Set("")
					}
				}
				if a.Settings.LocalLLM != nil && a.Settings.LocalLLM.StatusMessage != nil {
					a.Settings.LocalLLM.StatusMessage.Set("")
				}
			}
			if a.Onboarding != nil && a.Onboarding.StatusMessage != nil {
				a.Onboarding.StatusMessage.Set("")
			}
			inputWin.SetTitle(c.InputTitle)
			settingsWin.SetTitle(c.SettingsTitle)
			onbWin.SetTitle(c.OnbTitle)
			replayWin.SetTitle(c.ReplayTitle)
			sandboxWin.SetTitle(c.OnbSandboxWindowTitle)
			if a.ResultCard != nil && a.ResultCard.Lang != nil {
				a.ResultCard.Lang.Set(lang)
			}
			if a.DoneToast != nil && a.DoneToast.Lang != nil {
				a.DoneToast.Lang.Set(lang)
			}
			if ctx := a.copilotNotesCtx.Load(); ctx != nil {
				ctx.Post(func() {
					copilotLangSig.Set(lang)
				})
			}
			auxWinMu.Lock()
			cnW := copilotNotesWin
			auxWinMu.Unlock()
			if cnW != nil {
				cnW.SetTitle(v092Label(lang, "copilot_window_title"))
			}
			if tray != nil {
				refreshTray()
			}
			a.triggerQuickSettingsSync()
			applyNativeMenus(lang, true)
			if !shouldPersist {
				return
			}
			// Persist language choice in strict latest-wins order so rapid toggles never invert on disk (Codex P2-2).
			seq := a.langSeq.Add(1)
			go func(mySeq uint64, l string) {
				a.prefSaveMu.Lock()
				defer a.prefSaveMu.Unlock()
				if a.langSeq.Load() != mySeq {
					return
				}
				if err := a.Core.SaveLanguage(l); err != nil {
					a.Logger.Warn("persist language preference failed", "err", err)
				}
			}(seq, string(persistPref))
		}

		if !a.opts.SmokeExit {
			mygo.App.OnLocaleChanged(func(_ string) {
				if a.Settings != nil && a.Settings.LangPref != nil && a.Settings.LangPref.Get() == LangSystem {
					next := ResolveSystemLanguage(queryOSLocales()...)
					mygo.RunOnMain(func() {
						applyResolvedLanguage(next, LangSystem, false)
					})
				}
			})
		}

		a.LiveBar.OnLangChange = func(lang Language) {
			if a.Settings != nil && a.Settings.LangPref != nil {
				a.Settings.LangPref.Set(lang)
			}
			applyResolvedLanguage(lang, lang, true)
		}
		a.LiveBar.OnOpenIslandSheet = func(initialMode IslandSheetMode) {
			wasActive := a.islandHandoff.IsActive()
			openIslandSheet(initialMode)
			if initialMode == IslandModePrompt && !wasActive && a.Core.Config().Audio.MicEnabled &&
				!a.isExecTaskActiveOrSubmitting() && !a.islandBusy.Load() && !a.aiNotConnected() &&
				!a.Core.PTTLeaseSnapshot().Active &&
				(a.QuickInput.Draft == nil || strings.TrimSpace(a.QuickInput.Draft.Peek()) == "") {
				a.handleQuickInputToggleMic()
			}
		}
		a.LiveBar.OnOpenInput = func() {
			a.LiveBar.OnOpenIslandSheet(IslandModePrompt)
		}
		a.onShowQuickInputWithDraftFunc.Store(func(draft string) {
			mygo.RunOnMain(func() {
				clearTransient := true
				if a.QuickInput != nil && a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Peek()) != "" {
					clearTransient = false
				}
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					if a.QuickInput == nil {
						return
					}
					a.QuickInput.ErrorText.Set("")
					if a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Peek()) == "" {
						a.QuickInput.Draft.Set(draft)
					} else if a.QuickInput.StatusHint != nil && strings.TrimSpace(draft) != "" {
						a.QuickInput.StatusHint.Set(draft)
					}
				})
				openIslandSheetWithOptions(IslandModePrompt, clearTransient)
			})
		})
		a.onShowQuickInputForClarifyFunc.Store(func(question string) {
			mygo.RunOnMain(func() {
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					lang := a.QuickInput.Lang.Get()
					if a.QuickInput.ErrorText != nil {
						a.QuickInput.ErrorText.Set("")
					}
					if a.QuickInput.Busy != nil {
						a.QuickInput.Busy.Set(false)
					}
					if a.QuickInput.PlaceholderOverride != nil {
						a.QuickInput.PlaceholderOverride.Set(v078For(lang).ClarifyReplyHint)
					}
					if a.QuickInput.StatusHint != nil {
						a.QuickInput.StatusHint.Set("❓ " + question)
					}
				})
				openIslandSheetWithOptions(IslandModePrompt, false)
			})
		})
		a.onOpenLocalVoiceFallbackFunc.Store(func() {
			mygo.RunOnMain(func() {
				openIslandSheetWithOptions(IslandModePrompt, false)
			})
		})
		a.onOpenLocalVoiceSetupFunc.Store(func() {
			mygo.RunOnMain(func() {
				if a.Settings != nil && a.Settings.ModelsSub != nil {
					a.Settings.ModelsSub.Set(ModelsSubSpeech)
				}
				if a.Settings != nil && a.Settings.V030 != nil {
					if a.Settings.V030.STTEnabled != nil {
						a.Settings.V030.STTEnabled.Set(true)
					}
					if a.Settings.V030.STTProvider != nil && (a.Settings.V030.STTProvider.Peek() == "" || a.Settings.V030.STTProvider.Peek() == string(config.SpeechSTTNone)) {
						a.Settings.V030.STTProvider.Set(string(config.SpeechSTTLocalWhisper))
					}
				}
				if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
					a.QuickInput.StatusHint.Set(v078For(a.QuickInput.Lang.Get()).LocalVoiceEnablingHint)
				}
				if a.QuickInput != nil && a.QuickInput.ActionHintLabel != nil {
					a.QuickInput.ActionHintLabel.Set("")
				}
			})
			go func() {
				_, err := a.Core.SaveConfigPatch(func(c *config.Config) {
					c.Speech.STTEnabled = true
					if c.Speech.STTProvider == "" || c.Speech.STTProvider == config.SpeechSTTNone {
						c.Speech.STTProvider = config.SpeechSTTLocalWhisper
					}
				})
				saved := a.Core.Config()
				a.triggerQuickSettingsSync()
				a.triggerTrayRefresh()
				if err != nil {
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput != nil && a.QuickInput.ErrorText != nil {
							iss := control.ClassifyError(err)
							a.QuickInput.ErrorText.Set(iss.Title(string(a.QuickInput.Lang.Get())))
						}
					})
					return
				}
				if strings.TrimSpace(saved.Speech.STTBaseURL) != "" {
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
							a.QuickInput.StatusHint.Set(v078For(a.QuickInput.Lang.Get()).LocalVoiceEnabledHint)
						}
					})
					return
				}
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
						a.QuickInput.StatusHint.Set(v078For(a.QuickInput.Lang.Get()).LocalVoiceNeedModelHint)
					}
				})
				mygo.RunOnMain(func() {
					openControlCenter(TabModels)
					a.Dispatcher.Post(WindowRoleSettings, func() {
						if a.Settings != nil && a.Settings.AdvancedAIExpanded != nil {
							a.Settings.AdvancedAIExpanded.Set(true)
						}
					})
				})
			}()
		})
		a.QuickInput.OnActionHint = func() {
			if fn, ok := a.onOpenLocalVoiceSetupFunc.Load().(func()); ok && fn != nil {
				fn()
			}
		}
		a.onShowAINotConnectedFunc.Store(func() {
			mygo.RunOnMain(func() {
				openIslandSheetWithOptions(IslandModePrompt, false)
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					a.QuickInput.AINotConnected.Set(true)
				})
			})
		})
		a.QuickInput.OnConnectAI = func() {
			closeIslandSheet()
			openControlCenter(TabModels)
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.Settings != nil && a.Settings.AdvancedAIExpanded != nil {
					a.Settings.AdvancedAIExpanded.Set(true)
				}
			})
		}
		a.QuickInput.OnOpenPractice = func() {
			if a.QuickInput.OnLocalCommand != nil {
				a.QuickInput.OnLocalCommand(LocalCmdOpenSandbox)
			}
		}
		a.LiveBar.OnOpenSetting = openSettings
		a.LiveBar.OnOpenPermissions = func() {
			openControlCenter(TabScreenPerms)
		}
		a.LiveBar.OnOpenGuide = func() {
			refreshPermissionsUI(false)
			openOnboarding()
		}
		a.LiveBar.OnOpenReplay = openReplay
		a.LiveBar.OnIssueAction = executeIssueAction

		// Wire Control Center tabs & instant preferences cleanly onto authoritative handlers.
		a.Settings.OnLangPrefChange = func(pref Language) {
			resolved := ResolveEffectiveLanguage(pref, queryOSLocales()...)
			applyResolvedLanguage(resolved, pref, true)
		}
		a.Settings.OnLangChange = func(lang Language) {
			applyResolvedLanguage(lang, lang, true)
		}
		a.Settings.OnShowLiveBar = func() {
			if a.islandHandoff.IsActive() {
				closeIslandSheet()
				return
			}
			showLiveBar()
		}
		a.Settings.OnThemeChange = func(mode ThemeMode) {
			a.broadcastTheme(mode)
			if fn, ok := a.onCopilotThemeChangeFunc.Load().(func(ThemeMode)); ok && fn != nil {
				fn(mode)
			}
			seq := a.themeSeq.Add(1)
			go func(mySeq uint64, t string) {
				a.prefSaveMu.Lock()
				defer a.prefSaveMu.Unlock()
				if a.themeSeq.Load() != mySeq {
					return
				}
				if err := a.Core.SaveTheme(t); err != nil {
					a.Logger.Warn("persist theme preference failed", "err", err)
				}
			}(seq, string(mode))
		}
		a.Settings.OnOpenScreenSetting = func() { executeIssueAction(control.ActionOpenScreenSettings) }
		a.Settings.OnOpenMicSetting = func() { executeIssueAction(control.ActionOpenMicSettings) }
		a.Settings.OnRecheckPerms = func() { refreshPermissionsUI(true) }
		a.Settings.OnRunSelfCheck = func() { a.runSelfCheckAsync() }
		a.Settings.OnRefreshMicDevices = func() { a.refreshMicDevicesAsync() }
		a.Settings.OnTestMicrophone = func() { a.runMicTestAsync() }
		a.Settings.OnResetMacOSTCC = func(target string) {
			a.resetMacOSTCCAsync(target, func() { refreshPermissionsUI(true) })
		}
		if a.Settings.SelfCheckExtra != nil {
			a.Settings.SelfCheckExtra.OnTestVision = func() { a.runVisionProbeAsync() }
			a.Settings.SelfCheckExtra.OnBuildSummary = func() string { return a.buildSelfCheckSummary() }
			a.Settings.SelfCheckExtra.OnPracticeApproval = func() { a.startPracticeApprovalAsync() }
		}
		a.refreshMicDevicesAsync()
		a.Settings.OnRestartAfterTCC = func() { executeIssueAction(control.ActionRestartAfterTCC) }
		a.Settings.OnOpenReplay = openReplay
		buildSupportReport := func() SanitizedSupportReport {
			cfg := a.Core.Config()
			perms := control.PermissionSnapshot{
				ScreenRecording: "unknown",
				Microphone:      "unknown",
			}
			if a.Settings.ScreenPermStatus != nil {
				perms.ScreenRecording = a.Settings.ScreenPermStatus.Get()
			}
			if a.Settings.MicPermStatus != nil {
				perms.Microphone = a.Settings.MicPermStatus.Get()
			}
			displayCount := 0
			if a.Settings.Displays != nil && a.Settings.Displays.Get() != nil {
				displayCount = len(*a.Settings.Displays.Get())
			}
			rep := BuildSanitizedSupportReport(cfg, perms, displayCount, func(sk config.SecretKey) bool {
				ok, _ := a.Core.HasAPIKey(sk)
				return ok
			}, nil)
			rep.SetLastSafetyPauseReason(a.Core.LastSafetyPauseReason())
			return rep
		}
		a.Settings.OnBuildSupportReport = func() (string, error) {
			raw, err := FormatSupportReportJSON(buildSupportReport())
			if err != nil {
				return "", err
			}
			return string(raw), nil
		}
		a.Settings.OnExportSupportReport = func() (string, string, error) {
			rep := buildSupportReport()
			raw, err := FormatSupportReportJSON(rep)
			if err != nil {
				return "", "", err
			}
			dir := ""
			if cfgPath, pErr := config.DefaultConfigPath(); pErr == nil && strings.TrimSpace(cfgPath) != "" {
				dir = filepath.Dir(cfgPath)
			}
			if strings.TrimSpace(dir) == "" {
				dir = os.TempDir()
			}
			name := fmt.Sprintf("dive-support-%s.json", time.Now().UTC().Format("20060102T150405Z"))
			outPath := filepath.Join(dir, "diagnostics", name)
			if err := ExportSanitizedSupportReport(outPath, rep); err != nil {
				return "", "", err
			}
			return string(raw), telemetry.RedactUserHomePath(outPath), nil
		}

		// Wire two-step user consent mode switching strictly through dive-launcher's local control socket (ADR-0004).
		requestEnableExec := func() {
			if buildflags.DisableControlledExecution {
				return
			}
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.LiveBar.CollapsedMini != nil {
					a.LiveBar.CollapsedMini.Set(false)
				}
				if a.LiveBar.ExecMode != nil && !a.LiveBar.ExecMode.Get() {
					a.LiveBar.ConsentPending.Set(true)
				}
			})
			showLiveBar()
		}
		quickToggleExec := func() {
			if buildflags.DisableControlledExecution {
				return
			}
			targetMode, targetTier := nextQuickToggleExecPolicy(a.isExecModeActive(), a.currentExecTier(), a.Core.Config().Execution)
			a.applyExecutionPolicy(targetMode, targetTier)
		}
		openExecPermSettings := func(target string) {
			if buildflags.DisableControlledExecution {
				return
			}
			if target != "accessibility" && target != "input_monitoring" {
				return
			}
			a.ipcMu.Lock()
			lc := a.launcherClient
			a.ipcMu.Unlock()
			if lc == nil {
				return
			}
			go func(client *uiclient.LauncherClient, tgt string) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.OpenOSExecutionSettings(ctx, tgt); err != nil && a.Logger != nil {
					a.Logger.Warn("open OS execution settings failed", "target", tgt, "err", err)
				}
			}(lc, target)
		}
		retryEnableExec := func() {
			if buildflags.DisableControlledExecution {
				return
			}
			mode, tier := resolveRestoreExecPolicy(a.Core.Config().Execution)
			a.applyExecutionPolicy(mode, tier)
		}

		a.LiveBar.OnRequestEnableExec = requestEnableExec
		a.Settings.OnRequestEnableExec = requestEnableExec
		a.LiveBar.OnQuickToggleExec = quickToggleExec
		a.LiveBar.OnOpenExecPermSettings = openExecPermSettings
		a.LiveBar.OnRetryEnableExec = retryEnableExec
		a.LiveBar.OnDismissExecPerm = a.clearExecPermNeeded
		a.QuickInput.OnQuickToggleExec = quickToggleExec
		a.QuickInput.OnOpenExecPermSettings = openExecPermSettings
		a.QuickInput.OnRetryEnableExec = retryEnableExec
		a.QuickInput.OnDismissExecPerm = a.clearExecPermNeeded
		a.Settings.OnApplyExecSettings = a.applyExecutionPolicy
		a.Settings.OnMouseTakeoverModeChange = func(mode string) {
			if a.Core == nil {
				return
			}
			prev := a.Core.Config().UI.EffectiveMouseTakeoverMode()
			norm := config.NormalizeMouseTakeoverMode(mode)
			seq := a.mouseTakeoverSeq.Add(1)
			go func(mySeq uint64, prevMode, nextMode string) {
				a.prefSaveMu.Lock()
				defer a.prefSaveMu.Unlock()
				if a.mouseTakeoverSeq.Load() != mySeq {
					return
				}
				if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
					c.UI.MouseTakeoverMode = nextMode
				}); err != nil {
					if a.Logger != nil {
						a.Logger.Warn("persist mouse takeover mode failed", "err", err)
					}
					if a.mouseTakeoverSeq.Load() != mySeq {
						return
					}
					if a.Dispatcher != nil && a.Settings != nil {
						a.Dispatcher.Post(WindowRoleSettings, func() {
							if a.Settings == nil || a.mouseTakeoverSeq.Load() != mySeq {
								return
							}
							if a.Settings.MouseTakeoverMode != nil {
								a.Settings.MouseTakeoverMode.Set(prevMode)
							}
							if a.Settings.FeedbackError != nil {
								a.Settings.FeedbackError.Set(true)
							}
							if a.Settings.FeedbackText != nil {
								a.Settings.FeedbackText.Set(err.Error())
							}
						})
					}
				}
			}(seq, prev, norm)
		}
		a.Settings.OnOpenExecPermSettings = openExecPermSettings
		a.Settings.OnRetryEnableExec = retryEnableExec
		a.LiveBar.OnConfirmEnableExec = func() {
			if buildflags.DisableControlledExecution {
				a.setExecStatus(false, "", "", "")
				return
			}
			a.ipcMu.Lock()
			lc := a.launcherClient
			a.ipcMu.Unlock()
			if lc == nil {
				a.setExecStatus(false, a.currentExecTier(), "", copyFor(a.LiveBar.Lang.Get()).ExecErrGeneric)
				return
			}
			tier := a.Core.Config().Execution.EffectiveApprovalTier()
			if tier == config.ApprovalPolicyFullAuto {
				tier = config.ApprovalPolicyRelaxedSafe
			}
			seq := a.execPolicySeq.Add(1)
			isCurrent := func() bool { return a.execPolicySeq.Load() == seq }
			go func(client *uiclient.LauncherClient, wantTier config.ApprovalPolicyTier) {
				a.execPolicyMu.Lock()
				defer a.execPolicyMu.Unlock()
				if !isCurrent() {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				st, err := client.EnableExecutionWithTier(ctx, true, string(wantTier))
				if err != nil {
					a.Logger.Warn("enable controlled execution failed", "err", err)
					permTarget := classifyExecPermTarget(err.Error())
					if isCurrent() {
						a.setExecStatus(false, string(wantTier), permTarget, formatExecEnableError(a.lastLanguageOrDefault(), err))
					}
					return
				}
				if st.ApprovalPID > 0 {
					a.Core.SetExtraExcludePIDs([]int{st.ApprovalPID})
				}
				if st.BrokerTicketPath == "" {
					// Codex P1-24 / P1-11: Roll back execution plane if RoleUI read ticket is missing;
					// only clear ApprovalPID capture exclusion when DisableExecution succeeds.
					rbErr := a.rollbackExecution(client, "confirm enable missing broker ticket")
					if isCurrent() {
						hint := copyFor(a.lastLanguageOrDefault()).ExecErrTicketMissing
						if rbErr != nil {
							hint = copyFor(a.lastLanguageOrDefault()).ExecErrCleanup
						}
						a.setExecStatus(false, string(wantTier), "", hint)
					}
					return
				}
				bc, bErr := uiclient.DialBrokerTicket(ctx, st.BrokerTicketPath)
				if bErr != nil {
					a.Logger.Warn("connect RoleUI broker read client failed; rolling back execution", "err", bErr)
					rbErr := a.rollbackExecution(client, "confirm enable broker dial failed")
					if isCurrent() {
						hint := copyFor(a.lastLanguageOrDefault()).ExecErrAuth
						if rbErr != nil {
							hint = copyFor(a.lastLanguageOrDefault()).ExecErrCleanup
						}
						a.setExecStatus(false, string(wantTier), "", hint)
					}
					return
				}
				if !isCurrent() {
					_ = bc.Close()
					return
				}
				a.attachBrokerReadClient(bc)
				appliedTier := normalizeKnownApprovalTier(st.ApprovalTier)
				if appliedTier == "" {
					appliedTier = string(wantTier)
				}
				a.execModeActive.Store(true)
				a.execTierAtomic.Store(appliedTier)
				if isCurrent() {
					a.setExecStatus(true, appliedTier, "", "")
				}
			}(lc, tier)
		}
		a.LiveBar.OnDisableExec = func() {
			a.applyExecutionPolicy(config.ExecutionModeReadOnly, config.ApprovalPolicyTier(a.currentExecTier()))
		}
		a.Settings.OnRequestDisableExec = func() {
			if a.LiveBar.OnDisableExec != nil {
				a.LiveBar.OnDisableExec()
			}
		}

		// Connect to dive-launcher control socket when spawned under dive-launcher (optional; standalone cmd/dive stays pure M1).
		if a.opts.LauncherTicketPointer != "" || a.opts.LauncherTicketPath != "" {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				var lc *uiclient.LauncherClient
				var err error
				if a.opts.LauncherTicketPointer != "" {
					lc, err = uiclient.DialLauncherTicketPointer(ctx, a.opts.LauncherTicketPointer, 8*time.Second)
				} else {
					lc, err = uiclient.DialLauncherTicket(ctx, a.opts.LauncherTicketPath)
				}
				if err != nil {
					a.Logger.Warn("connect to dive-launcher control IPC failed; staying in pure read-only tutor mode", "err", err)
					return
				}
				// Codex P1-24: Verify first authenticated Status response BEFORE publishing LauncherConnected=true!
				st, sErr := lc.Status(ctx)
				if sErr != nil {
					_ = lc.Close()
					a.Logger.Warn("launcher mutual auth status check failed; staying in pure read-only tutor mode", "err", sErr)
					return
				}
				a.ipcMu.Lock()
				a.launcherClient = lc
				a.ipcMu.Unlock()
				a.syncLauncherConnected(true)
				startSeq := a.execPolicySeq.Load()

				if st.Mode == "starting" {
					a.Dispatcher.Post(WindowRoleLiveBar, func() {
						if a.LiveBar != nil && a.LiveBar.ExecStarting != nil {
							a.LiveBar.ExecStarting.Set(true)
						}
					})
					pollDeadline := time.Now().Add(25 * time.Second)
					ticker := time.NewTicker(150 * time.Millisecond)
					for st.Mode == "starting" && time.Now().Before(pollDeadline) {
						select {
						case <-a.done:
							ticker.Stop()
							return
						case <-lc.Done():
							st.Mode = ""
						case <-ticker.C:
							pollCtx, pollCancel := context.WithTimeout(context.Background(), 2*time.Second)
							nextSt, pErr := lc.Status(pollCtx)
							pollCancel()
							if pErr != nil {
								a.Logger.Warn("poll launcher startup status failed", "err", pErr)
								continue
							}
							st = nextSt
						}
					}
					ticker.Stop()
				}

				// Guard startup status reconciliation under execPolicyMu and release before blocking on <-lc.Done().
				func() {
					a.execPolicyMu.Lock()
					defer a.execPolicyMu.Unlock()
					if a.execPolicySeq.Load() != startSeq {
						return
					}
					a.applyLauncherLocalSTT(st)
					a.applyWindowLockState(st.WindowLockEnabled, st.LockedAppLabel)
					cfgTier := config.ApprovalPolicyRelaxedSafe
					if a.Core != nil {
						cfgTier = a.Core.Config().Execution.EffectiveApprovalTier()
					}
					lang := a.lastLanguageOrDefault()

					switch st.Mode {
					case "controlled_exec":
						if strings.TrimSpace(st.BrokerTicketPath) == "" {
							ticketCtx, ticketCancel := context.WithTimeout(context.Background(), 5*time.Second)
							ticketSt, tErr := lc.StatusWithBrokerTicket(ticketCtx)
							ticketCancel()
							if tErr != nil {
								a.Logger.Warn("fetch startup RoleUI broker ticket failed", "err", tErr)
							} else {
								if strings.TrimSpace(ticketSt.BrokerTicketPath) != "" {
									st.BrokerTicketPath = ticketSt.BrokerTicketPath
								}
								if ticketSt.ApprovalPID > 0 {
									st.ApprovalPID = ticketSt.ApprovalPID
								}
								if strings.TrimSpace(ticketSt.ApprovalTier) != "" {
									st.ApprovalTier = ticketSt.ApprovalTier
								}
							}
						}
						if a.execPolicySeq.Load() != startSeq {
							return
						}
						if st.ApprovalPID > 0 && a.Core != nil {
							a.Core.SetExtraExcludePIDs([]int{st.ApprovalPID})
						}
						a.ipcMu.Lock()
						hasBC := a.brokerClient != nil
						a.ipcMu.Unlock()
						if !hasBC {
							if strings.TrimSpace(st.BrokerTicketPath) == "" {
								rbErr := a.rollbackExecution(lc, "startup missing broker ticket")
								if a.execPolicySeq.Load() == startSeq {
									hint := copyFor(lang).ExecErrTicketMissing
									if rbErr != nil {
										hint = copyFor(lang).ExecErrCleanup
									}
									a.setExecStatus(false, string(cfgTier), "", hint)
								}
								return
							}
							dialCtx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
							bc, bErr := uiclient.DialBrokerTicket(dialCtx, st.BrokerTicketPath)
							dialCancel()
							if bErr != nil {
								a.Logger.Warn("connect RoleUI broker read client on startup failed; rolling back execution", "err", bErr)
								rbErr := a.rollbackExecution(lc, "startup broker dial failed")
								if a.execPolicySeq.Load() == startSeq {
									hint := copyFor(lang).ExecErrAuth
									if rbErr != nil {
										hint = copyFor(lang).ExecErrCleanup
									}
									a.setExecStatus(false, string(cfgTier), "", hint)
								}
								return
							}
							if a.execPolicySeq.Load() != startSeq {
								_ = bc.Close()
								return
							}
							a.attachBrokerReadClient(bc)
						}
						if a.execPolicySeq.Load() != startSeq {
							return
						}
						appliedTier := normalizeKnownApprovalTier(st.ApprovalTier)
						if appliedTier == "" {
							appliedTier = string(cfgTier)
						}
						a.setExecStatus(true, appliedTier, "", "")
					case "failed":
						a.setExecStatus(false, string(cfgTier), "", copyFor(lang).ExecErrCleanup)
					case "starting":
						a.setExecStatus(false, string(cfgTier), "", copyFor(lang).ExecErrGeneric)
					default:
						if strings.TrimSpace(st.LastErrorCode) != "" {
							permTarget := classifyExecPermTarget(st.LastErrorCode)
							a.setExecStatus(false, string(cfgTier), permTarget, formatExecEnableError(lang, errors.New(st.LastErrorCode)))
						} else {
							a.setExecStatus(false, string(cfgTier), "", "")
						}
					}
				}()
				<-lc.Done()
				a.ipcMu.Lock()
				if a.launcherClient == lc {
					a.launcherClient = nil
				}
				bc := a.brokerClient
				a.brokerClient = nil
				a.ipcMu.Unlock()
				a.stopExecTaskPoller()
				a.clearExecTaskUIState(false)
				a.stopExecutionVisualPoller()
				if a.OverlayManager != nil {
					a.OverlayManager.ClearExecutionVisual()
				}
				if bc != nil {
					_ = bc.Close()
				}
				// Codex P1-16 & Audit P1-1: Stop active screen sharing AND exit cleanly if parent dive-launcher dies unexpectedly
				// so `dive` never stays behind as a macOS orphan process.
				a.clearLastSubmittedDraftAndUI()
				a.Core.StopSession(control.StopSourceDisconnect, "dive-launcher control connection closed")
				a.syncLauncherConnected(false)
				a.setExecStatus(false, a.currentExecTier(), "", "")
				if !quitting.Load() {
					a.Logger.Info("dive-launcher exited; terminating companion UI process cleanly")
					mygo.App.Quit()
				}
			}()
		}

		a.QuickInput.ShowTaskPanelFooter.Set(true)
		a.QuickInput.VoiceEnabled.Set(a.Core.Config().Audio.MicEnabled)
		a.QuickInput.OnClose = closeIslandSheet
		a.QuickInput.OnOpenControlCenter = func() {
			closeIslandSheet()
			openControlCenter(TabModels)
		}
		a.QuickInput.OnReplayTask = func(prompt string) {
			if a.QuickInput.ErrorText != nil {
				a.QuickInput.ErrorText.Set("")
			}
			if a.QuickInput.StatusHint != nil {
				a.QuickInput.StatusHint.Set("")
			}
			if a.QuickInput.OnSubmit != nil {
				a.QuickInput.OnSubmit(prompt)
			}
		}
		a.QuickInput.OnUndoLastTask = func() {
			if !a.isExecModeActive() {
				a.postWindowLockHint(v0715Label(a.currentLangSnapshot(), "undo_requires_exec"))
				return
			}
			go a.handleUndoCommandAsync()
		}
		a.QuickInput.OnToggleVoice = func() {
			if a.QuickInput.VoiceEnabled != nil {
				next := !a.QuickInput.VoiceEnabled.Peek()
				a.QuickInput.VoiceEnabled.Set(next)
				if a.QuickInput.QuickSettings != nil {
					if a.QuickInput.QuickSettings.VoiceEnabled != nil {
						a.QuickInput.QuickSettings.VoiceEnabled.Set(next)
					}
					if a.QuickInput.QuickSettings.OnVoiceEnabledChange != nil {
						a.QuickInput.QuickSettings.OnVoiceEnabledChange(next)
					}
				}
			}
		}
		a.QuickInput.OnHideBar = func() {
			closeIslandSheetWithMode(true)
		}
		a.QuickInput.OnStop = func() {
			a.playEarcon(EarconStop)
			a.clearLastSubmittedDraftAndUI()
			a.propagateEmergencyStop("IslandSheet Stop button")
			a.cancelControlledExecTaskIfActive()
			a.enqueueSessionAction(func() {
				a.Core.StopSession(control.StopSourceLiveBarButton, "user clicked Stop in IslandSheet")
				a.triggerTrayRefresh()
			})
		}
		a.QuickInput.OnRetryLastVoice = func() {
			a.retryLastVoiceTakeAsync()
		}
		a.QuickInput.OnDraftNonEmpty = func() {
			a.cancelIslandDoneTimer()
			a.cancelPendingRealtimeVoiceExec()
			a.resetSTTCoalescer()
		}
		a.QuickInput.OnToggleMic = func() {
			if a.aiNotConnected() {
				a.showAINotConnected()
				return
			}
			a.handleQuickInputToggleMic()
		}
		a.QuickInput.OnCancelMic = a.handleCancelUnifiedMic
		a.QuickInput.OnLocalCommand = func(cmd LocalCommandAction) bool {
			switch cmd {
			case LocalCmdNextStep:
				if !a.hasActiveSkillRun() || a.Settings == nil || a.Settings.Skills == nil || a.Settings.Skills.OnNextStep == nil {
					if a.QuickInput.ErrorText != nil {
						a.QuickInput.ErrorText.Set(v071Label(a.QuickInput.Lang.Get(), "err_no_active_skill_next"))
					}
					return false
				}
				a.Settings.Skills.OnNextStep()
				return true
			case LocalCmdPrevStep:
				if !a.hasActiveSkillRun() || a.Settings == nil || a.Settings.Skills == nil || a.Settings.Skills.OnPrevStep == nil {
					if a.QuickInput.ErrorText != nil {
						a.QuickInput.ErrorText.Set(v071Label(a.QuickInput.Lang.Get(), "err_no_active_skill_prev"))
					}
					return false
				}
				a.Settings.Skills.OnPrevStep()
				return true
			case LocalCmdReplayMarks:
				hasSkill := a.hasActiveSkillRun() && a.Settings != nil && a.Settings.Skills != nil && a.Settings.Skills.OnRedrawCue != nil
				if !hasSkill && !overlayManagerHasAnnotations(a.OverlayManager) {
					if a.QuickInput.ErrorText != nil {
						a.QuickInput.ErrorText.Set(v071Label(a.QuickInput.Lang.Get(), "err_no_annotations_replay"))
					}
					return false
				}
				if hasSkill {
					a.Settings.Skills.OnRedrawCue()
				}
				return true
			case LocalCmdClearMarks:
				a.clearNumberBadges()
				if a.OverlayManager != nil {
					a.OverlayManager.NotifyNewTurnStarted()
				}
				return true
			case LocalCmdShowNumbers:
				return a.handleShowNumberBadges()
			case LocalCmdHideNumbers:
				a.clearNumberBadges()
				if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
					a.QuickInput.StatusHint.Set(v078For(a.QuickInput.Lang.Get()).NumberBadgeClearedHint)
				}
				return true
			case LocalCmdLockWindow:
				return a.toggleWindowLockWithFeedback(true)
			case LocalCmdUnlockWindow:
				return a.toggleWindowLockWithFeedback(false)
			case LocalCmdPause:
				a.clearLastSubmittedDraftAndUI()
				a.Core.InterruptReply(control.StopSourceLiveBarButton, "local command pause")
				return true
			case LocalCmdResume:
				a.enqueueSessionAction(func() {
					resumed, err := a.Core.ResumePausedSession()
					if err != nil {
						a.Logger.Warn("resume paused session failed", "err", err)
						return
					}
					if resumed {
						return
					}
					if _, active := a.Core.ActivePolicy(); active {
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
								a.QuickInput.StatusHint.Set(v071Label(a.QuickInput.Lang.Get(), "status_session_already_active"))
							}
						})
						return
					}
					if err := a.Core.StartLiveSession(context.Background()); err != nil {
						a.Logger.Warn("start live session from resume failed", "err", err)
					}
				})
				return true
			case LocalCmdMute:
				a.handleLocalMute()
				return true
			case LocalCmdUnmute:
				a.handleLocalUnmute()
				return true
			case LocalCmdOpenSkills:
				closeIslandSheet()
				openControlCenter(TabPracticeReplay)
				return true
			case LocalCmdOpenSettings:
				closeIslandSheet()
				openSettings()
				return true
			case LocalCmdSwitchDisplay:
				displays := mygo.Screen.Displays()
				if len(displays) == 0 {
					return false
				}
				go func() {
					_, _ = a.Core.SaveConfigPatch(func(c *config.Config) {
						curID := ""
						if len(c.Share.AuthorizedDisplayIDs) > 0 {
							curID = c.Share.AuthorizedDisplayIDs[0]
						}
						nextIdx := 0
						for i, d := range displays {
							if displayIDString(d) == curID {
								nextIdx = (i + 1) % len(displays)
								break
							}
						}
						nextID := displayIDString(displays[nextIdx])
						c.Share.DefaultShareMode = domain.SharePinnedDisplay
						c.Share.AuthorizedDisplayIDs = []string{nextID}
					})
					a.triggerQuickSettingsSync()
					a.triggerTrayRefresh()
				}()
				return true
			case LocalCmdOpenSandbox:
				closeIslandSheet()
				a.Dispatcher.Post(WindowRoleSandbox, func() {
					a.SandboxPreview.SandboxID.Set(tutor.SandboxFlyerAnnotateID)
					a.SandboxPreview.PassedText.Set("")
					sandboxWin.SetTitle(copyFor(a.SandboxPreview.Lang.Get()).OnbSandboxWindowTitle)
					a.sandboxVisible.Store(true)
					sandboxWin.Show()
					sandboxWin.Focus()
				})
				go func() {
					if err := a.StartSandbox(context.Background(), tutor.SandboxFlyerAnnotateID); err == nil {
						if spec, ok := tutor.SandboxByID(tutor.SandboxFlyerAnnotateID); ok {
							_, _ = a.SubmitSandboxPrompt(context.Background(), spec.PromptEN)
						}
					}
				}()
				return true
			case LocalCmdStop:
				a.playEarcon(EarconStop)
				a.clearLastSubmittedDraftAndUI()
				a.applyWindowLockState(false, "")
				a.propagateEmergencyStop("LocalCommand Stop")
				a.cancelControlledExecTaskIfActive()
				a.enqueueSessionAction(func() {
					a.Core.StopSession(control.StopSourceLiveBarButton, "local command stop")
					a.triggerTrayRefresh()
				})
				return true
			default:
				return false
			}
		}
		a.QuickInput.OnResumeExecTask = func(resumeTaskID string) {
			rid := strings.TrimSpace(resumeTaskID)
			if rid == "" {
				rid = a.peekResumableExecTaskID()
			}
			if rid == "" {
				return
			}
			a.cancelVoiceReplyWait()
			a.clearPendingClarification()
			go func(id string) {
				if _, err := a.resumeControlledExecTask(context.Background(), id, "", nil, ""); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errExecTaskBusy) && a.Logger != nil {
					a.Logger.Warn("resume controlled execution task failed", "err", err)
				}
			}(rid)
		}
		a.QuickInput.OnSubmit = func(text string) {
			a.cancelIslandDoneTimer()
			a.QuickInput.ErrorText.Set("")
			stagedAtts := a.QuickInput.DroppedAttachmentsSnapshot()
			if HasUnconfirmedSensitive(stagedAtts) {
				lang := a.currentLangSnapshot()
				if a.QuickInput.Lang != nil {
					lang = a.QuickInput.Lang.Get()
				}
				if a.QuickInput.ErrorText != nil {
					a.QuickInput.ErrorText.Set(v092Label(lang, "file_drop_sensitive_block"))
				}
				if a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Peek()) == "" {
					a.QuickInput.Draft.Set(text)
				}
				return
			}
			resolved, handledLocal, hint := a.resolveFollowUpOrBadgePrompt(text)
			if handledLocal {
				if a.QuickInput.LastSubmittedText != nil {
					a.QuickInput.LastSubmittedText.Set("")
				}
				if hint != "" && a.QuickInput.StatusHint != nil {
					a.QuickInput.StatusHint.Set(hint)
				}
				return
			}
			var (
				imageAtts []DroppedAttachment
				textAtts  []DroppedAttachment
			)
			for _, att := range stagedAtts {
				if att.Kind == "image" {
					imageAtts = append(imageAtts, att)
				} else {
					textAtts = append(textAtts, att)
				}
			}
			if len(imageAtts) > 0 {
				lang := a.currentLangSnapshot()
				if a.QuickInput.Lang != nil {
					lang = a.QuickInput.Lang.Get()
				}
				qaPrompt := strings.TrimSpace(resolved)
				if qaPrompt == "" {
					qaPrompt = v0120Text(lang, "file_drop_image_default_prompt")
				}
				if len(textAtts) > 0 {
					if fenced := FormatDroppedAttachmentsPrompt(textAtts); fenced != "" {
						qaPrompt = qaPrompt + "\n\n" + fenced
					}
				}
				a.islandBusy.Store(true)
				a.turnBusy.Store(true)
				a.triggerTrayRefresh()
				a.setLiveBarOrbThinking()
				if a.QuickInput.Busy != nil {
					a.QuickInput.Busy.Set(true)
				}
				if a.QuickInput.Mode != nil {
					a.QuickInput.Mode.Set(IslandModeReply)
				}
				go func(origPrompt, prompt string, imgs []DroppedAttachment, curLang Language) {
					imgJPEG, encErr := encodeDroppedImagesAsJPEG(imgs)
					var (
						ans string
						err error
					)
					if encErr != nil {
						err = encErr
					} else if a.Core == nil {
						err = errAINotConnected
					} else {
						callCtx, callCancel := context.WithTimeout(context.Background(), 30*time.Second)
						defer callCancel()
						ans, err = a.runReadOnlyVisionQAWithCLIFallback(callCtx, a.Core.Config(), a.Core.secrets, imgJPEG, prompt, curLang)
					}
					if err != nil {
						a.islandBusy.Store(false)
						a.turnBusy.Store(false)
						a.triggerTrayRefresh()
						a.resetLiveBarOrb()
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.QuickInput == nil {
								return
							}
							if a.QuickInput.Busy != nil {
								a.QuickInput.Busy.Set(false)
							}
							if a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Peek()) == "" {
								a.QuickInput.Draft.Set(origPrompt)
							}
							uiLang := curLang
							if a.QuickInput.Lang != nil {
								uiLang = a.QuickInput.Lang.Get()
							}
							switch {
							case encErr != nil:
								a.QuickInput.ErrorText.Set(v0120Text(uiLang, "file_drop_image_encode_failed"))
							case errors.Is(err, errAINotConnected):
								if a.QuickInput.AINotConnected != nil {
									a.QuickInput.AINotConnected.Set(true)
								}
								a.QuickInput.ErrorText.Set(v0120Text(uiLang, "file_drop_image_no_vision"))
							default:
								iss := control.ClassifyError(err)
								a.QuickInput.ErrorText.Set(iss.Title(string(uiLang)))
							}
							openIslandSheetWithOptions(IslandModePrompt, false)
						})
						return
					}
					submittedAt := time.Now().Format("15:04")
					a.postReadOnlyReply(ans)
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput != nil {
							a.QuickInput.ClearDroppedAttachments()
							a.QuickInput.AddRecentTask(origPrompt, submittedAt, false)
						}
					})
				}(text, qaPrompt, imageAtts, lang)
				return
			}
			if a.isExecModeActive() {
				if blocked, guardHint := a.peekClarifyInterrogativeGuard(resolved); blocked {
					if a.QuickInput.LastSubmittedText != nil {
						a.QuickInput.LastSubmittedText.Set("")
					}
					if guardHint != "" && a.QuickInput.StatusHint != nil {
						a.QuickInput.StatusHint.Set(guardHint)
					}
					return
				}
				if a.isExecTaskActiveOrSubmitting() && !a.hasPendingClarify() && isReadOnlyScreenQuestion(resolved) {
					if a.QuickInput.LastSubmittedText != nil {
						a.QuickInput.LastSubmittedText.Set("")
					}
					qaPrompt := resolved
					if len(stagedAtts) > 0 {
						if fenced := FormatDroppedAttachmentsPrompt(stagedAtts); fenced != "" {
							qaPrompt = qaPrompt + "\n\n" + fenced
						}
					}
					go a.runParallelScreenQA(a.sessionScopedContext(), qaPrompt)
					return
				}
			}
			outboundPrompt := resolved
			if len(stagedAtts) > 0 {
				if fenced := FormatDroppedAttachmentsPrompt(stagedAtts); fenced != "" {
					outboundPrompt = outboundPrompt + "\n\n" + fenced
				}
			}
			a.islandBusy.Store(true)
			a.turnBusy.Store(true)
			a.triggerTrayRefresh()
			a.setLiveBarOrbThinking()
			if a.QuickInput.Busy != nil {
				a.QuickInput.Busy.Set(true)
			}
			var submittedReadOnlyGen uint64
			if a.isExecModeActive() {
				// Opensky BAR-3: immediately yield keyboard focus back to the previous foreground app
				// before observing/acting, while keeping non-focusable LiveBar visible at top-center with Stop.
				closeIslandSheet()
			} else if a.QuickInput.Mode != nil {
				a.readOnlyTurnMu.Lock()
				a.readOnlyTurnGen++
				submittedReadOnlyGen = a.readOnlyTurnGen
				a.readOnlyTurnID = ""
				a.readOnlyTurnPending = true
				a.readOnlyTurnMu.Unlock()
				a.beginSlowConnRequest()
				a.QuickInput.Mode.Set(IslandModeReply)
			}
			go func(origPrompt, execPrompt string, roGen uint64, hasAtts bool) {
				turnID, err := a.submitActivePromptWithOrigin(context.Background(), execPrompt, origPrompt)
				if roGen != 0 {
					a.readOnlyTurnMu.Lock()
					if a.readOnlyTurnGen == roGen {
						a.readOnlyTurnPending = false
						if err == nil && turnID != "" {
							a.readOnlyTurnID = turnID
						}
					}
					a.readOnlyTurnMu.Unlock()
				}
				if err != nil {
					if errors.Is(err, errExecTaskBusy) {
						a.Logger.Warn("prompt submission rejected: controlled execution task busy", "epoch", a.Epochs.Current())
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							a.QuickInput.ErrorText.Set(copyFor(a.QuickInput.Lang.Get()).ExecErrTaskBusy)
							openIslandSheetWithOptions(IslandModePrompt, false)
						})
						return
					}
					if errors.Is(err, ErrThirdPartyAIConsentRequired) {
						a.islandBusy.Store(false)
						a.turnBusy.Store(false)
						a.resetLiveBarOrb()
						a.triggerTrayRefresh()
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.QuickInput.Busy != nil {
								a.QuickInput.Busy.Set(false)
							}
							if a.QuickInput.ErrorText != nil {
								a.QuickInput.ErrorText.Set("")
							}
							closeIslandSheet()
						})
						return
					}
					if errors.Is(err, context.Canceled) && a.isExecModeActive() {
						a.islandBusy.Store(false)
						a.Logger.Info("controlled execution submission cancelled", "epoch", a.Epochs.Current())
						return
					}
					a.islandBusy.Store(false)
					a.turnBusy.Store(false)
					a.triggerTrayRefresh()
					a.resetLiveBarOrb()
					a.Logger.Warn("prompt submission rejected", "epoch", a.Epochs.Current(), "err", err)
					// Audit P0-7 + Shard B P1-1: Never silently drop a failed prompt — restore Draft,
					// preserve ErrorText while re-opening IslandSheet, and set localized error cleanly.
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput.Busy != nil {
							a.QuickInput.Busy.Set(false)
						}
						if a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Peek()) == "" {
							a.QuickInput.Draft.Set(origPrompt)
						}
						switch {
						case errors.Is(err, errAINotConnected):
							a.QuickInput.AINotConnected.Set(true)
						case errors.Is(err, errExecNoLauncher):
							a.QuickInput.ErrorText.Set(copyFor(a.QuickInput.Lang.Get()).ExecErrNoLauncher)
						case errors.Is(err, errExecShareDisabled):
							a.QuickInput.ErrorText.Set(copyFor(a.QuickInput.Lang.Get()).ExecErrShareDisabled)
						default:
							iss := control.ClassifyError(err)
							a.QuickInput.ErrorText.Set(iss.Title(string(a.QuickInput.Lang.Get())))
						}
						openIslandSheetWithOptions(IslandModePrompt, false)
					})
					return
				}
				a.Logger.Info("turn submitted", "epoch", a.Epochs.Current(), "turn", turnID, "len", len(execPrompt))
				canUndo := a.isExecModeActive()
				submittedAt := time.Now().Format("15:04")
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					if a.QuickInput != nil {
						if hasAtts {
							a.QuickInput.ClearDroppedAttachments()
						}
						a.QuickInput.AddRecentTask(origPrompt, submittedAt, canUndo)
					}
				})
			}(text, outboundPrompt, submittedReadOnlyGen, len(stagedAtts) > 0)
		}

		// Sync & wire 8-row instant-apply QuickSettings drawer (ZERO Save button).
		syncQuickSettings := func() {
			if a.QuickInput == nil || a.QuickInput.QuickSettings == nil {
				return
			}
			cfg := a.Core.Config()
			hasActiveKey := false
			if has, err := a.Core.HasPrimaryAPIKey(cfg.Provider); err == nil {
				hasActiveKey = has
			}
			ready := isProviderReadyForConfig(cfg, hasActiveKey)
			summary := ""
			if ready {
				summary = summarizeActiveProvider(cfg)
			}
			lang := a.currentLangSnapshot()
			cards := buildQuickSettingsAIModelCards(lang, cfg, func(sk config.SecretKey) bool {
				has, err := a.Core.HasAPIKey(sk)
				return err == nil && has
			})
			a.skillsMu.Lock()
			reg := a.skillsReg
			a.skillsMu.Unlock()
			skillItems := quickSettingsSkillsFromRegistry(reg)
			var perms control.PermissionSnapshot
			if v, ok := a.lastPerms.Load().(control.PermissionSnapshot); ok {
				perms = v
			}
			shortcutDisp := formatShortcutDisplayLabel(cfg.UI.EffectiveTogglePTTHotkey())
			reqProviders := RequiredThirdPartyAIProviders(cfg)
			consentActive := len(reqProviders) > 0
			consentSummary := formatQuickSettingsCloudSummary(lang, reqProviders)
			routingPreset := routingPresetForConfig(cfg)
			stylePending := a.Core.ResponseStyleAwaitsNewSession()
			costCompact := a.sessionCostCompact(lang)
			budgetSummary := formatSessionBudgetSummary(lang, cfg.Budget)
			if costCompact != "" {
				budgetSummary = costCompact + " · " + budgetSummary
			}
			if !a.opts.SmokeExit {
				mygo.RunOnMain(func() {
					openLogin := mygo.App.OpenAtLogin()
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						if a.QuickInput != nil && a.QuickInput.QuickSettings != nil && a.QuickInput.QuickSettings.OpenAtLogin != nil {
							a.QuickInput.QuickSettings.OpenAtLogin.Set(openLogin)
						}
					})
				})
			}
			a.ipcMu.Lock()
			lcConnected := a.launcherClient != nil
			a.ipcMu.Unlock()
			execActive := a.isExecModeActive()
			execTier := a.currentExecTier()
			if execTier == "" {
				execTier = string(cfg.Execution.EffectiveApprovalTier())
			}
			execPerm := a.currentExecPermNeeded()
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.QuickInput != nil {
					if a.QuickInput.LauncherConnected != nil {
						a.QuickInput.LauncherConnected.Set(lcConnected)
					}
					if a.QuickInput.ExecMode != nil {
						a.QuickInput.ExecMode.Set(execActive)
					}
					if a.QuickInput.ApprovalTier != nil {
						a.QuickInput.ApprovalTier.Set(execTier)
					}
					if a.QuickInput.ExecPermNeeded != nil {
						a.QuickInput.ExecPermNeeded.Set(execPerm)
					}
				}
				if cfg.Provider.Active != config.ProviderMock && a.QuickInput.AINotConnected != nil {
					a.QuickInput.AINotConnected.Set(false)
				}
				qs := a.QuickInput.QuickSettings
				qs.AIConfigured.Set(ready)
				qs.AISummary.Set(summary)
				qs.RoutingPreset.Set(routingPreset)
				setStyleSessionNotice(qs, stylePending)
				qs.ModelCards.Set(cards)
				qs.VoiceEnabled.Set(cfg.Audio.MicEnabled)
				if a.QuickInput != nil && a.QuickInput.VoiceEnabled != nil {
					a.QuickInput.VoiceEnabled.Set(cfg.Audio.MicEnabled)
				}
				qs.AutoListen.Set(cfg.Audio.HandsFreeEnabled)
				if qs.SystemAudioEnabled != nil {
					qs.SystemAudioEnabled.Set(cfg.Audio.EffectiveSystemAudioEnabled())
				}
				qs.EarconsEnabled.Set(cfg.UI.EffectiveEarconsEnabled())
				if qs.ActionMotionMode != nil {
					qs.ActionMotionMode.Set(cfg.UI.EffectiveActionFeedbackMotion())
				}
				if qs.LauncherConnected != nil {
					qs.LauncherConnected.Set(lcConnected)
				}
				if qs.ExecMode != nil {
					qs.ExecMode.Set(execActive)
				}
				if qs.ApprovalTier != nil {
					qs.ApprovalTier.Set(execTier)
				}
				if qs.ExecPermNeeded != nil {
					qs.ExecPermNeeded.Set(execPerm)
				}
				qs.CloudConsentActive.Set(consentActive)
				qs.CloudConsentSummary.Set(consentSummary)
				qs.SessionBudgetSummary.Set(budgetSummary)
				if qs.WindowLockEnabled != nil {
					qs.WindowLockEnabled.Set(a.windowLockEnabled.Load())
				}
				if qs.LockedAppLabel != nil {
					qs.LockedAppLabel.Set(a.currentLockedAppLabel())
				}
				qs.ShortcutLabel.Set(shortcutDisp)
				qs.ShowIn.Set(QuickSettingsShowIn(cfg.UI.EffectiveShowInMode()))
				if a.opts.SmokeExit {
					qs.OpenAtLogin.Set(false)
				}
				if qs.CustomInstructions != nil && qs.CustomInstructions.Peek() == qs.lastAppliedInstructions {
					qs.CustomInstructions.Set(cfg.UI.CustomInstructions)
					qs.MarkCustomInstructionsApplied(cfg.UI.CustomInstructions)
				}
				if skillItems != nil {
					qs.Skills.Set(skillItems)
					qs.AvailableSkillCount.Set(len(skillItems))
				}
				qs.ScreenPermissionOK.Set(perms.ScreenGranted())
				qs.MicPermissionOK.Set(perms.MicGranted())
			})
			a.Dispatcher.Post(WindowRoleOnboarding, func() {
				if a.Onboarding != nil {
					if a.Onboarding.ShortcutLabel != nil {
						a.Onboarding.ShortcutLabel.Set(shortcutDisp)
					}
					if a.Onboarding.TextOnlyMode != nil {
						a.Onboarding.TextOnlyMode.Set(!cfg.Audio.MicEnabled)
					}
				}
			})
			a.Dispatcher.Post(WindowRoleSettings, func() {
				if a.Settings != nil && a.Settings.SessionCostText != nil {
					a.Settings.SessionCostText.Set(costCompact)
				}
			})
		}
		a.onSyncQuickSettingsFunc.Store(syncQuickSettings)
		if qs := a.QuickInput.QuickSettings; qs != nil {
			if !a.opts.SmokeExit {
				qs.OpenAtLogin.Set(mygo.App.OpenAtLogin())
			}
			qs.OnSwitchAIModel = func(cardID string) {
				go a.switchAIModel(cardID, func(targetPlatform config.PlatformID) {
					mygo.RunOnMain(func() {
						a.Dispatcher.Post(WindowRoleOnboarding, func() {
							setOnboardingPlatform(a.Onboarding, targetPlatform)
							a.Onboarding.ChooseAISubview.Set(onboardingSubviewForPlatform(targetPlatform))
							a.Onboarding.Step.Set(control.OnboardingStepProviderSetup)
						})
						openOnboarding()
					})
				}, syncQuickSettings, refreshTray)
			}
			qs.OnRoutingPresetChange = func(preset string) {
				seq := a.routingPresetSeq.Add(1)
				go func(mySeq uint64, p string) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.routingPresetSeq.Load() != mySeq {
						return
					}
					if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
						switch p {
						case "fast":
							c.Audio.TurnStyle = config.TurnStyleConciseFast
							c.Decision.VerifyMode = config.VerifyModeOSOnly
						case "smart":
							c.Audio.TurnStyle = config.TurnStyleTutorPatient
							if c.Decision.VerifyMode != config.VerifyModeDualBrainBlind {
								c.Decision.VerifyMode = config.VerifyModeOSThenVLM
							}
						default:
							c.Audio.TurnStyle = config.TurnStyleTutorPatient
							c.Decision.VerifyMode = config.VerifyModeOSOnly
						}
					}); err != nil {
						a.Logger.Warn("persist routing preset failed", "preset", p, "err", err)
						actual := routingPresetForConfig(a.Core.Config())
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.routingPresetSeq.Load() != mySeq || a.QuickInput == nil || a.QuickInput.QuickSettings == nil {
								return
							}
							a.QuickInput.QuickSettings.RoutingPreset.Set(actual)
						})
						return
					}
					if a.routingPresetSeq.Load() == mySeq {
						syncQuickSettings()
					}
				}(seq, preset)
			}
			qs.OnOpenAISetup = func() {
				closeIslandSheet()
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					a.Onboarding.ChooseAISubview.Set("apikey")
					a.Onboarding.Step.Set(control.OnboardingStepProviderSetup)
				})
				openOnboarding()
			}
			qs.OnRunSkill = func(skillID string) {
				if a.Settings != nil && a.Settings.Skills != nil && a.Settings.Skills.OnStartSkill != nil {
					a.Settings.Skills.OnStartSkill(skillID)
				}
				closeIslandSheet()
			}
			qs.OnStartSkillRecorder = func() {
				closeIslandSheet()
				openControlCenter(TabPracticeReplay)
				a.Dispatcher.Post(WindowRoleSettings, func() {
					if a.Settings != nil && a.Settings.Skills != nil && a.Settings.Skills.OnStartRecord != nil {
						a.Settings.Skills.BeginRecording()
						a.Settings.Skills.OnStartRecord()
					}
				})
			}
			qs.OnOpenSkillsManager = func() {
				closeIslandSheet()
				openControlCenter(TabPracticeReplay)
			}
			qs.OnVoiceEnabledChange = func(enabled bool) {
				seq := a.voiceEnabledSeq.Add(1)
				go func(mySeq uint64, val bool) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.voiceEnabledSeq.Load() != mySeq {
						return
					}
					if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
						c.Audio.MicEnabled = val
					}); err != nil {
						a.Logger.Warn("persist voice enabled failed", "err", err)
						actual := a.Core.Config().Audio.MicEnabled
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.voiceEnabledSeq.Load() != mySeq || a.QuickInput == nil {
								return
							}
							if a.QuickInput.VoiceEnabled != nil {
								a.QuickInput.VoiceEnabled.Set(actual)
							}
							if a.QuickInput.QuickSettings != nil && a.QuickInput.QuickSettings.VoiceEnabled != nil {
								a.QuickInput.QuickSettings.VoiceEnabled.Set(actual)
							}
						})
						return
					}
					if a.voiceEnabledSeq.Load() == mySeq {
						syncQuickSettings()
					}
				}(seq, enabled)
			}
			qs.OnAutoListenChange = func(enabled bool) {
				seq := a.autoListenSeq.Add(1)
				go func(mySeq uint64, val bool) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.autoListenSeq.Load() != mySeq {
						return
					}
					if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
						c.Audio.HandsFreeEnabled = val
					}); err != nil {
						a.Logger.Warn("persist auto listen failed", "err", err)
						actual := a.Core.Config().Audio.HandsFreeEnabled
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.autoListenSeq.Load() != mySeq || a.QuickInput == nil || a.QuickInput.QuickSettings == nil {
								return
							}
							a.QuickInput.QuickSettings.AutoListen.Set(actual)
						})
						return
					}
					if a.autoListenSeq.Load() == mySeq {
						syncQuickSettings()
					}
				}(seq, enabled)
			}
			qs.OnSystemAudioEnabledChange = func(enabled bool) {
				if buildflags.IsStoreBuild() {
					return
				}
				seq := a.systemAudioSeq.Add(1)
				go func(mySeq uint64, val bool) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.systemAudioSeq.Load() != mySeq {
						return
					}
					if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
						c.Audio.SystemAudioEnabled = val && !buildflags.IsStoreBuild()
					}); err != nil {
						a.Logger.Warn("persist system audio enabled failed", "err", err)
						actual := a.Core.Config().Audio.EffectiveSystemAudioEnabled()
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.systemAudioSeq.Load() != mySeq || a.QuickInput == nil || a.QuickInput.QuickSettings == nil || a.QuickInput.QuickSettings.SystemAudioEnabled == nil {
								return
							}
							a.QuickInput.QuickSettings.SystemAudioEnabled.Set(actual)
						})
						return
					}
					if a.systemAudioSeq.Load() == mySeq {
						syncQuickSettings()
					}
				}(seq, enabled)
			}
			qs.OnEarconsChange = func(enabled bool) {
				seq := a.earconsSeq.Add(1)
				v := enabled
				go func(mySeq uint64, val bool) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.earconsSeq.Load() != mySeq {
						return
					}
					if err := a.Core.SaveUIPatch(func(u *config.UIConfig) {
						u.EarconsEnabled = &val
					}); err != nil {
						a.Logger.Warn("persist earcons enabled failed", "err", err)
						actual := a.Core.Config().UI.EffectiveEarconsEnabled()
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.earconsSeq.Load() != mySeq || a.QuickInput == nil || a.QuickInput.QuickSettings == nil {
								return
							}
							a.QuickInput.QuickSettings.EarconsEnabled.Set(actual)
						})
					}
				}(seq, v)
			}
			qs.OnSetActionMotionMode = func(mode config.ActionMotionMode) {
				seq := a.actionMotionSeq.Add(1)
				if a.OverlayManager != nil {
					a.OverlayManager.SetActionMotionMode(mode)
				}
				if mode == config.ActionMotionOff {
					a.cancelCursorCompanionAsync()
				}
				go func(mySeq uint64, m config.ActionMotionMode) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.actionMotionSeq.Load() != mySeq {
						return
					}
					if err := a.Core.SaveUIPatch(func(u *config.UIConfig) {
						u.ActionFeedbackMotion = m
					}); err != nil {
						a.Logger.Warn("persist action feedback motion failed", "err", err)
						actual := a.Core.Config().UI.EffectiveActionFeedbackMotion()
						if a.OverlayManager != nil {
							a.OverlayManager.SetActionMotionMode(actual)
						}
						a.syncSystemFluidCursor()
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.actionMotionSeq.Load() != mySeq || a.QuickInput == nil || a.QuickInput.QuickSettings == nil || a.QuickInput.QuickSettings.ActionMotionMode == nil {
								return
							}
							a.QuickInput.QuickSettings.ActionMotionMode.Set(actual)
						})
						return
					}
					a.syncSystemFluidCursor()
				}(seq, mode)
			}
			qs.OnLangChange = func(lang Language) {
				if a.Settings != nil && a.Settings.LangPref != nil {
					a.Settings.LangPref.Set(lang)
				}
				applyResolvedLanguage(lang, lang, true)
			}
			qs.OnRevokeAIConsent = func() {
				go func() {
					if _, err := a.Core.RevokeAllThirdPartyAIConsents(); err != nil {
						a.Logger.Warn("revoke third-party AI consents failed", "err", err)
						syncQuickSettings()
						refreshTray()
						return
					}
					a.Dispatcher.Post(WindowRoleLiveBar, func() {
						if a.LiveBar != nil {
							a.LiveBar.SetAIConsentPending(nil)
						}
					})
					syncQuickSettings()
					refreshTray()
				}()
			}
			qs.OnSelectExecPreset = a.applyExecutionPolicy
			qs.OnToggleWindowLock = func(enabled bool) {
				a.toggleWindowLockWithFeedback(enabled)
			}
			qs.OnRunSelfCheck = func() {
				a.runSelfCheckAsync()
			}
			qs.OnTestMicrophone = func() {
				a.runMicTestAsync()
			}
			if qs.SelfCheckExtra != nil {
				qs.SelfCheckExtra.OnTestVision = func() { a.runVisionProbeAsync() }
				qs.SelfCheckExtra.OnBuildSummary = func() string { return a.buildSelfCheckSummary() }
				qs.SelfCheckExtra.OnPracticeApproval = func() { a.startPracticeApprovalAsync() }
			}
			qs.OnOpenExecPermSettings = openExecPermSettings
			qs.OnRetryEnableExec = retryEnableExec
			qs.OnOpenOSSettings = func(target string) {
				if target == "mic" {
					executeIssueAction(control.ActionOpenMicSettings)
					return
				}
				executeIssueAction(control.ActionOpenScreenSettings)
			}
			qs.OnRevealAppInFinder = func() {
				a.ipcMu.Lock()
				lc := a.launcherClient
				a.ipcMu.Unlock()
				if lc == nil {
					return
				}
				go func(client *uiclient.LauncherClient) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if err := client.RevealAppInFinder(ctx); err != nil {
						a.Logger.Warn("reveal app in Finder failed", "err", err)
					}
				}(lc)
			}
			qs.OnRefreshPermissions = func() {
				refreshPermissionsUI(true)
			}
			qs.OnOpenShortcutEditor = func() {
				closeIslandSheet()
				openControlCenter(TabGeneral)
			}
			qs.OnShowInChange = func(mode QuickSettingsShowIn) {
				seq := a.showInSeq.Add(1)
				val := string(mode)
				go func(mySeq uint64, m QuickSettingsShowIn, raw string) {
					a.prefSaveMu.Lock()
					defer a.prefSaveMu.Unlock()
					if a.showInSeq.Load() != mySeq {
						return
					}
					if err := a.Core.SaveUIPatch(func(u *config.UIConfig) {
						u.ShowInMode = raw
					}); err != nil {
						a.Logger.Warn("persist show-in mode failed", "mode", raw, "err", err)
						actual := QuickSettingsShowIn(a.Core.Config().UI.EffectiveShowInMode())
						a.Dispatcher.Post(WindowRoleQuickInput, func() {
							if a.showInSeq.Load() != mySeq || a.QuickInput == nil || a.QuickInput.QuickSettings == nil {
								return
							}
							a.QuickInput.QuickSettings.ShowIn.Set(actual)
						})
						return
					}
					if !a.opts.SmokeExit && a.showInSeq.Load() == mySeq {
						mygo.RunOnMain(func() {
							if a.showInSeq.Load() != mySeq {
								return
							}
							applyShowInModeOnMain(m, tray)
						})
					}
				}(seq, mode, val)
			}
			qs.OnOpenAtLoginChange = func(enabled bool) {
				if a.opts.SmokeExit {
					return
				}
				if err := mygo.App.SetOpenAtLogin(enabled); err != nil {
					a.Logger.Warn("update open-at-login failed", "err", err)
					actual := mygo.App.OpenAtLogin()
					a.Dispatcher.Post(WindowRoleQuickInput, func() {
						qs.OpenAtLogin.Set(actual)
					})
				}
			}
			qs.OnCustomInstructionsChange = func(text string) {
				a.persistCustomInstructions(text)
			}
			qs.OnOpenFullSettings = func() {
				closeIslandSheet()
				openSettings()
			}
			qs.OnCheckUpdates = func() {
				closeIslandSheet()
				openAbout()
			}
			qs.OnRerunOnboarding = func() {
				closeIslandSheet()
				if a.Onboarding.OnResetGuide != nil {
					a.Onboarding.OnResetGuide()
				} else {
					a.nextProviderSelectionSeq()
					a.platformVerifySeq.Add(1)
					a.cliDiscoverSeq.Add(1)
					a.cliProbeSeq.Add(1)
					a.localProbeSeq.Add(1)
					a.onboardingLocalDLSeq.Store(0)
					st := a.Core.ResetOnboarding()
					a.Dispatcher.Post(WindowRoleOnboarding, func() {
						a.Onboarding.ResetTransientForOnboarding()
						a.Onboarding.SetCompletedSandboxes(st.CompletedSandboxes)
						a.Onboarding.Step.Set(st.Step)
					})
				}
				openOnboarding()
			}
		}
		a.Settings.OnClose = func() {
			a.settingsVisible.Store(false)
			if a.Core != nil {
				a.Core.AbortMicIfOwnedBy(PTTSourceSettings)
			}
			a.Settings.ClearDraft()
			if a.Settings.V041 != nil {
				a.Settings.V041.CancelPendingUpdateCheck()
			}
			settingsWin.Hide()
		}

		runVisualSandboxWithCallback := func(sandboxID string, onResult func(err error)) {
			a.Dispatcher.Post(WindowRoleSandbox, func() {
				a.SandboxPreview.SandboxID.Set(sandboxID)
				a.SandboxPreview.PassedText.Set("")
				sandboxWin.SetTitle(copyFor(a.SandboxPreview.Lang.Get()).OnbSandboxWindowTitle)
				a.sandboxVisible.Store(true)
				sandboxWin.Show()
				sandboxWin.Focus()
			})
			go func(id string) {
				if err := a.StartSandbox(context.Background(), id); err != nil {
					a.Logger.Warn("start visual sandbox failed", "sandbox", id, "err", err)
					if onResult != nil {
						onResult(err)
					}
					return
				}
				if onResult != nil {
					onResult(nil)
				}
				if spec, ok := tutor.SandboxByID(id); ok {
					_, _ = a.SubmitSandboxPrompt(context.Background(), spec.PromptEN)
				}
			}(sandboxID)
		}
		runVisualSandbox := func(sandboxID string) {
			runVisualSandboxWithCallback(sandboxID, nil)
		}
		a.SandboxPreview.OnRerun = runVisualSandbox
		a.Settings.OnRunSandbox = runVisualSandbox

		a.Onboarding.OnOpenExecPermSettings = openExecPermSettings
		a.Onboarding.OnStart = func() {
			a.applyOnboardingHelpMode(a.Onboarding.HelpMode.Peek())
			step := a.Core.AdvanceOnboardingFromWelcome()
			a.Onboarding.StatusMessage.Set("")
			a.Onboarding.Step.Set(step)
			refreshPermissionsUI(false)
		}
		a.Onboarding.OnBack = func() {
			step := a.Core.GoBackOnboarding()
			a.Onboarding.StatusMessage.Set("")
			a.Onboarding.Step.Set(step)
			if step == control.OnboardingStepPermissions {
				refreshPermissionsUI(false)
			}
		}
		a.Onboarding.OnOpenScreenSetting = func() { executeIssueAction(control.ActionOpenScreenSettings) }
		a.Onboarding.OnOpenMicSetting = func() { executeIssueAction(control.ActionOpenMicSettings) }
		a.Onboarding.OnRecheckPerms = func() {
			refreshPermissionsUI(true)
			a.retryOnboardingExecution()
		}
		a.Onboarding.OnRestartAfterTCC = func() { executeIssueAction(control.ActionRestartAfterTCC) }
		a.Onboarding.OnSkipOffline = func() {
			step := a.Core.AdvanceOnboardingFromProvider(true)
			if step == control.OnboardingStepPermissions {
				_, _ = a.Core.CheckAndAdvanceOnboardingPermissions(false, true)
				step = a.Core.OnboardingState().Step
			}
			a.Onboarding.StatusMessage.Set("")
			a.Onboarding.Step.Set(step)
		}
		a.Onboarding.OnContinuePerms = func() {
			ok, advisory := a.Core.CheckAndAdvanceOnboardingPermissions(a.guidedToScreen.Load(), false)
			if ok {
				a.Onboarding.StatusMessage.Set("")
				a.Onboarding.Step.Set(a.Core.OnboardingState().Step)
			} else if advisory != nil {
				a.Onboarding.StatusMessage.Set(advisory.Summary(string(a.Onboarding.Lang.Get())))
			}
			refreshPermissionsUI(false)
			a.retryOnboardingExecution()
		}
		a.Onboarding.OnOpenSettings = openSettings
		a.Onboarding.OnContinueProvider = func() {
			a.Onboarding.StatusMessage.Set("")
			a.Onboarding.Step.Set(a.Core.AdvanceOnboardingFromProvider(false))
		}
		a.Onboarding.OnSkipProvider = func() {
			a.Onboarding.StatusMessage.Set("")
			a.Onboarding.Step.Set(a.Core.AdvanceOnboardingFromProvider(true))
		}
		a.Onboarding.OnRunSandbox = runVisualSandbox
		a.Onboarding.OnTrySandbox = func() {
			runVisualSandbox(tutor.SandboxFlyerAnnotateID)
		}
		a.Onboarding.OnTextOnlyModeChange = func(textOnly bool) {
			micEnabled := !textOnly
			go func() {
				if _, err := a.Core.SaveConfigPatch(func(c *config.Config) {
					c.Audio.MicEnabled = micEnabled
				}); err != nil {
					a.Logger.Warn("persist text-only mode failed", "err", err)
					actual := !a.Core.Config().Audio.MicEnabled
					a.Dispatcher.Post(WindowRoleOnboarding, func() {
						if a.Onboarding != nil && a.Onboarding.TextOnlyMode != nil {
							a.Onboarding.TextOnlyMode.Set(actual)
						}
					})
					return
				}
				syncQuickSettings()
				refreshTray()
			}()
		}
		verifyPlatform := func(platform config.PlatformID, primaryKey, secondaryKey, region, workspaceID, customURL, selectedModel string) {
			selSeq := a.nextProviderSelectionSeq()
			seq := a.platformVerifySeq.Add(1)
			a.Onboarding.ProbeBusy.Set(true)
			a.Onboarding.ProbeStatusText.Set("")
			go a.verifyAndApplyOnboardingPlatformWithGen(seq, selSeq, platform, primaryKey, secondaryKey, region, workspaceID, customURL, selectedModel, syncQuickSettings, refreshTray)
		}
		a.Onboarding.OnVerifyAndApplyPlatformWithModel = verifyPlatform
		a.Onboarding.OnVerifyAndApplyPlatform = func(platform config.PlatformID, primaryKey, secondaryKey, region, workspaceID, customURL string) {
			verifyPlatform(platform, primaryKey, secondaryKey, region, workspaceID, customURL, "")
		}
		a.Onboarding.OnDiscoverCloudModels = a.discoverCloudModelsForOnboarding
		a.Onboarding.OnContinueLocalBackground = func() {
			a.Onboarding.StatusMessage.Set("")
			a.Onboarding.Step.Set(a.Core.AdvanceOnboardingFromProvider(true))
		}
		a.Onboarding.OnProbeLocalBackend = func(backend, endpoint, apiKey string) {
			a.probeOnboardingLocalBackend(backend, endpoint, apiKey)
		}
		a.Onboarding.OnApplyLocalBackend = func(backend, endpoint, apiKey, modelID string) {
			a.applyOnboardingLocalBackend(backend, endpoint, apiKey, modelID, syncQuickSettings, refreshTray)
		}
		a.Onboarding.OnDiscoverCLI = a.discoverCLIAgents
		a.Onboarding.OnSelectCLI = func(agentID string, allowTier2 bool) {
			a.selectCLIAgent(agentID, allowTier2, "", refreshTray)
		}
		a.Onboarding.OnSelectCLIWithModel = func(agentID string, allowTier2 bool, modelID string) {
			a.selectCLIAgent(agentID, allowTier2, modelID, refreshTray)
		}
		if a.Settings != nil && a.Settings.V030 != nil {
			a.Settings.V030.OnDiscoverCLIBridge = a.discoverCLIAgents
			a.Settings.V030.OnSelectCLIBridge = func(agentID string, allowTier2 bool, modelID string) {
				a.selectCLIAgent(agentID, allowTier2, modelID, refreshTray)
			}
			a.Settings.V030.OnDiscoverCloudModels = a.discoverCloudModelsForSettings
		}
		a.Onboarding.OnRevealAppInFinder = func() {
			a.ipcMu.Lock()
			lc := a.launcherClient
			a.ipcMu.Unlock()
			if lc == nil {
				return
			}
			go func(client *uiclient.LauncherClient) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.RevealAppInFinder(ctx); err != nil {
					a.Logger.Warn("reveal app in Finder failed", "err", err)
				}
			}(lc)
		}
		a.Onboarding.OnPollPermissions = func() {
			refreshPermissionsUI(false)
		}
		a.Onboarding.OnTryPrompt = func(prompt string) {
			trimmed := strings.TrimSpace(prompt)
			if trimmed == "" {
				return
			}
			mygo.RunOnMain(func() {
				openIslandSheetWithOptions(IslandModePrompt, false)
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					if a.QuickInput != nil && a.QuickInput.Draft != nil {
						a.QuickInput.Draft.Set(trimmed)
						a.QuickInput.FocusInput()
					}
				})
			})
		}
		a.Onboarding.OnRunCoachTask = func(taskID string) {
			postCoachDone := func(setDone func()) {
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					if a.Onboarding != nil {
						setDone()
					}
				})
			}
			postCoachErr := func(err error) {
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					if a.Onboarding != nil && a.Onboarding.StatusMessage != nil {
						a.Onboarding.StatusMessage.Set(localizedSettingsError(a.Onboarding.Lang.Get(), err))
					}
				})
			}
			switch taskID {
			case "circle":
				runVisualSandboxWithCallback(tutor.SandboxFlyerAnnotateID, func(err error) {
					if err != nil {
						postCoachErr(err)
					}
					// CoachTaskCircleDone is marked strictly inside OnSandboxVerified when res.Passed == true (Shard B P2-3).
				})
			case "skill":
				a.skillsMu.Lock()
				reg := a.skillsReg
				a.skillsMu.Unlock()
				if reg != nil && a.startSkillWithCB != nil {
					if docs := reg.List(); len(docs) > 0 {
						a.startSkillWithCB(docs[0].Name, func(err error) {
							if err != nil {
								postCoachErr(err)
								return
							}
							postCoachDone(func() { a.Onboarding.CoachTaskSkillDone.Set(true) })
						})
						return
					}
				}
				runVisualSandboxWithCallback(tutor.SandboxGuideFinderID, func(err error) {
					if err != nil {
						postCoachErr(err)
					}
					// CoachTaskSkillDone (sandbox fallback) is marked strictly inside OnSandboxVerified when res.Passed == true.
				})
			case "safety":
				runVisualSandboxWithCallback(tutor.SandboxMockFormID, func(err error) {
					if err != nil {
						postCoachErr(err)
					}
					// CoachTaskSafetyDone is marked strictly inside OnSandboxVerified when res.Passed == true (Shard B P2-3).
				})
			}
		}
		a.Onboarding.OnResetGuide = func() {
			a.nextProviderSelectionSeq()
			a.platformVerifySeq.Add(1)
			a.cliDiscoverSeq.Add(1)
			a.cliProbeSeq.Add(1)
			a.localProbeSeq.Add(1)
			a.onboardingLocalDLSeq.Store(0)
			st := a.Core.ResetOnboarding()
			execCfg := a.Core.Config().Execution
			a.Dispatcher.Post(WindowRoleOnboarding, func() {
				if a.Onboarding != nil {
					a.Onboarding.ResetTransientForOnboarding()
					a.Onboarding.syncHelpModeFromConfig(execCfg)
					a.Onboarding.SetCompletedSandboxes(st.CompletedSandboxes)
					a.Onboarding.Step.Set(st.Step)
				}
			})
			refreshPermissionsUI(false)
		}
		a.Onboarding.OnFinish = func() {
			a.onboardingVisible.Store(false)
			a.Core.CompleteOnboarding()
			a.Onboarding.Step.Set(control.OnboardingStepComplete)
			onbWin.Hide()
			sandboxWin.Hide()
			showLiveBar()
		}

		var (
			shortcutMu         sync.Mutex
			activePTTAcc       string
			activeStopAcc      string
			activeCircleAcc    string
			activeDictationAcc string
			pauseState         shortcutPauseState
		)
		runEmergencyStop := func() {
			a.playEarcon(EarconStop)
			a.clearLastSubmittedDraftAndUI()
			a.propagateEmergencyStop("Global Emergency Stop Shortcut")
			a.cancelControlledExecTaskIfActive()
			go func() {
				a.Core.StopSession(control.StopSourceGlobalHotkey, "global emergency stop shortcut")
				a.triggerTrayRefresh()
			}()
		}
		runCircleAsk := func() {
			mygo.RunOnMain(func() {
				triggerCircleAsk()
			})
		}
		runDictation := func() {
			a.handleDictationHotkey(func() {
				mygo.RunOnMain(func() { openIslandSheet(IslandModePrompt) })
			})
		}
		// Pause OS global shortcuts while ui.ShortcutRecorder is actively capturing keys (Pi Shard 3 P1-2),
		// while voice shortcut testing pauses ONLY the voice (PTT) shortcut so Emergency Stop stays active.
		if a.Settings != nil && a.Settings.V041 != nil {
			a.Settings.V041.OnShortcutRecording = func(recording bool) {
				if a.opts.SmokeExit {
					return
				}
				shortcutMu.Lock()
				defer shortcutMu.Unlock()
				reg := mygoShortcutRegistrar{}
				wasPaused := pauseState.pausedForRecord
				pauseState.setFullRecording(reg, recording, activePTTAcc, activeStopAcc, runTogglePTT, runEmergencyStop)
				if !wasPaused && pauseState.pausedForRecord {
					if activeCircleAcc != "" {
						reg.Unregister(activeCircleAcc)
					}
					if activeDictationAcc != "" {
						reg.Unregister(activeDictationAcc)
					}
				} else if wasPaused && !pauseState.pausedForRecord {
					if activeCircleAcc != "" {
						_ = reg.Register(activeCircleAcc, runCircleAsk)
					}
					if activeDictationAcc != "" {
						_ = reg.Register(activeDictationAcc, runDictation)
					}
				}
			}
			a.Settings.V041.OnVoiceShortcutTesting = func(testing bool) {
				if a.opts.SmokeExit {
					return
				}
				islandOnly := a.Settings != nil && a.Settings.V041 != nil &&
					a.Settings.V041.ShortcutIslandOnly != nil && a.Settings.V041.ShortcutIslandOnly.Get()
				shortcutMu.Lock()
				defer shortcutMu.Unlock()
				pauseState.setVoiceTesting(mygoShortcutRegistrar{}, testing, islandOnly, activePTTAcc, runTogglePTT)
			}
			a.Settings.V041.OnDisableGlobalHotkey = func() {
				shortcutMu.Lock()
				defer shortcutMu.Unlock()
				if a.opts.SmokeExit {
					activePTTAcc = ""
					return
				}
				activePTTAcc = disableGlobalPTTHotkey(mygoShortcutRegistrar{}, pauseState.pausedForRecord || pauseState.pausedPTTForTest, activePTTAcc)
				if a.Logger != nil {
					a.Logger.Info("已停用全局语音快捷键，仅通过悬浮岛按钮触发", "island_only", true, "stop_hotkey_retained", activeStopAcc != "")
				}
				a.triggerTrayRefresh()
			}
		}

		applyGlobalShortcutsOnMain := func(wantPTT, wantStop, wantCircle, wantDictation string) error {
			if a.opts.SmokeExit {
				return nil
			}
			islandOnly := a.Settings != nil && a.Settings.V041 != nil &&
				a.Settings.V041.ShortcutIslandOnly != nil && a.Settings.V041.ShortcutIslandOnly.Get()
			shortcutMu.Lock()
			defer shortcutMu.Unlock()
			reg := mygoShortcutRegistrar{}
			nextPTT, nextStop, nextCircle, nextDictation, dictConflict, err := applyQuadrupleHotkeysWithDictationFallback(
				reg, islandOnly, pauseState.pausedForRecord,
				activePTTAcc, activeStopAcc, activeCircleAcc, activeDictationAcc,
				wantPTT, wantStop, wantCircle, wantDictation,
				runTogglePTT, runEmergencyStop, runCircleAsk, runDictation,
			)
			if err != nil {
				a.Logger.Warn("failed to atomically rebind global shortcuts", "ptt", wantPTT, "stop", wantStop, "circle", wantCircle, "dictation", wantDictation, "island_only", islandOnly, "err", err)
				iss := control.NewIssue(control.IssueHotkeyUnavailable)
				a.LiveBar.SetIssue(&iss)
				return err
			}
			if dictConflict {
				a.Logger.Warn("dictation shortcut unavailable due to OS conflict; continuing with PTT/Stop/Circle", "dictation", wantDictation)
				iss := control.NewIssue(control.IssueHotkeyUnavailable)
				a.LiveBar.SetIssue(&iss)
			}
			activePTTAcc = nextPTT
			activeStopAcc = nextStop
			activeCircleAcc = nextCircle
			activeDictationAcc = nextDictation
			if !islandOnly && nextPTT != "" {
				shortcutDisp := formatShortcutDisplayLabel(nextPTT)
				a.Dispatcher.Post(WindowRoleQuickInput, func() {
					if a.QuickInput != nil && a.QuickInput.QuickSettings != nil {
						a.QuickInput.QuickSettings.ShortcutLabel.Set(shortcutDisp)
					}
				})
				a.Dispatcher.Post(WindowRoleOnboarding, func() {
					if a.Onboarding != nil && a.Onboarding.ShortcutLabel != nil {
						a.Onboarding.ShortcutLabel.Set(shortcutDisp)
					}
				})
			}
			a.triggerTrayRefresh()
			return nil
		}

		rollbackGlobalShortcutsOnMain := func(prevPTT, prevStop, prevCircle, prevDictation string) {
			if a.opts.SmokeExit {
				return
			}
			shortcutMu.Lock()
			defer shortcutMu.Unlock()
			reg := mygoShortcutRegistrar{}
			if prevPTT == "" && activePTTAcc != "" {
				reg.Unregister(activePTTAcc)
				activePTTAcc = ""
			}
			if prevStop == "" && activeStopAcc != "" {
				reg.Unregister(activeStopAcc)
				activeStopAcc = ""
			}
			if prevCircle == "" && activeCircleAcc != "" {
				reg.Unregister(activeCircleAcc)
				activeCircleAcc = ""
			}
			if prevDictation == "" && activeDictationAcc != "" {
				reg.Unregister(activeDictationAcc)
				activeDictationAcc = ""
			}
			if prevPTT != "" && prevStop != "" {
				if p, s, c, d, err := RebindGlobalShortcutQuadrupleAtomically(reg, activePTTAcc, activeStopAcc, activeCircleAcc, activeDictationAcc, prevPTT, prevStop, prevCircle, prevDictation, runTogglePTT, runEmergencyStop, runCircleAsk, runDictation); err == nil {
					activePTTAcc, activeStopAcc, activeCircleAcc, activeDictationAcc = p, s, c, d
				}
			} else {
				if prevPTT != "" {
					if p, err := RebindGlobalShortcutAtomically(reg, activePTTAcc, prevPTT, runTogglePTT); err == nil {
						activePTTAcc = p
					}
				}
				if prevStop != "" {
					if s, err := RebindGlobalShortcutAtomically(reg, activeStopAcc, prevStop, runEmergencyStop); err == nil {
						activeStopAcc = s
					}
				}
				if prevCircle != "" {
					if c, err := RebindGlobalShortcutAtomically(reg, activeCircleAcc, prevCircle, runCircleAsk); err == nil {
						activeCircleAcc = c
					}
				}
				if prevDictation != "" {
					if d, err := RebindGlobalShortcutAtomically(reg, activeDictationAcc, prevDictation, runDictation); err == nil {
						activeDictationAcc = d
					}
				}
			}
		}

		// Override OnSaveConfig cleanly so configured global shortcuts rebind transactionally when
		// supported, while NEVER blocking config.json or API key persistence when hotkeys are unchanged
		// or the OS/Wayland desktop portal declines global shortcuts (Issue #7).
		readActiveHotkeys := func() (string, string, string, string) {
			shortcutMu.Lock()
			defer shortcutMu.Unlock()
			return activePTTAcc, activeStopAcc, activeCircleAcc, activeDictationAcc
		}
		applyHotkeys := func(wantPTT, wantStop, wantCircle, wantDictation string) error {
			errCh := make(chan error, 1)
			mygo.RunOnMain(func() {
				errCh <- applyGlobalShortcutsOnMain(wantPTT, wantStop, wantCircle, wantDictation)
			})
			select {
			case err := <-errCh:
				return err
			case <-time.After(3 * time.Second):
				return errors.New("timed out waiting for UI thread to rebind global shortcuts")
			}
		}
		rollbackHotkeys := func(prevPTT, prevStop, prevCircle, prevDictation string) {
			doneCh := make(chan struct{}, 1)
			mygo.RunOnMain(func() {
				rollbackGlobalShortcutsOnMain(prevPTT, prevStop, prevCircle, prevDictation)
				doneCh <- struct{}{}
			})
			select {
			case <-doneCh:
			case <-time.After(2 * time.Second):
			}
		}
		baseOnSaveConfig := a.Settings.OnSaveConfig
		a.Settings.OnSaveConfig = func(cfg config.Config) error {
			prevCfg := a.Core.Config()
			return saveConfigWithGlobalShortcutQuadruple(
				prevCfg,
				cfg,
				a.opts.SmokeExit,
				readActiveHotkeys,
				applyHotkeys,
				rollbackHotkeys,
				baseOnSaveConfig,
			)
		}
		baseOnCommitSettings := a.Settings.OnCommitSettings
		a.Settings.OnCommitSettings = func(req SettingsCommitRequest) SettingsCommitResult {
			if baseOnCommitSettings == nil {
				return SettingsCommitResult{Err: errors.New("settings commit handler unavailable")}
			}
			if req.KeyOnly {
				return baseOnCommitSettings(req)
			}
			prevCfg := a.Core.Config()
			var txRes SettingsCommitResult
			called := false
			err := saveConfigWithGlobalShortcutQuadruple(
				prevCfg,
				req.Config,
				a.opts.SmokeExit,
				readActiveHotkeys,
				applyHotkeys,
				rollbackHotkeys,
				func(cfg config.Config) error {
					called = true
					req.Config = cfg
					txRes = baseOnCommitSettings(req)
					if !txRes.ConfigCommitted {
						return txRes.Err
					}
					// Config is already committed on disk; do not roll back hotkeys if a follow-up key write failed.
					return nil
				},
			)
			if !called {
				zeroStagedKeys(req.StagedKeys)
				txRes.Err = err
			} else if err != nil && txRes.Err == nil {
				txRes.Err = err
			}
			return txRes
		}

		if !a.opts.SmokeExit {
			initCfg := a.Core.Config()
			_ = applyGlobalShortcutsOnMain(
				initCfg.UI.EffectiveTogglePTTHotkey(),
				initCfg.UI.EffectiveEmergencyStopHotkey(),
				initCfg.UI.EffectiveCircleAskHotkey(),
				initCfg.UI.EffectiveDictationHotkey(),
			)
			a.startConfigSyncWatcher(defaultConfigSyncInterval)
		}

		if !a.opts.SmokeExit && (!a.Core.OnboardingState().Completed || a.opts.AfterTCCRestart) {
			a.Core.RecordOnboardingShown()
			refreshPermissionsUI(a.opts.AfterTCCRestart)
			openOnboarding()
		}

		// Offline-only --smoke-exit: zero disk/network touch, polls pure read-only GradeSandbox (Pi P1-4, P2-9).
		if a.opts.SmokeExit {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				targetSandbox := a.Core.ActiveSandboxID()
				if targetSandbox == "" {
					targetSandbox = tutor.SandboxFlyerAnnotateID
				}
				if _, err := a.SubmitSandboxPrompt(ctx, "smoke verify "+targetSandbox); err != nil {
					a.smokeErr.Store(err)
					mygo.App.Quit()
					return
				}
				deadline := time.Now().Add(4 * time.Second)
				for time.Now().Before(deadline) {
					res := a.Core.GradeSandbox(targetSandbox, domain.Point{})
					if res.Passed {
						mygo.App.Quit()
						return
					}
					time.Sleep(25 * time.Millisecond)
				}
				a.smokeErr.Store(fmt.Errorf("smoke-exit: %s deterministic verification did not pass in time", targetSandbox))
				mygo.App.Quit()
			}()
		}
	})

	if err := mygo.App.Run(); err != nil {
		return err
	}
	if v := a.smokeErr.Load(); v != nil {
		if err, ok := v.(error); ok && err != nil {
			return err
		}
	}
	return nil
}

func (a *DesktopApp) sessionScopedContext() context.Context {
	if a == nil || a.done == nil {
		return context.Background()
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-a.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx
}

func (a *DesktopApp) cancelTransientV0102State() {
	if a == nil {
		return
	}
	a.clearStreamingPartialAccumulator()
	a.clearDictationPending()
	if a.parallelQA != nil {
		a.parallelQA.Cancel()
	}
	a.cancelSpeculativePrefill()
	a.clearPendingCircleAsk()
	a.resetCircleAskSafe()
	if a.Dispatcher != nil && a.QuickInput != nil && a.QuickInput.ParallelQAText != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput != nil && a.QuickInput.ParallelQAText != nil {
				a.QuickInput.ParallelQAText.Set("")
			}
		})
	}
}

func (a *DesktopApp) isApprovalChallengeOpen() bool {
	if a == nil {
		return false
	}
	if a.approvalWindowOpen.Load() {
		return true
	}
	a.execTaskStatusMu.Lock()
	awaiting := a.execTaskRunning && strings.EqualFold(strings.TrimSpace(a.execTaskLastStatus.State), "awaiting_approval")
	a.execTaskStatusMu.Unlock()
	return awaiting
}

func (a *DesktopApp) bindPrivacyPauseCallback() {
	if a == nil || a.Core == nil {
		return
	}
	a.Core.SetPrivacyPauseCallback(func(paused bool) {
		if paused {
			a.cancelSpeculativePrefill()
			a.cancelDictationPolish()
		}
		if a.CopilotNotes != nil {
			a.CopilotNotes.SetSensitivePause(paused)
			a.syncCopilotNotesUI()
		}
	})
}

func (a *DesktopApp) cancelDictationPolish() {
	if a == nil {
		return
	}
	a.dictationMu.Lock()
	cancel := a.dictationPolishCancel
	a.dictationPolishCancel = nil
	a.dictationPolishSeq++
	a.dictationMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (a *DesktopApp) clearDictationPending() {
	if a == nil {
		return
	}
	a.dictationMu.Lock()
	cancel := a.dictationAutoCancel
	a.dictationAutoCancel = nil
	polishCancel := a.dictationPolishCancel
	a.dictationPolishCancel = nil
	a.dictationPolishSeq++
	a.dictationOpening = false
	a.dictationAwaiting = false
	a.dictationToken = 0
	a.dictationSeq++
	a.dictationAppID = ""
	a.dictationAppTitle = ""
	a.dictationMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if polishCancel != nil {
		polishCancel()
	}
}

func (a *DesktopApp) tryConsumeDictationTranscript(text string) bool {
	if a == nil {
		return false
	}
	a.dictationMu.Lock()
	if !a.dictationAwaiting {
		a.dictationMu.Unlock()
		return false
	}
	a.dictationAwaiting = false
	a.dictationToken = 0
	appID := a.dictationAppID
	appTitle := a.dictationAppTitle
	a.dictationAppID = ""
	a.dictationAppTitle = ""
	polishFn := a.dictationPolishFn
	a.dictationMu.Unlock()

	if strings.TrimSpace(text) == "" {
		if a.Dispatcher != nil && a.LiveBar != nil {
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.LiveBar != nil {
					a.LiveBar.SetTranscript(v092Label(a.currentLangSnapshot(), "dictation_no_speech"))
				}
			})
		}
		return true
	}
	go a.finishDictationAsync(text, appID, appTitle, polishFn)
	return true
}

func (a *DesktopApp) finishDictationAsync(rawText, appID, appTitle string, polishFn func(context.Context, string) (string, error)) {
	if a == nil || a.Core == nil {
		return
	}
	cfg := a.Core.Config()
	mode := cfg.UI.EffectiveDictationPolishMode()
	polishCtx, polishCancel := context.WithCancel(context.Background())
	a.dictationMu.Lock()
	prevCancel := a.dictationPolishCancel
	a.dictationPolishSeq++
	mySeq := a.dictationPolishSeq
	a.dictationPolishCancel = polishCancel
	a.dictationMu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}
	defer func() {
		polishCancel()
		a.dictationMu.Lock()
		if a.dictationPolishSeq == mySeq {
			a.dictationPolishCancel = nil
		}
		a.dictationMu.Unlock()
	}()
	if a.Core.IsPrivacyPaused() {
		polishFn = nil
		mode = config.DictationPolishOff
	}
	finalText, _ := FinalizeDictationText(
		polishCtx,
		rawText,
		mode,
		appID,
		appTitle,
		cfg.UI.EffectiveGlossary(),
		polishFn,
	)
	a.ipcMu.Lock()
	lc := a.launcherClient
	a.ipcMu.Unlock()
	// Always honor the single-line dictation safety floor (never press Enter/Send via LLM-polished newlines).
	outcome := RouteDictationInsert(context.Background(), lc, finalText, false)
	if outcome.Route == DictationRouteToast {
		a.showDoneToastForDictation(outcome.Text)
		return
	}
	lang := a.currentLangSnapshot()
	a.showResultCard(v092Label(lang, "dictation_result_title"), outcome.Text, v092Label(lang, "dictation_fallback_meta"), true)
}

func (a *DesktopApp) showDoneToastForDictation(_ string) {
	if a == nil || a.DoneToast == nil {
		return
	}
	lang := a.currentLangSnapshot()
	undoKey := "dictation_undo_hint_other"
	if runtime.GOOS == "darwin" {
		undoKey = "dictation_undo_hint_darwin"
	}
	a.DoneToast.Show(v092Label(lang, "dictation_inserted_toast"), v092Label(lang, undoKey))
}

func (a *DesktopApp) showResultCard(title, body, meta string, canInsert bool) {
	if a == nil || a.ResultCard == nil || strings.TrimSpace(body) == "" {
		return
	}
	a.ResultCard.Show(title, body, meta, canInsert)
}

func (a *DesktopApp) tryConsumeCopilotNotesTranscript(text string) bool {
	if a == nil || a.CopilotNotes == nil {
		return false
	}
	snap := a.CopilotNotes.Snapshot()
	if !snap.Running || snap.Paused {
		return false
	}
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return true
	}
	estDur := time.Duration(utf8.RuneCountInString(trimmed)/4) * time.Second
	if estDur < 3*time.Second {
		estDur = 3 * time.Second
	}
	shouldSummarize := a.CopilotNotes.AppendTranscript(trimmed, estDur)
	a.syncCopilotNotesUI()
	if shouldSummarize {
		go func() {
			sCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_, _ = a.CopilotNotes.RequestSummary(sCtx)
			a.syncCopilotNotesUI()
		}()
	}
	return true
}

func fallbackCopilotSummary(transcript string) CopilotSummaryResult {
	lines := strings.Split(transcript, "\n")
	var pts []string
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if idx := strings.Index(line, "] "); idx > 0 && strings.HasPrefix(line, "[") {
			line = strings.TrimSpace(line[idx+2:])
		}
		if line == "" {
			continue
		}
		pts = append(pts, line)
		if len(pts) >= 5 {
			break
		}
	}
	return CopilotSummaryResult{
		KeyPoints:   pts,
		GeneratedAt: time.Now().UTC(),
	}
}

func parseCopilotSummaryResponse(raw, transcript string) CopilotSummaryResult {
	trimmed := strings.TrimSpace(raw)
	if start := strings.Index(trimmed, "{"); start >= 0 {
		if end := strings.LastIndex(trimmed, "}"); end > start {
			var parsed struct {
				KeyPoints   []string `json:"key_points"`
				ActionItems []string `json:"action_items"`
			}
			if err := json.Unmarshal([]byte(trimmed[start:end+1]), &parsed); err == nil && (len(parsed.KeyPoints) > 0 || len(parsed.ActionItems) > 0) {
				return CopilotSummaryResult{
					KeyPoints:   parsed.KeyPoints,
					ActionItems: parsed.ActionItems,
					GeneratedAt: time.Now().UTC(),
				}
			}
		}
	}
	var pts []string
	for _, rawLine := range strings.Split(trimmed, "\n") {
		line := strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(rawLine), "-*•"))
		if line != "" {
			pts = append(pts, line)
		}
		if len(pts) >= 6 {
			break
		}
	}
	if len(pts) == 0 {
		return fallbackCopilotSummary(transcript)
	}
	return CopilotSummaryResult{
		KeyPoints:   pts,
		GeneratedAt: time.Now().UTC(),
	}
}

func (a *DesktopApp) syncCopilotNotesUI() {
	if a == nil || a.CopilotNotes == nil || a.CopilotNotesUI == nil {
		return
	}
	snap := a.CopilotNotes.Snapshot()
	hist, err := a.CopilotNotes.ListHistory()
	apply := func() {
		a.CopilotNotesUI.SetSnapshot(snap)
		if err == nil {
			a.CopilotNotesUI.SetHistory(hist)
		}
	}
	if ctx := a.copilotNotesCtx.Load(); ctx != nil {
		ctx.Post(apply)
		return
	}
	apply()
}

func (a *DesktopApp) handleDictationHotkey(openPrompt func()) {
	if a == nil || a.Core == nil {
		return
	}
	if a.isApprovalChallengeOpen() {
		msg := v092Label(a.currentLangSnapshot(), "dictation_suppressed_approval")
		if a.Dispatcher != nil && a.LiveBar != nil {
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.LiveBar != nil {
					a.LiveBar.SetTranscript(msg)
				}
			})
		}
		return
	}
	if !a.Core.Config().Audio.MicEnabled || a.aiNotConnected() {
		if openPrompt != nil {
			openPrompt()
		}
		return
	}

	a.dictationMu.Lock()
	if a.dictationOpening {
		a.dictationSeq++
		a.dictationOpening = false
		a.dictationAwaiting = false
		cancel := a.dictationAutoCancel
		a.dictationAutoCancel = nil
		a.dictationMu.Unlock()
		if cancel != nil {
			cancel()
		}
		a.setVoiceConnecting(PTTSourceGlobalToggle, false)
		return
	}
	if tok := a.dictationToken; tok != 0 {
		a.dictationToken = 0
		a.dictationAwaiting = true
		a.dictationMu.Unlock()
		a.setVoiceTranscribing(true)
		go func(t uint64) {
			_, submitted, err := a.Core.CommitPTT(context.Background(), PTTSourceGlobalToggle, t)
			if !submitted || err != nil {
				a.clearDictationPending()
				a.setVoiceTranscribing(false)
			}
		}(tok)
		return
	}
	autoCtx, autoCancel := context.WithCancel(context.Background())
	prevCancel := a.dictationAutoCancel
	a.dictationSeq++
	mySeq := a.dictationSeq
	a.dictationOpening = true
	a.dictationAwaiting = false
	a.dictationAutoCancel = autoCancel
	appID, appTitle := "", a.currentLockedAppLabel()
	if a.dictationAppMetaFn != nil {
		appID, appTitle = a.dictationAppMetaFn()
	}
	a.dictationAppID = appID
	a.dictationAppTitle = appTitle
	a.dictationMu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}
	a.setVoiceTranscribing(false)
	a.setVoiceConnecting(PTTSourceGlobalToggle, true)
	if a.Dispatcher != nil && a.LiveBar != nil {
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.LiveBar != nil {
				a.LiveBar.SetTranscript(v092Label(a.currentLangSnapshot(), "dictation_capture_started"))
			}
		})
	}

	go func(seq uint64, ctx context.Context, cancel context.CancelFunc) {
		defer cancel()
		clearOpening := func() {
			if a.dictationSeq == seq {
				a.dictationOpening = false
				a.dictationAutoCancel = nil
			}
		}
		if !a.Core.HasActiveSession() && a.Core.Config().Provider.Active != config.ProviderMock {
			if err := a.enqueueSessionActionErr(ctx, func(runCtx context.Context) error {
				if a.Core.HasActiveSession() {
					return nil
				}
				if err := a.Core.PrecheckPTT(); err != nil {
					return err
				}
				return a.Core.StartLiveSession(runCtx)
			}); err != nil {
				a.dictationMu.Lock()
				clearOpening()
				a.dictationMu.Unlock()
				a.setVoiceConnecting(PTTSourceGlobalToggle, false)
				return
			}
			a.dictationMu.Lock()
			canceled := a.dictationSeq != seq || !a.dictationOpening || ctx.Err() != nil
			if canceled {
				clearOpening()
			}
			a.dictationMu.Unlock()
			if canceled {
				a.setVoiceConnecting(PTTSourceGlobalToggle, false)
				return
			}
		}
		tok, err := a.Core.BeginPTT(PTTSourceGlobalToggle)
		a.dictationMu.Lock()
		if err != nil {
			clearOpening()
			a.dictationMu.Unlock()
			a.setVoiceConnecting(PTTSourceGlobalToggle, false)
			return
		}
		if a.dictationSeq != seq || !a.dictationOpening || ctx.Err() != nil {
			clearOpening()
			a.dictationMu.Unlock()
			a.setVoiceConnecting(PTTSourceGlobalToggle, false)
			a.Core.AbortPTT(PTTSourceGlobalToggle, tok, false)
			return
		}
		a.dictationOpening = false
		a.dictationAutoCancel = nil
		a.dictationToken = tok
		a.dictationAwaiting = true
		a.dictationMu.Unlock()
		a.setVoiceConnecting(PTTSourceGlobalToggle, false)
	}(mySeq, autoCtx, autoCancel)
}

func (a *DesktopApp) postReadOnlyReply(ans string) {
	a.islandBusy.Store(false)
	a.turnBusy.Store(false)
	a.resetLiveBarOrb()
	a.triggerTrayRefresh()
	if !a.opts.SmokeExit && strings.TrimSpace(ans) != "" {
		a.showResultCard(v092Label(a.currentLangSnapshot(), "qa_result_title"), ans, "", false)
	}
	if a.Dispatcher == nil {
		return
	}
	if a.QuickInput != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput != nil {
				a.QuickInput.UpdateStreamingReply(ans)
				if a.QuickInput.Busy != nil {
					a.QuickInput.Busy.Set(false)
				}
			}
		})
	}
	if a.LiveBar != nil {
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.LiveBar != nil {
				a.LiveBar.SetTranscript(ans)
			}
		})
	}
}

// isConfigOrPermissionGuidanceIssue identifies non-critical configuration, provider, or permission
// guidance cards that become redundant while Control Center or Onboarding is open.
// Safety, privacy, exclusion, budget, network, secret-store, and capture-integrity alerts return false
// so they always remain visible above every window.
func isConfigOrPermissionGuidanceIssue(iss *control.Issue) bool {
	if iss == nil || iss.Severity == control.IssueSeverityCritical {
		return false
	}
	switch iss.Code {
	case control.IssueScreenPermissionRequired,
		control.IssueScreenPermissionRestartNeeded,
		control.IssueMicPermissionDenied,
		control.IssueAPIKeyMissing,
		control.IssueAPIKeyRejected,
		control.IssueWorkspaceIDRequired,
		control.IssueHotkeyUnavailable,
		control.IssueSessionNotStarted,
		control.IssueOfflineSandboxTextOnly,
		control.IssueCustomHTTPTextOnly:
		return true
	default:
		return false
	}
}

func (a *DesktopApp) dismissLiveBarGuidanceIssue() {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar == nil || a.LiveBar.ActiveIssue == nil {
			return
		}
		if isConfigOrPermissionGuidanceIssue(a.LiveBar.ActiveIssue.Get()) {
			a.LiveBar.SetIssue(nil)
		}
	})
}

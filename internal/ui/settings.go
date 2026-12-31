package ui

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"github.com/web-casa/divemakeup/internal/buildflags"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/skills"
)

// SettingsTab selects the active section inside Dive Makeup's Unified Control Center.
type SettingsTab int

const (
	TabGeneral SettingsTab = iota
	TabModels
	TabScreenPerms
	TabVoice
	TabPrivacyBudget
	TabPracticeReplay
	TabAbout
)

// ModelsSubTab selects which tier is shown inside Control Center -> Models & Keys.
type ModelsSubTab int

const (
	ModelsSubRealtime ModelsSubTab = iota
	ModelsSubDecision
	ModelsSubGrounding
	ModelsSubPlanner
	ModelsSubSpeech
	ModelsSubLocalEngine
	ModelsSubKeys
)

// DisplayChoice represents one live display presented for explicit opt-in in Control Center.
type DisplayChoice struct {
	ID      string
	Label   string
	Primary bool
	Width   int // Logical pixel width (0 if unknown).
	Height  int // Logical pixel height (0 if unknown).
}

// MicDeviceChoice represents one enumerated physical/virtual microphone input option.
type MicDeviceChoice struct {
	ID   string
	Name string
}

// SettingsState holds reactive Signals for the 100% Native GPU Control Center (zero WebView).
// API key drafts are strictly write-only: TextInput uses Password(true), Save copies into a
// temporary []byte zeroed by config.ZeroBytes, and KeyDraft.Set("") immediately drops UI reference.
type SettingsState struct {
	Lang                          *ui.Signal[Language] // Always concrete resolved language (zh/en/zh-TW/ja/de/ko/es/fr).
	LangPref                      *ui.Signal[Language] // User preference ("system" or one of the 8 concrete languages).
	Theme                         *ui.Signal[ThemeMode]
	ActiveTab                     *ui.Signal[SettingsTab]
	ModelsSub                     *ui.Signal[ModelsSubTab]
	AdvancedAIExpanded            *ui.Signal[bool]
	ReduceMotion                  *ui.Signal[bool]
	ActionFeedbackMotion          *ui.Signal[config.ActionMotionMode]
	ExperimentalSystemFluidCursor *ui.Signal[bool]
	SystemFluidCursorPreset       *ui.Signal[string]
	LiveBarDock                   *ui.Signal[string]

	// Tier 1: Realtime / Primary Tutor Model
	Provider                *ui.Signal[string]
	QwenRegion              *ui.Signal[string]
	QwenModel               *ui.Signal[string]
	WorkspaceID             *ui.Signal[string]
	GeminiModel             *ui.Signal[string]
	OpenAIModel             *ui.Signal[string]
	DoubaoModel             *ui.Signal[string]
	DoubaoVoice             *ui.Signal[string]
	MiniCPMEndpoint         *ui.Signal[string]
	MiniCPMModel            *ui.Signal[string]
	CustomProtocol          *ui.Signal[string]
	CustomBaseURL           *ui.Signal[string]
	CustomModel             *ui.Signal[string]
	PrimaryLocalMode        *ui.Signal[bool] // Explicit UI view state separating Local Engine vs Cloud Custom (Codex P1-3).
	ShowMoreCustomPresets   *ui.Signal[bool]
	ShowMoreDecisionPresets *ui.Signal[bool]
	ShowMorePlannerPresets  *ui.Signal[bool]
	// In-memory cloud Custom draft cache so toggling Custom <-> Local Engine never loses cloud settings.
	cloudCustomProtocol string
	cloudCustomURL      string
	cloudCustomModel    string
	KeyDraft            *ui.Signal[string]
	KeyConfigured       *ui.Signal[bool]
	TestingConn         *ui.Signal[bool]
	ConnResultText      *ui.Signal[string]
	ConnResultError     *ui.Signal[bool]

	// Tier 2: L1 Decision Model
	DecisionStrategy        *ui.Signal[string]
	DecisionBackend         *ui.Signal[string]
	DecisionGeminiModel     *ui.Signal[string]
	DecisionClefAccountID   *ui.Signal[string]
	DecisionClefModel       *ui.Signal[string]
	DecisionStructuredURL   *ui.Signal[string]
	DecisionStructuredModel *ui.Signal[string]
	DecisionKeyDraft        *ui.Signal[string]
	DecisionKeyConfigured   *ui.Signal[bool]
	DecisionTesting         *ui.Signal[bool]
	DecisionConnText        *ui.Signal[string]
	DecisionConnError       *ui.Signal[bool]

	// Tier 3: L3 General Planner LLM (DeepSeek / Claude / GPT / OpenRouter / Ollama)
	PlannerEnabled          *ui.Signal[bool]
	PlannerProtocol         *ui.Signal[string]
	PlannerBaseURL          *ui.Signal[string]
	PlannerModel            *ui.Signal[string]
	PlannerKeyDraft         *ui.Signal[string]
	PlannerKeyConfigured    *ui.Signal[bool]
	PlannerTesting          *ui.Signal[bool]
	PlannerConnText         *ui.Signal[string]
	PlannerConnError        *ui.Signal[bool]
	GroundingTesting        *ui.Signal[bool]
	GroundingConnText       *ui.Signal[string]
	GroundingConnError      *ui.Signal[bool]
	STTTesting              *ui.Signal[bool]
	STTConnText             *ui.Signal[string]
	STTConnError            *ui.Signal[bool]
	TTSTesting              *ui.Signal[bool]
	TTSConnText             *ui.Signal[string]
	TTSConnError            *ui.Signal[bool]
	V030                    *V030ModelSection
	V041                    *V041ControlSection
	KeyVault                *V042KeyVault
	LocalLLM                *LocalLLMUISection
	LocalSTT                *LocalSTTUISection
	Skills                  *SkillsPanelState
	SelfCheckReport         *ui.Signal[*SelfCheckReport]
	SelfCheckRunning        *ui.Signal[bool]
	SelfCheckExtra          *SelfCheckExtra
	SessionCostText         *ui.Signal[string]
	MCPHostSelected         *ui.Signal[string]
	MCPCopyStatus           *ui.Signal[string]
	MCPCopyError            *ui.Signal[bool]
	MCPLauncherPath         string
	MCPLauncherPathSig      *ui.Signal[string]
	OnRunSelfCheck          func()
	OnCopyMCPConfig         func(snippet string) error
	Displays                *ui.Signal[*[]DisplayChoice]
	ShareConfig             *ui.Signal[*config.ShareConfig]
	MicEnabled              *ui.Signal[bool]
	SystemAudioEnabled      *ui.Signal[bool]
	MicDeviceID             *ui.Signal[string]
	MicDevices              *ui.Signal[*[]MicDeviceChoice]
	MicTestRunning          *ui.Signal[bool]
	MicTestLevel            *ui.Signal[float32]
	MicTestStatus           *ui.Signal[string]
	MicTestTone             *ui.Signal[string] // "ok" | "warn" | "err" | ""
	ShowMacOSTCCReset       bool
	OnRefreshMicDevices     func()
	OnTestMicrophone        func()
	OnResetMacOSTCC         func(target string)
	HandsFree               *ui.Signal[bool]
	VoiceAckCue             *ui.Signal[bool]
	DictationHotkey         *ui.Signal[ui.KeyShortcut]
	DictationHotkeyDisabled *ui.Signal[bool]
	DictationPolishMode     *ui.Signal[string]
	GlossaryText            *ui.Signal[string]
	LauncherConnected       *ui.Signal[bool]
	ExecMode                *ui.Signal[bool]
	ExecStartupMode         *ui.Signal[config.ExecutionStartupMode]
	ExecApprovalTier        *ui.Signal[config.ApprovalPolicyTier]
	ConfirmingFullAuto      *ui.Signal[bool]
	MouseTakeoverMode       *ui.Signal[string]
	ExecPermNeeded          *ui.Signal[string]
	fullAutoGesture         fullAutoConfirmGesture
	OutputRoute             *ui.Signal[string]
	ToggleMaxSecs           *ui.Signal[string]
	ProtectTerminal         *ui.Signal[bool]
	HideFromScreenShare     *ui.Signal[bool]
	AllowLANPlaintextHTTP   *ui.Signal[bool]
	UserInstructions        *ui.Signal[string]
	UserInstructionsStatus  *ui.Signal[string]
	UserInstructionsError   *ui.Signal[bool]
	UserInstructionsPath    string
	OnOpenFolder            func(dir string)
	ConsentedAIProviders    *ui.Signal[*[]string]
	AIConsentRevokeMsg      *ui.Signal[string]
	DataClear               *DataClearCardState
	MaxSessionMin           *ui.Signal[string]
	SoftCostUSD             *ui.Signal[string]
	HardCostUSD             *ui.Signal[string]
	FeedbackText            *ui.Signal[string]
	FeedbackError           *ui.Signal[bool]
	Saving                  *ui.Signal[bool]

	// Live permissions & sandbox completion state surfaced cleanly inside Control Center tabs.
	ScreenPermStatus     *ui.Signal[string]
	MicPermStatus        *ui.Signal[string]
	ShowRestartButton    *ui.Signal[bool]
	PermStatusMsg        *ui.Signal[string]
	CompletedSandboxes   *ui.Signal[*[]string]
	SupportReportPreview *ui.Signal[string]
	SupportReportStatus  *ui.Signal[string]
	SupportReportError   *ui.Signal[bool]

	OnLangChange                      func(lang Language)
	OnLangPrefChange                  func(pref Language)
	OnThemeChange                     func(mode ThemeMode)
	OnShowLiveBar                     func()
	OnSaveKey                         func(key config.SecretKey, rawBytes []byte) error
	OnClearKey                        func(key config.SecretKey) error
	OnCheckKey                        func(key config.SecretKey) (bool, error)
	OnRefreshKeychain                 func()
	OnProviderChanged                 func(key config.SecretKey) bool
	OnTestConnection                  func(cfg config.Config, draftKey []byte) (time.Duration, error)
	OnTestConnectionWithDraft         func(cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestConnectionCtx               func(ctx context.Context, cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestDecisionConnection          func(cfg config.Config, draftKey []byte) (time.Duration, error)
	OnTestDecisionConnectionWithDraft func(cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestDecisionConnectionCtx       func(ctx context.Context, cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestPlannerConnection           func(cfg config.Config, draftKey []byte) (time.Duration, error)
	OnTestPlannerConnectionWithDraft  func(cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestPlannerConnectionCtx        func(ctx context.Context, cfg config.Config, slot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestRoleEndpointCtx             func(ctx context.Context, slot config.SecretKey, protocol config.CustomProtocol, baseURL string, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool) (time.Duration, error)
	OnTestRoleEndpointWithPolicyCtx   func(ctx context.Context, slot config.SecretKey, protocol config.CustomProtocol, baseURL string, draftSlot config.SecretKey, draftKey []byte, excludeDedicated bool, allowLAN bool) (time.Duration, error)
	OnSaveConfig                      func(cfg config.Config) error
	OnCommitSettings                  func(req SettingsCommitRequest) SettingsCommitResult
	OnOpenScreenSetting               func()
	OnOpenMicSetting                  func()
	OnRecheckPerms                    func()
	OnRestartAfterTCC                 func()
	OnRunSandbox                      func(sandboxID string)
	OnOpenReplay                      func()
	OnBuildSupportReport              func() (string, error)
	OnExportSupportReport             func() (string, string, error)
	OnRevokeAIConsents                func() (int, error)
	OnClearDataScope                  func(ctx context.Context, scope string, userConfirmed bool) (int64, error)
	OnPruneCompletedCheckpoints       func(ctx context.Context) error
	OnOpenURL                         func(url string)
	OnClose                           func()
	OnContext                         func(ctx *ui.Context)
	OnRequestEnableExec               func()
	OnRequestDisableExec              func()
	OnApplyExecSettings               func(mode config.ExecutionStartupMode, tier config.ApprovalPolicyTier)
	OnMouseTakeoverModeChange         func(mode string)
	OnOpenExecPermSettings            func(target string)
	OnRetryEnableExec                 func()

	baseCfg        config.Config
	lastProvider   config.ProviderID
	displaysEdited bool
	saveGen        atomic.Uint64
	syncGen        atomic.Uint64
	probeGen       atomic.Uint64
	decProbeGen    atomic.Uint64
	planProbeGen   atomic.Uint64
	roleProbeGen   atomic.Uint64
	probeCancelMu  sync.Mutex
	probeCancels   map[string]context.CancelFunc
	credRev        atomic.Uint64 // Non-secret credential revision counter (zero plaintext key in signatures; Astra P2-5/P2-6).
	decCredRev     atomic.Uint64
	planCredRev    atomic.Uint64
}

// NewSettingsState initializes SettingsState from initialCfg sharing langSig.
func NewSettingsState(langSig *ui.Signal[Language], initialCfg config.Config, keyConfigured bool, displays []DisplayChoice) *SettingsState {
	langPref := NormalizeLanguagePref(initialCfg.UI.Language)
	if langSig == nil {
		langSig = ui.NewSignal(ResolveEffectiveLanguage(langPref))
	}
	cfg := initialCfg.Clone()
	route := string(cfg.Audio.OutputRoute)
	if route == "" {
		route = string(config.AudioRouteUnknown)
	}
	qwenModel := strings.TrimSpace(cfg.Provider.QwenModel)
	if qwenModel == "" {
		qwenModel = config.DefaultQwenModel
	}
	geminiModel := strings.TrimSpace(cfg.Provider.GeminiModel)
	if geminiModel == "" {
		geminiModel = config.DefaultGeminiModel
	}
	openaiModel := strings.TrimSpace(cfg.Provider.OpenAIModel)
	if openaiModel == "" {
		openaiModel = config.DefaultOpenAIModel
	}
	doubaoModel := strings.TrimSpace(cfg.Provider.DoubaoModel)
	if doubaoModel == "" {
		doubaoModel = config.DefaultDoubaoModel
	}
	doubaoVoice := strings.TrimSpace(cfg.Provider.DoubaoVoice)
	if doubaoVoice == "" {
		doubaoVoice = config.DefaultDoubaoVoice
	}
	minicpmEndpoint := strings.TrimSpace(cfg.Provider.MiniCPMEndpoint)
	if minicpmEndpoint == "" {
		minicpmEndpoint = config.DefaultMiniCPMEndpoint
	}
	minicpmModel := strings.TrimSpace(cfg.Provider.MiniCPMModel)
	if minicpmModel == "" {
		minicpmModel = config.DefaultMiniCPMModel
	}
	customProto := string(cfg.Provider.EffectiveCustomProtocol())
	customURL := strings.TrimSpace(cfg.Provider.CustomBaseURL)
	if customURL == "" {
		customURL = config.DefaultCustomBaseURL
	}
	customModel := strings.TrimSpace(cfg.Provider.CustomModel)
	if customModel == "" {
		customModel = config.DefaultCustomModel
	}
	decGeminiModel := strings.TrimSpace(cfg.Decision.GeminiModel)
	if decGeminiModel == "" {
		decGeminiModel = config.DefaultDecisionGeminiModel
	}
	decClefModel := strings.TrimSpace(cfg.Decision.ClefModel)
	if decClefModel == "" {
		decClefModel = config.DefaultDecisionClefModel
	}
	decStructURL := strings.TrimSpace(cfg.Decision.StructuredURL)
	if decStructURL == "" {
		decStructURL = config.DefaultDecisionStructuredURL
	}
	decStructModel := strings.TrimSpace(cfg.Decision.StructuredModel)
	if decStructModel == "" {
		decStructModel = config.DefaultDecisionStructuredModel
	}
	planURL := strings.TrimSpace(cfg.Planner.BaseURL)
	if planURL == "" {
		planURL = config.DefaultPlannerBaseURL
	}
	planModel := strings.TrimSpace(cfg.Planner.Model)
	if planModel == "" {
		planModel = config.DefaultPlannerModel
	}
	dispCopy := append([]DisplayChoice(nil), displays...)
	shareCopy := cfg.Share
	emptySB := []string{}
	kv := NewV042KeyVault(cfg, keyConfigured)
	_, isManagedLocal := cfg.LocalLLM.MatchManagedLocalMode(customURL)
	primaryLocalMode := cfg.Provider.Active == config.ProviderCustom && isManagedLocal
	cloudProto := customProto
	cloudURL := customURL
	cloudMod := customModel
	if isManagedLocal {
		cloudProto = string(config.CustomProtocolOpenAI)
		cloudURL = config.DefaultCustomBaseURL
		cloudMod = config.DefaultCustomModel
	}
	execStartupMode := cfg.Execution.EffectiveStartupMode()
	execApprovalTier := cfg.Execution.EffectiveApprovalTier()
	if buildflags.DisableControlledExecution {
		execStartupMode = config.ExecutionModeReadOnly
		execApprovalTier = config.ApprovalPolicyStandard
	}
	builtinSkillsReg, _ := skills.NewRegistry(skills.RegistryOptions{IncludeBuiltin: true})
	return &SettingsState{
		Lang:                    langSig,
		LangPref:                ui.NewSignal(langPref),
		Theme:                   ui.NewSignal(NormalizeThemeMode(cfg.UI.Theme)),
		ActiveTab:               ui.NewSignal(TabModels),
		ModelsSub:               ui.NewSignal(ModelsSubRealtime),
		AdvancedAIExpanded:      ui.NewSignal(false),
		Provider:                ui.NewSignal(string(cfg.Provider.Active)),
		QwenRegion:              ui.NewSignal(string(cfg.Provider.QwenRegion)),
		QwenModel:               ui.NewSignal(qwenModel),
		WorkspaceID:             ui.NewSignal(cfg.Provider.WorkspaceID),
		GeminiModel:             ui.NewSignal(geminiModel),
		OpenAIModel:             ui.NewSignal(openaiModel),
		DoubaoModel:             ui.NewSignal(doubaoModel),
		DoubaoVoice:             ui.NewSignal(doubaoVoice),
		MiniCPMEndpoint:         ui.NewSignal(minicpmEndpoint),
		MiniCPMModel:            ui.NewSignal(minicpmModel),
		CustomProtocol:          ui.NewSignal(customProto),
		CustomBaseURL:           ui.NewSignal(customURL),
		CustomModel:             ui.NewSignal(customModel),
		PrimaryLocalMode:        ui.NewSignal(primaryLocalMode),
		ShowMoreCustomPresets:   ui.NewSignal(false),
		ShowMoreDecisionPresets: ui.NewSignal(false),
		ShowMorePlannerPresets:  ui.NewSignal(false),
		cloudCustomProtocol:     cloudProto,
		cloudCustomURL:          cloudURL,
		cloudCustomModel:        cloudMod,
		KeyDraft:                ui.NewSignal(""),
		KeyConfigured:           ui.NewSignal(keyConfigured),
		TestingConn:             ui.NewSignal(false),
		ConnResultText:          ui.NewSignal(""),
		ConnResultError:         ui.NewSignal(false),
		DecisionStrategy:        ui.NewSignal(string(cfg.Decision.EffectiveStrategy())),
		DecisionBackend:         ui.NewSignal(string(cfg.Decision.EffectiveBackend())),
		DecisionGeminiModel:     ui.NewSignal(decGeminiModel),
		DecisionClefAccountID:   ui.NewSignal(cfg.Decision.ClefAccountID),
		DecisionClefModel:       ui.NewSignal(decClefModel),
		DecisionStructuredURL:   ui.NewSignal(decStructURL),
		DecisionStructuredModel: ui.NewSignal(decStructModel),
		DecisionKeyDraft:        ui.NewSignal(""),
		DecisionKeyConfigured:   ui.NewSignal(false),
		DecisionTesting:         ui.NewSignal(false),
		DecisionConnText:        ui.NewSignal(""),
		DecisionConnError:       ui.NewSignal(false),
		PlannerEnabled:          ui.NewSignal(cfg.Planner.Enabled),
		PlannerProtocol:         ui.NewSignal(string(cfg.Planner.EffectiveProtocol())),
		PlannerBaseURL:          ui.NewSignal(planURL),
		PlannerModel:            ui.NewSignal(planModel),
		PlannerKeyDraft:         kv.DraftFor(config.SecretKeyPlannerAPIKey),
		PlannerKeyConfigured:    ui.NewSignal(false),
		PlannerTesting:          ui.NewSignal(false),
		PlannerConnText:         ui.NewSignal(""),
		PlannerConnError:        ui.NewSignal(false),
		GroundingTesting:        ui.NewSignal(false),
		GroundingConnText:       ui.NewSignal(""),
		GroundingConnError:      ui.NewSignal(false),
		STTTesting:              ui.NewSignal(false),
		STTConnText:             ui.NewSignal(""),
		STTConnError:            ui.NewSignal(false),
		TTSTesting:              ui.NewSignal(false),
		TTSConnText:             ui.NewSignal(""),
		TTSConnError:            ui.NewSignal(false),
		probeCancels:            make(map[string]context.CancelFunc),
		V030:                    NewV030ModelSection(cfg),
		V041:                    NewV041ControlSection(cfg),
		KeyVault:                kv,
		LocalLLM:                NewLocalLLMUISection(cfg),
		LocalSTT:                NewLocalSTTUISection(),
		Skills:                  NewSkillsPanelState(langSig, builtinSkillsReg),
		SelfCheckReport:         ui.NewSignal[*SelfCheckReport](nil),
		SelfCheckRunning:        ui.NewSignal(false),
		SelfCheckExtra: &SelfCheckExtra{
			VisionRunning:   ui.NewSignal(false),
			VisionStatus:    ui.NewSignal(""),
			VisionTone:      ui.NewSignal(""),
			CopyStatus:      ui.NewSignal(""),
			CopyError:       ui.NewSignal(false),
			PracticeOpen:    ui.NewSignal(false),
			PracticeArmed:   ui.NewSignal(false),
			PracticeStatus:  ui.NewSignal(""),
			PracticeGesture: &practiceApprovalArmGesture{},
		},
		SessionCostText:               ui.NewSignal(""),
		MCPHostSelected:               ui.NewSignal("antigravity"),
		MCPCopyStatus:                 ui.NewSignal(""),
		MCPCopyError:                  ui.NewSignal(false),
		MCPLauncherPathSig:            ui.NewSignal(""),
		Displays:                      ui.NewSignal(&dispCopy),
		ShareConfig:                   ui.NewSignal(&shareCopy),
		MicEnabled:                    ui.NewSignal(cfg.Audio.MicEnabled),
		SystemAudioEnabled:            ui.NewSignal(cfg.Audio.EffectiveSystemAudioEnabled()),
		MicDeviceID:                   ui.NewSignal(strings.TrimSpace(cfg.Audio.MicDeviceID)),
		MicDevices:                    ui.NewSignal[*[]MicDeviceChoice](nil),
		MicTestRunning:                ui.NewSignal(false),
		MicTestLevel:                  ui.NewSignal(float32(0)),
		MicTestStatus:                 ui.NewSignal(""),
		MicTestTone:                   ui.NewSignal(""),
		ShowMacOSTCCReset:             runtime.GOOS == "darwin",
		HandsFree:                     ui.NewSignal(cfg.Audio.HandsFreeEnabled),
		VoiceAckCue:                   ui.NewSignal(cfg.UI.VoiceAckCue),
		DictationHotkey:               ui.NewSignal(parseShortcutOrDefault(cfg.UI.DictationHotkey, config.DefaultDictationHotkey)),
		DictationHotkeyDisabled:       ui.NewSignal(cfg.UI.DictationHotkeyDisabled),
		DictationPolishMode:           ui.NewSignal(cfg.UI.EffectiveDictationPolishMode()),
		GlossaryText:                  ui.NewSignal(formatGlossaryEntries(cfg.UI.EffectiveGlossary())),
		LauncherConnected:             ui.NewSignal(false),
		ExecMode:                      ui.NewSignal(false),
		ExecStartupMode:               ui.NewSignal(execStartupMode),
		ExecApprovalTier:              ui.NewSignal(execApprovalTier),
		ConfirmingFullAuto:            ui.NewSignal(false),
		MouseTakeoverMode:             ui.NewSignal(cfg.UI.EffectiveMouseTakeoverMode()),
		ExecPermNeeded:                ui.NewSignal(""),
		OutputRoute:                   ui.NewSignal(route),
		ToggleMaxSecs:                 ui.NewSignal(strconv.Itoa(cfg.Audio.MaxTogglePTTDurationSec)),
		ProtectTerminal:               ui.NewSignal(cfg.Privacy.ProtectTerminals),
		HideFromScreenShare:           ui.NewSignal(cfg.Privacy.HideWindowsFromScreenShare),
		AllowLANPlaintextHTTP:         ui.NewSignal(cfg.Privacy.AllowLANPlaintextHTTP),
		UserInstructions:              ui.NewSignal(""),
		UserInstructionsStatus:        ui.NewSignal(""),
		UserInstructionsError:         ui.NewSignal(false),
		ConsentedAIProviders:          newStringSliceSignal(cfg.Privacy.ConsentedAIProviders),
		AIConsentRevokeMsg:            ui.NewSignal(""),
		DataClear:                     NewDataClearCardState(),
		MaxSessionMin:                 ui.NewSignal(strconv.Itoa(cfg.Budget.MaxSessionMinutes)),
		SoftCostUSD:                   ui.NewSignal(fmt.Sprintf("%.2f", cfg.Budget.SoftCostWarningUSD)),
		HardCostUSD:                   ui.NewSignal(fmt.Sprintf("%.2f", cfg.Budget.HardCostLimitUSD)),
		ReduceMotion:                  ui.NewSignal(cfg.UI.ReduceMotion),
		ActionFeedbackMotion:          ui.NewSignal(cfg.UI.EffectiveActionFeedbackMotion()),
		ExperimentalSystemFluidCursor: ui.NewSignal(cfg.UI.ExperimentalSystemFluidCursor),
		SystemFluidCursorPreset:       ui.NewSignal(cfg.UI.EffectiveSystemFluidCursorPreset()),
		LiveBarDock:                   ui.NewSignal(string(cfg.UI.EffectiveLiveBarDock())),
		FeedbackText:                  ui.NewSignal(""),
		FeedbackError:                 ui.NewSignal(false),
		Saving:                        ui.NewSignal(false),
		ScreenPermStatus:              ui.NewSignal("unknown"),
		MicPermStatus:                 ui.NewSignal("unknown"),
		ShowRestartButton:             ui.NewSignal(false),
		PermStatusMsg:                 ui.NewSignal(""),
		CompletedSandboxes:            ui.NewSignal(&emptySB),
		SupportReportPreview:          ui.NewSignal(""),
		SupportReportStatus:           ui.NewSignal(""),
		SupportReportError:            ui.NewSignal(false),
		baseCfg:                       cfg,
		lastProvider:                  cfg.Provider.Active,
	}
}

// SetDisplays updates the live display list pointer Signal on the UI thread.
func (st *SettingsState) SetDisplays(choices []DisplayChoice) {
	cp := append([]DisplayChoice(nil), choices...)
	st.Displays.Set(&cp)
}

// SetCompletedSandboxes safely updates the completed-sandboxes pointer Signal on the UI thread.
func (st *SettingsState) SetCompletedSandboxes(ids []string) {
	if st.CompletedSandboxes == nil {
		return
	}
	cp := slices.Clone(ids)
	st.CompletedSandboxes.Set(&cp)
}

func newStringSliceSignal(vals []string) *ui.Signal[*[]string] {
	cp := slices.Clone(vals)
	return ui.NewSignal(&cp)
}

// SetConsentedAIProviders updates the displayed third-party AI consent list on the UI thread
// and keeps st.baseCfg aligned so saving unrelated settings never overwrites consent state.
func (st *SettingsState) SetConsentedAIProviders(ids []string) {
	if st == nil {
		return
	}
	cp := slices.Clone(ids)
	st.baseCfg.Privacy.ConsentedAIProviders = slices.Clone(ids)
	if st.ConsentedAIProviders != nil {
		st.ConsentedAIProviders.Set(&cp)
	}
}

// ClearDraft immediately clears any unsaved API key draft, invalidates in-flight probes,
// and resets transient feedback on close/hide (Astra R06).
func (st *SettingsState) ClearDraft() {
	st.KeyDraft.Set("")
	if st.DecisionKeyDraft != nil {
		st.DecisionKeyDraft.Set("")
	}
	if st.PlannerKeyDraft != nil {
		st.PlannerKeyDraft.Set("")
	}
	if st.KeyVault != nil {
		st.KeyVault.ClearDrafts()
	}
	st.FeedbackText.Set("")
	if st.FeedbackError != nil {
		st.FeedbackError.Set(false)
	}
	if st.Saving != nil && st.Saving.Peek() {
		st.Saving.Set(false)
	}
	if st.DataClear != nil {
		st.DataClear.ResetConfirmation()
	}
	st.invalidateAllProbes()
}

// SetTab switches the active Settings tab, exits any active voice shortcut test probe,
// and disarms any pending inline privacy cleanup confirmation.
func (st *SettingsState) SetTab(tab SettingsTab) {
	if st == nil {
		return
	}
	if st.V041 != nil && st.ActiveTab != nil && st.ActiveTab.Get() != tab {
		lang := LangEN
		if st.Lang != nil {
			lang = st.Lang.Get()
		}
		st.V041.CancelShortcutTest(lang)
	}
	if st.DataClear != nil {
		st.DataClear.ResetConfirmation()
	}
	if st.ActiveTab != nil {
		st.ActiveTab.Set(tab)
	}
}

func (st *SettingsState) replaceProbeContext(slot string) (context.Context, context.CancelFunc) {
	st.probeCancelMu.Lock()
	if st.probeCancels == nil {
		st.probeCancels = make(map[string]context.CancelFunc)
	}
	if prev := st.probeCancels[slot]; prev != nil {
		prev()
	}
	ctx, cancel := context.WithCancel(context.Background())
	st.probeCancels[slot] = cancel
	st.probeCancelMu.Unlock()
	return ctx, cancel
}

func (st *SettingsState) cancelProbe(slot string) {
	st.probeCancelMu.Lock()
	if prev := st.probeCancels[slot]; prev != nil {
		prev()
		delete(st.probeCancels, slot)
	}
	st.probeCancelMu.Unlock()
}

func (st *SettingsState) invalidateProviderProbe() {
	st.probeGen.Add(1)
	st.cancelProbe("primary")
	if st.TestingConn != nil {
		st.TestingConn.Set(false)
	}
	st.setConnResult("", false)
}

func (st *SettingsState) invalidateDecisionProbe() {
	st.decProbeGen.Add(1)
	st.cancelProbe("decision")
	if st.DecisionTesting != nil {
		st.DecisionTesting.Set(false)
	}
	st.setDecisionConnResult("", false)
}

func (st *SettingsState) invalidatePlannerProbe() {
	st.planProbeGen.Add(1)
	st.cancelProbe("planner")
	if st.PlannerTesting != nil {
		st.PlannerTesting.Set(false)
	}
	st.setPlannerConnResult("", false)
}

func (st *SettingsState) invalidateRoleProbes() {
	st.roleProbeGen.Add(1)
	for _, k := range []string{"grounding", "stt", "tts"} {
		st.cancelProbe(k)
	}
	if st.GroundingTesting != nil {
		st.GroundingTesting.Set(false)
	}
	if st.GroundingConnText != nil {
		st.GroundingConnText.Set("")
	}
	if st.STTTesting != nil {
		st.STTTesting.Set(false)
	}
	if st.STTConnText != nil {
		st.STTConnText.Set("")
	}
	if st.TTSTesting != nil {
		st.TTSTesting.Set(false)
	}
	if st.TTSConnText != nil {
		st.TTSConnText.Set("")
	}
}

func (st *SettingsState) cancelAllProbes() {
	st.probeCancelMu.Lock()
	for k, fn := range st.probeCancels {
		if fn != nil {
			fn()
		}
		delete(st.probeCancels, k)
	}
	st.probeCancelMu.Unlock()
}

func (st *SettingsState) invalidateAllProbes() {
	st.invalidateProviderProbe()
	st.invalidateDecisionProbe()
	st.invalidatePlannerProbe()
	st.invalidateRoleProbes()
	st.cancelAllProbes()
}

func signalStr(sig *ui.Signal[string]) string {
	if sig == nil {
		return ""
	}
	return sig.Get()
}

func (st *SettingsState) providerProbeSignature() string {
	serviceTier := ""
	if st.V030 != nil {
		serviceTier = signalStr(st.V030.OpenAIServiceTier)
	}
	return strings.Join([]string{
		signalStr(st.Provider),
		signalStr(st.QwenRegion),
		signalStr(st.QwenModel),
		signalStr(st.WorkspaceID),
		signalStr(st.GeminiModel),
		signalStr(st.OpenAIModel),
		serviceTier,
		signalStr(st.DoubaoModel),
		signalStr(st.DoubaoVoice),
		signalStr(st.MiniCPMEndpoint),
		signalStr(st.MiniCPMModel),
		signalStr(st.CustomProtocol),
		signalStr(st.CustomBaseURL),
		signalStr(st.CustomModel),
		strconv.FormatUint(st.credRev.Load(), 10),
	}, "\x00")
}

func (st *SettingsState) decisionProbeSignature() string {
	openaiURL := ""
	openaiMod := ""
	if st.V030 != nil {
		openaiURL = signalStr(st.V030.DecisionOpenAIURL)
		openaiMod = signalStr(st.V030.DecisionOpenAIMod)
	}
	return strings.Join([]string{
		signalStr(st.DecisionStrategy),
		signalStr(st.DecisionBackend),
		signalStr(st.DecisionGeminiModel),
		signalStr(st.DecisionClefAccountID),
		signalStr(st.DecisionClefModel),
		signalStr(st.DecisionStructuredURL),
		signalStr(st.DecisionStructuredModel),
		openaiURL,
		openaiMod,
		strconv.FormatUint(st.decCredRev.Load(), 10),
	}, "\x00")
}

func (st *SettingsState) plannerProbeSignature() string {
	enabled := "0"
	if st.PlannerEnabled != nil && st.PlannerEnabled.Get() {
		enabled = "1"
	}
	return strings.Join([]string{
		enabled,
		signalStr(st.PlannerProtocol),
		signalStr(st.PlannerBaseURL),
		signalStr(st.PlannerModel),
		strconv.FormatUint(st.planCredRev.Load(), 10),
	}, "\x00")
}

func (st *SettingsState) setFeedback(msg string, isErr bool) {
	if st.FeedbackError != nil {
		st.FeedbackError.Set(isErr)
	}
	st.FeedbackText.Set(msg)
}

func (st *SettingsState) setConnResult(msg string, isErr bool) {
	if st.ConnResultError != nil {
		st.ConnResultError.Set(isErr)
	}
	if st.ConnResultText != nil {
		st.ConnResultText.Set(msg)
	}
}

func (st *SettingsState) setDecisionConnResult(msg string, isErr bool) {
	if st.DecisionConnError != nil {
		st.DecisionConnError.Set(isErr)
	}
	if st.DecisionConnText != nil {
		st.DecisionConnText.Set(msg)
	}
}

func (st *SettingsState) setPlannerConnResult(msg string, isErr bool) {
	if st.PlannerConnError != nil {
		st.PlannerConnError.Set(isErr)
	}
	if st.PlannerConnText != nil {
		st.PlannerConnText.Set(msg)
	}
}

// SyncFromConfig refreshes SettingsState from the latest authoritative SessionCore config on open
// so background fields like UI.OnboardingCompleted are never overwritten by a stale baseCfg.
func (st *SettingsState) SyncFromConfig(cfg config.Config, keyConfigured bool) {
	st.syncFromConfigCore(cfg, keyConfigured, false)
}

func (st *SettingsState) syncFromConfigCore(cfg config.Config, keyConfigured bool, preserveDrafts bool) {
	if st.DataClear != nil {
		st.DataClear.ResetConfirmation()
	}
	clean := cfg.Clone()
	st.baseCfg = clean
	st.lastProvider = clean.Provider.Active
	st.displaysEdited = false
	if st.LangPref != nil {
		st.LangPref.Set(NormalizeLanguagePref(clean.UI.Language))
	}
	if st.Theme != nil {
		st.Theme.Set(NormalizeThemeMode(clean.UI.Theme))
	}
	st.Provider.Set(string(clean.Provider.Active))
	st.QwenRegion.Set(string(clean.Provider.QwenRegion))
	if st.QwenModel != nil {
		m := strings.TrimSpace(clean.Provider.QwenModel)
		if m == "" {
			m = config.DefaultQwenModel
		}
		st.QwenModel.Set(m)
	}
	st.WorkspaceID.Set(clean.Provider.WorkspaceID)
	if st.GeminiModel != nil {
		m := strings.TrimSpace(clean.Provider.GeminiModel)
		if m == "" {
			m = config.DefaultGeminiModel
		}
		st.GeminiModel.Set(m)
	}
	if st.OpenAIModel != nil {
		m := strings.TrimSpace(clean.Provider.OpenAIModel)
		if m == "" {
			m = config.DefaultOpenAIModel
		}
		st.OpenAIModel.Set(m)
	}
	if st.CustomProtocol != nil {
		st.CustomProtocol.Set(string(clean.Provider.EffectiveCustomProtocol()))
	}
	if st.CustomBaseURL != nil {
		u := strings.TrimSpace(clean.Provider.CustomBaseURL)
		if u == "" {
			u = config.DefaultCustomBaseURL
		}
		st.CustomBaseURL.Set(u)
	}
	if st.CustomModel != nil {
		m := strings.TrimSpace(clean.Provider.CustomModel)
		if m == "" {
			m = config.DefaultCustomModel
		}
		st.CustomModel.Set(m)
	}
	_, isManagedLocal := clean.LocalLLM.MatchManagedLocalMode(clean.Provider.CustomBaseURL)
	if st.PrimaryLocalMode != nil {
		st.PrimaryLocalMode.Set(clean.Provider.Active == config.ProviderCustom && isManagedLocal)
	}
	if !isManagedLocal {
		if u := strings.TrimSpace(clean.Provider.CustomBaseURL); u != "" {
			st.cloudCustomProtocol = string(clean.Provider.EffectiveCustomProtocol())
			st.cloudCustomURL = u
			st.cloudCustomModel = defaultIfEmpty(strings.TrimSpace(clean.Provider.CustomModel), config.DefaultCustomModel)
		}
	}
	if st.DoubaoModel != nil {
		m := strings.TrimSpace(clean.Provider.DoubaoModel)
		if m == "" {
			m = config.DefaultDoubaoModel
		}
		st.DoubaoModel.Set(m)
	}
	if st.DoubaoVoice != nil {
		v := strings.TrimSpace(clean.Provider.DoubaoVoice)
		if v == "" {
			v = config.DefaultDoubaoVoice
		}
		st.DoubaoVoice.Set(v)
	}
	if st.MiniCPMEndpoint != nil {
		ep := strings.TrimSpace(clean.Provider.MiniCPMEndpoint)
		if ep == "" {
			ep = config.DefaultMiniCPMEndpoint
		}
		st.MiniCPMEndpoint.Set(ep)
	}
	if st.MiniCPMModel != nil {
		m := strings.TrimSpace(clean.Provider.MiniCPMModel)
		if m == "" {
			m = config.DefaultMiniCPMModel
		}
		st.MiniCPMModel.Set(m)
	}
	if !preserveDrafts {
		st.KeyDraft.Set("")
	}
	st.KeyConfigured.Set(keyConfigured)
	st.invalidateAllProbes()

	// Sync L1 Decision Model & L3 General Planner fields
	if st.DecisionStrategy != nil {
		st.DecisionStrategy.Set(string(clean.Decision.EffectiveStrategy()))
	}
	if st.DecisionBackend != nil {
		st.DecisionBackend.Set(string(clean.Decision.EffectiveBackend()))
	}
	if st.DecisionGeminiModel != nil {
		m := strings.TrimSpace(clean.Decision.GeminiModel)
		if m == "" {
			m = config.DefaultDecisionGeminiModel
		}
		st.DecisionGeminiModel.Set(m)
	}
	if st.DecisionClefAccountID != nil {
		st.DecisionClefAccountID.Set(clean.Decision.ClefAccountID)
	}
	if st.DecisionClefModel != nil {
		m := strings.TrimSpace(clean.Decision.ClefModel)
		if m == "" {
			m = config.DefaultDecisionClefModel
		}
		st.DecisionClefModel.Set(m)
	}
	if st.DecisionStructuredURL != nil {
		u := strings.TrimSpace(clean.Decision.StructuredURL)
		if u == "" {
			u = config.DefaultDecisionStructuredURL
		}
		st.DecisionStructuredURL.Set(u)
	}
	if st.DecisionStructuredModel != nil {
		m := strings.TrimSpace(clean.Decision.StructuredModel)
		if m == "" {
			m = config.DefaultDecisionStructuredModel
		}
		st.DecisionStructuredModel.Set(m)
	}
	if !preserveDrafts && st.DecisionKeyDraft != nil {
		st.DecisionKeyDraft.Set("")
	}
	if st.DecisionKeyConfigured != nil && st.OnProviderChanged != nil {
		sk := clean.Decision.ActiveSecretKey()
		configured := sk != "" && st.OnProviderChanged(sk)
		if !configured && clean.Decision.EffectiveBackend() == config.DecisionBackendGemini {
			configured = st.OnProviderChanged(config.SecretKeyGeminiAPIKey)
		}
		st.DecisionKeyConfigured.Set(configured)
	}
	st.setDecisionConnResult("", false)

	if st.PlannerEnabled != nil {
		st.PlannerEnabled.Set(clean.Planner.Enabled)
	}
	if st.PlannerProtocol != nil {
		st.PlannerProtocol.Set(string(clean.Planner.EffectiveProtocol()))
	}
	if st.PlannerBaseURL != nil {
		u := strings.TrimSpace(clean.Planner.BaseURL)
		if u == "" {
			u = config.DefaultPlannerBaseURL
		}
		st.PlannerBaseURL.Set(u)
	}
	if st.PlannerModel != nil {
		m := strings.TrimSpace(clean.Planner.Model)
		if m == "" {
			m = config.DefaultPlannerModel
		}
		st.PlannerModel.Set(m)
	}
	if !preserveDrafts && st.PlannerKeyDraft != nil {
		st.PlannerKeyDraft.Set("")
	}
	if st.PlannerKeyConfigured != nil && st.OnProviderChanged != nil {
		st.PlannerKeyConfigured.Set(st.OnProviderChanged(config.SecretKeyPlannerAPIKey))
	}
	if st.V030 != nil {
		st.V030.SyncFromConfig(clean)
	}
	if st.V041 != nil {
		st.V041.SyncFromConfig(clean)
	}
	if st.KeyVault != nil {
		if preserveDrafts {
			st.KeyVault.SyncFlagsFromConfig(clean)
		} else {
			st.KeyVault.SyncFromConfig(clean)
		}
	}
	if st.LocalLLM != nil {
		st.LocalLLM.SyncFromConfig(clean)
	}
	if st.OnProviderChanged != nil {
		st.refreshAllKeyStatuses()
	}
	st.setPlannerConnResult("", false)
	shareCopy := clean.Share
	st.ShareConfig.Set(&shareCopy)
	st.MicEnabled.Set(clean.Audio.MicEnabled)
	if st.SystemAudioEnabled != nil {
		st.SystemAudioEnabled.Set(clean.Audio.EffectiveSystemAudioEnabled())
	}
	if st.MicDeviceID != nil {
		st.MicDeviceID.Set(strings.TrimSpace(clean.Audio.MicDeviceID))
	}
	// HandsFree switch is wired to unified MicArbiter + SleepWake + EchoGate continuous capture (v0.5.1).
	st.HandsFree.Set(clean.Audio.HandsFreeEnabled)
	if st.VoiceAckCue != nil {
		st.VoiceAckCue.Set(clean.UI.VoiceAckCue)
	}
	if st.DictationHotkey != nil {
		st.DictationHotkey.Set(parseShortcutOrDefault(clean.UI.DictationHotkey, config.DefaultDictationHotkey))
	}
	if st.DictationHotkeyDisabled != nil {
		st.DictationHotkeyDisabled.Set(clean.UI.DictationHotkeyDisabled)
	}
	if st.DictationPolishMode != nil {
		st.DictationPolishMode.Set(clean.UI.EffectiveDictationPolishMode())
	}
	if st.GlossaryText != nil {
		st.GlossaryText.Set(formatGlossaryEntries(clean.UI.EffectiveGlossary()))
	}
	if st.ExecStartupMode != nil {
		st.ExecStartupMode.Set(clean.Execution.EffectiveStartupMode())
	}
	if st.ExecApprovalTier != nil {
		tier := clean.Execution.EffectiveApprovalTier()
		if buildflags.DisableControlledExecution {
			tier = config.ApprovalPolicyStandard
		}
		st.ExecApprovalTier.Set(tier)
	}
	if st.MouseTakeoverMode != nil {
		st.MouseTakeoverMode.Set(clean.UI.EffectiveMouseTakeoverMode())
	}
	route := string(clean.Audio.OutputRoute)
	if route == "" {
		route = string(config.AudioRouteUnknown)
	}
	st.OutputRoute.Set(route)
	st.ToggleMaxSecs.Set(strconv.Itoa(clean.Audio.MaxTogglePTTDurationSec))
	st.ProtectTerminal.Set(clean.Privacy.ProtectTerminals)
	if st.HideFromScreenShare != nil {
		st.HideFromScreenShare.Set(clean.Privacy.HideWindowsFromScreenShare)
	}
	if st.AllowLANPlaintextHTTP != nil {
		st.AllowLANPlaintextHTTP.Set(clean.Privacy.AllowLANPlaintextHTTP)
	}
	if !preserveDrafts && st.UserInstructions != nil {
		if p := st.resolveUserInstructionsPath(); p != "" {
			if raw, err := config.LoadUserInstructions(p); err == nil {
				st.UserInstructions.Set(raw)
			}
		}
		if st.UserInstructionsStatus != nil {
			st.UserInstructionsStatus.Set("")
		}
		if st.UserInstructionsError != nil {
			st.UserInstructionsError.Set(false)
		}
	}
	st.SetConsentedAIProviders(clean.Privacy.ConsentedAIProviders)
	if st.AIConsentRevokeMsg != nil {
		st.AIConsentRevokeMsg.Set("")
	}
	st.MaxSessionMin.Set(strconv.Itoa(clean.Budget.MaxSessionMinutes))
	st.SoftCostUSD.Set(fmt.Sprintf("%.2f", clean.Budget.SoftCostWarningUSD))
	st.HardCostUSD.Set(fmt.Sprintf("%.2f", clean.Budget.HardCostLimitUSD))
	st.ReduceMotion.Set(clean.UI.ReduceMotion)
	if st.ActionFeedbackMotion != nil {
		st.ActionFeedbackMotion.Set(clean.UI.EffectiveActionFeedbackMotion())
	}
	if st.ExperimentalSystemFluidCursor != nil {
		st.ExperimentalSystemFluidCursor.Set(clean.UI.ExperimentalSystemFluidCursor)
	}
	if st.SystemFluidCursorPreset != nil {
		st.SystemFluidCursorPreset.Set(clean.UI.EffectiveSystemFluidCursorPreset())
	}
	if st.LiveBarDock != nil {
		st.LiveBarDock.Set(string(clean.UI.EffectiveLiveBarDock()))
	}
	st.setFeedback("", false)
	// Never clear Saving while an async OnSaveConfig is still in flight; bump syncGen
	// so any older in-flight completion will not clobber freshly synced edits.
	st.syncGen.Add(1)
}

// currentLocalLLMConfig returns a lightweight LocalLLMConfig view from UI signals (read-only).
func (st *SettingsState) currentLocalLLMConfig() config.LocalLLMConfig {
	var cfg config.Config
	if st != nil && st.LocalLLM != nil {
		st.LocalLLM.ApplyToConfig(&cfg)
	}
	return cfg.LocalLLM
}

// targetVendorForSecretKey returns the canonical vendor label delegated to config.PlatformRegistry
// so BigModel, ModelScope, VercelGateway, and all 10 platforms stay in sync with zero hardcoded drift.
func targetVendorForSecretKey(st *SettingsState, sk config.SecretKey) string {
	switch sk {
	case config.SecretKeyCustomAPIKey:
		if st != nil && st.CustomProtocol != nil && config.CustomProtocol(st.CustomProtocol.Get()) == config.CustomProtocolAnthropic {
			return config.TargetVendorLabelForSecretKey(config.SecretKeyAnthropicAPIKey)
		}
	case config.SecretKeyPlannerAPIKey:
		if st != nil && st.PlannerProtocol != nil && config.CustomProtocol(st.PlannerProtocol.Get()) == config.CustomProtocolAnthropic {
			return config.TargetVendorLabelForSecretKey(config.SecretKeyAnthropicAPIKey)
		}
	}
	return config.TargetVendorLabelForSecretKey(sk)
}

// prefixCheckVendorForSecretKey returns the normalized lowercase vendor ID strictly checked by
// config.CheckAPIKeyPrefix (blocking unambiguous foreign vendor prefixes). Newer platforms such as
// BigModel, ModelScope, VercelGateway, Doubao, and VolcArk use soft config.CheckAPIKeyPrefixAdvisory.
func prefixCheckVendorForSecretKey(st *SettingsState, sk config.SecretKey) string {
	switch sk {
	case config.SecretKeyOpenAIAPIKey, config.SecretKeyDecisionOpenAIAPIKey:
		return "openai"
	case config.SecretKeyGeminiAPIKey, config.SecretKeyDecisionGeminiAPIKey:
		return "gemini"
	case config.SecretKeyQwenAPIKey:
		return "qwen"
	case config.SecretKeyDeepSeekAPIKey:
		return "deepseek"
	case config.SecretKeyAnthropicAPIKey:
		return "anthropic"
	case config.SecretKeyOpenRouterAPIKey, config.SecretKeyDecisionJevAPIKey:
		return "openrouter"
	case config.SecretKeyGroqAPIKey:
		return "groq"
	case config.SecretKeySiliconFlowAPIKey:
		return "siliconflow"
	case config.SecretKeyCustomAPIKey:
		if st != nil && st.CustomProtocol != nil && config.CustomProtocol(st.CustomProtocol.Get()) == config.CustomProtocolAnthropic {
			return "anthropic"
		}
	case config.SecretKeyPlannerAPIKey:
		if st != nil && st.PlannerProtocol != nil && config.CustomProtocol(st.PlannerProtocol.Get()) == config.CustomProtocolAnthropic {
			return "anthropic"
		}
	}
	return ""
}

func (st *SettingsState) saveDraftSecret(sk config.SecretKey, draftSig *ui.Signal[string], configuredSig *ui.Signal[bool]) error {
	c := copyFor(st.Lang.Get())
	if draftSig == nil {
		return nil
	}
	raw := []byte(strings.TrimSpace(draftSig.Get()))
	draftSig.Set("")
	defer config.ZeroBytes(raw)

	if sk == "" || len(raw) == 0 {
		st.setFeedback(c.SettingsKeyEmpty, true)
		return nil
	}
	if vendor := prefixCheckVendorForSecretKey(st, sk); vendor != "" {
		if mismatch := config.CheckAPIKeyPrefix(vendor, raw); mismatch != nil {
			st.setFeedback(v030Label(st.Lang.Get(), "prefix_mismatch"), true)
			return config.ErrInvalidConfig
		}
	}
	advisory := config.CheckAPIKeyPrefixAdvisory(sk, raw)
	if st.OnSaveKey != nil {
		if err := st.OnSaveKey(sk, raw); err != nil {
			st.setFeedback(localizedSettingsError(st.Lang.Get(), err), true)
			return err
		}
	}
	if configuredSig != nil {
		configuredSig.Set(true)
	}
	if draftSig == st.DecisionKeyDraft {
		st.decCredRev.Add(1)
		st.invalidateDecisionProbe()
	} else if draftSig == st.PlannerKeyDraft {
		st.planCredRev.Add(1)
		st.invalidatePlannerProbe()
	}
	if advisory != "" {
		st.setFeedback(c.SettingsKeySaved+" — "+advisory, false)
	} else {
		st.setFeedback(c.SettingsKeySaved, false)
	}
	return nil
}

// SaveAPIKeyFromDraft copies the write-only active provider draft into a temporary []byte,
// invokes OnSaveKey, zeroes the []byte buffer, and drops UI Signal string references immediately.
func (st *SettingsState) SaveAPIKeyFromDraft() error {
	c := copyFor(st.Lang.Get())
	sk := st.ActiveSecretKey()
	rawStr := strings.TrimSpace(st.KeyDraft.Get())
	if rawStr == "" && st.KeyVault != nil && sk != "" {
		rawStr = strings.TrimSpace(st.KeyVault.DraftFor(sk).Get())
	}
	raw := []byte(rawStr)
	// Always drop Signal references immediately even on validation/store failure.
	st.KeyDraft.Set("")
	st.clearDraftForSlot(sk)
	defer config.ZeroBytes(raw)

	if sk == "" || len(raw) == 0 {
		st.setFeedback(c.SettingsKeyEmpty, true)
		return nil
	}
	if vendor := prefixCheckVendorForSecretKey(st, sk); vendor != "" {
		if mismatch := config.CheckAPIKeyPrefix(vendor, raw); mismatch != nil {
			st.setFeedback(v030Label(st.Lang.Get(), "prefix_mismatch"), true)
			return config.ErrInvalidConfig
		}
	}
	advisory := config.CheckAPIKeyPrefixAdvisory(sk, raw)
	if st.OnSaveKey != nil {
		if err := st.OnSaveKey(sk, raw); err != nil {
			st.setFeedback(localizedSettingsError(st.Lang.Get(), err), true)
			return err
		}
	}
	st.KeyConfigured.Set(true)
	if st.KeyVault != nil {
		if sig := st.KeyVault.Configured[sk]; sig != nil {
			sig.Set(true)
		}
	}
	st.credRev.Add(1)
	st.decCredRev.Add(1)
	st.planCredRev.Add(1)
	st.invalidateAllProbes()
	st.refreshAllKeyStatuses()
	if advisory != "" {
		st.setFeedback(c.SettingsKeySaved+" — "+advisory, false)
	} else {
		st.setFeedback(c.SettingsKeySaved, false)
	}
	return nil
}

// BuildConfig constructs a validated config.Config snapshot from current UI Signals.
// Rejects malformed numeric strings explicitly instead of silently preserving stale values.
func (st *SettingsState) BuildConfig() (config.Config, error) {
	cfg := st.baseCfg.Clone()
	cfg.Provider.Active = config.ProviderID(strings.TrimSpace(st.Provider.Get()))
	cfg.Provider.QwenRegion = config.QwenRegion(strings.TrimSpace(st.QwenRegion.Get()))
	if st.QwenModel != nil {
		cfg.Provider.QwenModel = strings.TrimSpace(st.QwenModel.Get())
	}
	cfg.Provider.WorkspaceID = strings.TrimSpace(st.WorkspaceID.Get())
	if st.GeminiModel != nil {
		cfg.Provider.GeminiModel = strings.TrimSpace(st.GeminiModel.Get())
	}
	if st.OpenAIModel != nil {
		cfg.Provider.OpenAIModel = strings.TrimSpace(st.OpenAIModel.Get())
	}
	if st.DoubaoModel != nil {
		cfg.Provider.DoubaoModel = strings.TrimSpace(st.DoubaoModel.Get())
	}
	if st.DoubaoVoice != nil {
		cfg.Provider.DoubaoVoice = strings.TrimSpace(st.DoubaoVoice.Get())
	}
	if st.MiniCPMEndpoint != nil {
		cfg.Provider.MiniCPMEndpoint = strings.TrimSpace(st.MiniCPMEndpoint.Get())
	}
	if st.MiniCPMModel != nil {
		cfg.Provider.MiniCPMModel = strings.TrimSpace(st.MiniCPMModel.Get())
	}
	if st.CustomProtocol != nil {
		cfg.Provider.CustomProtocol = config.CustomProtocol(strings.TrimSpace(st.CustomProtocol.Get()))
	}
	if st.CustomBaseURL != nil {
		cfg.Provider.CustomBaseURL = strings.TrimSpace(st.CustomBaseURL.Get())
	}
	if st.CustomModel != nil {
		cfg.Provider.CustomModel = strings.TrimSpace(st.CustomModel.Get())
	}

	if st.DecisionStrategy != nil {
		cfg.Decision.Strategy = config.DecisionStrategy(strings.TrimSpace(st.DecisionStrategy.Get()))
	}
	if st.DecisionBackend != nil {
		cfg.Decision.Backend = config.DecisionBackend(strings.TrimSpace(st.DecisionBackend.Get()))
	}
	if st.DecisionGeminiModel != nil {
		cfg.Decision.GeminiModel = strings.TrimSpace(st.DecisionGeminiModel.Get())
	}
	if st.DecisionClefAccountID != nil {
		cfg.Decision.ClefAccountID = strings.TrimSpace(st.DecisionClefAccountID.Get())
	}
	if st.DecisionClefModel != nil {
		cfg.Decision.ClefModel = strings.TrimSpace(st.DecisionClefModel.Get())
	}
	if st.DecisionStructuredURL != nil {
		cfg.Decision.StructuredURL = strings.TrimSpace(st.DecisionStructuredURL.Get())
	}
	if st.DecisionStructuredModel != nil {
		cfg.Decision.StructuredModel = strings.TrimSpace(st.DecisionStructuredModel.Get())
	}

	if st.PlannerEnabled != nil {
		cfg.Planner.Enabled = st.PlannerEnabled.Get()
	}
	if st.PlannerProtocol != nil {
		cfg.Planner.Protocol = config.CustomProtocol(strings.TrimSpace(st.PlannerProtocol.Get()))
	}
	if st.PlannerBaseURL != nil {
		cfg.Planner.BaseURL = strings.TrimSpace(st.PlannerBaseURL.Get())
	}
	if st.PlannerModel != nil {
		cfg.Planner.Model = strings.TrimSpace(st.PlannerModel.Get())
	}
	if st.V030 != nil {
		st.V030.ApplyToConfig(&cfg)
		st.V030.NormalizeFallbackCooldownSignal()
	}
	prevProv := st.lastProvider
	if prevProv == "" {
		prevProv = st.baseCfg.Provider.Active
	}
	if prevProv != cfg.Provider.Active {
		cfg.Speech.RealtimeVoice = config.SanitizeVoiceForProviderTransition(prevProv, cfg.Provider.Active, cfg.Speech.RealtimeVoice)
	}
	if st.V041 != nil {
		st.V041.ApplyToConfig(&cfg)
	}
	if st.LocalLLM != nil {
		st.LocalLLM.ApplyToConfig(&cfg)
	}

	share := st.currentShareConfig()
	if share.AuthorizedDisplayIDs == nil && (st.displaysEdited || share.DefaultShareMode != domain.ShareFollowActive) {
		share.AuthorizedDisplayIDs = []string{}
	}
	if choices := st.currentDisplays(); len(choices) > 0 && needsStaleDisplaySync(share) {
		if validIDs, missingIDs, _ := config.ValidateAuthorizedDisplaysAgainstTopology(share, displayChoiceIDs(choices)); len(missingIDs) > 0 {
			share = config.NormalizeShareSelection(validIDs)
		}
	}
	cfg.Share = share

	cfg.Audio.MicEnabled = st.MicEnabled.Get()
	if buildflags.IsStoreBuild() {
		cfg.Audio.SystemAudioEnabled = false
	} else if st.SystemAudioEnabled != nil {
		cfg.Audio.SystemAudioEnabled = st.SystemAudioEnabled.Get()
	}
	if st.MicDeviceID != nil {
		micID := strings.TrimSpace(st.MicDeviceID.Get())
		if config.IsForbiddenAudioDeviceID(micID) {
			return config.Config{}, errInvalidNumericInput
		}
		cfg.Audio.MicDeviceID = micID
	}
	cfg.Audio.HandsFreeEnabled = st.HandsFree.Get()
	cfg.Audio.OutputRoute = config.AudioOutputRoute(strings.TrimSpace(st.OutputRoute.Get()))

	secs, err := strconv.Atoi(strings.TrimSpace(st.ToggleMaxSecs.Get()))
	if err != nil {
		return config.Config{}, errInvalidNumericInput
	}
	cfg.Audio.MaxTogglePTTDurationSec = secs

	cfg.Privacy.ProtectTerminals = st.ProtectTerminal.Get()
	if st.HideFromScreenShare != nil {
		cfg.Privacy.HideWindowsFromScreenShare = st.HideFromScreenShare.Get()
	}
	if st.AllowLANPlaintextHTTP != nil {
		cfg.Privacy.AllowLANPlaintextHTTP = st.AllowLANPlaintextHTTP.Get()
	}
	if st.ConsentedAIProviders != nil {
		if ptr := st.ConsentedAIProviders.Get(); ptr != nil {
			cfg.Privacy.ConsentedAIProviders = slices.Clone(*ptr)
		} else {
			cfg.Privacy.ConsentedAIProviders = nil
		}
	}
	mins, err := strconv.Atoi(strings.TrimSpace(st.MaxSessionMin.Get()))
	if err != nil {
		return config.Config{}, errInvalidNumericInput
	}
	cfg.Budget.MaxSessionMinutes = mins

	soft, err := strconv.ParseFloat(strings.TrimSpace(st.SoftCostUSD.Get()), 64)
	if err != nil {
		return config.Config{}, errInvalidNumericInput
	}
	cfg.Budget.SoftCostWarningUSD = soft

	hard, err := strconv.ParseFloat(strings.TrimSpace(st.HardCostUSD.Get()), 64)
	if err != nil {
		return config.Config{}, errInvalidNumericInput
	}
	cfg.Budget.HardCostLimitUSD = hard

	if st.LangPref != nil {
		cfg.UI.Language = string(NormalizeLanguagePref(string(st.LangPref.Get())))
	} else {
		cfg.UI.Language = string(st.Lang.Get())
	}
	if st.Theme != nil {
		cfg.UI.Theme = string(NormalizeThemeMode(string(st.Theme.Get())))
	}
	cfg.UI.ReduceMotion = st.ReduceMotion.Get()
	if st.VoiceAckCue != nil {
		cfg.UI.VoiceAckCue = st.VoiceAckCue.Get()
	}
	if st.DictationHotkeyDisabled != nil {
		cfg.UI.DictationHotkeyDisabled = st.DictationHotkeyDisabled.Get()
	}
	if st.DictationHotkey != nil {
		dk := st.DictationHotkey.Get()
		if !dk.IsZero() {
			acc := dk.Accelerator()
			switch {
			case config.SameHostHotkey(acc, cfg.UI.DictationHotkey) && strings.TrimSpace(cfg.UI.DictationHotkey) != "":
			case config.SameHostHotkey(acc, config.DefaultDictationHotkey):
				cfg.UI.DictationHotkey = config.DefaultDictationHotkey
			default:
				cfg.UI.DictationHotkey = acc
			}
		} else {
			cfg.UI.DictationHotkey = config.DefaultDictationHotkey
		}
	}
	if st.DictationPolishMode != nil {
		cfg.UI.DictationPolishMode = config.NormalizeDictationPolishMode(st.DictationPolishMode.Get())
	}
	if st.GlossaryText != nil {
		cfg.UI.Glossary = config.NormalizeGlossary(parseGlossaryText(st.GlossaryText.Get()))
	}
	if st.ActionFeedbackMotion != nil {
		cfg.UI.ActionFeedbackMotion = st.ActionFeedbackMotion.Get()
	}
	if !buildflags.IsStoreBuild() {
		if st.ExperimentalSystemFluidCursor != nil {
			cfg.UI.ExperimentalSystemFluidCursor = st.ExperimentalSystemFluidCursor.Get()
		}
		if st.SystemFluidCursorPreset != nil {
			cfg.UI.SystemFluidCursorPreset = strings.TrimSpace(st.SystemFluidCursorPreset.Get())
		}
	} else {
		cfg.UI.ExperimentalSystemFluidCursor = false
	}
	if st.LiveBarDock != nil {
		cfg.UI.LiveBarDock = config.LiveBarDock(strings.TrimSpace(st.LiveBarDock.Get()))
	}
	if st.MouseTakeoverMode != nil {
		cfg.UI.MouseTakeoverMode = config.NormalizeMouseTakeoverMode(st.MouseTakeoverMode.Get())
	}
	if buildflags.DisableControlledExecution {
		cfg.Execution.StartupMode = config.ExecutionModeReadOnly
		cfg.Execution.ApprovalTier = config.ApprovalPolicyStandard
	} else {
		if st.ExecStartupMode != nil {
			cfg.Execution.StartupMode = st.ExecStartupMode.Get()
		}
		if st.ExecApprovalTier != nil {
			cfg.Execution.ApprovalTier = st.ExecApprovalTier.Get()
		}
	}
	// Derive persisted Profile purely from effective configuration so BuildConfig() is 100%
	// side-effect free and manual edits never persist a stale preset ID (Codex P1-1 / P2-3).
	if matched := config.DetectProfile(cfg); matched != "" {
		cfg.Profile = matched
	} else {
		cfg.Profile = config.ProfileCustom
	}
	if err := cfg.Validate(); err != nil {
		return config.Config{}, err
	}
	return cfg, nil
}

var errInvalidNumericInput = errors.New("settings: invalid numeric input")

func localizedSettingsError(lang Language, err error) string {
	if err == nil {
		return ""
	}
	c := copyFor(lang)
	if errors.Is(err, errInvalidNumericInput) {
		return c.SettingsInvalidNum
	}
	msg := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, config.ErrMiniCPMModelMismatch):
		return v050Label(lang, "minicpm_model_mismatch")
	case strings.Contains(msg, "workspace_id"):
		return c.ErrWorkspaceID
	case strings.Contains(msg, "qwen region"):
		return c.ErrQwenRegion
	case strings.Contains(msg, "allow_lan_plaintext_http"):
		return v091Label(lang, "err_lan_http_format")
	case strings.Contains(msg, "plain http://"):
		return v091Label(lang, "err_plain_http_lan_hint")
	case strings.Contains(msg, "clef_account_id"):
		return c.ErrClefAccountID
	case strings.Contains(msg, "custom_base_url") || strings.Contains(msg, "planner.base_url") || strings.Contains(msg, "structured_base_url") || strings.Contains(msg, "omlx_base_url") || strings.Contains(msg, "lemonade_base_url"):
		return c.ErrInvalidBaseURL
	case strings.Contains(msg, "custom_model") || strings.Contains(msg, "qwen_model") || strings.Contains(msg, "gemini_model") || strings.Contains(msg, "openai_model") || strings.Contains(msg, "clef_model") || strings.Contains(msg, "planner.model") || strings.Contains(msg, "structured_model"):
		return c.ErrInvalidModelID
	case errors.Is(err, config.ErrSecretNotFound) || strings.Contains(msg, "secret not found") || strings.Contains(msg, "empty api key"):
		return c.ErrSecretMissing
	case strings.Contains(msg, "unauthorized") || strings.Contains(msg, "401") || strings.Contains(msg, "403"):
		return c.ErrAuthFailed
	case strings.Contains(msg, "404"):
		return c.ErrEndpointNotFound
	case strings.Contains(msg, "429"):
		return c.ErrRateLimited
	case strings.Contains(msg, "max_toggle_ptt"):
		return c.ErrTogglePTTBounds
	case strings.Contains(msg, "max_session_minutes"):
		return c.ErrSessionMinBounds
	case strings.Contains(msg, "soft_cost"):
		return c.ErrSoftCostExceeds
	case errors.Is(err, config.ErrSecretStoreUnsupported) || strings.Contains(msg, "secret store") || strings.Contains(msg, "keychain") || strings.Contains(msg, "credential"):
		return c.ErrKeychainLocked
	case strings.Contains(msg, "global shortcut") || strings.Contains(msg, "hotkey") || strings.Contains(msg, "portal") || strings.Contains(msg, "wayland"):
		return c.ErrHotkeyBindFailed
	case strings.Contains(msg, "timeout") || strings.Contains(msg, "timed out") || strings.Contains(msg, "deadline exceeded"):
		return c.ErrProbeTimeout
	case strings.Contains(msg, "unreachable") || strings.Contains(msg, "tls") || strings.Contains(msg, "dial"):
		return c.ErrNetworkUnreachable
	default:
		return c.ErrGenericSettings
	}
}

// SettingsWindowOptions builds the unified native Glacier Control Center window.
// Caller MUST apply win.SetContentProtection(true) immediately upon creation.
func SettingsWindowOptions(state *SettingsState) mygo.WindowOptions {
	return mygo.WindowOptions{
		Title:         copyFor(state.Lang.Get()).SettingsTitle,
		Width:         1040,
		Height:        680,
		MinWidth:      920,
		MinHeight:     620,
		Hidden:        true,
		DisableResize: false,
		Content:       ui.View(func() { RenderSettings(state) }),
	}
}

var (
	ccShell = s.Of(
		s.Width(s.Fill),
		s.Height(s.Fill),
		s.Background(tokCanvas),
	)
	ccSidebar = s.Of(
		s.Width(214),
		s.Height(s.Fill),
		s.NoShrink(true),
		s.Background(tokSidebar),
		s.BorderWidth(0, 1, 0, 0),
		s.BorderColor(tokBorder),
		s.Padding(s.Pad(20, 0, 0, 0)),
	)
	ccNavItemBase = s.Of(
		s.Width(s.Fill),
		s.Padding(s.Pad(9, 10)),
		s.Gap(9),
		s.Align(s.Center),
		s.Radius(10),
		s.Cursor(s.CursorPointer),
		motionState,
	)
	// ccColumnMax keeps the page readable in wide windows: the column is centered beyond this.
	ccColumnMax     = 804
	ccSidebarHead   = s.Of(s.Width(s.Fill), s.Padding(s.Pad(0, 10)), s.Gap(2))
	ccSidebarBase   = s.Of(s.Width(s.Fill), s.Padding(s.Pad(36, 10, 16, 10)))
	ccContentScroll = s.Of(
		s.Width(s.Fill),
		s.Grow(1),
		s.MinHeight(0),
		s.Background(tokCanvas),
	)
	ccContentInner = s.Of(
		s.Grow(1),
		s.MinWidth(0),
		s.MaxWidth(ccColumnMax),
		s.Padding(s.Pad(12, 22, 14, 22)),
		s.Gap(10),
	)
	ccFooter = s.Of(
		s.Width(s.Fill),
		s.NoShrink(true),
		s.Justify(s.Center),
		s.Background(tokCanvas),
		s.BorderWidth(1, 0, 0, 0),
		s.BorderColor(tokBorderDivider),
	)
	ccFooterInner = s.Of(
		s.Grow(1),
		s.MinWidth(0),
		s.MaxWidth(ccColumnMax),
		s.Padding(s.Pad(12, 22)),
		s.Gap(10),
		s.Align(s.Center),
	)
	ccSegmentTrack = s.Of(
		s.Padding(3),
		s.Gap(2),
		s.Align(s.Center),
		s.Radius(10),
		s.Background(tokSurfaceSubtle),
		s.BorderWidth(1),
		s.BorderColor(tokBorderDivider),
	)
	ccInputStyle = s.Of(
		s.MinWidth(0),
		s.Radius(9),
		s.Padding(s.Pad(8, 12)),
		s.FontSize(13),
		s.Background(tokSurface),
		s.BorderWidth(1),
		s.BorderColor(tokBorder),
		s.TextColor(tokInkPrimary),
		s.PlaceholderColor(tokInkMuted),
	)
)

// renderSegmentedControl renders a crisp Apple/Glacier segmented selector.
func renderSegmentedControl(options []struct{ Value, Label string }, activeVal string, onSelect func(string)) {
	ui.Row().Style(ccSegmentTrack).Children(func() {
		for _, opt := range options {
			o := opt
			selected := o.Value == activeVal
			itemStyle := s.Of(
				s.Padding(s.Pad(7, 16)),
				s.Radius(9),
				s.Cursor(s.CursorPointer),
				s.Align(s.Center),
				s.Justify(s.Center),
				motionState,
			)
			txtColor := tokInkSecondary
			txtWeight := s.Medium
			if selected {
				itemStyle = s.Of(
					itemStyle,
					s.Background(tokSurface),
					s.Shadow(shadowCard),
				)
				txtColor = tokInkPrimary
				txtWeight = s.Semibold
			} else {
				itemStyle = s.Of(itemStyle, s.Background(s.Transparent), s.Hover(s.Background(s.LightDark(s.RGBA(255, 255, 255, 0.6), s.RGBA(255, 255, 255, 0.06)))))
			}
			ui.Row().Style(itemStyle).Label(o.Label).OnClick(func() {
				if onSelect != nil {
					onSelect(o.Value)
				}
			}).Children(func() {
				ui.Text(o.Label).Style(s.FontSize(14), s.FontWeight(txtWeight), s.TextColor(txtColor), s.NoWrap(true))
			})
		}
	})
}

func renderCompactSegmentedControl(options []struct{ Value, Label string }, activeVal string, onSelect func(string)) {
	ui.Row().Style(ccSegmentTrack).Children(func() {
		for _, opt := range options {
			o := opt
			selected := o.Value == activeVal
			itemStyle := s.Of(
				s.Padding(s.Pad(4, 10)),
				s.Radius(8),
				s.Cursor(s.CursorPointer),
				s.Align(s.Center),
				s.Justify(s.Center),
				motionState,
			)
			txtColor := tokInkSecondary
			txtWeight := s.Medium
			if selected {
				itemStyle = s.Of(
					itemStyle,
					s.Background(tokSurface),
					s.Shadow(shadowCard),
				)
				txtColor = tokInkPrimary
				txtWeight = s.Semibold
			} else {
				itemStyle = s.Of(itemStyle, s.Background(s.Transparent), s.Hover(s.Background(s.LightDark(s.RGBA(255, 255, 255, 0.6), s.RGBA(255, 255, 255, 0.06)))))
			}
			ui.Row().Style(itemStyle).Label(o.Label).OnClick(func() {
				if onSelect != nil {
					onSelect(o.Value)
				}
			}).Children(func() {
				ui.Text(o.Label).Style(s.FontSize(12), s.FontWeight(txtWeight), s.TextColor(txtColor), s.NoWrap(true))
			})
		}
	})
}

func renderCompactChip(label string, selected bool, onClick func()) {
	chipStyle := s.Of(
		s.Padding(s.Pad(7, 14)),
		s.Radius(999),
		s.Cursor(s.CursorPointer),
		s.Align(s.Center),
		s.Justify(s.Center),
		motionState,
	)
	txtCol := tokInkSecondary
	txtWt := s.Medium
	if selected {
		chipStyle = s.Of(
			chipStyle,
			s.Background(tokAccentSoft),
			s.BorderWidth(1),
			s.BorderColor(tokAccent),
		)
		txtCol = tokAccentInk
		txtWt = s.Semibold
	} else {
		chipStyle = s.Of(
			chipStyle,
			s.Background(tokSurface),
			s.BorderWidth(1),
			s.BorderColor(tokBorder),
			s.Hover(s.Background(tokSurfaceHover)),
		)
	}
	ui.Row().Style(chipStyle).Label(label).OnClick(func() {
		if onClick != nil {
			onClick()
		}
	}).Children(func() {
		ui.Text(label).Style(s.FontSize(14), s.FontWeight(txtWt), s.TextColor(txtCol), s.NoWrap(true))
	})
}

// RenderSettings builds the 100% Native Signals Glacier Ceramic Control Center.
func RenderSettings(state *SettingsState) {
	ctx := ui.Current()
	mode := ThemeLight
	if state.Theme != nil {
		mode = state.Theme.Peek()
	}
	applyGlacierTheme(ctx, mode, false)
	if state.Theme != nil {
		ui.Watch(func() ThemeMode { return state.Theme.Get() }, func(next, _ ThemeMode) {
			applyGlacierTheme(ctx, next, false)
		})
	}
	if state.OnContext != nil {
		state.OnContext(ctx)
	}
	bindReduceMotion(ctx, state.ReduceMotion)

	// Refresh KeyConfigured and invalidate in-flight probes whenever any model/preset/key field changes (Astra R06).
	ui.Watch(state.Provider.Get, func(next, _ string) {
		state.KeyDraft.Set("")
		state.setFeedback("", false)
		state.invalidateProviderProbe()
		state.refreshAllKeyStatuses()
		state.sanitizeVoiceForProviderTransition(config.ProviderID(strings.TrimSpace(next)))
	})
	ui.Watch(state.providerProbeSignature, func(_, _ string) {
		state.invalidateProviderProbe()
	})
	ui.Watch(state.KeyDraft.Get, func(_, _ string) {
		state.credRev.Add(1)
		state.decCredRev.Add(1)
		state.planCredRev.Add(1)
		state.invalidateAllProbes()
	})
	// Bidirectional sync between CloudDecisionEnabled toggle and DecisionStrategy/DecisionBackend (Codex P2-3).
	if state.KeyVault != nil && state.KeyVault.CloudDecisionEnabled != nil {
		ui.Watch(state.KeyVault.CloudDecisionEnabled.Get, func(next, prev bool) {
			if next != prev && next != state.isCloudDecisionActive() {
				state.setCloudDecisionEnabled(next)
			}
		})
		ui.Watch(func() bool { return state.isCloudDecisionActive() }, func(active, _ bool) {
			if state.KeyVault.CloudDecisionEnabled.Peek() != active {
				state.KeyVault.CloudDecisionEnabled.Set(active)
			}
		})
	}
	if state.DecisionBackend != nil {
		ui.Watch(state.DecisionBackend.Get, func(_, _ string) {
			if state.DecisionKeyDraft != nil {
				state.DecisionKeyDraft.Set("")
			}
			state.invalidateDecisionProbe()
			state.refreshAllKeyStatuses()
		})
	}
	ui.Watch(state.decisionProbeSignature, func(_, _ string) {
		state.invalidateDecisionProbe()
	})
	if state.DecisionKeyDraft != nil {
		ui.Watch(state.DecisionKeyDraft.Get, func(_, _ string) {
			state.decCredRev.Add(1)
			state.invalidateDecisionProbe()
		})
	}
	ui.Watch(state.plannerProbeSignature, func(_, _ string) {
		state.invalidatePlannerProbe()
	})
	// Watch every unified KeyVault draft slot once so editing ANY vendor/role draft invalidates
	// dependent probes immediately (Codex P1-6).
	if state.KeyVault != nil {
		for _, sk := range allTrackedDraftSecretKeys {
			sig := state.KeyVault.Drafts[sk]
			if sig == nil {
				continue
			}
			ui.Watch(sig.Get, func(_, _ string) {
				state.credRev.Add(1)
				state.decCredRev.Add(1)
				state.planCredRev.Add(1)
				state.invalidateAllProbes()
			})
		}
	}
	// Clear unsaved host-bound drafts when URL origin changes (Codex P0-2), and initialize compatible
	// STT/TTS providers when toggled ON from defaults (Codex P2-4).
	if state.CustomBaseURL != nil {
		ui.Watch(func() string { return normalizedOriginFromURL(state.CustomBaseURL.Get()) }, func(next, prev string) {
			if prev != "" && next != "" && next != prev {
				state.clearDraftForSlot(config.SecretKeyCustomAPIKey)
				state.refreshAllKeyStatuses()
			}
		})
	}
	if state.PlannerBaseURL != nil {
		ui.Watch(func() string { return normalizedOriginFromURL(state.PlannerBaseURL.Get()) }, func(next, prev string) {
			if prev != "" && next != "" && next != prev {
				state.clearDraftForSlot(config.SecretKeyPlannerAPIKey)
				state.refreshAllKeyStatuses()
			}
		})
	}
	if state.DecisionStructuredURL != nil {
		ui.Watch(func() string { return normalizedOriginFromURL(state.DecisionStructuredURL.Get()) }, func(next, prev string) {
			if prev != "" && next != "" && next != prev {
				state.clearDraftForSlot(config.SecretKeyDecisionCustomAPIKey)
				state.refreshAllKeyStatuses()
			}
		})
	}
	if state.V030 != nil {
		ui.Watch(func() string { return normalizedOriginFromURL(state.V030.DecisionOpenAIURL.Get()) }, func(next, prev string) {
			if prev != "" && next != "" && next != prev {
				state.clearDraftForSlot(config.SecretKeyDecisionOpenAIAPIKey)
				state.refreshAllKeyStatuses()
			}
		})
		ui.Watch(state.V030.STTEnabled.Get, func(on, prev bool) {
			if on && !prev {
				cur := config.SpeechSTTProvider(strings.TrimSpace(state.V030.STTProvider.Peek()))
				if cur == "" || cur == config.SpeechSTTNone {
					state.V030.STTProvider.Set(string(config.SpeechSTTLocalWhisper))
				}
				if strings.TrimSpace(state.V030.STTBaseURL.Peek()) == "" {
					state.V030.STTBaseURL.Set(config.DefaultSTTBaseURL)
				}
				if strings.TrimSpace(state.V030.STTModel.Peek()) == "" {
					state.V030.STTModel.Set(config.DefaultSTTModel)
				}
			}
		})
		ui.Watch(state.V030.TTSEnabled.Get, func(on, prev bool) {
			if on && !prev {
				cur := config.SpeechTTSProvider(strings.TrimSpace(state.V030.TTSProvider.Peek()))
				if cur == "" || cur == config.SpeechTTSNone {
					state.V030.TTSProvider.Set(string(config.SpeechTTSOpenAICompat))
				}
				if strings.TrimSpace(state.V030.TTSBaseURL.Peek()) == "" {
					state.V030.TTSBaseURL.Set(config.DefaultTTSBaseURL)
				}
				if strings.TrimSpace(state.V030.TTSVoice.Peek()) == "" {
					state.V030.TTSVoice.Set(config.DefaultTTSVoice)
				}
			}
		})
	}

	reduceFn := func() bool {
		return state.ReduceMotion != nil && state.ReduceMotion.Get()
	}

	openURL := func(target string) {
		if state.OnOpenURL != nil {
			state.OnOpenURL(target)
			return
		}
		if ctx != nil {
			ctx.OpenURL(target)
		}
	}

	ui.Row().Style(ccShell).Children(func() {
		// 1. Left Glacier Ceramic Navigation Sidebar (216px).
		ui.Column().Style(ccSidebar).Children(func() {
			ui.Column().Style(ccSidebarHead).Children(func() {
				// Brand Header
				ui.Row().Style(s.Width(s.Fill), s.Padding(s.Pad(2, 10, 22, 10)), s.Gap(11), s.Align(s.Center)).Children(func() {
					renderStillOrb(34, OrbIdle)
					ui.Text(func() string { return copyFor(state.Lang.Get()).AppTitle }).Style(
						s.FontSize(16),
						s.FontWeight(s.Semibold),
						s.TextColor(tokInkPrimary),
						s.LetterSpacing(-0.3),
					)
				})

				// 3 Consolidated Terminal Wayfinding Navigation Pills
				ui.Dynamic(func() {
					lang := state.Lang.Get()
					active := TabModels
					if state.ActiveTab != nil {
						active = state.ActiveTab.Get()
					}
					activeGroup := canonicalSettingsGroup(active)
					navItems := []struct {
						Tab   SettingsTab
						Icon  string
						Label string
					}{
						{TabModels, icoNavModels, v090Label(lang, "cc_tab_ai_voice")},
						{TabScreenPerms, icoNavPrivacy, v090Label(lang, "cc_tab_safety_perms")},
						{TabGeneral, icoNavGeneral, v090Label(lang, "cc_tab_general")},
					}
					for _, item := range navItems {
						it := item
						isActive := it.Tab == activeGroup
						rowStyle := ccNavItemBase
						txtCol := tokInkSecondary
						txtWt := s.Medium
						tileBg := tokSurfaceSubtle
						tileFg := tokInkPrimary
						if isActive {
							rowStyle = s.Of(
								ccNavItemBase,
								s.Background(tokSurface),
								s.BorderWidth(1),
								s.BorderColor(tokBorder),
								s.Shadow(shadowCard, shadowCeramicRim),
							)
							txtCol = tokInkPrimary
							txtWt = s.Semibold
							tileBg = tokSignal
							tileFg = tokSignalInk
						} else {
							rowStyle = s.Of(ccNavItemBase, s.Background(s.Transparent), s.Hover(s.Background(tokSurfaceHover)))
						}
						ui.Row().Style(rowStyle).Label(it.Label).OnClick(func() {
							state.SetTab(it.Tab)
						}).Children(func() {
							ui.Box().Style(
								s.Width(26), s.Height(26), s.Radius(7), s.NoShrink(true),
								s.Align(s.Center), s.Justify(s.Center),
								s.Background(tileBg),
							).Children(func() {
								renderNavIconTinted(it.Icon, 15, tileFg)
							})
							ui.Text(it.Label).Style(
								s.FontSize(13.5),
								s.FontWeight(txtWt),
								s.TextColor(txtCol),
								s.Grow(1),
								s.MinWidth(0),
								s.SingleLine(true),
								s.Ellipsis("…"),
							)
						})
					}
				})
			})

			ui.Spacer()

			ui.Column().Style(ccSidebarBase).Draw(paintShallows).Children(func() {
				// Mode status & switch pill at sidebar base (Tutor <-> Controlled Execution).
				// The opaque base keeps the water from showing through the pill's translucent tint.
				modeBase := ui.Column().Style(s.Width(s.Fill), s.Radius(999), s.Background(tokSidebar))
				modeBase.Children(func() {
					ui.Dynamic(func() {
						c := copyFor(state.Lang.Get())
						v76 := v076For(state.Lang.Get())
						v78 := v078For(state.Lang.Get())
						execOn := !buildflags.DisableControlledExecution && state.ExecMode != nil && state.ExecMode.Get()
						if execOn {
							canDisable := state.OnRequestDisableExec != nil
							isFullAuto := state.ExecApprovalTier != nil && state.ExecApprovalTier.Get() == config.ApprovalPolicyFullAuto
							pillBg := tokStatusWarnBg
							pillFg := tokStatusWarnFg
							pillHoverBorder := tokStatusWarnFg
							pillBorder := s.Transparent
							pillText := v76.SidebarAuto
							if isFullAuto {
								spec := execModeBadgeVisual(state.Lang.Get(), true, string(config.ApprovalPolicyFullAuto))
								pillBg = spec.bg
								pillFg = spec.fg
								pillBorder = spec.border
								pillHoverBorder = spec.border
								pillText = v78.ModeBadgeFullAuto
							} else if state.ExecApprovalTier != nil {
								if tier := state.ExecApprovalTier.Get(); tier != "" && tier != config.ApprovalPolicyRelaxedSafe {
									pillText = v76.SidebarApproval
								}
							}
							pillStyle := s.Of(
								s.Padding(s.Pad(8, 12)),
								s.Gap(8),
								s.Align(s.Center),
								s.Radius(999),
								s.Background(pillBg),
								s.BorderWidth(1),
								s.BorderColor(pillBorder),
							)
							if canDisable {
								pillStyle = s.Of(
									pillStyle,
									s.Cursor(s.CursorPointer),
									s.Hover(s.BorderColor(pillHoverBorder)),
								)
							}
							row := ui.Row().Style(pillStyle).Label(c.ModeSwitchTooltipToTutor)
							if canDisable {
								row = row.OnClick(func() {
									if state.OnRequestDisableExec != nil {
										state.OnRequestDisableExec()
									}
								})
							}
							row.Children(func() {
								ui.Icon(iconZap).Style(s.Width(15), s.Height(15), s.TextColor(pillFg))
								ui.Text(pillText).Style(s.FontSize(13), s.FontWeight(s.Medium), s.TextColor(pillFg))
							})
							return
						}

						canEnable := !buildflags.DisableControlledExecution && state.OnRequestEnableExec != nil
						pillStyle := s.Of(
							s.Padding(s.Pad(8, 12)),
							s.Gap(8),
							s.Align(s.Center),
							s.Radius(999),
							s.Background(tokStatusOKBg),
							s.BorderWidth(1),
							s.BorderColor(s.Transparent),
						)
						if canEnable {
							pillStyle = s.Of(
								pillStyle,
								s.Cursor(s.CursorPointer),
								s.Hover(s.BorderColor(tokStatusOKFg)),
							)
						}
						row := ui.Row().Style(pillStyle).Label(func() string {
							if canEnable {
								return c.ModeSwitchTooltipToExec
							}
							return c.ModeTutor
						}())
						if canEnable {
							row = row.OnClick(func() {
								if state.OnRequestEnableExec != nil {
									state.OnRequestEnableExec()
								}
							})
						}
						row.Children(func() {
							ui.Icon(iconShield).Style(s.Width(15), s.Height(15), s.TextColor(tokStatusOKFg))
							ui.Text(c.ModeTutor).Style(s.FontSize(13), s.FontWeight(s.Medium), s.TextColor(tokStatusOKFg))
						})
					})
				})
			})
		})

		// 2. Right Workspace Column (Scrollable Content + Sticky Footer).
		ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Height(s.Fill), s.MinHeight(0), s.Overflow(s.Clip), s.Background(tokCanvas)).Children(func() {
			ui.ScrollView().Style(ccContentScroll).Children(func() {
				ui.Row().Style(s.Width(s.Fill), s.Justify(s.Center)).Children(func() {
					ui.Column().Style(ccContentInner).Children(func() {
						activeTabFn := func() SettingsTab {
							if state.ActiveTab != nil {
								return state.ActiveTab.Get()
							}
							return TabModels
						}
						// The page entrance is keyed to the active tab only; edits inside a tab re-render the
						// nested Dynamic without replaying the fade-and-rise.
						ui.DynamicOn(activeTabFn, func(SettingsTab) {
							ui.Column().Style(s.Width(s.Fill), s.Gap(18), motionPageEnter).Children(func() {
								ui.Dynamic(func() {
									lang := state.Lang.Get()
									c := copyFor(lang)
									tab := activeTabFn()
									switch tab {
									case TabGeneral:
										renderGeneralTab(ctx, state, c)
										renderGlacierDivider()
										renderPracticeReplayTab(state, lang, c)
										renderGlacierDivider()
										renderAboutTab(ctx, state, c, reduceFn, openURL)
									case TabModels:
										renderAIVoiceConsolidatedTab(ctx, state, lang, c, openURL)
									case TabScreenPerms:
										renderScreenPermsTab(ctx, state, lang, c)
										renderGlacierDivider()
										renderPrivacyBudgetTab(ctx, state, c, openURL)
									case TabVoice:
										renderVoiceTab(state, c)
									case TabPrivacyBudget:
										renderPrivacyBudgetTab(ctx, state, c, openURL)
									case TabPracticeReplay:
										renderPracticeReplayTab(state, lang, c)
									case TabAbout:
										renderAboutTab(ctx, state, c, reduceFn, openURL)
									}
								})
							})
						})
					})
				})
			})

			// Sticky Bottom Action Bar (Feedback + Unsaved Key Draft Reminder + Close + Primary Save Changes)
			ui.Row().Style(ccFooter).Children(func() {
				ui.Row().Style(ccFooterInner).Children(func() {
					ui.Row().Style(s.Grow(1), s.MinWidth(0), s.Align(s.Center)).Children(func() {
						ui.Dynamic(func() {
							msg := strings.TrimSpace(state.FeedbackText.Get())
							if msg != "" {
								col := tokStatusOKFg
								if state.FeedbackError != nil && state.FeedbackError.Get() {
									col = tokStatusDangerFg
								}
								ui.Text(msg).Style(s.FontSize(12), s.FontWeight(s.Medium), s.TextColor(col), s.MaxLines(2), s.Grow(1), s.MinWidth(0))
								return
							}
							if state.HasUnsavedKeyDrafts() {
								ui.Text(unsavedKeyDraftHint(state.Lang.Get())).Style(s.FontSize(12), s.FontWeight(s.Medium), s.TextColor(tokStatusWarnFg), s.MaxLines(2), s.Grow(1), s.MinWidth(0))
							}
						})
					})
					ui.Row().Style(styleGhostPillBtn, s.NoShrink(true)).Label(func() string {
						return copyFor(state.Lang.Get()).SettingsCloseBtn
					}).OnClick(func() {
						state.ClearDraft()
						if state.OnClose != nil {
							state.OnClose()
						}
					}).Children(func() {
						ui.Text(func() string { return copyFor(state.Lang.Get()).SettingsCloseBtn }).Style(
							s.FontSize(14), s.FontWeight(s.Medium), s.TextColor(tokInkPrimary), s.NoWrap(true),
						)
					})

					ui.Row().Style(stylePrimaryPillBtn, s.NoShrink(true)).Label(func() string {
						return copyFor(state.Lang.Get()).SettingsSaveBtn
					}).Disabled(func() bool {
						return state.Saving != nil && state.Saving.Get()
					}).OnClick(func() {
						// Transactional single-CTA Save Changes (Codex P0-2 / P1-1 / P2-2):
						// 1) Pure config validation.
						// 2) Pre-validate and stage ALL key drafts (zero partial writes on prefix mismatch).
						// 3) Reconcile stale host-bound secrets (abort without advancing host on deletion failure).
						// 4) Persist config, then commit staged keys (zeroing every temporary []byte buffer).
						cfg, err := state.BuildConfig()
						if err != nil {
							// Preserve typed API key drafts on unrelated config validation errors so users never lose keys!
							state.setFeedback(localizedSettingsError(state.Lang.Get(), err), true)
							return
						}
						preSaveShare := state.currentShareConfig()
						preSaveShare.AuthorizedDisplayIDs = slices.Clone(preSaveShare.AuthorizedDisplayIDs)
						staged, stageMsg, stageErr := state.stageAllPendingKeyDrafts(cfg)
						if stageErr != nil {
							zeroStagedKeys(staged)
							state.setFeedback(stageMsg, true)
							return
						}
						staleHosts := state.changedHostOrigins(cfg)
						if state.OnCommitSettings != nil || state.OnSaveConfig != nil {
							if state.Saving != nil {
								state.Saving.Set(true)
							}
							mySaveGen := state.saveGen.Add(1)
							mySyncGen := state.syncGen.Load()
							go func(nextCfg config.Config, stale map[config.SecretKey]string, keys []stagedKeyEntry, advMsg string, sGen, yGen uint64) {
								defer zeroStagedKeys(keys)
								var clearedHosts map[config.SecretKey]string
								var savedKeys []savedKeyCommit
								var cfgCommitted bool
								var failedSlot config.SecretKey
								var saveErr error
								if state.OnCommitSettings != nil {
									res := state.OnCommitSettings(SettingsCommitRequest{
										Config:     nextCfg,
										StaleHosts: stale,
										StagedKeys: keys,
									})
									clearedHosts = res.ClearedHosts
									savedKeys = res.SavedKeys
									cfgCommitted = res.ConfigCommitted
									failedSlot = res.FailedKeySlot
									saveErr = res.Err
								} else {
									clearedHosts = make(map[config.SecretKey]string, len(stale))
									if state.OnClearKey != nil {
										for _, sk := range hostBoundSecretSlotOrder {
											newOrigin, ok := stale[sk]
											if !ok {
												continue
											}
											if err := state.OnClearKey(sk); err != nil {
												saveErr = err
												break
											}
											clearedHosts[sk] = newOrigin
										}
									} else {
										for sk, newOrigin := range stale {
											clearedHosts[sk] = newOrigin
										}
									}
									if saveErr == nil {
										saveErr = state.OnSaveConfig(nextCfg)
										cfgCommitted = saveErr == nil
									}
									savedKeys = make([]savedKeyCommit, 0, len(keys))
									if saveErr == nil && state.OnSaveKey != nil {
										for _, entry := range keys {
											if err := state.OnSaveKey(entry.Key, entry.Raw); err != nil {
												saveErr = err
												failedSlot = entry.Key
												break
											}
											savedKeys = append(savedKeys, savedKeyCommit{Key: entry.Key, Digest: entry.Digest})
										}
									}
								}
								ctx.Post(func() {
									genMatch := state.saveGen.Load() == sGen && state.syncGen.Load() == yGen
									if genMatch && state.V030 != nil && state.V030.lastHostBySlot != nil {
										for sk, orig := range clearedHosts {
											state.V030.lastHostBySlot[sk] = orig
										}
									}
									if len(clearedHosts) > 0 || len(savedKeys) > 0 {
										state.credRev.Add(1)
										state.decCredRev.Add(1)
										state.planCredRev.Add(1)
										state.invalidateAllProbes()
									}
									for _, saved := range savedKeys {
										if genMatch {
											// Clear UI draft ONLY after that slot actually persisted AND still matches staged digest (Pi S2 P1-1 / Codex P1-6).
											state.clearDraftForSlotIfDigestMatches(saved.Key, saved.Digest)
										}
										if state.KeyVault != nil {
											if sig := state.KeyVault.Configured[saved.Key]; sig != nil {
												sig.Set(true)
											}
										}
										if saved.Key == state.ActiveSecretKey() && state.KeyConfigured != nil {
											state.KeyConfigured.Set(true)
										}
									}
									state.refreshAllKeyStatuses()
									if state.saveGen.Load() == sGen && state.Saving != nil {
										state.Saving.Set(false)
									}
									if !genMatch {
										return
									}
									if cfgCommitted {
										state.baseCfg = nextCfg.Clone()
										if sameShareConfig(state.currentShareConfig(), preSaveShare) && !sameShareConfig(preSaveShare, nextCfg.Share) {
											reconciledShare := nextCfg.Share
											reconciledShare.AuthorizedDisplayIDs = slices.Clone(nextCfg.Share.AuthorizedDisplayIDs)
											state.ShareConfig.Set(&reconciledShare)
										}
									}
									if saveErr != nil {
										if state.V041 != nil && isHotkeyRelatedError(saveErr) {
											state.V041.MarkShortcutConflict(saveErr.Error(), state.Lang.Get())
										}
										msg := localizedSettingsError(state.Lang.Get(), saveErr)
										if failedSlot != "" {
											msg = fmt.Sprintf("%s (%s)", msg, failedSlot)
										}
										state.setFeedback(msg, true)
										return
									}
									c := copyFor(state.Lang.Get())
									if nextCfg.Provider.Active != config.ProviderMock && len(nextCfg.Share.AuthorizedDisplayIDs) == 0 && nextCfg.Share.DefaultShareMode != domain.ShareFollowActive {
										state.setFeedback(c.SettingsNoDisplayWarn, false)
									} else if advMsg != "" {
										state.setFeedback(c.SettingsSavedOK+" — "+advMsg, false)
									} else {
										state.setFeedback(c.SettingsSavedOK, false)
									}
								})
							}(cfg, staleHosts, staged, stageMsg, mySaveGen, mySyncGen)
							return
						}
						// Synchronous save path (used when OnSaveConfig is nil in lightweight tests).
						defer zeroStagedKeys(staged)
						if err := state.ReconcileHostBoundSecrets(cfg); err != nil {
							state.refreshAllKeyStatuses()
							state.setFeedback(localizedSettingsError(state.Lang.Get(), err), true)
							return
						}
						for _, entry := range staged {
							if state.OnSaveKey != nil {
								if err := state.OnSaveKey(entry.Key, entry.Raw); err != nil {
									state.credRev.Add(1)
									state.decCredRev.Add(1)
									state.planCredRev.Add(1)
									state.invalidateAllProbes()
									state.refreshAllKeyStatuses()
									state.setFeedback(localizedSettingsError(state.Lang.Get(), err), true)
									return
								}
							}
							state.clearDraftForSlot(entry.Key)
							if state.KeyVault != nil {
								if sig := state.KeyVault.Configured[entry.Key]; sig != nil {
									sig.Set(true)
								}
							}
							if entry.Key == state.ActiveSecretKey() && state.KeyConfigured != nil {
								state.KeyConfigured.Set(true)
							}
						}
						if len(staged) > 0 {
							state.credRev.Add(1)
							state.decCredRev.Add(1)
							state.planCredRev.Add(1)
							state.invalidateAllProbes()
						}
						state.refreshAllKeyStatuses()
						state.baseCfg = cfg.Clone()
						if sameShareConfig(state.currentShareConfig(), preSaveShare) && !sameShareConfig(preSaveShare, cfg.Share) {
							reconciledShare := cfg.Share
							reconciledShare.AuthorizedDisplayIDs = slices.Clone(cfg.Share.AuthorizedDisplayIDs)
							state.ShareConfig.Set(&reconciledShare)
						}
						if stageMsg != "" {
							state.setFeedback(copyFor(state.Lang.Get()).SettingsSavedOK+" — "+stageMsg, false)
						} else {
							state.setFeedback(copyFor(state.Lang.Get()).SettingsSavedOK, false)
						}
					}).Children(func() {
						ui.Text(func() string { return copyFor(state.Lang.Get()).SettingsSaveBtn }).Style(
							s.FontSize(14), s.FontWeight(s.Semibold), s.TextColor(tokOnPrimary), s.NoWrap(true),
						)
					})
				})
			})
		})
	})
}

// canonicalSettingsGroup maps any SettingsTab (including legacy deep-links) onto the 3 visible
// Terminal Wayfinding sidebar groups: AI & Voice, Safety & Permissions, and General.
func canonicalSettingsGroup(tab SettingsTab) SettingsTab {
	switch tab {
	case TabModels, TabVoice:
		return TabModels
	case TabScreenPerms, TabPrivacyBudget:
		return TabScreenPerms
	default:
		return TabGeneral
	}
}

func (st *SettingsState) allowLANPlaintextHTTP() bool {
	if st == nil {
		return false
	}
	if st.AllowLANPlaintextHTTP != nil {
		return st.AllowLANPlaintextHTTP.Get()
	}
	return st.baseCfg.Privacy.AllowLANPlaintextHTTP
}

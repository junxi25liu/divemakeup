package runtimehost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/decision"
	"github.com/web-casa/divemakeup/internal/decision/grounding"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/classic"
	"github.com/web-casa/divemakeup/internal/ipc"
	"github.com/web-casa/divemakeup/internal/platform"
	"github.com/web-casa/divemakeup/internal/platform/keychain"
	"github.com/web-casa/divemakeup/internal/platform/observe"
	"github.com/web-casa/divemakeup/internal/ports"
	"github.com/web-casa/divemakeup/internal/privacy"
	"github.com/web-casa/divemakeup/internal/skills"
	"github.com/web-casa/divemakeup/internal/telemetry"
)

// TaskRequest configures one Classic Engine task execution, either in-process inside
// dive-launcher or via RunCLI's authenticated IPC wrapper.
type TaskRequest struct {
	Proposer              ports.ActionProposer
	Steps                 classic.StepPersistence
	Observer              ports.Observer
	WaitApproval          func(ctx context.Context, actionID string, expectedEpoch uint64) (domain.ActionResult, error)
	EpochCheck            func(expectedEpoch uint64) bool
	QuietRemainingFn      func() time.Duration
	OnProgress            func(stage string, step int, detail string)
	OnStreamPreHover      func(kind string, x, y float64, elemID int)
	CheckpointPath        string
	ResumeCheckpointPath  string
	SaveCheckpointFn      func(raw json.RawMessage) error
	BridgeManager         *BridgeManager
	ConfigPath            string
	Lang                  string
	Prompt                string
	FollowupPrompt        string
	TaskID                string
	SessionID             string
	PrincipalID           string
	PrincipalRole         domain.PrincipalRole
	ShareMode             domain.ShareMode // Zero value defaults to domain.ShareFollowActive.
	AuthorizedDisplayIDs  []string
	Epoch                 uint64 // Zero value defaults to 1.
	MaxSteps              int
	ApprovalWait          time.Duration
	ConversationMode      string
	ReflectMode           string
	MaxPrefixImages       int
	AllowSensitiveTargets bool
	ExcludePIDs           []int
	UserPointer           *domain.Point
	RedInk                *domain.RedInkAnnotation
	Provider              string
	Endpoint              string
	Model                 string
	APIKeyEnv             string
	Secrets               config.SecretReader
	Logger                *slog.Logger
}

// TaskResult wraps classic.RunResult with per-task session cost tracker deltas.
type TaskResult struct {
	classic.RunResult
	CostNanoUSD      int64 `json:"cost_nano_usd"`
	CostTokens       int64 `json:"cost_tokens"`
	CostPricedReqs   int64 `json:"cost_priced_reqs"`
	CostUnpricedReqs int64 `json:"cost_unpriced_reqs"`
}

// ipcActionProposer implements ports.ActionProposer strictly over authenticated local IPC.
// runtimehost NEVER imports internal/broker, internal/executor, or internal/store (Codex P1-6).
type ipcActionProposer struct {
	client *ipc.Client
}

var _ ports.ActionProposer = (*ipcActionProposer)(nil)

func (p *ipcActionProposer) Propose(ctx context.Context, prop domain.ActionProposal) (domain.ActionResult, error) {
	var resp ipc.ProposalResponse
	if err := p.client.Call(ctx, ipc.MsgActionProposal, ipc.ProposalRequest{Proposal: prop}, &resp); err != nil {
		out := domain.ActionResult{ActionID: prop.ActionID, Epoch: prop.Epoch, Outcome: domain.OutcomeUnknown, Reason: err.Error()}
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			// Reconcile broker-authoritative definite non-executed outcomes (OutcomeRejected / OutcomeFailed)
			// while never downgrading Submitted/Verified to an unverified error branch (Pi P2-1 & P2-2).
			qCtx, qCancel := context.WithTimeout(ctx, 500*time.Millisecond)
			var ar ipc.ActionResultResponse
			qErr := p.client.Call(qCtx, ipc.MsgActionResult, ipc.ActionResultRequest{ActionID: prop.ActionID}, &ar)
			qCancel()
			if qErr == nil &&
				ar.State == "finished" &&
				(ar.ActionID == "" || ar.ActionID == prop.ActionID) &&
				(ar.Epoch == 0 || prop.Epoch == 0 || ar.Epoch == prop.Epoch) &&
				(ar.Outcome == domain.OutcomeRejected || ar.Outcome == domain.OutcomeFailed) {
				out.Outcome = ar.Outcome
				if ar.Epoch != 0 {
					out.Epoch = ar.Epoch
				}
				if strings.TrimSpace(ar.Reason) != "" {
					out.Reason = ar.Reason
				}
			}
		}
		return out, err
	}
	return resp.Result, nil
}

// ipcStepPersistence routes fenced durable step intent recording through SafetyBroker's SQLite WAL.
type ipcStepPersistence struct {
	client   *ipc.Client
	claimGen int64
}

var _ classic.StepPersistence = (*ipcStepPersistence)(nil)

func (s *ipcStepPersistence) RecordPendingStep(ctx context.Context, intent classic.PendingStepIntent) error {
	return s.client.Call(ctx, ipc.MsgStepRecordPending, ipc.StepPendingRequest{
		TaskID:     intent.TaskID,
		ClaimGen:   s.claimGen,
		Seq:        intent.Seq,
		ActionID:   intent.ActionID,
		Epoch:      intent.Epoch,
		ActionKind: intent.ActionKind,
		Summary:    intent.Summary,
	}, nil)
}

func (s *ipcStepPersistence) FinalizeStep(ctx context.Context, taskID, actionID string, outcome domain.Outcome, verified bool, latencyMS float64) error {
	return s.client.Call(ctx, ipc.MsgStepFinalize, ipc.StepFinalizeRequest{
		TaskID:    taskID,
		ClaimGen:  s.claimGen,
		ActionID:  actionID,
		Outcome:   outcome,
		Verified:  verified,
		LatencyMS: latencyMS,
	}, nil)
}

// exclusionAwareObserver wraps observe.Observer so every Classic capture feeds privacy.ExclusionHealthMachine
// and fails closed if OS capture-side exclusion degrades or self-pollution occurs (Codex P1-7, ZCode P1-2).
type exclusionAwareObserver struct {
	inner           *observe.Observer
	captureFn       func(context.Context, ports.CaptureRequest) (observe.CaptureOutcome, error)
	onBeforeCapture func()
	mu              sync.Mutex
	excl            *privacy.ExclusionHealthMachine
	seen            bool
}

var _ ports.Observer = (*exclusionAwareObserver)(nil)

func (o *exclusionAwareObserver) Displays(ctx context.Context) ([]domain.DisplayInfo, error) {
	if o.inner == nil {
		return nil, nil
	}
	return o.inner.Displays(ctx)
}

func (o *exclusionAwareObserver) ActiveWindow(ctx context.Context, excludePID int) (domain.WindowIdentity, error) {
	if o.inner == nil {
		return domain.WindowIdentity{}, nil
	}
	return o.inner.ActiveWindow(ctx, excludePID)
}

func (o *exclusionAwareObserver) Capture(ctx context.Context, req ports.CaptureRequest) (domain.ObservationSnapshot, error) {
	if o.onBeforeCapture != nil {
		o.onBeforeCapture()
	}
	o.mu.Lock()
	if o.excl.Snapshot().State == privacy.HealthBlocked {
		o.mu.Unlock()
		return domain.ObservationSnapshot{}, errors.New("classic observer: capture self-exclusion blocked (fail-closed)")
	}
	wasHealthy := o.excl.CanUpload()
	prevRev := o.excl.Snapshot().DisplayRevision
	var gen uint64
	if o.excl.NeedsVerification() {
		gen, _ = o.excl.BeginVerifying()
	} else {
		gen = o.excl.Generation()
	}
	capFn := o.captureFn
	inner := o.inner
	o.mu.Unlock()

	var (
		out observe.CaptureOutcome
		err error
	)
	if capFn != nil {
		out, err = capFn(ctx, req)
	} else {
		out, err = inner.CaptureDetailed(ctx, req)
	}

	o.mu.Lock()
	o.seen = true
	// Transient poll cancellations, deadlines, or mid-capture topology-backoff errors without
	// self-pollution or exclusion failure must not downgrade an already-verified exclusion state
	// when DisplayRevision has not advanced. Even when state IS HealthUnknown (e.g. after
	// OnTopologyOrOverlayChanged or a non-transient capture error), Healthy() allows the next
	// Capture() call to run BeginVerifying() while Capture() strictly gates returned snapshots
	// on o.excl.CanUpload() fail-closed.
	isTransientNonLeakErr := err != nil &&
		!out.SelfPollution.Polluted &&
		out.Exclusion != privacy.ExclusionFailed &&
		(out.DisplayRevision == 0 || out.DisplayRevision == prevRev) &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, observe.ErrObservationChanged))
	if !(wasHealthy && isTransientNonLeakErr) {
		o.excl.RecordObservation(gen, out.DisplayRevision, out.Exclusion, out.SelfPollution, err)
	}
	healthy := o.excl.CanUpload()
	o.mu.Unlock()
	if err != nil {
		return domain.ObservationSnapshot{}, err
	}
	if !healthy {
		return domain.ObservationSnapshot{}, fmt.Errorf("classic observer: capture self-exclusion unhealthy (%s)", out.Exclusion)
	}
	return out.Snapshot, nil
}

func (o *exclusionAwareObserver) Healthy() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	// Sticky HealthBlocked (self_pollution_detected / exclusion_failed) immediately fails
	// pre-capture and post-capture checks. HealthUnknown / HealthConfiguring must permit
	// Capture() to run BeginVerifying(), where Capture() enforces o.excl.CanUpload() before
	// returning any snapshot.
	return o.excl.Snapshot().State != privacy.HealthBlocked
}

func parseShareMode(raw string) (domain.ShareMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "follow_active":
		return domain.ShareFollowActive, nil
	case "pinned_display":
		return domain.SharePinnedDisplay, nil
	case "explicit_displays":
		return domain.ShareExplicitDisplays, nil
	default:
		return domain.ShareDisabled, fmt.Errorf("invalid -classic-share-mode %q (allowed: follow_active, pinned_display, explicit_displays)", raw)
	}
}

const (
	maxStdinBootstrapBytes  = 128 * 1024
	approvalPollInterval    = 200 * time.Millisecond
	defaultApprovalWait     = 60 * time.Second
	maxRunTimeout           = 30 * time.Minute
	progressLinePrefix      = "DIVE_PROGRESS:"
	maxSkillGuidanceRunes   = 800
	maxFollowupPromptRunes  = 4096
	minSkillAppMatchScore   = 2.2
	minSkillQueryOnlyScore  = 1.5
	classicProviderFlagHelp = "Classic planner protocol: openai, openai_responses, or anthropic"
)

type stdinBootstrapPayload struct {
	TicketPath     string                   `json:"ticket_path"`
	Prompt         string                   `json:"prompt"`
	FollowupPrompt string                   `json:"followup_prompt,omitempty"`
	MaxSteps       int                      `json:"max_steps,omitempty"`
	HasPointer     bool                     `json:"has_pointer,omitempty"`
	PointerX       float64                  `json:"pointer_x,omitempty"`
	PointerY       float64                  `json:"pointer_y,omitempty"`
	RedInk         *domain.RedInkAnnotation `json:"red_ink,omitempty"`
}

func extractBootstrapUserPointer(boot stdinBootstrapPayload) *domain.Point {
	if !boot.HasPointer {
		return nil
	}
	pt := domain.Point{X: boot.PointerX, Y: boot.PointerY}
	if !pt.Valid() {
		return nil
	}
	return &pt
}

func extractBootstrapRedInk(boot stdinBootstrapPayload) (*domain.RedInkAnnotation, error) {
	if boot.RedInk == nil {
		return nil, nil
	}
	if err := boot.RedInk.Validate(); err != nil {
		return nil, fmt.Errorf("invalid red_ink annotation: %w", err)
	}
	cp := boot.RedInk.Clone()
	return &cp, nil
}

func defaultAXQueryTimeoutForOS(goos string) time.Duration {
	if strings.EqualFold(strings.TrimSpace(goos), "windows") {
		return 1500 * time.Millisecond
	}
	return 450 * time.Millisecond
}

func readStdinBootstrap(r io.Reader) (stdinBootstrapPayload, error) {
	return readStdinBootstrapForMode(r, false)
}

func readStdinBootstrapForMode(r io.Reader, allowEmptyPrompt bool) (stdinBootstrapPayload, error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxStdinBootstrapBytes+1))
	if err != nil {
		return stdinBootstrapPayload{}, fmt.Errorf("read stdin bootstrap: %w", err)
	}
	defer clear(raw)
	if len(raw) == 0 || len(raw) > maxStdinBootstrapBytes {
		return stdinBootstrapPayload{}, fmt.Errorf("stdin bootstrap payload must be 1..%d bytes", maxStdinBootstrapBytes)
	}
	var payload stdinBootstrapPayload
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&payload); err != nil {
		return stdinBootstrapPayload{}, fmt.Errorf("decode stdin bootstrap JSON: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return stdinBootstrapPayload{}, errors.New("unexpected trailing data in stdin bootstrap")
	}
	payload.TicketPath = strings.TrimSpace(payload.TicketPath)
	payload.Prompt = strings.TrimSpace(payload.Prompt)
	payload.FollowupPrompt = strings.TrimSpace(payload.FollowupPrompt)
	if payload.TicketPath == "" || (payload.Prompt == "" && !allowEmptyPrompt && payload.FollowupPrompt == "") {
		return stdinBootstrapPayload{}, errors.New("stdin bootstrap requires non-empty ticket_path and prompt")
	}
	return payload, nil
}

func sanitizeFollowupPrompt(raw string) string {
	trimmed := strings.ToValidUTF8(strings.TrimSpace(raw), "")
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range trimmed {
		if r == '\r' || r == '\n' || r == '\t' {
			b.WriteByte(' ')
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	clean := strings.Join(strings.Fields(b.String()), " ")
	runes := []rune(clean)
	if len(runes) > maxFollowupPromptRunes {
		return strings.TrimSpace(string(runes[:maxFollowupPromptRunes]))
	}
	return clean
}

func boundCombinedResumePrompt(existing, followup string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	const (
		marker        = "\n\n[User Follow-up]: "
		ellipsis      = "\n...\n"
		ellipsisRunes = 5
	)
	base := strings.TrimSpace(existing)
	clean := sanitizeFollowupPrompt(followup)
	if clean == "" {
		return base
	}
	if base == "" {
		return truncateRunesCompact(clean, maxRunes)
	}
	combined := base + marker + clean
	if len([]rune(combined)) <= maxRunes {
		return combined
	}
	tail := marker + clean
	tailRunes := []rune(tail)
	if maxRunes <= ellipsisRunes+16 {
		return truncateRunesCompact(combined, maxRunes)
	}
	maxTailBudget := (maxRunes * 3) / 4
	if len(tailRunes) > maxTailBudget {
		cleanRunes := []rune(clean)
		keepClean := maxTailBudget - len([]rune(marker))
		if keepClean < 1 {
			keepClean = 1
		}
		tail = marker + string(cleanRunes[len(cleanRunes)-keepClean:])
		tailRunes = []rune(tail)
	}
	headBudget := maxRunes - len(tailRunes) - ellipsisRunes
	if headBudget < 1 {
		start := len(tailRunes) - maxRunes
		if start < 0 {
			start = 0
		}
		return string(tailRunes[start:])
	}
	baseRunes := []rune(base)
	if headBudget > len(baseRunes) {
		headBudget = len(baseRunes)
	}
	head := strings.TrimSpace(string(baseRunes[:headBudget]))
	return head + ellipsis + strings.TrimPrefix(tail, "\n\n")
}

// applyResumeFollowupPrompt validates cp fail-closed FIRST before appending an optional
// user follow-up / correction phrase to the resumed task prompt context, bounding the
// cumulative prompt length to maxFollowupPromptRunes.
func applyResumeFollowupPrompt(cp *classic.CheckpointState, followup string) error {
	if cp == nil {
		return errors.New("classic: nil checkpoint")
	}
	if err := cp.ValidateForResume(); err != nil {
		return err
	}
	clean := sanitizeFollowupPrompt(followup)
	if clean == "" {
		return nil
	}
	cp.Prompt = boundCombinedResumePrompt(cp.Prompt, clean, maxFollowupPromptRunes)
	return nil
}

func prepareClassicResumeCheckpoint(resumeCheckpointFile, followupPrompt string) (classic.CheckpointState, error) {
	rawCP, rErr := os.ReadFile(resumeCheckpointFile)
	if rErr != nil {
		return classic.CheckpointState{}, fmt.Errorf("read classic checkpoint file failed: %w", rErr)
	}
	var cp classic.CheckpointState
	if uErr := json.Unmarshal(rawCP, &cp); uErr != nil {
		return classic.CheckpointState{}, fmt.Errorf("invalid classic checkpoint JSON: %w", uErr)
	}
	if vErr := cp.ValidateForResume(); vErr != nil {
		return classic.CheckpointState{}, fmt.Errorf("checkpoint validation failed before resume: %w", vErr)
	}
	if strings.TrimSpace(followupPrompt) != "" {
		if fErr := applyResumeFollowupPrompt(&cp, followupPrompt); fErr != nil {
			return classic.CheckpointState{}, fmt.Errorf("apply followup_prompt to checkpoint failed: %w", fErr)
		}
	}
	return cp, nil
}

func truncateRunesCompact(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return strings.TrimSpace(string(runes[:maxRunes-3])) + "..."
}

func sanitizeSkillLine(raw string) string {
	clean := telemetry.RedactString(strings.ToValidUTF8(strings.TrimSpace(raw), ""))
	var b strings.Builder
	for _, r := range clean {
		if r == '\r' || r == '\n' || r == '\t' {
			b.WriteByte(' ')
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

// matchBuiltinSkillGuidance matches ONLY embedded verified starter skills against OS, active
// window, and prompt, returning a concise bounded (<=800 rune) reference string or "".
func matchBuiltinSkillGuidance(docs []*skills.SkillDocument, goos string, activeWin domain.WindowIdentity, prompt string) string {
	if len(docs) == 0 || strings.TrimSpace(prompt) == "" {
		return ""
	}
	hasWin := strings.TrimSpace(activeWin.AppID) != "" || strings.TrimSpace(activeWin.Title) != ""
	cands := skills.MatchSkills(docs, skills.MatchContext{
		OS:               goos,
		ActiveWindow:     activeWin,
		Query:            prompt,
		IncludeOtherApps: false,
		MaxResults:       3,
	})
	var chosen *skills.MatchCandidate
	for i := range cands {
		c := &cands[i]
		if c.Document == nil || !c.AutoEligible || c.Trust != skills.TrustBuiltinVerified {
			continue
		}
		if hasWin {
			if !c.AppMatched || c.Score <= minSkillAppMatchScore {
				continue
			}
		} else if c.Score < minSkillQueryOnlyScore {
			continue
		}
		chosen = c
		break
	}
	if chosen == nil {
		return ""
	}
	doc := chosen.Document
	header := fmt.Sprintf("Skill: %s — %s", sanitizeSkillLine(doc.Name), truncateRunesCompact(sanitizeSkillLine(doc.Description), 140))
	var b strings.Builder
	b.WriteString(header)
	if len(doc.Desktop.Steps) > 0 {
		b.WriteString("\nSteps:")
		for idx, st := range doc.Desktop.Steps {
			title := sanitizeSkillLine(st.Title)
			instr := sanitizeSkillLine(st.Instruction)
			if title == "" && instr == "" {
				continue
			}
			line := fmt.Sprintf("\n%d. %s: %s", idx+1, title, instr)
			if title == "" {
				line = fmt.Sprintf("\n%d. %s", idx+1, instr)
			} else if instr == "" {
				line = fmt.Sprintf("\n%d. %s", idx+1, title)
			}
			if len([]rune(b.String()))+len([]rune(line)) > maxSkillGuidanceRunes {
				break
			}
			b.WriteString(line)
		}
	}
	return truncateRunesCompact(b.String(), maxSkillGuidanceRunes)
}

func parseExcludePIDs(single int, csv string) ([]int, error) {
	seen := make(map[int]struct{})
	var out []int
	add := func(pid int) {
		if pid <= 0 {
			return
		}
		if _, dup := seen[pid]; dup {
			return
		}
		seen[pid] = struct{}{}
		out = append(out, pid)
	}
	if single < 0 {
		return nil, fmt.Errorf("invalid -classic-exclude-pid %d", single)
	}
	add(single)
	if strings.TrimSpace(csv) != "" {
		for _, part := range strings.Split(csv, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			pid, err := strconv.Atoi(trimmed)
			if err != nil || pid <= 0 {
				return nil, fmt.Errorf("invalid PID in -classic-exclude-pids: %q", trimmed)
			}
			add(pid)
		}
	}
	return out, nil
}

func sanitizeProgressDetail(raw string) string {
	redacted := telemetry.RedactString(strings.ToValidUTF8(strings.TrimSpace(raw), ""))
	var b strings.Builder
	for _, r := range redacted {
		if r == '\r' || r == '\n' || r == '\t' {
			b.WriteByte(' ')
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	clean := strings.Join(strings.Fields(b.String()), " ")
	runes := []rune(clean)
	if len(runes) > 160 {
		return string(runes[:160])
	}
	return clean
}

func emitProgressLine(w io.Writer, mu *sync.Mutex, stage string, step int, detail string) {
	if w == nil {
		return
	}
	switch stage {
	case "planning", "awaiting_approval", "executing", "verifying":
	default:
		return
	}
	snap := telemetry.DefaultSessionCostTracker().Snapshot()
	msg := struct {
		Stage            string `json:"stage"`
		Step             int    `json:"step"`
		Detail           string `json:"detail"`
		CostNanoUSD      int64  `json:"cost_nano_usd"`
		CostTokens       int64  `json:"cost_tokens"`
		CostPricedReqs   int64  `json:"cost_priced_reqs"`
		CostUnpricedReqs int64  `json:"cost_unpriced_reqs"`
	}{
		Stage:            stage,
		Step:             step,
		Detail:           sanitizeProgressDetail(detail),
		CostNanoUSD:      snap.TotalNanoUSD,
		CostTokens:       snap.TotalTokens(),
		CostPricedReqs:   snap.PricedRequests,
		CostUnpricedReqs: snap.UnpricedRequests,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return
	}
	mu.Lock()
	_, _ = fmt.Fprintf(w, "%s%s\n", progressLinePrefix, raw)
	mu.Unlock()
}

func waitApprovalActionResult(ctx context.Context, client *ipc.Client, actionID string, expectedEpoch uint64, approvalWait time.Duration) (domain.ActionResult, error) {
	if approvalWait <= 0 {
		approvalWait = defaultApprovalWait
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, approvalWait)
	defer waitCancel()

	pollOnce := func() (domain.ActionResult, bool, error) {
		pollCtx, pollCancel := context.WithTimeout(waitCtx, 3*time.Second)
		defer pollCancel()
		var resp ipc.ActionResultResponse
		if err := client.Call(pollCtx, ipc.MsgActionResult, ipc.ActionResultRequest{ActionID: actionID}, &resp); err != nil {
			return domain.ActionResult{ActionID: actionID, Epoch: expectedEpoch, Outcome: domain.OutcomeUnknown, Reason: err.Error()}, true, err
		}
		if resp.Epoch != 0 && resp.Epoch != expectedEpoch {
			err := fmt.Errorf("classic wait approval: execution epoch changed (%d -> %d)", expectedEpoch, resp.Epoch)
			return domain.ActionResult{ActionID: actionID, Epoch: resp.Epoch, Outcome: domain.OutcomeUnknown, Reason: err.Error()}, true, err
		}
		switch resp.State {
		case "finished":
			return domain.ActionResult{
				ActionID: actionID,
				Epoch:    resp.Epoch,
				Outcome:  resp.Outcome,
				Reason:   resp.Reason,
			}, true, nil
		case "pending", "dispatching":
			return domain.ActionResult{}, false, nil
		case "unknown":
			err := errors.New("classic wait approval: broker reported unknown action state")
			return domain.ActionResult{ActionID: actionID, Epoch: resp.Epoch, Outcome: domain.OutcomeUnknown, Reason: err.Error()}, true, err
		default:
			err := fmt.Errorf("classic wait approval: unrecognized action state %q", resp.State)
			return domain.ActionResult{ActionID: actionID, Epoch: resp.Epoch, Outcome: domain.OutcomeUnknown, Reason: err.Error()}, true, err
		}
	}

	if res, done, err := pollOnce(); done {
		return res, err
	}
	tick := time.NewTicker(approvalPollInterval)
	defer tick.Stop()
	for {
		select {
		case <-waitCtx.Done():
			err := fmt.Errorf("classic wait approval: %w", waitCtx.Err())
			return domain.ActionResult{ActionID: actionID, Epoch: expectedEpoch, Outcome: domain.OutcomeUnknown, Reason: err.Error()}, err
		case <-tick.C:
			if res, done, err := pollOnce(); done {
				return res, err
			}
		}
	}
}

func resolveClassicUILanguage(flagLang, cfgLang string) string {
	raw := strings.TrimSpace(flagLang)
	if raw == "" {
		raw = strings.TrimSpace(cfgLang)
	}
	norm := config.NormalizeLanguageCode(raw)
	if norm == "" || norm == "system" || norm == "auto" {
		return ""
	}
	return norm
}

type classicPrefixCLIOpts struct {
	ConversationMode string
	ReflectMode      string
	MaxPrefixImages  int
}

func resolveClassicPrefixOptions(opts classicPrefixCLIOpts, plannerCfg config.PlannerConfig) (convMode, reflectMode string, maxPrefixImages int, err error) {
	if raw := strings.ToLower(strings.TrimSpace(opts.ConversationMode)); raw != "" {
		switch raw {
		case config.PlannerConversationPrefixCache, config.PlannerConversationSingleTurn:
			convMode = raw
		default:
			return "", "", 0, fmt.Errorf("invalid -classic-conversation-mode %q (allowed: %s, %s)", opts.ConversationMode, config.PlannerConversationPrefixCache, config.PlannerConversationSingleTurn)
		}
	} else {
		convMode = plannerCfg.EffectiveConversationMode()
	}
	if raw := strings.ToLower(strings.TrimSpace(opts.ReflectMode)); raw != "" {
		switch raw {
		case config.PlannerReflectSmart, config.PlannerReflectAlways, config.PlannerReflectOff:
			reflectMode = raw
		default:
			return "", "", 0, fmt.Errorf("invalid -classic-reflect-mode %q (allowed: %s, %s, %s)", opts.ReflectMode, config.PlannerReflectSmart, config.PlannerReflectAlways, config.PlannerReflectOff)
		}
	} else {
		reflectMode = plannerCfg.EffectiveReflectMode()
	}
	if opts.MaxPrefixImages < 0 || opts.MaxPrefixImages > config.MaxPlannerInPrefixImagesCeiling {
		return "", "", 0, fmt.Errorf("invalid -classic-max-prefix-images %d (allowed: 0 for config default, or 1..%d)", opts.MaxPrefixImages, config.MaxPlannerInPrefixImagesCeiling)
	}
	if opts.MaxPrefixImages == 0 {
		maxPrefixImages = plannerCfg.EffectiveMaxInPrefixImages()
	} else {
		maxPrefixImages = opts.MaxPrefixImages
	}
	return convMode, reflectMode, maxPrefixImages, nil
}

func resolveClassicThinkingOptions(cfg config.Config) (disableThinkingPtr *bool, reasoningEffort string) {
	var effDisableThinking bool
	var effReasoningEffort string
	if cfg.Planner.Enabled {
		effDisableThinking = cfg.Planner.DisableThinking
		effReasoningEffort = cfg.Planner.ReasoningEffort
	} else {
		effDisableThinking = cfg.Provider.DisableThinking
		effReasoningEffort = cfg.Provider.ReasoningEffort
	}
	effReasoningEffort = strings.ToLower(strings.TrimSpace(effReasoningEffort))
	if effDisableThinking {
		v := true
		return &v, ""
	}
	if effReasoningEffort != "" {
		v := false
		return &v, effReasoningEffort
	}
	return nil, ""
}

// postCredentialPromptSettleDelay returns a bounded pre-lease quiet wait when OS credential
// resolution blocked long enough to indicate an interactive prompt (e.g. macOS Keychain
// SecurityAgent "Allow" click), absorbing trailing key-up / pointer events and broker
// QuietPeriodGuard (800ms) before acquiring the write lease (Issue #41).
const (
	credentialPromptDetectThreshold = 150 * time.Millisecond
	credentialPromptPostSettleDelay = 900 * time.Millisecond
)

type timedSecretReader struct {
	inner   config.SecretReader
	mu      sync.Mutex
	elapsed time.Duration
}

func (r *timedSecretReader) Get(key config.SecretKey) ([]byte, error) {
	t0 := time.Now()
	val, err := r.inner.Get(key)
	dt := time.Since(t0)
	r.mu.Lock()
	r.elapsed += dt
	r.mu.Unlock()
	return val, err
}

func (r *timedSecretReader) Has(key config.SecretKey) (bool, error) {
	t0 := time.Now()
	ok, err := r.inner.Has(key)
	dt := time.Since(t0)
	r.mu.Lock()
	r.elapsed += dt
	r.mu.Unlock()
	return ok, err
}

func (r *timedSecretReader) Elapsed() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.elapsed
}

func postCredentialPromptSettleDelay(credElapsed time.Duration) time.Duration {
	if credElapsed >= credentialPromptDetectThreshold {
		return credentialPromptPostSettleDelay
	}
	return 0
}

type preparedClassicTask struct {
	resolved             resolvedClassicPlanner
	persistedCfg         config.Config
	effConvMode          string
	effReflectMode       string
	effMaxPrefixImgs     int
	userInstructions     string
	groundingMode        string
	planner              classic.Planner
	plannerMaxImages     int
	plannerMaxImageBytes int64
	decider              decision.Engine
	vlmGrounder          grounding.VLMResolver
	credElapsed          time.Duration
	cleanup              func()
}

func prepareClassicTask(logger *slog.Logger, req TaskRequest) (preparedClassicTask, error) {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(platform.NewSafeStderrWriter(os.Stderr), nil))
	}
	innerSecrets := req.Secrets
	if innerSecrets == nil {
		innerSecrets = keychain.NewReader(config.DefaultServiceID)
	}
	secReader := &timedSecretReader{inner: innerSecrets}
	resolved, persistedCfg, rErr := resolveClassicPlannerSettings(classicPlannerResolveOpts{
		ConfigPath:   req.ConfigPath,
		FlagProvider: req.Provider,
		FlagEndpoint: req.Endpoint,
		FlagModel:    req.Model,
		FlagKeyEnv:   req.APIKeyEnv,
		Secrets:      secReader,
	})
	if rErr != nil {
		return preparedClassicTask{}, fmt.Errorf("resolve classic planner configuration failed: %w", rErr)
	}
	cleanups := []func(){
		func() { config.ZeroBytes(resolved.APIKey) },
	}
	runCleanups := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}

	effConvMode, effReflectMode, effMaxPrefixImgs, pOptErr := resolveClassicPrefixOptions(classicPrefixCLIOpts{
		ConversationMode: req.ConversationMode,
		ReflectMode:      req.ReflectMode,
		MaxPrefixImages:  req.MaxPrefixImages,
	}, persistedCfg.Planner)
	if pOptErr != nil {
		runCleanups()
		return preparedClassicTask{}, fmt.Errorf("fail-closed: classic prefix/reflect option validation failed: %w", pOptErr)
	}
	disableThinkingPtr, effReasoningEffort := resolveClassicThinkingOptions(persistedCfg)
	if resolved.RemappedFromModel != "" {
		logger.Warn("remapped realtime-only WebSocket model to HTTP planner model", "from_model", resolved.RemappedFromModel, "to_model", resolved.Model)
	}
	logger.Info("resolved classic planner", "source", resolved.Source, "protocol", resolved.Protocol, "model", resolved.Model, "cli_bridge", resolved.CLIBridge)

	// Load optional user-level instructions.md without ever logging raw content.
	var userInstructions string
	if instPath := config.DefaultInstructionsPath(req.ConfigPath); instPath != "" {
		loadedInst, instErr := config.LoadUserInstructions(instPath)
		if instErr != nil {
			logger.Warn("failed to load user instructions.md; ignoring")
		} else {
			userInstructions = loadedInst
		}
	}

	// Fail-closed CLI subscription bridge path (v0.7.0 / ADR-0006 / ADR-0007): ZERO HTTP/TLS requests, never falls back to HTTPS.
	// Routes through the REAL classic.Engine loop (observer, checkpoint, SafetyBroker, approval UI).
	var planner classic.Planner
	var plannerSendImage bool
	var plannerMaxImages int
	var plannerMaxImageBytes int64
	groundingMode := ""
	if persistedCfg.Grounding.Enabled {
		groundingMode = string(persistedCfg.Grounding.EffectiveMode())
	} else if persistedCfg.Grounding.Mode == config.GroundingModeAXOnly {
		groundingMode = string(config.GroundingModeAXOnly)
	}
	if resolved.CLIBridge != "" {
		if !CLIBridgeSupportedOnBuild() {
			runCleanups()
			return preparedClassicTask{}, fmt.Errorf("classic CLI bridge %q unsupported on this build: %w", resolved.CLIBridge, ErrCLIBridgeUnsupportedOnStore)
		}
		plannerSendImage = persistedCfg.Planner.SendImage && groundingMode != string(config.GroundingModeAXOnly) && cliBridgeMaySupportVision(resolved.CLIBridge)
		if plannerSendImage {
			plannerMaxImages = persistedCfg.Planner.EffectiveMaxImagesPerTask()
			plannerMaxImageBytes = persistedCfg.Planner.EffectiveMaxImageBytesPerTask()
		}
		cp := newCLIBridgeClassicPlanner(resolved.CLIBridge, resolved.Model, resolved.CLIBridgeTier2OptIn)
		cp.sendImage = plannerSendImage
		cp.userInstructions = userInstructions
		cp.mgr = req.BridgeManager
		planner = cp
	} else {
		plannerSendImage = shouldSendPlannerImages(persistedCfg, resolved, groundingMode)
		if plannerSendImage {
			plannerMaxImages = persistedCfg.Planner.EffectiveMaxImagesPerTask()
			plannerMaxImageBytes = persistedCfg.Planner.EffectiveMaxImageBytesPerTask()
		}
		buildPlanner := func(target resolvedClassicPlanner, sendImg bool) (classic.Planner, func(), error) {
			if target.Source == "minicpm_native" {
				mp, mErr := classic.NewMiniCPMPlanner(classic.MiniCPMPlannerConfig{
					Endpoint:              target.Endpoint,
					AllowLANPlaintextHTTP: persistedCfg.Privacy.AllowLANPlaintextHTTP,
					Model:                 target.Model,
					APIKeyBytes:           target.APIKey,
					SendImage:             sendImg,
					UserInstructions:      userInstructions,
				})
				if mErr != nil {
					return nil, nil, mErr
				}
				return mp, mp.Close, nil
			}
			switch target.Protocol {
			case config.CustomProtocolAnthropic:
				ap, pErr := classic.NewAnthropicCompatPlanner(classic.AnthropicCompatConfig{
					Endpoint:              target.Endpoint,
					AllowLANPlaintextHTTP: persistedCfg.Privacy.AllowLANPlaintextHTTP,
					Model:                 target.Model,
					APIKeyBytes:           target.APIKey,
					SendImage:             sendImg,
					DisableThinking:       disableThinkingPtr,
					UserInstructions:      userInstructions,
				})
				if pErr != nil {
					return nil, nil, pErr
				}
				return ap, ap.Close, nil
			case config.CustomProtocolOpenAIResponses:
				rp, pErr := classic.NewOpenAIResponsesPlanner(classic.OpenAICompatConfig{
					Endpoint:              target.Endpoint,
					AllowLANPlaintextHTTP: persistedCfg.Privacy.AllowLANPlaintextHTTP,
					Model:                 target.Model,
					APIKeyBytes:           target.APIKey,
					SendImage:             sendImg,
					DisableThinking:       disableThinkingPtr,
					ReasoningEffort:       effReasoningEffort,
					UserInstructions:      userInstructions,
					ServiceTier:           target.ServiceTier,
				})
				if pErr != nil {
					return nil, nil, pErr
				}
				return rp, rp.Close, nil
			default:
				op, pErr := classic.NewOpenAICompatPlanner(classic.OpenAICompatConfig{
					Endpoint:              target.Endpoint,
					AllowLANPlaintextHTTP: persistedCfg.Privacy.AllowLANPlaintextHTTP,
					Model:                 target.Model,
					APIKeyBytes:           target.APIKey,
					SendImage:             sendImg,
					DisableThinking:       disableThinkingPtr,
					ReasoningEffort:       effReasoningEffort,
					UserInstructions:      userInstructions,
					ServiceTier:           target.ServiceTier,
					LocalLLM:              persistedCfg.LocalLLM,
					EnableStreamPreHover:  true,
				})
				if pErr != nil {
					return nil, nil, pErr
				}
				return op, op.Close, nil
			}
		}

		primaryPlanner, closePrimary, pErr := buildPlanner(resolved, plannerSendImage)
		if pErr != nil {
			runCleanups()
			return preparedClassicTask{}, fmt.Errorf("init classic planner failed (%s): %w", resolved.Protocol, pErr)
		}
		cleanups = append(cleanups, closePrimary)
		planner = primaryPlanner

		cooldown := time.Duration(persistedCfg.Fallback.CooldownSeconds) * time.Second
		if fbResolved, ok := resolveClassicFallbackPlanner(persistedCfg, resolved, secReader); ok {
			cleanups = append(cleanups, func() { config.ZeroBytes(fbResolved.APIKey) })
			if fbResolved.RemappedFromModel != "" {
				logger.Warn("remapped realtime-only WebSocket fallback model to HTTP planner model", "from_model", fbResolved.RemappedFromModel, "to_model", fbResolved.Model)
			}
			fbSendImage := shouldSendPlannerImages(persistedCfg, fbResolved, groundingMode)
			fbPlanner, closeFB, fbErr := buildPlanner(fbResolved, fbSendImage)
			if fbErr != nil {
				logger.Warn("init classic fallback planner failed; continuing with primary only", "err", fbErr)
			} else {
				cleanups = append(cleanups, closeFB)
				router, rErr := classic.NewCooldownRouter(classic.CooldownRouterConfig{
					Primary: classic.PlannerRoute{
						Key:     classic.PlannerTargetKey{Protocol: string(resolved.Protocol), Endpoint: resolved.Endpoint, Model: resolved.Model},
						Planner: primaryPlanner,
					},
					Fallbacks: []classic.PlannerRoute{
						{
							Key:     classic.PlannerTargetKey{Protocol: string(fbResolved.Protocol), Endpoint: fbResolved.Endpoint, Model: fbResolved.Model},
							Planner: fbPlanner,
						},
					},
					Cooldown:   cooldown,
					MaxRetries: persistedCfg.Fallback.MaxRetries,
				})
				if rErr == nil {
					planner = router
					if fbSendImage {
						plannerMaxImages = persistedCfg.Planner.EffectiveMaxImagesPerTask()
						plannerMaxImageBytes = persistedCfg.Planner.EffectiveMaxImageBytesPerTask()
					}
				}
			}
		} else if persistedCfg.Fallback.MaxRetries > 0 {
			if router, rErr := classic.NewCooldownRouter(classic.CooldownRouterConfig{
				Primary: classic.PlannerRoute{
					Key:     classic.PlannerTargetKey{Protocol: string(resolved.Protocol), Endpoint: resolved.Endpoint, Model: resolved.Model},
					Planner: primaryPlanner,
				},
				Cooldown:   cooldown,
				MaxRetries: persistedCfg.Fallback.MaxRetries,
			}); rErr == nil {
				planner = router
			}
		}
	}

	decider := buildRuntimeDecisionRouterWithPolicy(persistedCfg.Decision, persistedCfg.LocalLLM, secReader, persistedCfg.Privacy.AllowLANPlaintextHTTP, logger)
	vlmGrounder := buildRuntimeVLMGrounderWithPolicy(persistedCfg.Grounding, persistedCfg.LocalLLM, secReader, persistedCfg.Privacy.AllowLANPlaintextHTTP, logger)

	return preparedClassicTask{
		resolved:             resolved,
		persistedCfg:         persistedCfg,
		effConvMode:          effConvMode,
		effReflectMode:       effReflectMode,
		effMaxPrefixImgs:     effMaxPrefixImgs,
		userInstructions:     userInstructions,
		groundingMode:        groundingMode,
		planner:              planner,
		plannerMaxImages:     plannerMaxImages,
		plannerMaxImageBytes: plannerMaxImageBytes,
		decider:              decider,
		vlmGrounder:          vlmGrounder,
		credElapsed:          secReader.Elapsed(),
		cleanup:              runCleanups,
	}, nil
}

func normalizeAuthorizedDisplayIDs(ids []string) []string {
	var out []string
	for _, raw := range ids {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func costSnapshotDelta(before, after telemetry.CostSnapshot) (nanoUSD, tokens, pricedReqs, unpricedReqs int64) {
	nanoUSD = after.TotalNanoUSD - before.TotalNanoUSD
	if nanoUSD < 0 {
		nanoUSD = 0
	}
	tokens = after.TotalTokens() - before.TotalTokens()
	if tokens < 0 {
		tokens = 0
	}
	pricedReqs = after.PricedRequests - before.PricedRequests
	if pricedReqs < 0 {
		pricedReqs = 0
	}
	unpricedReqs = after.UnpricedRequests - before.UnpricedRequests
	if unpricedReqs < 0 {
		unpricedReqs = 0
	}
	return nanoUSD, tokens, pricedReqs, unpricedReqs
}

func writeFileAtomic0600(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".ckpt-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	_ = tmp.Chmod(0o600)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func executeClassicTaskWithPrepared(
	ctx context.Context,
	logger *slog.Logger,
	req TaskRequest,
	prep preparedClassicTask,
	resumeCP classic.CheckpointState,
	hasResumeCP bool,
	effectivePrompt string,
) (TaskResult, error) {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(platform.NewSafeStderrWriter(os.Stderr), nil))
	}
	if req.Proposer == nil {
		return TaskResult{}, errors.New("runtimehost: Proposer is required")
	}

	shareMode := req.ShareMode
	if shareMode == domain.ShareDisabled {
		shareMode = domain.ShareFollowActive
	}
	authDisplays := normalizeAuthorizedDisplayIDs(req.AuthorizedDisplayIDs)
	if (shareMode == domain.SharePinnedDisplay || shareMode == domain.ShareExplicitDisplays) && len(authDisplays) == 0 {
		return TaskResult{}, errors.New("runtimehost: AuthorizedDisplayIDs is required for pinned_display/explicit_displays")
	}

	var userPointer *domain.Point
	if req.UserPointer != nil && req.UserPointer.Valid() {
		cp := *req.UserPointer
		userPointer = &cp
	}
	var redInk *domain.RedInkAnnotation
	if req.RedInk != nil {
		if err := req.RedInk.Validate(); err != nil {
			return TaskResult{}, fmt.Errorf("invalid red_ink annotation: %w", err)
		}
		cp := req.RedInk.Clone()
		redInk = &cp
	}

	taskID := strings.TrimSpace(req.TaskID)
	if taskID == "" {
		taskID = fmt.Sprintf("task_rt_%d", time.Now().UnixNano())
	}
	if req.BridgeManager != nil {
		defer req.BridgeManager.CloseTask(taskID)
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		sessionID = fmt.Sprintf("session_rt_%d", time.Now().UnixNano())
	}
	principalRole := req.PrincipalRole
	if principalRole == "" {
		principalRole = domain.RoleRuntime
	}
	epoch := req.Epoch
	if epoch == 0 {
		epoch = 1
	}

	fullAutoVM := prep.persistedCfg.Execution.EffectiveStartupMode() == config.ExecutionModeAuto &&
		prep.persistedCfg.Execution.EffectiveApprovalTier() == config.ApprovalPolicyFullAuto
	allowSensitive := fullAutoVM || req.AllowSensitiveTargets

	var (
		obs        ports.Observer
		obsHealthy func() bool
	)
	if req.Observer != nil {
		obs = req.Observer
		if h, ok := req.Observer.(interface{ Healthy() bool }); ok {
			obsHealthy = h.Healthy
		} else {
			obsHealthy = func() bool { return true }
		}
	} else {
		var portalTokenStore *observe.PortalTokenStore
		if runtime.GOOS == "linux" {
			if tokPath, tokErr := config.DefaultPortalRestoreTokenPath(); tokErr == nil && tokPath != "" {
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
		rawObs := observe.New(observe.Options{
			ExcludePIDs:      req.ExcludePIDs,
			PortalTokenStore: portalTokenStore,
		})
		rawObs.SetAllowSensitiveCapture(allowSensitive)
		defer rawObs.Close()
		var onBeforeCapture func()
		if fullAutoVM && !req.AllowSensitiveTargets {
			if cfgStore, csErr := config.NewStore(req.ConfigPath); csErr == nil {
				var cfgModMu sync.Mutex
				var lastMod time.Time
				if fi, stErr := os.Stat(cfgStore.Path()); stErr == nil {
					lastMod = fi.ModTime()
				}
				onBeforeCapture = func() {
					fi, stErr := os.Stat(cfgStore.Path())
					if stErr != nil {
						rawObs.SetAllowSensitiveCapture(false)
						return
					}
					cfgModMu.Lock()
					if fi.ModTime().Equal(lastMod) {
						cfgModMu.Unlock()
						return
					}
					lastMod = fi.ModTime()
					cfgModMu.Unlock()
					loadRes, loadErr := cfgStore.Load()
					if loadErr != nil ||
						loadRes.Config.Execution.EffectiveStartupMode() != config.ExecutionModeAuto ||
						loadRes.Config.Execution.EffectiveApprovalTier() != config.ApprovalPolicyFullAuto {
						rawObs.SetAllowSensitiveCapture(false)
					}
				}
			}
		}
		obsAdapter := &exclusionAwareObserver{
			inner:           rawObs,
			onBeforeCapture: onBeforeCapture,
			excl:            privacy.NewExclusionHealthMachine(time.Now),
		}
		obs = obsAdapter
		obsHealthy = obsAdapter.Healthy
	}

	// Wire read-only AXSnapshotFn (including ParentTitle + Truncated propagation — Pi Shard 2 P1-1 & P2-9).
	// Cache the non-sensitive FocusedElement/SelectedText from the exact same AX snapshot call so
	// FocusedContextFn reuses it without performing a duplicate cross-process AX IPC query per turn.
	axRunner := observe.NewBoundedAXRunner(2, defaultAXQueryTimeoutForOS(runtime.GOOS))
	var (
		focusedCacheMu  sync.Mutex
		focusedCachePID int
		focusedCacheAt  time.Time
		focusedCacheVal *classic.FocusedContext
	)
	axSnapshotFn := func(callCtx context.Context, pid int) ([]grounding.Element, bool) {
		focusedCacheMu.Lock()
		focusedCachePID = 0
		focusedCacheAt = time.Time{}
		focusedCacheVal = nil
		focusedCacheMu.Unlock()

		snap, axErr := observe.SnapshotUIElements(callCtx, axRunner, pid)
		if axErr != nil {
			return nil, false
		}
		if snap.FocusedElement != nil && !snap.FocusedElement.Sensitive {
			fc := &classic.FocusedContext{
				Role:         snap.FocusedElement.Role,
				Name:         snap.FocusedElement.Name,
				Bounds:       snap.FocusedElement.Bounds,
				SelectedText: snap.SelectedText,
			}
			focusedCacheMu.Lock()
			focusedCachePID = pid
			focusedCacheAt = time.Now()
			focusedCacheVal = fc
			focusedCacheMu.Unlock()
		} else if snap.FocusedElement == nil && snap.SelectedText != "" {
			fc := &classic.FocusedContext{SelectedText: snap.SelectedText}
			focusedCacheMu.Lock()
			focusedCachePID = pid
			focusedCacheAt = time.Now()
			focusedCacheVal = fc
			focusedCacheMu.Unlock()
		}
		out := make([]grounding.Element, 0, len(snap.Elements))
		for _, el := range snap.Elements {
			out = append(out, grounding.Element{
				ID:           el.ID,
				Role:         el.Role,
				Name:         el.Name,
				ParentTitle:  el.ParentTitle,
				Bounds:       el.Bounds,
				Enabled:      el.Enabled,
				Focused:      el.Focused,
				Sensitive:    el.Sensitive,
				InWebContent: el.InWebContent,
				Checked:      el.Checked,
			})
		}
		return out, snap.Truncated
	}
	focusedContextFn := func(_ context.Context, pid int) *classic.FocusedContext {
		focusedCacheMu.Lock()
		defer focusedCacheMu.Unlock()
		fc := focusedCacheVal
		match := fc != nil && focusedCachePID == pid && time.Since(focusedCacheAt) <= 2*time.Second
		focusedCachePID = 0
		focusedCacheAt = time.Time{}
		focusedCacheVal = nil
		if !match {
			return nil
		}
		return fc
	}

	// Load ONLY embedded verified starter skills (never scans untrusted workspace directories).
	var builtinSkills []*skills.SkillDocument
	if loadedSkills, skErr := skills.LoadBuiltinStarterSkills(); skErr != nil {
		logger.Warn("failed to load builtin starter skills; continuing without skill guidance", "err", skErr)
	} else {
		builtinSkills = loadedSkills
	}

	effectiveUILang := resolveClassicUILanguage(req.Lang, prep.persistedCfg.UI.Language)

	var postVerifyEpochFn func() bool
	if req.EpochCheck != nil {
		postVerifyEpochFn = func() bool { return req.EpochCheck(epoch) }
	}

	eng, err := classic.NewEngine(classic.Config{
		SessionID:             sessionID,
		PrincipalID:           req.PrincipalID,
		PrincipalRole:         principalRole,
		ShareMode:             shareMode,
		AuthorizedDisplayIDs:  authDisplays,
		MaxSteps:              req.MaxSteps,
		Observer:              obs,
		Proposer:              req.Proposer,
		Planner:               prep.planner,
		Decider:               prep.decider,
		Steps:                 req.Steps,
		ExclusionHealthy:      obsHealthy,
		EpochCheck:            req.EpochCheck,
		QuietRemainingFn:      req.QuietRemainingFn,
		GroundingMode:         prep.groundingMode,
		VLMGrounder:           prep.vlmGrounder,
		AXSnapshotFn:          axSnapshotFn,
		FocusedContextFn:      focusedContextFn,
		CursorPointFn:         observe.CurrentCursorPoint,
		MaxImagesPerTask:      prep.plannerMaxImages,
		MaxImageBytesPerTask:  prep.plannerMaxImageBytes,
		Language:              effectiveUILang,
		AllowSensitiveTargets: allowSensitive,
		UserPointer:           userPointer,
		RedInk:                redInk,
		ConversationMode:      prep.effConvMode,
		ReflectMode:           prep.effReflectMode,
		MaxInPrefixImages:     prep.effMaxPrefixImgs,
		UserInstructions:      prep.userInstructions,
		SkillGuidanceFn: func(activeWin domain.WindowIdentity, curPrompt string) string {
			return matchBuiltinSkillGuidance(builtinSkills, runtime.GOOS, activeWin, curPrompt)
		},
		WaitApproval:     req.WaitApproval,
		OnStreamPreHover: req.OnStreamPreHover,
		OnStage: func(stage string, step int, detail string) {
			if req.OnProgress != nil {
				req.OnProgress(stage, step, detail)
			}
		},
		// Multi-signal PostVerifierEx: rejects self-polluted frames and missing post-action screenshots,
		// checks window/revision/digest/local-patch/global-frame changes, polls boundedly (<=2 x 180ms)
		// for async open_app / open_url transitions, and runs a single 220ms async re-sample +
		// checkpoint-safe soft-unchanged recovery for non-L3 discrete pointer clicks.
		PostVerifierEx: func(pctx context.Context, before, after domain.ObservationSnapshot, act domain.Action) classic.PostVerifyResult {
			return runClassicPostVerifierEx(
				pctx,
				before,
				after,
				act,
				postVerifyEpochFn,
				obsHealthy,
				func(cctx context.Context) (domain.ObservationSnapshot, error) {
					return obs.Capture(cctx, ports.CaptureRequest{
						SessionID:            sessionID,
						Epoch:                epoch,
						ShareMode:            shareMode,
						AuthorizedDisplayIDs: authDisplays,
					})
				},
				postVerifyLaunchPollDur,
				postVerifyClickResampleDur,
			)
		},
	})
	if err != nil {
		return TaskResult{}, fmt.Errorf("init classic engine failed: %w", err)
	}

	costBefore := telemetry.DefaultSessionCostTracker().Snapshot()
	var (
		res    classic.RunResult
		runErr error
	)
	if hasResumeCP {
		// Align checkpoint TaskID with the newly allocated durable taskID so new steps and
		// emitted checkpoints stay bound to the current task record.
		resumeCP.TaskID = taskID
		res, runErr = eng.ResumeFromCheckpoint(ctx, resumeCP, epoch)
	} else {
		res, runErr = eng.Run(ctx, taskID, effectivePrompt, epoch)
	}
	costAfter := telemetry.DefaultSessionCostTracker().Snapshot()

	if res.Checkpoint.TaskID != "" && (req.SaveCheckpointFn != nil || strings.TrimSpace(req.CheckpointPath) != "") {
		rawCP, mErr := json.Marshal(res.Checkpoint)
		if mErr != nil {
			logger.Warn("marshal classic checkpoint failed", "err", mErr)
		} else {
			if req.SaveCheckpointFn != nil {
				if sErr := req.SaveCheckpointFn(rawCP); sErr != nil {
					logger.Warn("save classic checkpoint callback failed", "err", sErr)
				}
			}
			if cpPath := strings.TrimSpace(req.CheckpointPath); cpPath != "" {
				if wErr := writeFileAtomic0600(cpPath, rawCP); wErr != nil {
					logger.Warn("write classic checkpoint file failed", "err", wErr)
				}
			}
		}
	}

	nanoUSD, tokens, pricedReqs, unpricedReqs := costSnapshotDelta(costBefore, costAfter)
	return TaskResult{
		RunResult:        res,
		CostNanoUSD:      nanoUSD,
		CostTokens:       tokens,
		CostPricedReqs:   pricedReqs,
		CostUnpricedReqs: unpricedReqs,
	}, runErr
}

// RunClassicTask executes a Classic Engine task directly in-process using the supplied
// ActionProposer (and optional Observer, StepPersistence, WaitApproval, EpochCheck,
// BridgeManager, and checkpoint callbacks).
func RunClassicTask(ctx context.Context, req TaskRequest) (TaskResult, error) {
	logger := req.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(platform.NewSafeStderrWriter(os.Stderr), nil))
	}
	if req.Proposer == nil {
		return TaskResult{}, errors.New("runtimehost: Proposer is required")
	}
	shareMode := req.ShareMode
	if shareMode == domain.ShareDisabled {
		shareMode = domain.ShareFollowActive
	}
	authDisplays := normalizeAuthorizedDisplayIDs(req.AuthorizedDisplayIDs)
	if (shareMode == domain.SharePinnedDisplay || shareMode == domain.ShareExplicitDisplays) && len(authDisplays) == 0 {
		return TaskResult{}, errors.New("runtimehost: AuthorizedDisplayIDs is required for pinned_display/explicit_displays")
	}

	var (
		resumeCP        classic.CheckpointState
		hasResumeCP     bool
		effectivePrompt = req.Prompt
	)
	if strings.TrimSpace(req.ResumeCheckpointPath) != "" {
		loadedCP, cpErr := prepareClassicResumeCheckpoint(req.ResumeCheckpointPath, req.FollowupPrompt)
		if cpErr != nil {
			return TaskResult{}, fmt.Errorf("fail-closed: classic resume checkpoint rejected: %w", cpErr)
		}
		if strings.TrimSpace(req.FollowupPrompt) != "" {
			logger.Info("applied sanitized followup_prompt to validated checkpoint resume context")
		}
		resumeCP = loadedCP
		effectivePrompt = resumeCP.Prompt
		hasResumeCP = true
	} else if strings.TrimSpace(effectivePrompt) == "" {
		return TaskResult{}, errors.New("fail-closed: classic prompt is required when not resuming a checkpoint")
	}

	prep, err := prepareClassicTask(logger, req)
	if err != nil {
		return TaskResult{}, err
	}
	defer prep.cleanup()

	if settle := postCredentialPromptSettleDelay(prep.credElapsed); settle > 0 {
		logger.Info("waiting for OS credential prompt quiet period before starting task", "settle_ms", settle.Milliseconds())
		timer := time.NewTimer(settle)
		select {
		case <-ctx.Done():
			timer.Stop()
			return TaskResult{}, ctx.Err()
		case <-timer.C:
		}
	}

	return executeClassicTaskWithPrepared(ctx, logger, req, prep, resumeCP, hasResumeCP, effectivePrompt)
}

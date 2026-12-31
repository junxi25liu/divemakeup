package mygoadapter

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/egoist/mygo/plugins/audiocapture"

	"github.com/web-casa/divemakeup/internal/media"
)

const (
	// DefaultMicSampleRate matches Qwen/Gemini 16 kHz mono upstream speech input.
	DefaultMicSampleRate = 16000
	defaultMicQueueCap   = 128 // ~2.56 seconds of 20ms frames; bounds memory on slow networks.
)

var (
	// ErrInvalidMicEpoch reports a Start() call with epoch == 0.
	ErrInvalidMicEpoch = errors.New("mygoadapter: microphone capture requires non-zero epoch")

	// ErrMicClosed reports an operation attempted on a permanently closed MicCapturer.
	ErrMicClosed = errors.New("mygoadapter: microphone capturer is closed")

	// ErrDisallowedAudioDevice reports an attempt to open a system/loopback or non-microphone
	// audio device (ADR-0002 forbids SystemAudio loopback in M1 even via DeviceID smuggling).
	ErrDisallowedAudioDevice = errors.New("mygoadapter: system/loopback or non-microphone device is forbidden in M1")

	// ErrNoAudioSource reports that neither a microphone nor a system-audio loopback source is active.
	ErrNoAudioSource = errors.New("mic: no active audio capture source")
)

// MicFrame is a single fixed-duration (20ms) PCM16LE microphone frame bound to an explicit epoch.
type MicFrame struct {
	Epoch      uint64
	PCM16      []byte
	RMS        float64
	CapturedAt time.Time
}

// MicOptions configures read-only microphone capture and optional Direct-build system audio loopback mixing.
type MicOptions struct {
	DeviceID               string // Empty = OS default microphone; non-empty MUST match an enumerated KindMicrophone device.
	IncludeSystemAudio     bool   // Direct builds only: mix system/desktop audio loopback into outgoing frames (ignored on Store builds).
	SampleRate             int    // Default 16000 Hz mono (24000 Hz also supported).
	FrameDuration          time.Duration
	QueueCapacity          int           // Bounded frame channel capacity (default 128).
	MaxDuration            time.Duration // Optional safety ceiling for global toggle-to-talk (0 = unlimited).
	HighPass               bool          // Optional gentle DC/rumble high-pass filter in Recorder.
	OnMaxDuration          func(epoch uint64)
	OnError                func(err error)         // Invoked asynchronously on capture device disconnect/failure (Audit P1-4).
	OnSystemAudioNotice    func(err error)         // Invoked when opt-in system audio loopback fails to open or degrades to mic-only.
	ShouldGateSystemAudio  func() bool             // Optional callback returning true while TTS speech/tail is active to gate system loopback.
	Backend                audiocapture.Backend    // Optional injection for deterministic CI FakeBackend tests.
	RecoveryBackoffs       []time.Duration         // Optional override for transient audio error reconnect backoffs (default [150ms, 400ms, 900ms]).
	ShouldContinueRecovery func(epoch uint64) bool // Optional external lease/policy gate re-checked before each reconnect attempt.
}

var defaultMicRecoveryBackoffs = []time.Duration{
	150 * time.Millisecond,
	400 * time.Millisecond,
	900 * time.Millisecond,
}

// isRecoverableAudioTransientErr strictly allowlists transient OS audio device handoff/underrun
// errors (e.g. Windows WASAPI Bluetooth HFP/A2DP profile switch) while never retrying permission
// denials, disallowed devices, or generic stream errors (v0.5.1 Batch 1.3).
func isRecoverableAudioTransientErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrDisallowedAudioDevice) || errors.Is(err, ErrMicClosed) || errors.Is(err, context.Canceled) {
		return false
	}
	low := strings.ToLower(err.Error())
	// Explicit never-retry deny list.
	for _, denied := range []string{
		"permission", "access denied", "e_accessdenied", "unauthorized", "not authorized",
		"forbidden", "privacy", "disallowed",
	} {
		if strings.Contains(low, denied) {
			return false
		}
	}
	for _, allowed := range []string{
		"audclnt_e_device_invalidated",
		"device_invalidated",
		"device invalidated",
		"buffer underrun",
		"buffer overrun",
		"xrun",
		"audclnt_e_service_not_running",
		"kaudiohardwarebaddeviceerror",
	} {
		if strings.Contains(low, allowed) {
			return true
		}
	}
	return false
}

// MicStats summarizes non-PII capture telemetry.
type MicStats struct {
	ActiveEpoch     uint64
	SampleRate      int
	FrameBytes      int
	EmittedFrames   uint64
	DroppedFrames   uint64
	MaxDurationHits uint64
	RecoveredCount  uint64
	Closed          bool
	SysActive       bool
	SysDegraded     bool
	SysOnly         bool
}

// ListMicrophones enumerates ONLY physical/virtual microphone devices (filtering out ALL
// KindSystem loopback/monitor sources in compliance with ADR-0002).
func ListMicrophones(backend audiocapture.Backend) ([]audiocapture.Device, error) {
	var (
		all []audiocapture.Device
		err error
	)
	if backend != nil {
		all, err = backend.Devices()
	} else {
		all, err = audiocapture.Devices()
	}
	if err != nil {
		return nil, err
	}
	out := make([]audiocapture.Device, 0, len(all))
	for _, d := range all {
		if d.Kind == audiocapture.KindMicrophone && !isForbiddenSystemDeviceID(d.ID) {
			out = append(out, d)
		}
	}
	return out, nil
}

func isForbiddenSystemDeviceID(id string) bool {
	low := strings.ToLower(strings.TrimSpace(id))
	if low == "" {
		return false
	}
	if low == "system" || low == "default:monitor" {
		return true
	}
	if strings.HasPrefix(low, "loopback:") || strings.HasPrefix(low, "monitor:") || strings.HasSuffix(low, ".monitor") {
		return true
	}
	return false
}

func validateMicrophoneDeviceID(deviceID string, backend audiocapture.Backend) error {
	trimmed := strings.TrimSpace(deviceID)
	if trimmed == "" {
		return nil // Default system microphone only (SystemAudio=false).
	}
	if isForbiddenSystemDeviceID(trimmed) {
		return fmt.Errorf("%w: forbidden system/loopback identifier", ErrDisallowedAudioDevice)
	}
	mics, err := ListMicrophones(backend)
	if err != nil {
		return fmt.Errorf("%w: failed to enumerate microphones: %v", ErrDisallowedAudioDevice, err)
	}
	for _, d := range mics {
		if d.ID == trimmed {
			return nil
		}
	}
	return fmt.Errorf("%w: device ID not found among KindMicrophone devices", ErrDisallowedAudioDevice)
}

// MicCapturer wraps MyGo's plugins/audiocapture.Recorder strictly for read-only microphone
// input (SystemAudio ALWAYS disabled + DeviceID strictly allowlisted to KindMicrophone):
//  1. Blocks loopback/system capture even via MyGo DeviceID smuggling ("system", "loopback:*");
//  2. Zero double resampling (Recorder opens directly at target SampleRate/mono);
//  3. Zero OnSamples buffer aliasing (copied immediately into media.PCMFramer);
//  4. Zero blocking or synchronous Stop() inside OnSamples (bounded non-blocking queue + RequestStop());
//  5. Monotonic startGen ensures Abort() always wins over concurrent Start().
type MicCapturer struct {
	opts               MicOptions
	rec                *audiocapture.Recorder // Mutated/closed strictly under m.mu.
	recPtr             atomic.Pointer[audiocapture.Recorder]
	sysRec             *audiocapture.Recorder // Optional loopback companion (Direct builds only); mutated/closed strictly under m.mu.
	sysRecPtr          atomic.Pointer[audiocapture.Recorder]
	sysOnly            atomic.Bool // True when no microphone opened/started and system audio loopback drives framer directly.
	includeSystemAudio atomic.Bool // Runtime toggle for Direct-build system audio mixing (always false on Store builds).
	framer             *media.PCMFramer

	mu            sync.Mutex
	cancelMu      sync.Mutex
	capCtx        context.Context
	capCancel     context.CancelFunc
	framerMu      sync.Mutex
	mixBuf        []byte // Scratch PCM16LE buffer protected by framerMu for mic+system mixing.
	sysMu         sync.Mutex
	sysBuf        []int16 // Bounded ring buffer (200ms jitter window, >= 1 frame) holding latest system-audio PCM16 samples.
	sysHead       int
	sysLen        int
	sysDegraded   atomic.Bool
	sysGateActive atomic.Bool // True while ShouldGateSystemAudio suppressed incoming loopback samples.
	startGen      atomic.Uint64
	activeEpoch   atomic.Uint64
	aborted       atomic.Bool
	closed        atomic.Bool
	maxDurFired   atomic.Bool
	recovering    atomic.Bool

	frameCh         chan MicFrame
	emittedFrames   atomic.Uint64
	droppedFrames   atomic.Uint64
	maxDurationHits atomic.Uint64
	recoveredCount  atomic.Uint64
	maxFramesLimit  int64
	runFrames       atomic.Int64
	notifyWg        sync.WaitGroup
}

// systemJitterBufferCap returns a bounded 200ms jitter window in samples (always >= 1 frame).
func systemJitterBufferCap(sampleRate int, frameDuration time.Duration) int {
	jitterCap := sampleRate / 5
	frameSamples := int(int64(sampleRate) * int64(frameDuration) / int64(time.Second))
	if frameSamples < 1 {
		frameSamples = 1
	}
	if jitterCap < frameSamples {
		jitterCap = frameSamples
	}
	return jitterCap
}

// NewMicCapturer constructs a microphone capturer with loopback DeviceID smuggling forbidden.
// On Direct builds, setting IncludeSystemAudio enables opt-in system-audio loopback mixing
// alongside the microphone (degrading gracefully to mic-only if loopback fails to open, or
// falling back to system-audio-only if no microphone can be opened). On Store builds,
// IncludeSystemAudio is ignored and capture stays strictly microphone-only.
func NewMicCapturer(opts MicOptions) (*MicCapturer, error) {
	if opts.SampleRate <= 0 {
		opts.SampleRate = DefaultMicSampleRate
	}
	if opts.FrameDuration <= 0 {
		opts.FrameDuration = media.DefaultFrameDuration
	}
	if opts.QueueCapacity <= 0 {
		opts.QueueCapacity = defaultMicQueueCap
	}
	if err := validateMicrophoneDeviceID(opts.DeviceID, opts.Backend); err != nil {
		return nil, err
	}

	framer, err := media.NewPCMFramer(opts.SampleRate, 1, opts.FrameDuration)
	if err != nil {
		return nil, err
	}

	var maxFrames int64
	if opts.MaxDuration > 0 {
		maxFrames = int64(opts.SampleRate) * int64(opts.MaxDuration) / int64(time.Second)
		if maxFrames < 1 {
			maxFrames = 1
		}
	}

	allowSys := opts.IncludeSystemAudio && systemAudioAllowedOnBuild()
	mc := &MicCapturer{
		opts:           opts,
		framer:         framer,
		frameCh:        make(chan MicFrame, opts.QueueCapacity),
		maxFramesLimit: maxFrames,
	}
	mc.includeSystemAudio.Store(allowSys)

	rec, err := mc.openRecorder()
	if err != nil {
		if allowSys {
			sysRec, sysErr := openSystemAudioRecorder(
				opts.SampleRate,
				opts.FrameDuration,
				opts.Backend,
				mc.onSystemSamples,
				mc.onSystemAudioError,
			)
			if sysErr == nil {
				mc.sysOnly.Store(true)
				mc.sysRec = sysRec
				mc.sysRecPtr.Store(sysRec)
				return mc, nil
			}
			return nil, fmt.Errorf("%w (system audio fallback failed: %v)", err, sysErr)
		}
		return nil, err
	}
	mc.rec = rec
	mc.recPtr.Store(rec)

	if allowSys {
		mc.sysBuf = make([]int16, systemJitterBufferCap(opts.SampleRate, opts.FrameDuration))
		sysRec, sysErr := openSystemAudioRecorder(
			opts.SampleRate,
			opts.FrameDuration,
			opts.Backend,
			mc.onSystemSamples,
			mc.onSystemAudioError,
		)
		if sysErr != nil {
			mc.sysDegraded.Store(true)
			if opts.OnSystemAudioNotice != nil {
				opts.OnSystemAudioNotice(sysErr)
			}
		} else {
			mc.sysRec = sysRec
			mc.sysRecPtr.Store(sysRec)
		}
	}
	return mc, nil
}

// IsSysOnly reports whether capture fell back to system-audio-only loopback because no microphone opened or started.
func (m *MicCapturer) IsSysOnly() bool {
	if m == nil {
		return false
	}
	return m.sysOnly.Load()
}

// SetIncludeSystemAudio toggles Direct-build system audio loopback mixing dynamically while idle or running.
// Store builds always force this off. Disabling clears buffered system audio immediately and stops/closes
// the loopback recorder so zero buffered system audio mixes into outgoing frames.
func (m *MicCapturer) SetIncludeSystemAudio(enabled bool) {
	if m == nil || m.closed.Load() {
		return
	}
	want := enabled && systemAudioAllowedOnBuild()
	if !want {
		m.includeSystemAudio.Store(false)
		m.sysDegraded.Store(true)
		if sr := m.sysRecPtr.Load(); sr != nil {
			sr.RequestStop()
		}
		m.resetSystemBuffer()

		m.mu.Lock()
		if m.closed.Load() {
			m.mu.Unlock()
			return
		}
		wasSysOnly := m.sysOnly.Load()
		if m.sysRec != nil {
			oldSys := m.sysRec
			m.sysRec = nil
			m.sysRecPtr.Store(nil)
			_ = oldSys.Close()
		}
		m.sysOnly.Store(false)
		m.sysGateActive.Store(false)
		m.resetSystemBuffer()
		if wasSysOnly {
			// Only drain/reset framed audio when exiting pure system-audio mode.
			// In mixed mode (!wasSysOnly), the microphone stays live so preserve buffered
			// mic frames and partial framer samples without dropping spoken words.
			m.drainQueue()
			m.framerMu.Lock()
			m.framer.Reset()
			m.framerMu.Unlock()
		}
		var recJustOpened bool
		if m.rec == nil {
			if rec, err := m.openRecorder(); err == nil {
				m.rec = rec
				m.recPtr.Store(rec)
				recJustOpened = true
			}
		}
		var (
			termErr error
			termGen uint64
		)
		if m.activeEpoch.Load() != 0 && !m.aborted.Load() && !m.maxDurFired.Load() {
			if m.rec == nil {
				termGen = m.startGen.Load()
				termErr = ErrNoAudioSource
			} else if wasSysOnly || recJustOpened {
				if err := m.rec.Start(); err != nil && !errors.Is(err, audiocapture.ErrAlreadyStarted) {
					termGen = m.startGen.Load()
					termErr = err
				}
			}
		}
		m.mu.Unlock()
		if termErr != nil {
			m.failTerminalError(termGen, termErr)
		}
		return
	}

	m.mu.Lock()
	if m.closed.Load() {
		m.mu.Unlock()
		return
	}
	if m.includeSystemAudio.Load() && m.sysRec != nil && !m.sysDegraded.Load() {
		m.mu.Unlock()
		return
	}
	m.includeSystemAudio.Store(true)
	wantCap := systemJitterBufferCap(m.opts.SampleRate, m.opts.FrameDuration)
	m.sysMu.Lock()
	if len(m.sysBuf) != wantCap {
		m.sysBuf = make([]int16, wantCap)
	} else {
		clear(m.sysBuf)
	}
	m.sysHead = 0
	m.sysLen = 0
	m.sysMu.Unlock()

	if m.sysRec == nil {
		sysRec, sysErr := openSystemAudioRecorder(
			m.opts.SampleRate,
			m.opts.FrameDuration,
			m.opts.Backend,
			m.onSystemSamples,
			m.onSystemAudioError,
		)
		if sysErr != nil {
			m.sysDegraded.Store(true)
			m.mu.Unlock()
			m.notifySystemAudioNotice(sysErr)
			return
		}
		m.sysRec = sysRec
		m.sysRecPtr.Store(sysRec)
	}
	if m.rec == nil {
		m.sysOnly.Store(true)
	}
	m.sysDegraded.Store(false)
	if m.activeEpoch.Load() != 0 && !m.aborted.Load() && !m.maxDurFired.Load() {
		if startErr := m.sysRec.Start(); startErr != nil {
			m.sysDegraded.Store(true)
			oldSys := m.sysRec
			m.sysRec = nil
			m.sysRecPtr.Store(nil)
			if oldSys != nil {
				_ = oldSys.Close()
			}
			m.resetSystemBuffer()
			m.mu.Unlock()
			m.notifySystemAudioNotice(startErr)
			return
		}
	}
	m.mu.Unlock()
}

func (m *MicCapturer) openRecorder() (*audiocapture.Recorder, error) {
	return audiocapture.Open(audiocapture.Options{
		DeviceID:      strings.TrimSpace(m.opts.DeviceID),
		SystemAudio:   false, // ADR-0002 hard invariant: SystemAudio loopback is forbidden in M1.
		Format:        audiocapture.Format{SampleRate: m.opts.SampleRate, Channels: 1},
		FrameDuration: m.opts.FrameDuration,
		HighPass:      m.opts.HighPass,
		Backend:       m.opts.Backend,
		OnSamples:     m.onSamples,
		OnError:       m.onRecorderError,
	})
}

func (m *MicCapturer) resetCaptureContext() context.Context {
	m.cancelMu.Lock()
	if m.capCancel != nil {
		m.capCancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.capCtx = ctx
	m.capCancel = cancel
	m.cancelMu.Unlock()
	return ctx
}

func (m *MicCapturer) cancelCaptureContext() {
	m.cancelMu.Lock()
	if m.capCancel != nil {
		m.capCancel()
		m.capCancel = nil
	}
	m.capCtx = nil
	m.cancelMu.Unlock()
}

func (m *MicCapturer) currentCaptureContext() context.Context {
	m.cancelMu.Lock()
	ctx := m.capCtx
	m.cancelMu.Unlock()
	return ctx
}

func (m *MicCapturer) recoveryBackoffs() []time.Duration {
	if len(m.opts.RecoveryBackoffs) > 0 {
		return m.opts.RecoveryBackoffs
	}
	return defaultMicRecoveryBackoffs
}

// onRecorderError propagates asynchronous OS audio device failures (e.g. headset unplugged
// or WASAPI AUDCLNT_E_DEVICE_INVALIDATED) without blocking the recorder thread (Audit P1-4).
// Allowlisted transient audio errors attempt serialized backoff reconnection bound to the
// current capture generation before escalating terminally (v0.5.1 Batch 1.3).
func (m *MicCapturer) onRecorderError(err error) {
	if err == nil || m.closed.Load() || m.aborted.Load() {
		return
	}
	ep := m.activeEpoch.Load()
	myGen := m.startGen.Load()
	if ep == 0 {
		return
	}
	if isRecoverableAudioTransientErr(err) {
		capCtx := m.currentCaptureContext()
		if capCtx != nil && capCtx.Err() == nil && !m.recovering.Swap(true) {
			m.notifyWg.Add(1)
			go func() {
				defer m.notifyWg.Done()
				m.recoverTransientCapture(capCtx, myGen, ep, err)
			}()
			return
		}
		// Another recovery loop is already active for this capture generation.
		return
	}
	m.failTerminalError(myGen, err)
}

func float32ToInt16Sample(s float32) int16 {
	v := float64(s)
	switch {
	case math.IsNaN(v):
		return 0
	case v >= 1.0:
		return 32767
	case v <= -1.0:
		return -32768
	default:
		scaled := math.Round(v * 32767.0)
		if scaled > 32767 {
			return 32767
		}
		if scaled < -32768 {
			return -32768
		}
		return int16(scaled)
	}
}

func saturateAddPCM16(a, b int16) int16 {
	sum := int32(a) + int32(b)
	if sum > 32767 {
		return 32767
	}
	if sum < -32768 {
		return -32768
	}
	return int16(sum)
}

func (m *MicCapturer) pushSystemSamples(samples []float32) {
	if len(samples) == 0 {
		return
	}
	m.sysMu.Lock()
	capN := len(m.sysBuf)
	if capN == 0 {
		m.sysMu.Unlock()
		return
	}
	for _, f := range samples {
		s := float32ToInt16Sample(f)
		if m.sysLen == capN {
			m.sysBuf[m.sysHead] = s
			m.sysHead++
			if m.sysHead == capN {
				m.sysHead = 0
			}
		} else {
			idx := m.sysHead + m.sysLen
			if idx >= capN {
				idx -= capN
			}
			m.sysBuf[idx] = s
			m.sysLen++
		}
	}
	m.sysMu.Unlock()
}

func (m *MicCapturer) mixWithSystemSamples(dst []byte, count int) {
	if count <= 0 {
		return
	}
	m.sysMu.Lock()
	capN := len(m.sysBuf)
	if capN == 0 || m.sysLen == 0 {
		m.sysMu.Unlock()
		return
	}
	n := min(count, m.sysLen)
	for i := 0; i < n; i++ {
		sysSample := m.sysBuf[m.sysHead]
		m.sysBuf[m.sysHead] = 0
		m.sysHead++
		if m.sysHead == capN {
			m.sysHead = 0
		}
		micSample := int16(binary.LittleEndian.Uint16(dst[i*2 : i*2+2]))
		mixed := saturateAddPCM16(micSample, sysSample)
		binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(mixed))
	}
	m.sysLen -= n
	m.sysMu.Unlock()
}

func (m *MicCapturer) resetSystemBuffer() {
	m.sysMu.Lock()
	if len(m.sysBuf) > 0 {
		clear(m.sysBuf)
	}
	m.sysHead = 0
	m.sysLen = 0
	m.sysMu.Unlock()
}

func (m *MicCapturer) shouldGateSystemAudio() bool {
	return m.opts.ShouldGateSystemAudio != nil && m.opts.ShouldGateSystemAudio()
}

func (m *MicCapturer) onSystemSamples(samples []float32, info audiocapture.FrameInfo) {
	if len(samples) == 0 || m.closed.Load() || m.aborted.Load() {
		return
	}
	if m.sysOnly.Load() {
		if !m.includeSystemAudio.Load() {
			return
		}
		if m.shouldGateSystemAudio() {
			if !m.sysGateActive.Swap(true) {
				m.framerMu.Lock()
				m.framer.Reset()
				m.framerMu.Unlock()
				m.resetSystemBuffer()
			}
			return
		}
		if m.sysGateActive.Swap(false) {
			m.framerMu.Lock()
			m.framer.Reset()
			m.framerMu.Unlock()
			m.resetSystemBuffer()
		}
		m.onSamples(samples, info)
		return
	}
	if !m.includeSystemAudio.Load() || m.sysDegraded.Load() || m.activeEpoch.Load() == 0 {
		return
	}
	if m.shouldGateSystemAudio() {
		m.sysGateActive.Store(true)
		m.resetSystemBuffer()
		return
	}
	if m.sysGateActive.Swap(false) {
		m.resetSystemBuffer()
	}
	m.pushSystemSamples(samples)
}

func (m *MicCapturer) onSystemAudioError(err error) {
	if err == nil || m.closed.Load() || m.aborted.Load() {
		return
	}
	if !m.includeSystemAudio.Load() {
		return
	}
	if m.sysOnly.Load() {
		m.onRecorderError(err)
		return
	}
	if m.activeEpoch.Load() == 0 {
		return
	}
	if m.sysDegraded.Swap(true) {
		return
	}
	if sr := m.sysRecPtr.Load(); sr != nil {
		sr.RequestStop()
	}
	m.resetSystemBuffer()
	m.notifySystemAudioNotice(err)
}

func (m *MicCapturer) notifySystemAudioNotice(err error) {
	if err == nil || m.opts.OnSystemAudioNotice == nil {
		return
	}
	cb := m.opts.OnSystemAudioNotice
	m.notifyWg.Add(1)
	go func() {
		defer m.notifyWg.Done()
		cb(err)
	}()
}

func (m *MicCapturer) failTerminalError(expectedGen uint64, err error) {
	if m.closed.Load() || m.startGen.Load() != expectedGen {
		return
	}
	m.aborted.Store(true)
	m.activeEpoch.Store(0)
	if m.opts.OnError != nil {
		cb := m.opts.OnError
		m.notifyWg.Add(1)
		go func() {
			defer m.notifyWg.Done()
			cb(err)
		}()
	}
}

func (m *MicCapturer) recoverTransientCapture(capCtx context.Context, myGen, ep uint64, initialErr error) {
	defer m.recovering.Store(false)
	lastErr := initialErr

	for _, wait := range m.recoveryBackoffs() {
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-capCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if capCtx.Err() != nil || m.closed.Load() || m.aborted.Load() || m.startGen.Load() != myGen || m.activeEpoch.Load() != ep {
			return
		}
		if m.opts.ShouldContinueRecovery != nil && !m.opts.ShouldContinueRecovery(ep) {
			return
		}

		m.mu.Lock()
		if capCtx.Err() != nil || m.closed.Load() || m.aborted.Load() || m.startGen.Load() != myGen || m.activeEpoch.Load() != ep {
			m.mu.Unlock()
			return
		}
		if m.opts.ShouldContinueRecovery != nil && !m.opts.ShouldContinueRecovery(ep) {
			m.mu.Unlock()
			return
		}
		if m.sysOnly.Load() {
			if !m.includeSystemAudio.Load() {
				m.mu.Unlock()
				return
			}
			newSysRec, err := openSystemAudioRecorder(
				m.opts.SampleRate,
				m.opts.FrameDuration,
				m.opts.Backend,
				m.onSystemSamples,
				m.onSystemAudioError,
			)
			if err != nil {
				lastErr = err
				m.mu.Unlock()
				if !isRecoverableAudioTransientErr(err) {
					m.failTerminalError(myGen, err)
					return
				}
				continue
			}
			oldRec := m.sysRec
			m.sysRec = newSysRec
			m.sysRecPtr.Store(newSysRec)
			if oldRec != nil {
				_ = oldRec.Close()
			}
			m.framerMu.Lock()
			m.framer.Reset()
			m.framerMu.Unlock()
			m.resetSystemBuffer()

			startErr := newSysRec.Start()
			if startErr != nil {
				lastErr = startErr
				m.mu.Unlock()
				if !isRecoverableAudioTransientErr(startErr) {
					m.failTerminalError(myGen, startErr)
					return
				}
				continue
			}
			if capCtx.Err() != nil || m.closed.Load() || m.aborted.Load() || m.startGen.Load() != myGen || m.activeEpoch.Load() != ep {
				newSysRec.RequestStop()
				m.mu.Unlock()
				return
			}
			m.recoveredCount.Add(1)
			m.mu.Unlock()
			return
		}
		if err := validateMicrophoneDeviceID(m.opts.DeviceID, m.opts.Backend); err != nil {
			m.mu.Unlock()
			m.failTerminalError(myGen, err)
			return
		}
		newRec, err := m.openRecorder()
		if err != nil {
			lastErr = err
			m.mu.Unlock()
			if !isRecoverableAudioTransientErr(err) {
				m.failTerminalError(myGen, err)
				return
			}
			continue
		}
		oldRec := m.rec
		m.rec = newRec
		m.recPtr.Store(newRec)
		if oldRec != nil {
			_ = oldRec.Close()
		}
		m.framerMu.Lock()
		m.framer.Reset()
		m.framerMu.Unlock()
		m.resetSystemBuffer()

		startErr := newRec.Start()
		if startErr != nil {
			lastErr = startErr
			m.mu.Unlock()
			if !isRecoverableAudioTransientErr(startErr) {
				m.failTerminalError(myGen, startErr)
				return
			}
			continue
		}
		// Revalidate generation AFTER newRec.Start() so concurrent Abort/Stop/Close always wins.
		if capCtx.Err() != nil || m.closed.Load() || m.aborted.Load() || m.startGen.Load() != myGen || m.activeEpoch.Load() != ep {
			newRec.RequestStop()
			m.mu.Unlock()
			return
		}
		m.recoveredCount.Add(1)
		m.mu.Unlock()
		return
	}

	// Exhausted all transient retries without recovering -> fail closed & report terminal error.
	if capCtx.Err() == nil && !m.closed.Load() && !m.aborted.Load() && m.startGen.Load() == myGen {
		m.failTerminalError(myGen, lastErr)
	}
}

// onSamples runs synchronously on Recorder's capture goroutine.
// It MUST NOT retain samples past return, block on I/O, or call synchronous rec.Stop().
func (m *MicCapturer) onSamples(samples []float32, info audiocapture.FrameInfo) {
	if len(samples) == 0 || m.closed.Load() || m.aborted.Load() {
		return
	}
	ep := m.activeEpoch.Load()
	if ep == 0 {
		return
	}

	// Enforce optional toggle-to-talk max duration guard asynchronously via RequestStop()
	// triggering immediately at exact limit (>=) so no extra callback is needed.
	hitMax := false
	if m.maxFramesLimit > 0 {
		total := m.runFrames.Add(int64(len(samples)))
		if total >= m.maxFramesLimit {
			hitMax = true
			if excess := total - m.maxFramesLimit; excess > 0 {
				if int64(len(samples)) > excess {
					samples = samples[:int64(len(samples))-excess]
				} else {
					samples = nil
				}
			}
		}
	}

	if len(samples) > 0 {
		now := time.Now()
		mixSys := m.includeSystemAudio.Load() && !m.sysOnly.Load() && !m.sysDegraded.Load() && m.sysRecPtr.Load() != nil
		gatedSys := mixSys && m.shouldGateSystemAudio()
		m.framerMu.Lock()
		if !m.aborted.Load() && m.activeEpoch.Load() == ep {
			emit := func(pkt []byte) {
				frame := MicFrame{
					Epoch:      ep,
					PCM16:      pkt,
					RMS:        media.PCM16RMSLevel(pkt),
					CapturedAt: now,
				}
				select {
				case m.frameCh <- frame:
					m.emittedFrames.Add(1)
				default:
					m.droppedFrames.Add(1)
				}
			}
			if mixSys && !gatedSys {
				need := len(samples) * 2
				if cap(m.mixBuf) < need {
					m.mixBuf = make([]byte, need)
				}
				raw := m.mixBuf[:need]
				media.Float32ToPCM16LE(raw, samples)
				m.mixWithSystemSamples(raw, len(samples))
				m.framer.PushPCM16(raw, emit)
			} else {
				if gatedSys {
					m.resetSystemBuffer()
				}
				m.framer.PushFloat32(samples, emit)
			}
		}
		m.framerMu.Unlock()
	}

	if hitMax && !m.maxDurFired.Swap(true) {
		m.maxDurationHits.Add(1)
		if rec := m.recPtr.Load(); rec != nil {
			rec.RequestStop()
		}
		if sr := m.sysRecPtr.Load(); sr != nil {
			sr.RequestStop()
		}
		if fn := m.opts.OnMaxDuration; fn != nil {
			m.notifyWg.Add(1)
			go func(epoch uint64) {
				defer m.notifyWg.Done()
				fn(epoch)
			}(ep)
		}
	}
}

// Start begins read-only microphone capture (plus optional Direct-build system audio loopback) tagged with epoch (>0).
// If Abort() runs concurrently while Start() is resetting or opening hardware, Abort() wins
// via startGen and Start() returns context.Canceled without leaving recording active.
func (m *MicCapturer) Start(epoch uint64) error {
	if epoch == 0 {
		return ErrInvalidMicEpoch
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed.Load() {
		return ErrMicClosed
	}

	myGen := m.startGen.Add(1)
	m.resetCaptureContext()
	if m.sysRec != nil {
		_ = m.sysRec.Stop()
	}
	if m.rec != nil {
		_ = m.rec.Stop()
	}
	m.drainQueue()

	m.framerMu.Lock()
	if m.closed.Load() || m.startGen.Load() != myGen {
		m.framerMu.Unlock()
		if m.closed.Load() {
			return ErrMicClosed
		}
		return context.Canceled
	}
	m.framer.Reset()
	m.sysGateActive.Store(false)
	m.resetSystemBuffer()
	if m.sysRec != nil {
		m.sysDegraded.Store(false)
	}
	m.aborted.Store(false)
	m.maxDurFired.Store(false)
	m.runFrames.Store(0)
	m.activeEpoch.Store(epoch)
	m.framerMu.Unlock()

	if m.rec != nil {
		m.sysOnly.Store(false)
	}
	micStarted := false
	sysStarted := false
	if m.rec != nil {
		if err := m.rec.Start(); err != nil {
			if m.includeSystemAudio.Load() && systemAudioAllowedOnBuild() && m.sysRec != nil {
				// Mic-less fallback: set sysOnly BEFORE m.sysRec.Start() so initial callbacks route directly to onSamples.
				m.sysOnly.Store(true)
				m.sysDegraded.Store(false)
				if sysErr := m.sysRec.Start(); sysErr == nil {
					sysStarted = true
				} else {
					m.sysOnly.Store(false)
					m.sysDegraded.Store(true)
					m.activeEpoch.Store(0)
					m.cancelCaptureContext()
					return fmt.Errorf("%w (system audio fallback failed: %v)", err, sysErr)
				}
			} else {
				m.activeEpoch.Store(0)
				m.cancelCaptureContext()
				return err
			}
		} else {
			micStarted = true
		}
	}
	if m.sysRec != nil && m.includeSystemAudio.Load() && !sysStarted {
		if err := m.sysRec.Start(); err != nil {
			if m.sysOnly.Load() {
				m.sysDegraded.Store(true)
				m.activeEpoch.Store(0)
				m.cancelCaptureContext()
				return err
			}
			// Degrade gracefully to microphone-only if companion system loopback fails to start.
			m.sysDegraded.Store(true)
			m.resetSystemBuffer()
			m.notifySystemAudioNotice(err)
		} else {
			sysStarted = true
		}
	}
	if !micStarted && !sysStarted {
		m.sysOnly.Store(false)
		m.activeEpoch.Store(0)
		m.cancelCaptureContext()
		return ErrNoAudioSource
	}

	// Revalidate generation AFTER rec.Start() in case Abort()/Close() intervened mid-start.
	// If maxDurFired already triggered on the initial chunk, Start() succeeded cleanly.
	if (m.closed.Load() || m.startGen.Load() != myGen) && !m.maxDurFired.Load() {
		m.activeEpoch.Store(0)
		m.cancelCaptureContext()
		if m.rec != nil {
			m.rec.RequestStop()
		}
		if m.sysRec != nil {
			m.sysRec.RequestStop()
		}
		m.framerMu.Lock()
		m.framer.Reset()
		m.framerMu.Unlock()
		m.resetSystemBuffer()
		m.drainQueue()
		if m.closed.Load() {
			return ErrMicClosed
		}
		return context.Canceled
	}
	return nil
}

// StopAndCommit synchronously stops capture and returns the final silence-padded 20ms tail
// frame ONLY if the run was not aborted AND the primary recorder reported no fatal terminal error.
func (m *MicCapturer) StopAndCommit() (*MicFrame, error) {
	// Invalidate generation and cancel any pending transient reconnect loop BEFORE locking/stopping.
	m.startGen.Add(1)
	m.cancelCaptureContext()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed.Load() {
		return nil, ErrMicClosed
	}

	ep := m.activeEpoch.Load()
	var (
		sysStopErr error
		sysRecErr  error
		stopErr    error
		recErr     error
	)
	if m.sysRec != nil {
		sysStopErr = m.sysRec.Stop()
		sysRecErr = m.sysRec.Err()
	}
	if m.rec != nil {
		stopErr = m.rec.Stop()
		recErr = m.rec.Err()
	}
	if m.sysOnly.Load() {
		stopErr = sysStopErr
		recErr = sysRecErr
	}

	m.framerMu.Lock()
	var tail *MicFrame
	if ep != 0 && !m.aborted.Load() && stopErr == nil && recErr == nil {
		if pkt := m.framer.FlushPadded(); len(pkt) > 0 {
			tail = &MicFrame{
				Epoch:      ep,
				PCM16:      pkt,
				RMS:        media.PCM16RMSLevel(pkt),
				CapturedAt: time.Now(),
			}
			m.emittedFrames.Add(1)
		}
	} else {
		m.framer.Reset()
	}
	m.activeEpoch.Store(0)
	m.framerMu.Unlock()
	m.sysGateActive.Store(false)
	m.resetSystemBuffer()

	if stopErr != nil {
		return nil, stopErr
	}
	if recErr != nil {
		return nil, recErr
	}
	return tail, nil
}

// UpdateActiveEpoch atomically advances the live microphone capturer's epoch after a
// hands-free barge-in interrupt, resetting the partial framer and draining queued pre-interrupt
// frames so historical audio is NEVER relabeled under newEpoch while fresh post-interrupt
// audio continues flowing cleanly (Astra P1 #6).
func (m *MicCapturer) UpdateActiveEpoch(newEpoch uint64) {
	if m == nil || newEpoch == 0 {
		return
	}
	m.framerMu.Lock()
	if !m.closed.Load() && m.activeEpoch.Load() != 0 && newEpoch > m.activeEpoch.Load() {
		m.framer.Reset()
		m.resetSystemBuffer()
		m.activeEpoch.Store(newEpoch)
	}
	m.framerMu.Unlock()
	m.drainQueue()
}

// Abort immediately cancels capture WITHOUT committing a tail frame, invalidates any concurrent
// Start() via startGen, clears active epoch, requests non-blocking hardware stop, resets partial
// buffers, and drains queued frames. Safe to call from UI threads, StopCoordinator, or callbacks.
func (m *MicCapturer) Abort() {
	m.startGen.Add(1)
	m.cancelCaptureContext()
	m.aborted.Store(true)
	m.activeEpoch.Store(0)
	if rec := m.recPtr.Load(); rec != nil {
		rec.RequestStop()
	}
	if sr := m.sysRecPtr.Load(); sr != nil {
		sr.RequestStop()
	}
	m.framerMu.Lock()
	m.framer.Reset()
	m.framerMu.Unlock()
	m.sysGateActive.Store(false)
	m.resetSystemBuffer()
	m.drainQueue()
}

// Frames exposes the bounded read-only channel of fixed 20ms PCM16LE microphone frames.
func (m *MicCapturer) Frames() <-chan MicFrame {
	return m.frameCh
}

// Stats returns a non-PII telemetry snapshot.
func (m *MicCapturer) Stats() MicStats {
	closed := m.closed.Load()
	includeSys := !closed && m.includeSystemAudio.Load()
	hasSysRec := !closed && m.sysRecPtr.Load() != nil
	sysDegraded := includeSys && m.sysDegraded.Load()
	sysOnly := includeSys && m.sysOnly.Load() && hasSysRec && !sysDegraded
	sysActive := includeSys && hasSysRec && !sysDegraded
	return MicStats{
		ActiveEpoch:     m.activeEpoch.Load(),
		SampleRate:      m.framer.SampleRate(),
		FrameBytes:      m.framer.FrameBytes(),
		EmittedFrames:   m.emittedFrames.Load(),
		DroppedFrames:   m.droppedFrames.Load(),
		MaxDurationHits: m.maxDurationHits.Load(),
		RecoveredCount:  m.recoveredCount.Load(),
		Closed:          closed,
		SysActive:       sysActive,
		SysDegraded:     sysDegraded,
		SysOnly:         sysOnly,
	}
}

// Close permanently stops and releases the underlying audio capture device.
// Intentionally does NOT wait on OnMaxDuration callbacks so a callback invoking Close()
// can never self-deadlock; external callers may optionally call WaitCallbacks().
func (m *MicCapturer) Close() error {
	m.startGen.Add(1)
	m.cancelCaptureContext()
	m.mu.Lock()
	if m.closed.Swap(true) {
		m.mu.Unlock()
		return nil
	}
	m.aborted.Store(true)
	m.activeEpoch.Store(0)
	var err error
	if m.sysRec != nil {
		sysErr := m.sysRec.Close()
		m.sysRecPtr.Store(nil)
		m.sysRec = nil
		if err == nil {
			err = sysErr
		}
	}
	if m.rec != nil {
		recErr := m.rec.Close()
		m.recPtr.Store(nil)
		m.rec = nil
		if recErr != nil {
			err = recErr
		}
	}
	m.framerMu.Lock()
	m.framer.Reset()
	m.framerMu.Unlock()
	m.sysGateActive.Store(false)
	m.resetSystemBuffer()
	m.drainQueue()
	m.mu.Unlock()
	return err
}

// WaitCallbacks waits for any asynchronous OnMaxDuration notification goroutines to finish.
// Never call from inside OnMaxDuration itself.
func (m *MicCapturer) WaitCallbacks() {
	m.notifyWg.Wait()
}

func (m *MicCapturer) drainQueue() {
	for {
		select {
		case fr, ok := <-m.frameCh:
			if !ok {
				return
			}
			if len(fr.PCM16) > 0 {
				clear(fr.PCM16)
			}
		default:
			return
		}
	}
}

const (
	// Low-volume bounded auto-gain thresholds for quiet headset microphones (v0.7.15).
	LowVolumeGainMinRMS   = 0.003
	LowVolumeGainMaxRMS   = 0.022
	LowVolumeGainFactor   = 2.2
	LowVolumeGainMaxAbs16 = 32767.0

	// Local microphone probe classification thresholds (v0.7.15).
	MicProbeSilentMaxRMS    = 0.0025
	MicProbeLowVolumeMaxRMS = 0.020
	DefaultMicProbeDuration = 6 * time.Second
)

// DownmixStereoPCM16ToMono converts interleaved stereo PCM16LE bytes into mono PCM16LE bytes
// by averaging left and right channels with saturation clamping.
func DownmixStereoPCM16ToMono(pcm []byte) []byte {
	frameCount := len(pcm) / 4
	if frameCount <= 0 {
		return nil
	}
	out := make([]byte, frameCount*2)
	for i := 0; i < frameCount; i++ {
		left := int32(int16(binary.LittleEndian.Uint16(pcm[i*4 : i*4+2])))
		right := int32(int16(binary.LittleEndian.Uint16(pcm[i*4+2 : i*4+4])))
		avg := (left + right) / 2
		if avg > 32767 {
			avg = 32767
		} else if avg < -32767 {
			avg = -32767
		}
		binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(int16(avg)))
	}
	return out
}

// ApplyBoundedLowVolumeGainPCM16 applies a gentle 2.2x gain to quiet speech-band PCM16LE
// frames (0.003 <= rms < 0.022) clamped strictly to [-32767, 32767], leaving dead silence
// (rms < 0.003) and normal/loud audio untouched so noise floor is never amplified.
func ApplyBoundedLowVolumeGainPCM16(pcm []byte) (out []byte, rms float64, boosted bool) {
	aligned := len(pcm) &^ 1
	if aligned == 0 {
		return nil, 0, false
	}
	src := pcm[:aligned]
	rms = media.PCM16RMSLevel(src)
	if rms < LowVolumeGainMinRMS || rms >= LowVolumeGainMaxRMS {
		return slices.Clone(src), rms, false
	}
	out = make([]byte, aligned)
	for i := 0; i < aligned; i += 2 {
		sample := float64(int16(binary.LittleEndian.Uint16(src[i : i+2])))
		scaled := math.Round(sample * LowVolumeGainFactor)
		if scaled > LowVolumeGainMaxAbs16 {
			scaled = LowVolumeGainMaxAbs16
		} else if scaled < -LowVolumeGainMaxAbs16 {
			scaled = -LowVolumeGainMaxAbs16
		}
		binary.LittleEndian.PutUint16(out[i:i+2], uint16(int16(scaled)))
	}
	return out, rms, true
}

// MicLocalProbeResult summarizes an in-memory, zero-disk, zero-network microphone self-test.
type MicLocalProbeResult struct {
	PeakRMS    float64
	MeanRMS    float64
	FrameCount int
	Silent     bool
	LowVolume  bool
}

// ProbeMicrophoneLocal captures microphone energy purely in memory for up to duration
// (default 6s, cancellable early), emits live RMS callbacks, zeroes every PCM buffer
// immediately after measuring, and classifies silence or low input volume.
// System/loopback DeviceIDs are rejected fail-closed via validateMicrophoneDeviceID.
func ProbeMicrophoneLocal(
	ctx context.Context,
	deviceID string,
	duration time.Duration,
	backend audiocapture.Backend,
	onLevel func(rms float64),
) (MicLocalProbeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if duration <= 0 {
		duration = DefaultMicProbeDuration
	}
	if duration > 15*time.Second {
		duration = 15 * time.Second
	}
	trimmedID := strings.TrimSpace(deviceID)
	if err := validateMicrophoneDeviceID(trimmedID, backend); err != nil {
		return MicLocalProbeResult{}, err
	}
	mc, err := NewMicCapturer(MicOptions{
		DeviceID:    trimmedID,
		SampleRate:  DefaultMicSampleRate,
		HighPass:    true,
		MaxDuration: duration,
		Backend:     backend,
	})
	if err != nil {
		return MicLocalProbeResult{}, err
	}
	var closedOnce sync.Once
	stopCapturer := func() {
		closedOnce.Do(func() {
			mc.Abort()
			_ = mc.Close()
			mc.WaitCallbacks()
		})
	}
	defer stopCapturer()
	if err := mc.Start(1); err != nil {
		return MicLocalProbeResult{}, err
	}

	timer := time.NewTimer(duration)
	defer timer.Stop()

	var (
		peakRMS float64
		sumRMS  float64
		frames  int
	)
	recordFrame := func(fr MicFrame) {
		rms := fr.RMS
		if math.IsNaN(rms) || math.IsInf(rms, 0) || rms < 0 {
			rms = 0
		}
		if len(fr.PCM16) > 0 {
			clear(fr.PCM16)
		}
		if rms > peakRMS {
			peakRMS = rms
		}
		sumRMS += rms
		frames++
		if onLevel != nil {
			onLevel(rms)
		}
	}

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-timer.C:
			break loop
		case fr, ok := <-mc.Frames():
			if !ok {
				break loop
			}
			recordFrame(fr)
		}
	}
	// Drain any already-queued frames non-blockingly and zero their PCM bytes, then stop the
	// producer and perform a final zeroing drain via stopCapturer().
drain:
	for {
		select {
		case fr, ok := <-mc.Frames():
			if !ok {
				break drain
			}
			recordFrame(fr)
		default:
			break drain
		}
	}
	stopCapturer()

	var meanRMS float64
	if frames > 0 {
		meanRMS = sumRMS / float64(frames)
	}
	res := MicLocalProbeResult{
		PeakRMS:    peakRMS,
		MeanRMS:    meanRMS,
		FrameCount: frames,
		Silent:     peakRMS < MicProbeSilentMaxRMS,
		LowVolume:  peakRMS >= MicProbeSilentMaxRMS && peakRMS < MicProbeLowVolumeMaxRMS,
	}
	if ctx.Err() != nil && frames == 0 {
		return res, ctx.Err()
	}
	return res, nil
}

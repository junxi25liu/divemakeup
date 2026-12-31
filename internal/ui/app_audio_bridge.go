package ui

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	mygoadapter "github.com/web-casa/divemakeup/internal/adapters/mygo"
	"github.com/web-casa/divemakeup/internal/buildflags"
	"github.com/web-casa/divemakeup/internal/config"
	"github.com/web-casa/divemakeup/internal/control"
	"github.com/web-casa/divemakeup/internal/domain"
	"github.com/web-casa/divemakeup/internal/engine/tutor"
	"github.com/web-casa/divemakeup/internal/media"
	"github.com/web-casa/divemakeup/internal/media/speech"
	"github.com/web-casa/divemakeup/internal/telemetry"
)

// mygoMicAdapter lazily opens mygoadapter.MicCapturer on first Start(sessionID, epoch) (never touching
// audio hardware prior to App.Run or user interaction; Pi P2-4), binds SessionID + Epoch provenance
// onto every tutor.AudioFrame (Pi P1-1), and aborts fail-closed if maxMicBufferedFrames is exceeded (Pi P2-9).
type mygoMicAdapter struct {
	mu                        sync.Mutex
	probeMu                   sync.Mutex
	sysToggleMu               sync.Mutex
	capturer                  *mygoadapter.MicCapturer
	pausedForProbe            bool
	probeLocalFn              func(context.Context, string, time.Duration, func(float64)) (mygoadapter.MicLocalProbeResult, error)
	desiredDeviceID           string
	activeDeviceID            string
	desiredIncludeSystemAudio bool
	activeIncludeSystemAudio  bool
	openedWithFallback        bool
	onError                   func(error)
	onSystemAudioNotice       func(error)
	onAudioStateChange        func()
	shouldGateSystemAudio     func() bool
	rmsMeter                  *AtomicRMSMeter
	seaBands                  *AtomicSeaBands
	onRMSNotify               func(epoch uint64)
	onRawRMS                  func(epoch uint64, rms float64)
	curSessionID              string
	curEpoch                  uint64
	captureGen                uint64
	buf                       []tutor.AudioFrame
	streamSink                chan tutor.AudioFrame
	capExceeded               bool
	closed                    bool
	capStopCh                 chan struct{}
	capFlushCh                chan chan struct{}
	capDoneCh                 chan struct{}
}

func newMyGoMicAdapter(onError func(error)) *mygoMicAdapter {
	return &mygoMicAdapter{
		onError:  onError,
		rmsMeter: NewAtomicRMSMeter(),
		seaBands: NewAtomicSeaBands(),
	}
}

// SetDeviceID configures the preferred microphone device ID for subsequent captures.
// Hot-swaps cleanly when idle without interrupting an active recording turn.
func (a *mygoMicAdapter) SetDeviceID(deviceID string) {
	if a == nil {
		return
	}
	clean := strings.TrimSpace(deviceID)
	a.mu.Lock()
	a.desiredDeviceID = clean
	if a.curSessionID != "" || a.capturer == nil || (!a.openedWithFallback && a.activeDeviceID == clean) {
		a.mu.Unlock()
		return
	}
	capHandle := a.capturer
	stopCh := a.capStopCh
	doneCh := a.capDoneCh
	a.capturer = nil
	a.activeDeviceID = ""
	a.activeIncludeSystemAudio = false
	a.openedWithFallback = false
	a.capStopCh = nil
	a.capFlushCh = nil
	a.capDoneCh = nil
	a.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	if capHandle != nil {
		_ = capHandle.Close()
		if doneCh != nil {
			<-doneCh
		}
	}
}

// SetIncludeSystemAudio configures whether Direct builds mix opt-in system/desktop audio
// loopback into outgoing capture frames. Store builds always force this off.
// Propagates live to active capture sessions and hot-swaps cleanly when idle.
func (a *mygoMicAdapter) SetIncludeSystemAudio(enabled bool) {
	if a == nil {
		return
	}
	want := enabled && !buildflags.IsStoreBuild()
	a.mu.Lock()
	a.desiredIncludeSystemAudio = want
	if a.capturer == nil {
		a.mu.Unlock()
		return
	}
	if a.curSessionID != "" {
		a.activeIncludeSystemAudio = want
		if !want && a.capturer.IsSysOnly() {
			a.openedWithFallback = true
		}
		a.mu.Unlock()
		a.sysToggleMu.Lock()
		a.mu.Lock()
		liveCap := a.capturer
		liveWant := a.desiredIncludeSystemAudio
		liveActive := a.curSessionID != ""
		if liveCap != nil && liveActive {
			a.activeIncludeSystemAudio = liveWant
			if !liveWant && liveCap.IsSysOnly() {
				a.openedWithFallback = true
			}
		}
		a.mu.Unlock()
		if liveCap != nil && liveActive {
			liveCap.SetIncludeSystemAudio(liveWant)
		}
		a.sysToggleMu.Unlock()
		a.notifyAudioStateChange()
		return
	}
	if a.activeIncludeSystemAudio == want {
		a.mu.Unlock()
		return
	}
	capHandle := a.capturer
	stopCh := a.capStopCh
	doneCh := a.capDoneCh
	a.capturer = nil
	a.activeDeviceID = ""
	a.activeIncludeSystemAudio = false
	a.openedWithFallback = false
	a.capStopCh = nil
	a.capFlushCh = nil
	a.capDoneCh = nil
	a.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	if capHandle != nil {
		_ = capHandle.Close()
		if doneCh != nil {
			<-doneCh
		}
	}
	a.notifyAudioStateChange()
}

// Stats returns the underlying MicCapturer's non-PII telemetry snapshot (zero-value if not opened).
func (a *mygoMicAdapter) Stats() mygoadapter.MicStats {
	if a == nil {
		return mygoadapter.MicStats{}
	}
	a.mu.Lock()
	capHandle := a.capturer
	a.mu.Unlock()
	if capHandle == nil {
		return mygoadapter.MicStats{}
	}
	return capHandle.Stats()
}

func (a *mygoMicAdapter) notifyAudioStateChange() {
	if a == nil {
		return
	}
	a.mu.Lock()
	cb := a.onAudioStateChange
	a.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (a *mygoMicAdapter) ensureRMSMeterLocked() *AtomicRMSMeter {
	if a.rmsMeter == nil {
		a.rmsMeter = NewAtomicRMSMeter()
	}
	return a.rmsMeter
}

func (a *mygoMicAdapter) ensureSeaBandsLocked() *AtomicSeaBands {
	if a.seaBands == nil {
		a.seaBands = NewAtomicSeaBands()
	}
	return a.seaBands
}

// SeaBands returns the lock-free 3-band acoustic side-tap attached to this microphone adapter.
func (a *mygoMicAdapter) SeaBands() *AtomicSeaBands {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ensureSeaBandsLocked()
}

// RMSMeter returns the lock-free atomic RMS side-tap attached to this microphone adapter.
func (a *mygoMicAdapter) RMSMeter() *AtomicRMSMeter {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ensureRMSMeterLocked()
}

// UpdateStreamEpoch advances the active hands-free microphone stream's epoch after a barge-in
// interrupt and drains any stale queued frames belonging to prior epochs (Astra P1 #6).
func (a *mygoMicAdapter) UpdateStreamEpoch(newEpoch uint64) {
	if a == nil || newEpoch == 0 {
		return
	}
	a.mu.Lock()
	capHandle := a.capturer
	sink := a.streamSink
	a.mu.Unlock()
	if capHandle != nil {
		capHandle.UpdateActiveEpoch(newEpoch)
	}
	if sink != nil {
		for {
			select {
			case <-sink:
			default:
				return
			}
		}
	}
}

func (a *mygoMicAdapter) appendFrameLocked(capHandle *mygoadapter.MicCapturer, fr mygoadapter.MicFrame) (bool, func(uint64), uint64) {
	if a.curSessionID == "" || a.capExceeded {
		return false, nil, 0
	}
	pcmOut, _, _ := mygoadapter.ApplyBoundedLowVolumeGainPCM16(fr.PCM16)
	if len(pcmOut) == 0 {
		pcmOut = fr.PCM16
	}
	af := tutor.AudioFrame{
		SessionID: a.curSessionID,
		Epoch:     fr.Epoch,
		PCM16:     pcmOut,
	}
	if a.streamSink != nil {
		// Production continuous Hands-Free streaming path: non-blocking forward to SessionCore consumer.
		select {
		case a.streamSink <- af:
		default:
		}
		_, shouldNotify := a.ensureRMSMeterLocked().Observe(fr.Epoch, fr.RMS)
		if shouldNotify && a.onRMSNotify != nil {
			return true, a.onRMSNotify, fr.Epoch
		}
		return false, nil, 0
	}
	if len(a.buf) >= maxMicBufferedFrames {
		// Fail closed on buffer cap: abort capture and drop buffered audio (never silently truncate; Pi P2-9).
		a.capExceeded = true
		a.buf = nil
		a.ensureRMSMeterLocked().Reset(0)
		a.ensureSeaBandsLocked().Reset(0)
		capHandle.Abort()
		if a.onRMSNotify != nil {
			return true, a.onRMSNotify, 0
		}
		return false, nil, 0
	}
	a.buf = append(a.buf, af)
	_, shouldNotify := a.ensureRMSMeterLocked().Observe(fr.Epoch, fr.RMS)
	if shouldNotify && a.onRMSNotify != nil {
		return true, a.onRMSNotify, fr.Epoch
	}
	return false, nil, 0
}

func (a *mygoMicAdapter) ensureOpenedLocked() error {
	if a.closed {
		return mygoadapter.ErrMicClosed
	}
	if a.capturer != nil && !a.openedWithFallback && a.activeDeviceID == a.desiredDeviceID && a.activeIncludeSystemAudio == a.desiredIncludeSystemAudio {
		return nil
	}
	if a.capturer != nil {
		oldCap := a.capturer
		oldStop := a.capStopCh
		oldDone := a.capDoneCh
		a.capturer = nil
		a.activeDeviceID = ""
		a.activeIncludeSystemAudio = false
		a.openedWithFallback = false
		a.capStopCh = nil
		a.capFlushCh = nil
		a.capDoneCh = nil
		a.mu.Unlock()
		if oldStop != nil {
			close(oldStop)
		}
		_ = oldCap.Close()
		if oldDone != nil {
			<-oldDone
		}
		a.mu.Lock()
		if a.closed {
			return mygoadapter.ErrMicClosed
		}
		if a.capturer != nil {
			return nil
		}
	}
	desired := a.desiredDeviceID
	if desired != "" && config.IsForbiddenAudioDeviceID(desired) {
		return mygoadapter.ErrDisallowedAudioDevice
	}
	includeSys := a.desiredIncludeSystemAudio && !buildflags.IsStoreBuild()
	openedID := desired
	usedFallback := false
	capHandle, err := mygoadapter.NewMicCapturer(mygoadapter.MicOptions{
		DeviceID:              desired,
		IncludeSystemAudio:    includeSys,
		SampleRate:            mygoadapter.DefaultMicSampleRate,
		HighPass:              true,
		OnError:               a.onError,
		OnSystemAudioNotice:   a.onSystemAudioNotice,
		ShouldGateSystemAudio: a.shouldGateSystemAudio,
	})
	if desired != "" && (err != nil || capHandle.IsSysOnly()) {
		// Saved USB/Bluetooth mic unplugged or unavailable (or fell back to system-audio-only):
		// try the OS default microphone first, while marking openedWithFallback=true so future
		// Start() calls retry desired once reconnected.
		fallbackCap, fallbackErr := mygoadapter.NewMicCapturer(mygoadapter.MicOptions{
			DeviceID:              "",
			IncludeSystemAudio:    includeSys,
			SampleRate:            mygoadapter.DefaultMicSampleRate,
			HighPass:              true,
			OnError:               a.onError,
			OnSystemAudioNotice:   a.onSystemAudioNotice,
			ShouldGateSystemAudio: a.shouldGateSystemAudio,
		})
		if fallbackErr == nil {
			if capHandle != nil {
				_ = capHandle.Close()
			}
			capHandle = fallbackCap
			err = nil
			openedID = ""
			usedFallback = true
		} else if err != nil {
			err = fallbackErr
		}
		if capHandle != nil && capHandle.IsSysOnly() {
			usedFallback = true
		}
	}
	if err != nil {
		return err
	}
	if capHandle.IsSysOnly() {
		usedFallback = true
	}
	stopCh := make(chan struct{})
	flushCh := make(chan chan struct{})
	doneCh := make(chan struct{})
	a.capturer = capHandle
	a.activeDeviceID = openedID
	a.activeIncludeSystemAudio = includeSys
	a.openedWithFallback = usedFallback
	a.capStopCh = stopCh
	a.capFlushCh = flushCh
	a.capDoneCh = doneCh
	go func(ch *mygoadapter.MicCapturer, sCh chan struct{}, fCh chan chan struct{}, dCh chan struct{}) {
		defer close(dCh)
		// Codex P2-6: Single exclusive consumer for capHandle.Frames() preserving strict FIFO order
		// and synchronized flush barriers on StopAndCommit.
		for {
			select {
			case <-sCh:
				return
			case ack := <-fCh:
			drainAll:
				for {
					select {
					case fr, ok := <-ch.Frames():
						if !ok {
							close(ack)
							return
						}
						a.mu.Lock()
						notify, fn, ep := a.appendFrameLocked(ch, fr)
						bandsTap := a.ensureSeaBandsLocked()
						var rawFn func(uint64, float64)
						if a.curSessionID != "" && !a.capExceeded {
							rawFn = a.onRawRMS
						}
						a.mu.Unlock()
						if bandsTap != nil && len(fr.PCM16) >= 2 && ep != 0 {
							bandsTap.FeedPCM16(ep, fr.PCM16, mygoadapter.DefaultMicSampleRate)
						}
						if notify && fn != nil {
							fn(ep)
						}
						if rawFn != nil {
							rawFn(fr.Epoch, fr.RMS)
						}
					default:
						break drainAll
					}
				}
				close(ack)
			case fr, ok := <-ch.Frames():
				if !ok {
					return
				}
				a.mu.Lock()
				notify, fn, ep := a.appendFrameLocked(ch, fr)
				bandsTap := a.ensureSeaBandsLocked()
				var rawFn func(uint64, float64)
				if a.curSessionID != "" && !a.capExceeded {
					rawFn = a.onRawRMS
				}
				a.mu.Unlock()
				if bandsTap != nil && len(fr.PCM16) >= 2 && ep != 0 {
					bandsTap.FeedPCM16(ep, fr.PCM16, mygoadapter.DefaultMicSampleRate)
				}
				if notify && fn != nil {
					fn(ep)
				}
				if rawFn != nil {
					rawFn(fr.Epoch, fr.RMS)
				}
			}
		}
	}(capHandle, stopCh, flushCh, doneCh)
	return nil
}

func (a *mygoMicAdapter) Start(sessionID string, epoch uint64) error {
	if strings.TrimSpace(sessionID) == "" {
		return errors.New("mic: sessionID is required")
	}
	a.mu.Lock()
	if err := a.ensureOpenedLocked(); err != nil {
		a.mu.Unlock()
		return err
	}
	a.curSessionID = sessionID
	a.curEpoch = epoch
	a.captureGen++
	a.buf = nil
	if a.streamSink != nil {
		close(a.streamSink)
		a.streamSink = nil
	}
	a.capExceeded = false
	a.ensureRMSMeterLocked().Reset(epoch)
	a.ensureSeaBandsLocked().Reset(epoch)
	notifyFn := a.onRMSNotify
	capHandle := a.capturer
	a.mu.Unlock()
	if notifyFn != nil {
		notifyFn(epoch)
	}
	err := capHandle.Start(epoch)
	if err != nil {
		a.mu.Lock()
		a.ensureRMSMeterLocked().Reset(0)
		a.ensureSeaBandsLocked().Reset(0)
		notifyFn = a.onRMSNotify
		a.mu.Unlock()
		if notifyFn != nil {
			notifyFn(0)
		}
	} else if capHandle.IsSysOnly() {
		a.mu.Lock()
		if a.capturer == capHandle {
			a.openedWithFallback = true
		}
		a.mu.Unlock()
	}
	a.notifyAudioStateChange()
	return err
}

// StartHandsFreeStream implements HandsFreeStreamHandle for production continuous capture (v0.5.1 Codex P1).
func (a *mygoMicAdapter) StartHandsFreeStream(sessionID string, epoch uint64) (<-chan tutor.AudioFrame, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, errors.New("mic: sessionID is required")
	}
	a.mu.Lock()
	if err := a.ensureOpenedLocked(); err != nil {
		a.mu.Unlock()
		return nil, err
	}
	if a.streamSink != nil {
		close(a.streamSink)
	}
	ch := make(chan tutor.AudioFrame, 64)
	a.curSessionID = sessionID
	a.curEpoch = epoch
	a.captureGen++
	a.buf = nil
	a.streamSink = ch
	a.capExceeded = false
	a.ensureRMSMeterLocked().Reset(epoch)
	a.ensureSeaBandsLocked().Reset(epoch)
	notifyFn := a.onRMSNotify
	capHandle := a.capturer
	a.mu.Unlock()
	if notifyFn != nil {
		notifyFn(epoch)
	}
	if err := capHandle.Start(epoch); err != nil {
		a.mu.Lock()
		if a.streamSink == ch {
			close(a.streamSink)
			a.streamSink = nil
			a.curSessionID = ""
			a.curEpoch = 0
		}
		a.ensureRMSMeterLocked().Reset(0)
		a.ensureSeaBandsLocked().Reset(0)
		notifyFn = a.onRMSNotify
		a.mu.Unlock()
		if notifyFn != nil {
			notifyFn(0)
		}
		return nil, err
	}
	if capHandle.IsSysOnly() {
		a.mu.Lock()
		if a.capturer == capHandle {
			a.openedWithFallback = true
		}
		a.mu.Unlock()
	}
	a.notifyAudioStateChange()
	return ch, nil
}

func (a *mygoMicAdapter) StopAndCommit() ([]tutor.AudioFrame, error) {
	a.mu.Lock()
	capHandle := a.capturer
	sid := a.curSessionID
	flushCh := a.capFlushCh
	stopCh := a.capStopCh
	a.mu.Unlock()
	if capHandle == nil {
		a.mu.Lock()
		if a.pausedForProbe {
			a.curSessionID = ""
			a.captureGen++
			a.buf = nil
			if a.streamSink != nil {
				close(a.streamSink)
				a.streamSink = nil
			}
			a.capExceeded = false
		}
		a.ensureRMSMeterLocked().Reset(0)
		a.ensureSeaBandsLocked().Reset(0)
		notifyFn := a.onRMSNotify
		a.mu.Unlock()
		if notifyFn != nil {
			notifyFn(0)
		}
		return nil, nil
	}

	tail, err := capHandle.StopAndCommit()

	// Synchronize with the single Frames() consumer so every already-emitted 20ms frame is
	// appended in exact FIFO capture order BEFORE reading a.buf (Codex P2-6).
	if flushCh != nil && stopCh != nil {
		ack := make(chan struct{})
		select {
		case flushCh <- ack:
			select {
			case <-ack:
			case <-stopCh:
			}
		case <-stopCh:
		}
	}

	a.mu.Lock()
	capHit := a.capExceeded
	out := slices.Clone(a.buf)
	a.buf = nil
	a.curSessionID = ""
	a.captureGen++
	a.capExceeded = false
	a.ensureRMSMeterLocked().Reset(0)
	a.ensureSeaBandsLocked().Reset(0)
	notifyFn := a.onRMSNotify
	a.mu.Unlock()
	if notifyFn != nil {
		notifyFn(0)
	}
	a.notifyAudioStateChange()

	if capHit {
		return nil, ErrPTTBlockedSafety
	}
	if err != nil {
		return nil, err
	}
	if tail != nil && len(tail.PCM16) > 0 && sid != "" {
		out = append(out, tutor.AudioFrame{
			SessionID: sid,
			Epoch:     tail.Epoch,
			PCM16:     tail.PCM16,
		})
	}
	return out, nil
}

// SnapshotPCM16 returns a defensive flattened copy of currently buffered PTT PCM16LE audio
// together with its capture generation for mid-silence speculative transcription without
// mutating or interrupting active capture.
func (a *mygoMicAdapter) SnapshotPCM16() ([]byte, uint64) {
	if a == nil {
		return nil, 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.curSessionID == "" || a.capExceeded || len(a.buf) == 0 {
		return nil, a.captureGen
	}
	pcm, _ := flattenAudioFramesPCM16(a.buf, maxSpeculativePCMBytes)
	return pcm, a.captureGen
}

// CurrentCaptureGen returns the monotonic capture generation counter for fencing async snapshots.
func (a *mygoMicAdapter) CurrentCaptureGen() uint64 {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	gen := a.captureGen
	a.mu.Unlock()
	return gen
}

func (a *mygoMicAdapter) Abort() {
	a.mu.Lock()
	capHandle := a.capturer
	a.curSessionID = ""
	a.captureGen++
	a.buf = nil
	if a.streamSink != nil {
		close(a.streamSink)
		a.streamSink = nil
	}
	a.capExceeded = false
	a.ensureRMSMeterLocked().Reset(0)
	a.ensureSeaBandsLocked().Reset(0)
	notifyFn := a.onRMSNotify
	a.mu.Unlock()
	if notifyFn != nil {
		notifyFn(0)
	}
	if capHandle != nil {
		capHandle.Abort()
	}
	a.notifyAudioStateChange()
}

func (a *mygoMicAdapter) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	capHandle := a.capturer
	stopCh := a.capStopCh
	doneCh := a.capDoneCh
	a.capturer = nil
	a.activeDeviceID = ""
	a.openedWithFallback = false
	a.capStopCh = nil
	a.capFlushCh = nil
	a.capDoneCh = nil
	a.curSessionID = ""
	a.buf = nil
	if a.streamSink != nil {
		close(a.streamSink)
		a.streamSink = nil
	}
	a.ensureRMSMeterLocked().Reset(0)
	a.ensureSeaBandsLocked().Reset(0)
	notifyFn := a.onRMSNotify
	a.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	if notifyFn != nil {
		notifyFn(0)
	}

	var err error
	if capHandle != nil {
		err = capHandle.Close()
		if doneCh != nil {
			<-doneCh
		}
	}
	return err
}

// MicProbeDiagnosis holds a structured classification code, UI tone, raw metrics, and plain-language
// message for a strict local microphone self-test (no silent fallback to default mic).
type MicProbeDiagnosis struct {
	Code    string
	Tone    string // "ok" | "warn" | "err"
	Message string
	Result  mygoadapter.MicLocalProbeResult
}

func isBluetoothProfileSwitchError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"bluetooth", "hfp", "a2dp", "hands-free", "headset",
		"wasapi", "device invalidated", "profile", "sample rate",
		"format", "busy", "in use", "device unavailable",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func isMicPermissionError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{"permission", "not authorized", "denied", "access"} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

// classifyMicProbeOutcome translates probe metrics or OS audio errors into actionable plain-language copy.
func classifyMicProbeOutcome(lang Language, targetID string, res mygoadapter.MicLocalProbeResult, err error) MicProbeDiagnosis {
	targetID = strings.TrimSpace(targetID)
	if err != nil {
		switch {
		case targetID != "" && config.IsForbiddenAudioDeviceID(targetID):
			return MicProbeDiagnosis{
				Code:    "forbidden_device",
				Tone:    "err",
				Message: waveB2Label(lang, "mic_diag_forbidden"),
				Result:  res,
			}
		case errors.Is(err, mygoadapter.ErrDisallowedAudioDevice):
			msg := waveB2Label(lang, "mic_diag_unavailable")
			if targetID == "" {
				msg = v0715Label(lang, "mic_test_failed")
			}
			return MicProbeDiagnosis{
				Code:    "device_unavailable",
				Tone:    "err",
				Message: msg,
				Result:  res,
			}
		case isBluetoothProfileSwitchError(err):
			return MicProbeDiagnosis{
				Code:    "bluetooth_profile_switch",
				Tone:    "warn",
				Message: waveB2Label(lang, "mic_diag_bt_switch"),
				Result:  res,
			}
		case isMicPermissionError(err):
			return MicProbeDiagnosis{
				Code:    "permission_denied",
				Tone:    "err",
				Message: waveB2Label(lang, "mic_diag_perm_denied"),
				Result:  res,
			}
		default:
			msg := v0715Label(lang, "mic_test_failed")
			if targetID != "" {
				msg = waveB2Label(lang, "mic_diag_unavailable")
			}
			return MicProbeDiagnosis{
				Code:    "open_failed",
				Tone:    "err",
				Message: msg,
				Result:  res,
			}
		}
	}
	switch {
	case res.FrameCount == 0:
		return MicProbeDiagnosis{
			Code:    "zero_frames",
			Tone:    "warn",
			Message: waveB2Label(lang, "mic_diag_zero_frames"),
			Result:  res,
		}
	case res.Silent || res.PeakRMS <= 0:
		return MicProbeDiagnosis{
			Code:    "silent_or_muted",
			Tone:    "warn",
			Message: waveB2Label(lang, "mic_diag_silent_muted"),
			Result:  res,
		}
	case res.LowVolume:
		return MicProbeDiagnosis{
			Code:    "low_volume",
			Tone:    "warn",
			Message: v0715Label(lang, "mic_test_low_volume"),
			Result:  res,
		}
	default:
		return MicProbeDiagnosis{
			Code:    "ok",
			Tone:    "ok",
			Message: v0715Label(lang, "mic_test_ok"),
			Result:  res,
		}
	}
}

func runStrictMicProbeWithPause(
	ctx context.Context,
	targetID string,
	duration time.Duration,
	lang Language,
	onLevel func(rms float64),
	pauseFn func() (wasActive bool),
	probeFn func(ctx context.Context, strictDeviceID string, duration time.Duration, onLevel func(rms float64)) (mygoadapter.MicLocalProbeResult, error),
	restoreFn func(),
) (MicProbeDiagnosis, error) {
	trimmed := strings.TrimSpace(targetID)
	if trimmed != "" && config.IsForbiddenAudioDeviceID(trimmed) {
		return classifyMicProbeOutcome(lang, trimmed, mygoadapter.MicLocalProbeResult{}, mygoadapter.ErrDisallowedAudioDevice), mygoadapter.ErrDisallowedAudioDevice
	}
	wasActive := false
	if pauseFn != nil {
		wasActive = pauseFn()
	}
	if wasActive && restoreFn != nil {
		defer restoreFn()
	}
	if probeFn == nil {
		probeFn = func(pCtx context.Context, devID string, dur time.Duration, lvl func(float64)) (mygoadapter.MicLocalProbeResult, error) {
			return mygoadapter.ProbeMicrophoneLocal(pCtx, devID, dur, nil, lvl)
		}
	}
	// Strictly probe ONLY trimmed (no silent fallback to "" default mic when trimmed != "").
	res, err := probeFn(ctx, trimmed, duration, onLevel)
	return classifyMicProbeOutcome(lang, trimmed, res, err), err
}

// ProbeDeviceStrict probes strictly targetID with zero silent fallback to the OS default microphone
// when targetID != "". If a live capture session is active, it pauses the underlying hardware
// capturer before probing and restores it afterward only if the session is still active.
func (a *mygoMicAdapter) ProbeDeviceStrict(
	ctx context.Context,
	targetID string,
	duration time.Duration,
	lang Language,
	onLevel func(rms float64),
) (MicProbeDiagnosis, error) {
	if a == nil {
		return runStrictMicProbeWithPause(ctx, targetID, duration, lang, onLevel, nil, nil, nil)
	}
	a.probeMu.Lock()
	defer a.probeMu.Unlock()

	var (
		savedSession string
		savedGen     uint64
		savedEpoch   uint64
		probeFn      func(context.Context, string, time.Duration, func(float64)) (mygoadapter.MicLocalProbeResult, error)
	)
	a.mu.Lock()
	probeFn = a.probeLocalFn
	a.mu.Unlock()

	pauseFn := func() bool {
		a.mu.Lock()
		if a.closed || a.curSessionID == "" || a.capturer == nil {
			a.mu.Unlock()
			return false
		}
		savedSession = a.curSessionID
		savedGen = a.captureGen
		oldCap := a.capturer
		oldStop := a.capStopCh
		oldDone := a.capDoneCh
		a.capturer = nil
		a.activeDeviceID = ""
		a.activeIncludeSystemAudio = false
		a.openedWithFallback = false
		a.capStopCh = nil
		a.capFlushCh = nil
		a.capDoneCh = nil
		a.pausedForProbe = true
		a.mu.Unlock()

		savedEpoch = oldCap.Stats().ActiveEpoch
		if savedEpoch == 0 {
			a.mu.Lock()
			savedEpoch = a.curEpoch
			a.mu.Unlock()
		}
		if oldStop != nil {
			close(oldStop)
		}
		_ = oldCap.Close()
		if oldDone != nil {
			<-oldDone
		}
		return true
	}

	restoreFn := func() {
		a.mu.Lock()
		a.pausedForProbe = false
		stillActive := !a.closed && a.curSessionID == savedSession && a.captureGen == savedGen && a.capturer == nil
		if !stillActive {
			a.mu.Unlock()
			return
		}
		targetEpoch := savedEpoch
		if targetEpoch == 0 {
			targetEpoch = a.curEpoch
		}
		if err := a.ensureOpenedLocked(); err != nil {
			onErr := a.onError
			a.ensureRMSMeterLocked().Reset(0)
			a.ensureSeaBandsLocked().Reset(0)
			notifyFn := a.onRMSNotify
			a.mu.Unlock()
			if notifyFn != nil {
				notifyFn(0)
			}
			if onErr != nil {
				onErr(err)
			}
			return
		}
		capHandle := a.capturer
		a.mu.Unlock()
		if capHandle != nil && targetEpoch != 0 {
			if err := capHandle.Start(targetEpoch); err != nil {
				a.mu.Lock()
				onErr := a.onError
				a.ensureRMSMeterLocked().Reset(0)
				a.ensureSeaBandsLocked().Reset(0)
				notifyFn := a.onRMSNotify
				a.mu.Unlock()
				if notifyFn != nil {
					notifyFn(0)
				}
				if onErr != nil {
					onErr(err)
				}
			}
		}
		a.notifyAudioStateChange()
	}

	diag, err := runStrictMicProbeWithPause(ctx, targetID, duration, lang, onLevel, pauseFn, probeFn, restoreFn)
	return diag, err
}

func (a *DesktopApp) cancelVADPrestart(abortSpec bool) {
	if a == nil {
		return
	}
	a.vadPrestartGen.Add(1)
	a.vadPrestartActive.Store(false)
	a.vadPrestartMu.Lock()
	cancel := a.vadPrestartCancel
	a.vadPrestartCancel = nil
	a.vadPrestartMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if abortSpec && a.Core != nil {
		a.Core.AbortSpeculativeSTT()
	}
}

func (a *DesktopApp) beginVADCommitFence() context.CancelFunc {
	if a == nil {
		return nil
	}
	a.vadPrestartGen.Add(1)
	a.vadPrestartActive.Store(false)
	a.vadPrestartMu.Lock()
	cancel := a.vadPrestartCancel
	a.vadPrestartMu.Unlock()
	return cancel
}

func (a *DesktopApp) currentPTTCommitIdentity() (sessionID string, epoch uint64) {
	if a == nil || a.Core == nil {
		return "", 0
	}
	if lease := a.Core.PTTLeaseSnapshot(); lease.Active && strings.TrimSpace(lease.SessionID) != "" && lease.Epoch != 0 {
		return strings.TrimSpace(lease.SessionID), lease.Epoch
	}
	if pol, ok := a.Core.ActivePolicy(); ok {
		ep := pol.Epoch()
		if a.Epochs != nil {
			ep = a.Epochs.Current()
		}
		return strings.TrimSpace(pol.SessionID()), ep
	}
	return "", 0
}

func (a *DesktopApp) markExplicitPTTCommitFor(sessionID string, epoch uint64) {
	if a == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" || epoch == 0 {
		return
	}
	a.explicitPTTMu.Lock()
	a.explicitPTTCommitSessionID = sid
	a.explicitPTTCommitEpoch = epoch
	a.explicitPTTMu.Unlock()
	a.interruptPendingResumeForNewSpeech()
	a.capturePTTPointerIfMissing(sid, epoch)
}

func (a *DesktopApp) markExplicitPTTCommit() {
	sid, ep := a.currentPTTCommitIdentity()
	a.markExplicitPTTCommitFor(sid, ep)
}

func (a *DesktopApp) clearExplicitPTTCommit() {
	if a == nil {
		return
	}
	a.explicitPTTMu.Lock()
	a.explicitPTTCommitSessionID = ""
	a.explicitPTTCommitEpoch = 0
	a.explicitPTTMu.Unlock()
	a.clearPTTPointer()
}

func (a *DesktopApp) consumeExplicitPTTCommit(ep uint64) bool {
	if a == nil || ep == 0 {
		return false
	}
	curSID := ""
	if a.Core != nil {
		if pol, ok := a.Core.ActivePolicy(); ok {
			curSID = strings.TrimSpace(pol.SessionID())
		}
	}
	a.explicitPTTMu.Lock()
	sid := a.explicitPTTCommitSessionID
	storedEp := a.explicitPTTCommitEpoch
	a.explicitPTTCommitSessionID = ""
	a.explicitPTTCommitEpoch = 0
	a.explicitPTTMu.Unlock()
	return sid != "" && storedEp != 0 && storedEp == ep && curSID != "" && sid == curSID
}

func (a *DesktopApp) recordPTTOnset(src PTTSource, tok uint64) {
	if a == nil || tok == 0 {
		return
	}
	a.pttStateMu.Lock()
	if a.pttOnsetTokens == nil {
		a.pttOnsetTokens = make(map[PTTSource]uint64)
	}
	prev := a.pttOnsetTokens[src]
	a.pttOnsetTokens[src] = tok
	a.pttStateMu.Unlock()
	if prev != 0 && prev != tok && a.Core != nil {
		a.Core.DiscardEchoOnset(prev)
	}
}

func (a *DesktopApp) releasePTTOnset(src PTTSource) {
	if a == nil {
		return
	}
	var toDiscard []uint64
	a.pttStateMu.Lock()
	if src == PTTSourceAny || src == PTTSourceNone {
		for k, tok := range a.pttOnsetTokens {
			if tok != 0 {
				toDiscard = append(toDiscard, tok)
			}
			delete(a.pttOnsetTokens, k)
		}
	} else if tok := a.pttOnsetTokens[src]; tok != 0 {
		toDiscard = append(toDiscard, tok)
		delete(a.pttOnsetTokens, src)
	}
	a.pttStateMu.Unlock()
	if a.Core != nil {
		for _, tok := range toDiscard {
			a.Core.DiscardEchoOnset(tok)
		}
	}
}

func (a *DesktopApp) waitForOnsetUnlock(ctx context.Context) {
	if a == nil || a.Core == nil || !a.Core.IsOnsetLocked() {
		return
	}
	deadline := time.Now().Add(250 * time.Millisecond)
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for a.Core.IsOnsetLocked() && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *DesktopApp) postVoiceStoppedFeedback() {
	if a == nil || a.Dispatcher == nil {
		return
	}
	if a.LiveBar != nil {
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.LiveBar == nil {
				return
			}
			msg := v078For(a.LiveBar.Lang.Get()).VoiceStoppedByCommand
			if a.LiveBar.ExecTaskActive != nil {
				a.LiveBar.ExecTaskActive.Set(false)
			}
			if a.LiveBar.ExecTaskStage != nil {
				a.LiveBar.ExecTaskStage.Set("")
			}
			if a.LiveBar.Busy != nil {
				a.LiveBar.Busy.Set(false)
			}
			a.LiveBar.SetTranscript(msg)
		})
	}
	if a.QuickInput != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput == nil {
				return
			}
			msg := v078For(a.QuickInput.Lang.Get()).VoiceStoppedByCommand
			if a.QuickInput.Busy != nil {
				a.QuickInput.Busy.Set(false)
			}
			if a.QuickInput.StatusHint != nil {
				a.QuickInput.StatusHint.Set(msg)
			}
		})
	}
}

func (a *DesktopApp) handleTextOnlyVoiceFallback() {
	if a == nil {
		return
	}
	if a.Dispatcher != nil && a.QuickInput != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput == nil {
				return
			}
			v := v078For(a.QuickInput.Lang.Get())
			if a.QuickInput.ErrorText != nil {
				a.QuickInput.ErrorText.Set("")
			}
			if a.QuickInput.StatusHint != nil {
				a.QuickInput.StatusHint.Set(v.LocalVoiceFallbackHint)
			}
			if a.QuickInput.ActionHintLabel != nil {
				a.QuickInput.ActionHintLabel.Set(v.LocalVoiceFallbackBtn)
			}
		})
	}
	if fn, ok := a.onOpenLocalVoiceFallbackFunc.Load().(func()); ok && fn != nil {
		fn()
	}
}

func isASCIIAlnumRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
}

func mergeUserTranscriptChunk(prev, next string) string {
	p := strings.TrimSpace(prev)
	n := strings.TrimSpace(next)
	if p == "" {
		return n
	}
	if n == "" || n == p || strings.HasSuffix(p, n) {
		return p
	}
	if strings.HasPrefix(n, p) {
		return n
	}
	if strings.HasPrefix(p, n) {
		return p
	}
	pr := []rune(p)
	nr := []rune(n)
	maxOv := min(len(pr), len(nr))
	for k := maxOv; k >= 3; k-- {
		match := true
		for i := 0; i < k; i++ {
			if pr[len(pr)-k+i] != nr[i] {
				match = false
				break
			}
		}
		if match {
			return p + string(nr[k:])
		}
	}
	last := pr[len(pr)-1]
	first := nr[0]
	if unicode.IsSpace(last) || unicode.IsSpace(first) {
		return p + n
	}
	if last <= unicode.MaxASCII && first <= unicode.MaxASCII &&
		(isASCIIAlnumRune(last) || strings.ContainsRune(",.;:!?", last)) &&
		isASCIIAlnumRune(first) {
		return p + " " + n
	}
	return p + n
}

const defaultStreamPartSettleDelay = 480 * time.Millisecond

func (a *DesktopApp) streamPartSettleDelay() time.Duration {
	if a != nil && a.execVoiceSettleDelay > 0 {
		return a.execVoiceSettleDelay
	}
	return defaultStreamPartSettleDelay
}

func (a *DesktopApp) clearStreamingPartialAccumulator() {
	if a == nil {
		return
	}
	a.streamPartMu.Lock()
	a.streamPartGen++
	a.streamPartText = ""
	a.streamPartTurnID = ""
	prevTimer := a.streamPartTimer
	a.streamPartTimer = nil
	a.streamPartMu.Unlock()
	if prevTimer != nil {
		prevTimer.Stop()
	}
}

func (a *DesktopApp) clearMatchingStreamingPartial(ep uint64, turnID string) bool {
	if a == nil {
		return true
	}
	a.streamPartMu.Lock()
	if ep != 0 && a.streamPartEpoch != 0 && ep < a.streamPartEpoch {
		a.streamPartMu.Unlock()
		return false
	}
	var prevTimer *time.Timer
	if ep > a.streamPartEpoch || turnID == "" || a.streamPartTurnID == "" || turnID == a.streamPartTurnID {
		if ep > a.streamPartEpoch {
			a.streamPartEpoch = ep
		}
		a.streamPartGen++
		a.streamPartText = ""
		a.streamPartTurnID = ""
		prevTimer = a.streamPartTimer
		a.streamPartTimer = nil
	}
	a.streamPartMu.Unlock()
	if prevTimer != nil {
		prevTimer.Stop()
	}
	return true
}

func (a *DesktopApp) handleUserPartialTranscript(ep uint64, turnID, text string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return
	}
	var (
		prevTimer *time.Timer
		flushPrev string
		flushEp   uint64
		flushTurn string
		merged    string
		stopNow   bool
	)
	a.streamPartMu.Lock()
	if ep != 0 && a.streamPartEpoch != 0 && ep < a.streamPartEpoch {
		a.streamPartMu.Unlock()
		return
	}
	if ep > a.streamPartEpoch {
		prevTimer = a.streamPartTimer
		a.streamPartTimer = nil
		a.streamPartEpoch = ep
		a.streamPartTurnID = turnID
		a.streamPartText = ""
		a.streamPartGen++
	} else if turnID != "" && a.streamPartTurnID != "" && turnID != a.streamPartTurnID {
		flushPrev = strings.TrimSpace(a.streamPartText)
		flushEp = a.streamPartEpoch
		flushTurn = a.streamPartTurnID
		prevTimer = a.streamPartTimer
		a.streamPartTimer = nil
		a.streamPartTurnID = turnID
		a.streamPartText = ""
		a.streamPartGen++
	} else if a.streamPartTurnID == "" && turnID != "" {
		a.streamPartTurnID = turnID
	}
	merged = mergeUserTranscriptChunk(a.streamPartText, trimmed)
	a.streamPartText = merged
	stopNow, _ = speech.IsEmergencyStopUtterance(merged, true)
	if stopNow {
		if prevTimer == nil {
			prevTimer = a.streamPartTimer
		} else {
			a.streamPartTimer.Stop()
		}
		a.streamPartTimer = nil
		a.streamPartText = ""
		a.streamPartTurnID = ""
		a.streamPartGen++
	} else {
		if prevTimer == nil {
			prevTimer = a.streamPartTimer
		} else if a.streamPartTimer != nil {
			a.streamPartTimer.Stop()
		}
		a.streamPartGen++
		gen := a.streamPartGen
		curEp := a.streamPartEpoch
		curTurn := a.streamPartTurnID
		delay := a.streamPartSettleDelay()
		a.streamPartTimer = time.AfterFunc(delay, func() {
			a.settleStreamingPartialAsEOS(gen, curEp, curTurn)
		})
	}
	a.streamPartMu.Unlock()
	if prevTimer != nil {
		prevTimer.Stop()
	}
	if flushPrev != "" {
		a.handleUserTranscriptWithPhaseAndSettle(flushEp, flushTurn, flushPrev, false, true)
	}
	if !stopNow && a.isExecModeActive() && !a.isExecTaskActiveOrSubmitting() {
		if curSID := a.currentSessionIDForPointer(); curSID != "" && ep != 0 {
			a.capturePTTPointerIfMissing(curSID, ep)
		}
	}
	a.handleUserTranscriptWithPhaseAndSettle(ep, turnID, merged, true, false)
}

func (a *DesktopApp) settleStreamingPartialAsEOS(gen, ep uint64, turnID string) {
	if a == nil {
		return
	}
	a.streamPartMu.Lock()
	if gen != 0 && gen != a.streamPartGen {
		a.streamPartMu.Unlock()
		return
	}
	if ep != 0 && a.streamPartEpoch != 0 && ep < a.streamPartEpoch {
		a.streamPartMu.Unlock()
		return
	}
	if turnID != "" && a.streamPartTurnID != "" && turnID != a.streamPartTurnID {
		a.streamPartMu.Unlock()
		return
	}
	settled := strings.TrimSpace(a.streamPartText)
	settledEp := a.streamPartEpoch
	settledTurn := a.streamPartTurnID
	a.streamPartText = ""
	a.streamPartTurnID = ""
	a.streamPartGen++
	prevTimer := a.streamPartTimer
	a.streamPartTimer = nil
	a.streamPartMu.Unlock()
	if prevTimer != nil {
		prevTimer.Stop()
	}
	if settled == "" {
		return
	}
	a.handleUserTranscriptWithPhaseAndSettle(settledEp, settledTurn, settled, false, true)
}

func (a *DesktopApp) flushStreamingPartialOnTurnComplete(ep uint64, turnID string) {
	a.settleStreamingPartialAsEOS(0, ep, turnID)
}

func (a *DesktopApp) handleUserTranscript(ep uint64, turnID, text string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		a.setVoiceTranscribing(false)
		return
	}
	if !a.clearMatchingStreamingPartial(ep, turnID) {
		return
	}
	a.handleUserTranscriptWithPhaseAndSettle(ep, turnID, trimmed, false, false)
}

func (a *DesktopApp) handleUserTranscriptWithPhase(ep uint64, turnID, text string, isPartial bool) {
	a.handleUserTranscriptWithPhaseAndSettle(ep, turnID, text, isPartial, false)
}

func (a *DesktopApp) handleUserTranscriptWithPhaseAndSettle(ep uint64, turnID, text string, isPartial bool, settledFromStream bool) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		a.setVoiceTranscribing(false)
		return
	}
	analysis := speech.AnalyzeVoiceUtteranceStreaming(trimmed, isPartial)
	stopNow, deferUntilEOS := speech.IsEmergencyStopUtterance(trimmed, isPartial)
	clearTranscribing := !isPartial || stopNow
	// Only a non-stale transcript that ends the transcribing wait starts the wait for an answer.
	// Epoch guard, heard-text update, and transcribing reset happen atomically on the LiveBar UI thread
	// so a late transcript from a revoked epoch never corrupts a newer turn (Kimi P2-1).
	waited := new(bool)
	if a.Dispatcher != nil && a.LiveBar != nil {
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.LiveBar == nil {
				return
			}
			if ep < a.LiveBar.Epoch.Peek() {
				return
			}
			wasTranscribing := a.LiveBar.VoiceTranscribing != nil && a.LiveBar.VoiceTranscribing.Peek()
			wasAwaiting := a.LiveBar.AwaitingReply != nil && a.LiveBar.AwaitingReply.Peek()
			*waited = wasTranscribing || wasAwaiting
			a.LiveBar.SetHeard(turnID, trimmed)
			if clearTranscribing && a.LiveBar.VoiceTranscribing != nil && a.LiveBar.VoiceTranscribing.Get() {
				a.LiveBar.VoiceTranscribing.Set(false)
			}
		})
	}
	if clearTranscribing && a.QuickInput != nil && a.Dispatcher != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput != nil && a.QuickInput.VoiceTranscribing != nil && a.QuickInput.VoiceTranscribing.Get() {
				a.QuickInput.VoiceTranscribing.Set(false)
			}
		})
	}
	// Streaming partial disambiguation: bare ambiguous stops ("取消"/"stop") wait until EOS or
	// urgent phrasing ("停一下"/"stop now") so task continuations like "取消订阅" never false-abort.
	if isPartial && deferUntilEOS {
		return
	}
	// Feature 1: Wait-free standalone stop command ("停"/"停止"/"stop") runs FIRST
	// so users can stop speech or execution immediately (<15ms).
	if stopNow || (!isPartial && (analysis.IsStandaloneStop || isVoiceEmergencyStopCommand(trimmed))) {
		a.clearExplicitPTTCommit()
		a.cancelTransientV0102State()
		if a.Core != nil {
			a.Core.EvaluateUserUtterance(trimmed, true, tutor.MomentBothSpeaking)
		}
		if a.isExecTaskActiveOrSubmitting() || a.hasPendingRealtimeVoiceExec() || a.hasBrokerClient() {
			a.cancelPendingRealtimeVoiceExec()
			a.clearLastSubmittedDraftAndUI()
			a.clearPendingClarification()
			a.propagateEmergencyStop("voice_stop_command")
			a.cancelControlledExecTaskByVoice()
			if a.Core != nil {
				a.Core.InterruptReply(control.StopSourceNewPTT, "voice_stop_command")
			}
			a.turnBusy.Store(false)
			a.resetLiveBarOrb()
			a.postVoiceStoppedFeedback()
			a.triggerTrayRefresh()
			return
		}
		return
	}
	// Streaming partials that are not immediate stops trigger Tier-1 (+ gated Tier-2) speculative
	// prefill instead of dispatching a final execution task.
	if isPartial {
		a.triggerSpeculativePrefill(trimmed)
		return
	}
	// Short backchannel ("嗯"/"好的"/"ok") ducks and resumes without killing active reply or task.
	if analysis.IsShortBackchannel && (a.turnBusy.Load() || a.isExecTaskActiveOrSubmitting()) {
		if a.Core != nil {
			a.Core.EvaluateUserUtterance(trimmed, true, tutor.MomentBothSpeaking)
		}
		return
	}
	if ep == 0 || a.Epochs == nil || a.Epochs.IsValid(ep) {
		a.interruptPendingResumeForNewSpeech()
	}
	// Mid-flight revision ("不对，改成..." / "wait, click...") cancels the active job and submits
	// the merged revised goal preserving completed steps; only shows queued notice on submit success.
	if analysis.HasRevisionCue && (a.turnBusy.Load() || a.isExecTaskActiveOrSubmitting()) {
		if a.Core != nil {
			a.Core.EvaluateUserUtterance(trimmed, true, tutor.MomentBothSpeaking)
		}
		if a.isExecTaskActiveOrSubmitting() && a.isExecModeActive() {
			a.execTaskMu.Lock()
			prevGoal := strings.TrimSpace(a.execTaskLastPrompt)
			prevSummaries := slices.Clone(a.execTaskStepSummaries)
			prevJobID := a.execTaskJobID
			a.execTaskMu.Unlock()
			revised := strings.TrimSpace(analysis.RevisedInstruction)
			if revised == "" {
				revised = trimmed
			}
			mergedGoal := speech.MergeRevisedGoal(prevGoal, revised, prevSummaries)
			a.clearPTTPointer()
			go a.reviseControlledExecTask(mergedGoal, prevJobID, prevSummaries)
		}
		return
	}
	if a.isExecModeActive() && a.isExecTaskActiveOrSubmitting() && !a.hasPendingClarify() && isReadOnlyScreenQuestion(trimmed) {
		go a.runParallelScreenQA(a.sessionScopedContext(), trimmed)
		return
	}
	if !a.isExecModeActive() {
		a.clearPTTPointer()
		heard := ""
		if ep == 0 || a.Epochs == nil || a.Epochs.IsValid(ep) {
			heard = trimmed
		}
		a.awaitVoiceReplyWithText(waited, heard)
		return
	}
	if resolved, handledLocal, hint := a.resolveFollowUpOrBadgePrompt(trimmed); handledLocal {
		a.clearPTTPointer()
		a.cancelVoiceReplyWait()
		if a.Dispatcher != nil && a.LiveBar != nil {
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.LiveBar != nil && a.LiveBar.AwaitingReply != nil && a.LiveBar.AwaitingReply.Get() {
					a.LiveBar.AwaitingReply.Set(false)
				}
			})
		}
		if hint != "" && a.Dispatcher != nil && a.QuickInput != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
					a.QuickInput.StatusHint.Set(hint)
				}
			})
		}
		return
	} else {
		trimmed = resolved
	}
	isStandalone := a.Core != nil && a.Core.IsStandaloneSTTSession()
	isBatchFinal := a.Core != nil && a.Core.IsBatchFinalUserTranscriptSession()
	if settledFromStream {
		if a.isExecTaskActiveOrSubmitting() || isStandalone || isBatchFinal {
			return
		}
		if curSID := a.currentSessionIDForPointer(); curSID != "" && ep != 0 {
			a.capturePTTPointerIfMissing(curSID, ep)
		}
		a.dispatchRealtimeVoicePrompt(trimmed, ep, a.currentExecVoiceCancelGen(), 0)
		return
	}
	if isStandalone || isBatchFinal {
		dispatchFinal := func(fEp uint64, _ string, fText string, sttGen, enqueuedCancelGen uint64) {
			if sttGen != 0 && !a.isCurrentSTTCoalesceGen(sttGen) {
				return
			}
			if enqueuedCancelGen != 0 && a.currentExecVoiceCancelGen() != enqueuedCancelGen {
				return
			}
			if fEp != 0 && a.Epochs != nil && !a.Epochs.IsValid(fEp) {
				a.clearPTTPointer()
				return
			}
			pttPtr := a.consumePTTPointer(fEp)
			if a.isExecTaskActiveOrSubmitting() {
				if a.Logger != nil {
					a.Logger.Debug("ignoring final voice transcript while controlled execution task is active", "epoch", fEp)
				}
				return
			}
			if blocked, hint := a.peekClarifyInterrogativeGuard(fText); blocked {
				a.postWindowLockHint(hint)
				return
			}
			voiceCancelGen := enqueuedCancelGen
			if voiceCancelGen == 0 {
				voiceCancelGen = a.currentExecVoiceCancelGen()
			}
			if isStandalone {
				if !a.turnBusy.CompareAndSwap(false, true) {
					if a.Logger != nil {
						a.Logger.Debug("ignoring standalone STT transcript while turn is busy", "epoch", fEp)
					}
					return
				}
			} else {
				if _, active := a.Core.ActivePolicy(); active {
					a.Core.InterruptReply(control.StopSourceNewPTT, "controlled_exec_voice_routing")
				}
				a.turnBusy.Store(true)
			}
			var (
				prompt   string
				resumeID string
			)
			if a.hasPendingClarify() {
				if rid := a.peekResumableExecTaskID(); rid != "" {
					a.clearPendingClarification()
					resumeID = rid
					prompt = fText
				} else {
					prompt, _ = a.consumeClarifyResumePrompt(fText)
				}
			} else {
				a.clearPendingClarification()
				a.setResumableExecTaskID("")
				prompt = fText
			}
			a.clearLastSubmittedDraftAndUI()
			takenCircle := a.takePendingCircleAsk()
			var redInkPtr *domain.RedInkAnnotation
			if takenCircle != nil {
				cp := takenCircle.Annotation.Clone()
				redInkPtr = &cp
			}
			promptTok := a.showPreExecutionThinkingVisual(prompt)
			a.showPreExecutionLiveBarThinking()
			a.triggerTrayRefresh()
			go func(promptText, rid string, cancelGen uint64, thinkTok uint64, ptr *domain.Point, taken *PendingCircleAsk, redInk *domain.RedInkAnnotation) {
				guard := func() bool {
					return a.isExecModeActive() && a.currentExecVoiceCancelGen() == cancelGen
				}
				a.speakVoiceAckCueAsync(cancelGen)
				var err error
				if rid != "" {
					_, err = a.resumeControlledExecTask(context.Background(), rid, promptText, guard, "")
				} else {
					_, err = a.submitControlledExecTaskWithGuardPointerAndRedInk(context.Background(), promptText, guard, ptr, redInk)
				}
				if err != nil {
					if taken != nil && isPendingCircleAskFresh(taken, time.Now()) && (errors.Is(err, errExecTaskBusy) || errors.Is(err, ErrThirdPartyAIConsentRequired) || errors.Is(err, errExecNoLauncher) || errors.Is(err, errExecShareDisabled)) {
						a.setPendingCircleAsk(taken)
					}
					if !errors.Is(err, errExecTaskBusy) && !errors.Is(err, context.Canceled) && !errors.Is(err, ErrThirdPartyAIConsentRequired) {
						a.turnBusy.Store(false)
						a.resetLiveBarOrb()
						a.clearPreExecutionThinkingVisualIfToken(thinkTok)
						a.clearPreExecutionLiveBarThinking()
						appLog := a.Logger
						a.triggerTrayRefresh()
						if appLog != nil {
							appLog.Warn("controlled execution task from final voice transcript rejected", "epoch", fEp, "err", err)
						}
						return
					}
					if errors.Is(err, context.Canceled) {
						a.turnBusy.Store(false)
						a.resetLiveBarOrb()
						a.clearPreExecutionThinkingVisualIfToken(thinkTok)
						a.clearPreExecutionLiveBarThinking()
						a.triggerTrayRefresh()
						return
					}
					if a.Logger != nil {
						a.Logger.Warn("controlled execution task from final voice transcript rejected", "epoch", fEp, "err", err)
					}
				}
			}(prompt, resumeID, voiceCancelGen, promptTok, pttPtr, takenCircle, redInkPtr)
		}
		explicitPTT := a.consumeExplicitPTTCommit(ep)
		if curSID := a.currentSessionIDForPointer(); curSID != "" && ep != 0 {
			a.capturePTTPointerIfMissing(curSID, ep)
		}
		if isStandalone && a.shouldUseLocalSTTCoalescer() && !explicitPTT {
			a.queueCoalescedLocalSTTTranscript(ep, turnID, trimmed, dispatchFinal)
			return
		}
		dispatchFinal(ep, turnID, trimmed, 0, a.currentExecVoiceCancelGen())
		return
	}
	if curSID := a.currentSessionIDForPointer(); curSID != "" && ep != 0 {
		a.capturePTTPointerIfMissing(curSID, ep)
	}
	a.queueRealtimeVoiceExecTranscript(ep, turnID, trimmed)
}

func (a *DesktopApp) currentActiveMicEpoch() uint64 {
	if a == nil || a.Core == nil {
		return 0
	}
	lease := a.Core.PTTLeaseSnapshot()
	if !lease.Active {
		return 0
	}
	return lease.Epoch
}

func (a *DesktopApp) playEarcon(kind EarconKind) {
	if a == nil || a.player == nil || a.Core == nil {
		return
	}
	_ = PlayEarcon(a.player, kind, a.Core.Config().UI.EffectiveEarconsEnabled())
}

// hasTTSThirdPartyConsent always returns true under v0.11.0 zero-nag consent (ADR-0007):
// configuring a standalone TTS endpoint constitutes user consent.
func hasTTSThirdPartyConsent(_ config.Config) bool {
	return true
}

func pcm16LEToSoftFloat32(pcm []byte, gain float32) []float32 {
	n := len(pcm) / 2
	if n <= 0 {
		return nil
	}
	const maxSamples = media.DefaultPlaybackSampleRate * 5
	if n > maxSamples {
		n = maxSamples
	}
	out := make([]float32, n)
	for i := 0; i < n; i++ {
		s := int16(binary.LittleEndian.Uint16(pcm[i*2 : i*2+2]))
		v := (float32(s) / 32768.0) * gain
		if v > 1.0 {
			v = 1.0
		} else if v < -1.0 {
			v = -1.0
		}
		out[i] = v
	}
	return out
}

// speakVoiceAckCueAsync synthesizes and plays a brief confirmation phrase asynchronously when
// cfg.UI.VoiceAckCue is explicitly opted in (default false). Strictly non-blocking: never delays
// task dispatch, never prompts for consent, and plays softly via the non-interrupting cue channel.
func (a *DesktopApp) speakVoiceAckCueAsync(expectedCancelGen uint64) {
	if a == nil || a.Core == nil || a.player == nil {
		return
	}
	cfg := a.Core.Config()
	if !cfg.UI.VoiceAckCue || !hasTTSThirdPartyConsent(cfg) {
		return
	}
	phrase := v092Label(a.currentLangSnapshot(), "voice_ack_spoken_phrase")
	if strings.TrimSpace(phrase) == "" {
		return
	}
	startEp := uint64(0)
	if a.Epochs != nil {
		startEp = a.Epochs.Current()
	}
	if expectedCancelGen == 0 {
		expectedCancelGen = a.currentExecVoiceCancelGen()
	}
	go func(text string, ep uint64, cancelGen uint64) {
		tts, err := a.Core.NewConfiguredTTSClient()
		if err != nil || tts == nil {
			return
		}
		defer tts.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		pcm, err := tts.SynthesizePCM24k(ctx, text)
		if err != nil || len(pcm) == 0 || a.player == nil {
			return
		}
		// Re-check epoch, cancellation, active task state, mic recording, and main playback after TTS returns.
		if !a.Core.Config().UI.VoiceAckCue {
			return
		}
		if a.Epochs != nil && a.Epochs.Current() != ep {
			return
		}
		if cancelGen != 0 && a.currentExecVoiceCancelGen() != cancelGen {
			return
		}
		if !a.isExecModeActive() || (!a.isExecTaskActiveOrSubmitting() && !a.turnBusy.Load()) {
			return
		}
		if a.Core.PTTLeaseSnapshot().Active || a.player.Playing() {
			return
		}
		samples := pcm16LEToSoftFloat32(pcm, voiceAckCueGain)
		if len(samples) == 0 {
			return
		}
		_ = a.player.PlayCueFloat32(samples, media.DefaultPlaybackSampleRate)
	}(phrase, startEp, expectedCancelGen)
}

func (a *DesktopApp) cancelQuickInputPTT() {
	if a == nil {
		return
	}
	a.silenceVAD.Reset()
	a.clearExplicitPTTCommit()
	a.cancelVADPrestart(true)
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
	if a.Core != nil {
		// Strictly abort ONLY QuickInput-owned mic leases; never kill LiveBar / GlobalToggle / HandsFree!
		a.Core.AbortMicIfOwnedBy(PTTSourceQuickInput)
	}
}

func (a *DesktopApp) handleCancelUnifiedMic() {
	if a == nil {
		return
	}
	a.silenceVAD.Reset()
	a.clearExplicitPTTCommit()
	a.cancelVADPrestart(true)
	a.cancelPendingRealtimeVoiceExec()
	a.pttStateMu.Lock()
	a.quickInputPTTSeq++
	a.quickInputOpening = false
	a.quickInputToken = 0
	qiCancel := a.quickInputAutoCancel
	a.quickInputAutoCancel = nil
	a.togglePTTSeq++
	a.toggleOpening = false
	a.toggleToken = 0
	tgCancel := a.toggleAutoCancel
	a.toggleAutoCancel = nil
	a.pttStateMu.Unlock()
	a.setVoiceConnecting(PTTSourceAny, false)
	a.setVoiceTranscribing(false)
	if qiCancel != nil {
		qiCancel()
	}
	if tgCancel != nil {
		tgCancel()
	}
	if a.Core != nil {
		a.Core.AbortMicIfOwnedBy(PTTSourceQuickInput)
		a.Core.AbortMicIfOwnedBy(PTTSourceGlobalToggle)
	}
}

func (a *DesktopApp) execVADPrestartIfCurrent(expectedGen uint64, ctx context.Context, wantEp uint64, pcm []byte, capGen uint64) bool {
	if a == nil || a.micAdapter == nil || a.Core == nil || len(pcm) == 0 || capGen == 0 {
		return false
	}
	if a.vadPrestartGen.Load() != expectedGen || !a.vadPrestartActive.Load() || ctx == nil || ctx.Err() != nil {
		return false
	}
	curLease := a.Core.PTTLeaseSnapshot()
	if !curLease.Active || (wantEp != 0 && curLease.Epoch != wantEp) {
		return false
	}
	if a.micAdapter.CurrentCaptureGen() != capGen {
		return false
	}
	if a.vadPrestartGen.Load() != expectedGen || !a.vadPrestartActive.Load() || ctx.Err() != nil {
		return false
	}
	return a.Core.PrestartSpeculativeSTT(ctx, pcm)
}

func (a *DesktopApp) handleRawMicRMS(ep uint64, rms float64) {
	if a == nil || a.Core == nil || !a.silenceVAD.IsActive() {
		return
	}
	lease := a.Core.PTTLeaseSnapshot()
	if !lease.Active || (ep != 0 && lease.Epoch != ep) {
		return
	}
	latchedLiveBar := lease.Source == PTTSourceLiveBar && a.isLiveBarLatched()
	if lease.Source != PTTSourceQuickInput && lease.Source != PTTSourceGlobalToggle && !latchedLiveBar {
		return
	}
	if !a.Core.ShouldClientAutoEndpoint() {
		return
	}
	switch a.silenceVAD.Observe(rms, time.Now()) {
	case EndpointActionPrestart:
		gen := a.vadPrestartGen.Add(1)
		a.vadPrestartActive.Store(true)
		preCtx, preCancel := context.WithTimeout(context.Background(), vadPrestartTimeout)
		a.vadPrestartMu.Lock()
		prevCancel := a.vadPrestartCancel
		a.vadPrestartCancel = preCancel
		a.vadPrestartMu.Unlock()
		if prevCancel != nil {
			prevCancel()
		}
		expectedEp := lease.Epoch
		go func(expectedGen uint64, ctx context.Context, wantEp uint64) {
			if a.micAdapter == nil || a.Core == nil {
				return
			}
			if a.vadPrestartGen.Load() != expectedGen || !a.vadPrestartActive.Load() || ctx.Err() != nil {
				return
			}
			pcm, capGen := a.micAdapter.SnapshotPCM16()
			a.execVADPrestartIfCurrent(expectedGen, ctx, wantEp, pcm, capGen)
		}(gen, preCtx, expectedEp)
	case EndpointActionNone:
		if rms >= SilenceVADSilenceRMS && a.vadPrestartActive.Load() {
			a.cancelVADPrestart(true)
		}
	case EndpointActionCommit:
		preCancel := a.beginVADCommitFence()
		a.pttStateMu.Lock()
		var tok uint64
		src := lease.Source
		if src == PTTSourceQuickInput && a.quickInputToken != 0 && a.quickInputToken == lease.Token {
			tok = a.quickInputToken
			a.quickInputToken = 0
		} else if src == PTTSourceGlobalToggle && a.toggleToken != 0 && a.toggleToken == lease.Token {
			tok = a.toggleToken
			a.toggleToken = 0
		} else if src == PTTSourceLiveBar && a.liveBarLatched && a.liveBarToken != 0 && a.liveBarToken == lease.Token {
			tok = a.liveBarToken
			a.liveBarToken = 0
			a.liveBarLatched = false
		}
		a.pttStateMu.Unlock()
		if tok != 0 {
			a.capturePTTPointerIfMissing(a.currentPTTCommitIdentity())
			a.setVoiceTranscribing(true)
			go func(s PTTSource, t uint64, pc context.CancelFunc) {
				if pc != nil {
					defer pc()
				}
				_, submitted, err := a.Core.CommitPTT(context.Background(), s, t)
				if !submitted || err != nil {
					a.clearExplicitPTTCommit()
					a.setVoiceTranscribing(false)
				}
			}(src, tok, preCancel)
		} else if preCancel != nil {
			preCancel()
		}
	case EndpointActionIdleTimeout:
		a.clearExplicitPTTCommit()
		a.cancelVADPrestart(true)
		if lease.Source == PTTSourceLiveBar {
			a.handleLiveBarAbortPTT()
			if a.Dispatcher != nil && a.LiveBar != nil {
				a.Dispatcher.Post(WindowRoleLiveBar, func() {
					if a.LiveBar == nil {
						return
					}
					if a.LiveBar.VoiceConnecting != nil {
						a.pttStateMu.Lock()
						wantConn := a.liveBarOpening || a.toggleOpening
						a.pttStateMu.Unlock()
						a.LiveBar.VoiceConnecting.Set(wantConn)
					}
					if a.LiveBar.Listening != nil {
						a.LiveBar.Listening.Set(false)
					}
					if a.LiveBar.MicRMS != nil {
						a.LiveBar.MicRMS.Set(0)
					}
				})
			}
			return
		}
		a.handleCancelUnifiedMic()
		if a.Dispatcher != nil && a.QuickInput != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.QuickInput == nil {
					return
				}
				if a.QuickInput.Listening != nil {
					a.QuickInput.Listening.Set(false)
				}
				if a.QuickInput.MicRMS != nil {
					a.QuickInput.MicRMS.Set(0)
				}
			})
		}
	}
}

// setVoiceConnecting projects LiveBar/QuickInput VoiceConnecting strictly from the
// authoritative opening flags under pttStateMu so stale/superseded PTT goroutines
// and non-fatal issues can never clobber a newer open gesture's connecting indicator.
func (a *DesktopApp) setVoiceConnecting(src PTTSource, _ bool) {
	if a == nil || a.Dispatcher == nil {
		return
	}
	if src == PTTSourceAny || src == PTTSourceLiveBar || src == PTTSourceGlobalToggle {
		if a.LiveBar != nil {
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				a.pttStateMu.Lock()
				want := a.liveBarOpening || a.toggleOpening
				a.pttStateMu.Unlock()
				if a.LiveBar != nil && a.LiveBar.VoiceConnecting != nil && a.LiveBar.VoiceConnecting.Get() != want {
					a.LiveBar.VoiceConnecting.Set(want)
				}
			})
		}
	}
	if src == PTTSourceAny || src == PTTSourceQuickInput || src == PTTSourceGlobalToggle {
		if a.QuickInput != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				a.pttStateMu.Lock()
				want := a.quickInputOpening || a.toggleOpening
				a.pttStateMu.Unlock()
				if a.QuickInput != nil && a.QuickInput.VoiceConnecting != nil && a.QuickInput.VoiceConnecting.Get() != want {
					a.QuickInput.VoiceConnecting.Set(want)
				}
			})
		}
	}
}

const voiceReplyWaitLimit = 30 * time.Second

// openMicPermissionSettings routes user clicks on Microphone "Authorize / System Settings":
//   - On Windows, Windows has no runtime microphone prompt (permissionflow.Request is a check-only no-op),
//     so always open ms-settings:privacy-microphone directly via OpenM1PermissionSettings(Microphone).
//   - On macOS and other platforms, request the native prompt first when NotDetermined, otherwise open System Settings.
func openMicPermissionSettings(
	goos string,
	checkFn func() (mygoadapter.PermissionStatus, error),
	reqFn func(context.Context) error,
	openM1Fn func() error,
) (requestedPrompt bool, err error) {
	if goos == "windows" {
		if openM1Fn == nil {
			return false, nil
		}
		return false, openM1Fn()
	}
	var cur mygoadapter.PermissionStatus
	if checkFn != nil {
		cur, _ = checkFn()
	}
	if cur == mygoadapter.PermissionNotDetermined && reqFn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return true, reqFn(ctx)
	}
	if openM1Fn == nil {
		return false, nil
	}
	return false, openM1Fn()
}

func (a *DesktopApp) ensureSlowConnDetector() *telemetry.SlowConnectionDetector {
	a.slowConnMu.Lock()
	defer a.slowConnMu.Unlock()
	if a.slowConn == nil {
		a.slowConn = telemetry.DefaultSlowConnectionDetector()
	}
	return a.slowConn
}

func (a *DesktopApp) setLiveBarSlowConnUI(slow bool) {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil {
		return
	}
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar != nil && a.LiveBar.SlowConnection != nil && a.LiveBar.SlowConnection.Get() != slow {
			a.LiveBar.SlowConnection.Set(slow)
		}
	})
}

func (a *DesktopApp) beginSlowConnRequest() {
	if a == nil {
		return
	}
	now := time.Now()
	a.slowConnMu.Lock()
	if a.slowConn == nil {
		a.slowConn = telemetry.DefaultSlowConnectionDetector()
	}
	det := a.slowConn
	det.BeginRequest(now)
	slow := det.IsSlow()
	threshold := det.Config().InFlightThreshold
	gen := a.slowConnGen.Add(1)
	a.slowConnActive.Store(true)
	if a.slowConnTimer != nil {
		a.slowConnTimer.Stop()
	}
	a.slowConnTimer = time.AfterFunc(threshold, func() {
		a.slowConnMu.Lock()
		if a.slowConnGen.Load() != gen || !a.slowConnActive.Load() {
			a.slowConnMu.Unlock()
			return
		}
		inFlightSlow := det.IsInFlightSlow(time.Now())
		a.slowConnMu.Unlock()
		if inFlightSlow {
			a.setLiveBarSlowConnUI(true)
		}
	})
	a.slowConnMu.Unlock()
	a.setLiveBarSlowConnUI(slow)
}

func (a *DesktopApp) markSlowConnFirstResponse() {
	if a == nil || !a.slowConnActive.Swap(false) {
		return
	}
	a.slowConnMu.Lock()
	a.slowConnGen.Add(1)
	if a.slowConnTimer != nil {
		a.slowConnTimer.Stop()
		a.slowConnTimer = nil
	}
	det := a.slowConn
	if det != nil {
		_, _ = det.EndRequest(time.Now())
	}
	a.slowConnMu.Unlock()
	a.setLiveBarSlowConnUI(false)
}

func (a *DesktopApp) cancelSlowConnRequest() {
	if a == nil || !a.slowConnActive.Swap(false) {
		return
	}
	a.slowConnMu.Lock()
	a.slowConnGen.Add(1)
	if a.slowConnTimer != nil {
		a.slowConnTimer.Stop()
		a.slowConnTimer = nil
	}
	det := a.slowConn
	if det != nil {
		det.CancelRequest()
	}
	a.slowConnMu.Unlock()
	a.setLiveBarSlowConnUI(false)
}

func (a *DesktopApp) cancelVoiceReplyWait() {
	if a == nil {
		return
	}
	a.cancelSlowConnRequest()
	a.voiceReplyWaitGen.Add(1)
	a.voiceReplyWaitMu.Lock()
	if a.voiceReplyWaitTimer != nil {
		a.voiceReplyWaitTimer.Stop()
		a.voiceReplyWaitTimer = nil
	}
	a.voiceReplyLastText = ""
	a.voiceReplyWaitMu.Unlock()
}

// awaitVoiceReply keeps the bar in its thinking state between "heard you" and the first sign of an
// answer. Every reply, error and reset path ends it through setVoiceTranscribing(false) or
// resetLiveBarOrb; the time limit only covers a model that never answers.
// waited is written and read on the LiveBar UI thread.
func (a *DesktopApp) awaitVoiceReply(waited *bool) {
	a.awaitVoiceReplyWithText(waited, "")
}

func (a *DesktopApp) awaitVoiceReplyWithText(waited *bool, userText string) {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil {
		return
	}
	a.beginSlowConnRequest()
	gen := a.voiceReplyWaitGen.Add(1)
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar == nil || a.voiceReplyWaitGen.Load() != gen {
			return
		}
		if *waited && !a.turnBusy.Load() {
			a.LiveBar.AwaitingReply.Set(true)
		}
	})
	a.voiceReplyWaitMu.Lock()
	if a.voiceReplyWaitGen.Load() != gen {
		a.voiceReplyWaitMu.Unlock()
		return
	}
	a.voiceReplyLastText = strings.TrimSpace(userText)
	waitLimit := a.voiceReplyWaitTimeout
	if waitLimit <= 0 {
		waitLimit = voiceReplyWaitLimit
	}
	if a.voiceReplyWaitTimer != nil {
		a.voiceReplyWaitTimer.Stop()
	}
	a.voiceReplyWaitTimer = time.AfterFunc(waitLimit, func() {
		if a.voiceReplyWaitGen.Load() != gen {
			return
		}
		a.voiceReplyWaitMu.Lock()
		if a.voiceReplyWaitGen.Load() != gen {
			a.voiceReplyWaitMu.Unlock()
			return
		}
		lastText := strings.TrimSpace(a.voiceReplyLastText)
		a.voiceReplyLastText = ""
		a.voiceReplyWaitTimer = nil
		a.voiceReplyWaitMu.Unlock()

		a.cancelSlowConnRequest()
		if a.Dispatcher == nil {
			return
		}
		if a.LiveBar != nil {
			a.Dispatcher.Post(WindowRoleLiveBar, func() {
				if a.LiveBar == nil || a.voiceReplyWaitGen.Load() != gen {
					return
				}
				if a.LiveBar.AwaitingReply != nil {
					a.LiveBar.AwaitingReply.Set(false)
				}
				if lastText != "" {
					lang := a.currentLangSnapshot()
					if a.LiveBar.Lang != nil {
						lang = a.LiveBar.Lang.Get()
					}
					a.LiveBar.SetTranscript(v092Label(lang, "voice_reply_timeout_draft_restored"))
				}
			})
		}
		if lastText != "" && a.QuickInput != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.QuickInput == nil || a.voiceReplyWaitGen.Load() != gen {
					return
				}
				if a.QuickInput.Draft != nil && strings.TrimSpace(a.QuickInput.Draft.Get()) == "" {
					a.QuickInput.Draft.Set(lastText)
				}
				if a.QuickInput.StatusHint != nil {
					lang := a.currentLangSnapshot()
					if a.QuickInput.Lang != nil {
						lang = a.QuickInput.Lang.Get()
					}
					a.QuickInput.StatusHint.Set(v092Label(lang, "voice_reply_timeout_draft_restored"))
				}
			})
		}
	})
	a.voiceReplyWaitMu.Unlock()
}

func (a *DesktopApp) setVoiceTranscribing(transcribing bool) {
	if a == nil || a.Dispatcher == nil {
		return
	}
	a.cancelVoiceReplyWait()
	if a.LiveBar != nil {
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			if a.LiveBar != nil && a.LiveBar.VoiceTranscribing != nil && a.LiveBar.VoiceTranscribing.Get() != transcribing {
				a.LiveBar.VoiceTranscribing.Set(transcribing)
			}
			if a.LiveBar != nil && a.LiveBar.AwaitingReply != nil {
				a.LiveBar.AwaitingReply.Set(false)
			}
		})
	}
	if a.QuickInput != nil {
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			if a.QuickInput != nil && a.QuickInput.VoiceTranscribing != nil && a.QuickInput.VoiceTranscribing.Get() != transcribing {
				a.QuickInput.VoiceTranscribing.Set(transcribing)
			}
		})
	}
}

func (a *DesktopApp) isLiveBarLatched() bool {
	if a == nil {
		return false
	}
	a.pttStateMu.Lock()
	v := a.liveBarLatched
	a.pttStateMu.Unlock()
	return v
}

func (a *DesktopApp) handleLiveBarLatchPTT() {
	if a == nil {
		return
	}
	a.pttStateMu.Lock()
	opening := a.liveBarOpening
	tok := a.liveBarToken
	if !opening && tok == 0 {
		a.pttStateMu.Unlock()
		return
	}
	a.liveBarLatched = true
	a.pttStateMu.Unlock()
	if tok != 0 && a.Core != nil {
		a.Core.ArmPTTWatchdog(PTTSourceLiveBar, tok)
		a.silenceVAD.Start(time.Now())
	}
}

func (a *DesktopApp) handleLiveBarTogglePTT(lb *LiveBarState, listening bool) {
	if a == nil || a.Core == nil {
		return
	}
	postClearListeningIfInactive := func(seq uint64) {
		if a.Dispatcher == nil || lb == nil || lb.Listening == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleLiveBar, func() {
			a.pttStateMu.Lock()
			superseded := a.liveBarPTTSeq != seq || a.liveBarOpening || a.liveBarToken != 0
			wantConn := a.liveBarOpening || a.toggleOpening
			a.pttStateMu.Unlock()
			if superseded || a.Core.PTTLeaseSnapshot().Active {
				return
			}
			if lb.VoiceConnecting != nil {
				lb.VoiceConnecting.Set(wantConn)
			}
			lb.Listening.Set(false)
		})
	}
	if listening {
		// Audit P1-4 & Codex P1-2: Open microphone hardware off the UI main thread with atomic
		// pttStateMu ownership so fast release/abort while opening NEVER leaks an open recording.
		autoCtx, autoCancel := context.WithCancel(context.Background())
		a.pttStateMu.Lock()
		prevAutoCancel := a.liveBarAutoCancel
		a.liveBarPTTSeq++
		mySeq := a.liveBarPTTSeq
		a.liveBarOpening = true
		a.liveBarLatched = false
		a.liveBarAutoCancel = autoCancel
		a.pttStateMu.Unlock()
		if prevAutoCancel != nil {
			prevAutoCancel()
		}
		a.setVoiceTranscribing(false)
		a.setVoiceConnecting(PTTSourceLiveBar, true)

		go func(seq uint64, ctx context.Context, cancel context.CancelFunc) {
			defer cancel()
			clearAutoCancel := func() {
				if a.liveBarPTTSeq == seq {
					a.liveBarOpening = false
					a.liveBarLatched = false
					a.liveBarAutoCancel = nil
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
					if errors.Is(err, tutor.ErrAudioInputNotSupported) {
						a.handleTextOnlyVoiceFallback()
					} else if !errors.Is(err, context.Canceled) && a.Logger != nil {
						a.Logger.Warn("auto-start live session from LiveBar PTT failed", "err", err)
					}
					a.pttStateMu.Lock()
					clearAutoCancel()
					a.pttStateMu.Unlock()
					a.setVoiceConnecting(PTTSourceLiveBar, false)
					postClearListeningIfInactive(seq)
					return
				}
				a.triggerTrayRefresh()
				a.pttStateMu.Lock()
				canceled := a.liveBarPTTSeq != seq || !a.liveBarOpening || ctx.Err() != nil
				if canceled {
					clearAutoCancel()
				}
				a.pttStateMu.Unlock()
				if canceled {
					a.setVoiceConnecting(PTTSourceLiveBar, false)
					return
				}
				lease := a.Core.PTTLeaseSnapshot()
				if a.Core.Config().Audio.HandsFreeEnabled || (lease.Active && lease.Source == PTTSourceHandsFree) {
					a.pttStateMu.Lock()
					clearAutoCancel()
					a.pttStateMu.Unlock()
					a.setVoiceConnecting(PTTSourceLiveBar, false)
					// Leave lb.Listening reflecting the active Hands-Free lease instead of clearing it.
					return
				}
			}

			tok, err := a.Core.BeginPTT(PTTSourceLiveBar)
			a.pttStateMu.Lock()
			if err != nil {
				clearAutoCancel()
				a.pttStateMu.Unlock()
				if errors.Is(err, tutor.ErrAudioInputNotSupported) {
					a.handleTextOnlyVoiceFallback()
				}
				a.setVoiceConnecting(PTTSourceLiveBar, false)
				postClearListeningIfInactive(seq)
				return
			}
			if a.liveBarPTTSeq != seq || !a.liveBarOpening || ctx.Err() != nil {
				// User released or aborted before hardware finished opening: abort cleanly!
				clearAutoCancel()
				a.pttStateMu.Unlock()
				a.setVoiceConnecting(PTTSourceLiveBar, false)
				a.Core.AbortPTT(PTTSourceLiveBar, tok, false)
				return
			}
			latched := a.liveBarLatched
			a.liveBarOpening = false
			a.liveBarAutoCancel = nil
			a.liveBarToken = tok
			a.pttStateMu.Unlock()
			a.capturePTTPointer()
			a.setVoiceConnecting(PTTSourceLiveBar, false)
			if latched {
				a.Core.ArmPTTWatchdog(PTTSourceLiveBar, tok)
				a.silenceVAD.Start(time.Now())
			}
		}(mySeq, autoCtx, autoCancel)
		return
	}

	a.pttStateMu.Lock()
	a.liveBarPTTSeq++
	a.liveBarOpening = false
	a.liveBarLatched = false
	lbAutoCancel := a.liveBarAutoCancel
	a.liveBarAutoCancel = nil
	lbTok := a.liveBarToken
	a.liveBarToken = 0
	var gTok uint64
	var toggleAutoCancel context.CancelFunc
	if lbTok == 0 {
		// Audit P1-3: If Global Toggle is opening or active, clicking LiveBar PTT stops it cleanly.
		if a.toggleOpening {
			a.togglePTTSeq++
			a.toggleOpening = false
			toggleAutoCancel = a.toggleAutoCancel
			a.toggleAutoCancel = nil
		}
		gTok = a.toggleToken
		a.toggleToken = 0
	}
	a.pttStateMu.Unlock()
	a.setVoiceConnecting(PTTSourceAny, false)
	if lbAutoCancel != nil {
		lbAutoCancel()
	}
	if toggleAutoCancel != nil {
		toggleAutoCancel()
	}

	if lbTok != 0 {
		preCancel := a.beginVADCommitFence()
		a.capturePTTPointerIfMissing(a.currentPTTCommitIdentity())
		a.markExplicitPTTCommit()
		a.setVoiceTranscribing(true)
		go func(t uint64, pc context.CancelFunc) {
			if pc != nil {
				defer pc()
			}
			_, submitted, err := a.Core.CommitPTT(context.Background(), PTTSourceLiveBar, t)
			if !submitted || err != nil {
				a.clearExplicitPTTCommit()
				a.setVoiceTranscribing(false)
			}
		}(lbTok, preCancel)
		return
	}
	if gTok != 0 {
		preCancel := a.beginVADCommitFence()
		a.capturePTTPointerIfMissing(a.currentPTTCommitIdentity())
		a.markExplicitPTTCommit()
		a.setVoiceTranscribing(true)
		go func(t uint64, pc context.CancelFunc) {
			if pc != nil {
				defer pc()
			}
			_, submitted, err := a.Core.CommitPTT(context.Background(), PTTSourceGlobalToggle, t)
			if !submitted || err != nil {
				a.clearExplicitPTTCommit()
				a.setVoiceTranscribing(false)
			}
		}(gTok, preCancel)
	}
}

func (a *DesktopApp) handleLiveBarAbortPTT() {
	if a == nil {
		return
	}
	a.pttStateMu.Lock()
	a.liveBarPTTSeq++
	a.liveBarOpening = false
	a.liveBarLatched = false
	a.liveBarToken = 0
	autoCancel := a.liveBarAutoCancel
	a.liveBarAutoCancel = nil
	a.pttStateMu.Unlock()
	a.setVoiceConnecting(PTTSourceLiveBar, false)
	a.clearExplicitPTTCommit()
	a.cancelVADPrestart(true)
	a.setVoiceTranscribing(false)
	if autoCancel != nil {
		autoCancel()
	}
	if a.Core != nil {
		// Strictly abort ONLY LiveBar-owned mic leases; never cancel PTTSourceGlobalToggle / QuickInput / HandsFree (Shard B P1-4).
		a.Core.AbortMicIfOwnedBy(PTTSourceLiveBar)
	}
	a.releasePTTOnset(PTTSourceLiveBar)
}

func (a *DesktopApp) handleQuickInputToggleMic() {
	if a == nil || a.Core == nil {
		return
	}
	a.cancelIslandDoneTimer()
	lease := a.Core.PTTLeaseSnapshot()
	a.pttStateMu.Lock()
	if a.quickInputOpening {
		a.quickInputPTTSeq++
		a.quickInputOpening = false
		autoCancel := a.quickInputAutoCancel
		a.quickInputAutoCancel = nil
		a.pttStateMu.Unlock()
		a.setVoiceConnecting(PTTSourceQuickInput, false)
		if autoCancel != nil {
			autoCancel()
		}
		return
	}
	curTok := a.quickInputToken
	if lease.Active {
		if lease.Source == PTTSourceQuickInput && curTok != 0 && lease.Token == curTok {
			a.quickInputToken = 0
			a.pttStateMu.Unlock()
			preCancel := a.beginVADCommitFence()
			a.capturePTTPointerIfMissing(a.currentPTTCommitIdentity())
			a.markExplicitPTTCommit()
			a.setVoiceTranscribing(true)
			go func(t uint64, pc context.CancelFunc) {
				if pc != nil {
					defer pc()
				}
				_, submitted, err := a.Core.CommitPTT(context.Background(), PTTSourceQuickInput, t)
				if !submitted || err != nil {
					a.clearExplicitPTTCommit()
					a.setVoiceTranscribing(false)
				}
			}(curTok, preCancel)
			return
		}
		a.pttStateMu.Unlock()
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.QuickInput != nil && a.QuickInput.StatusHint != nil {
					a.QuickInput.StatusHint.Set(v071Label(a.QuickInput.Lang.Get(), "status_mic_busy_other"))
				}
			})
		}
		return
	}
	if curTok != 0 {
		// Lease already ended elsewhere; clear stale token without committing another owner.
		a.quickInputToken = 0
	}
	autoCtx, autoCancel := context.WithCancel(context.Background())
	prevAutoCancel := a.quickInputAutoCancel
	a.quickInputPTTSeq++
	mySeq := a.quickInputPTTSeq
	a.quickInputOpening = true
	a.quickInputAutoCancel = autoCancel
	a.pttStateMu.Unlock()
	if prevAutoCancel != nil {
		prevAutoCancel()
	}
	a.setVoiceTranscribing(false)
	a.setVoiceConnecting(PTTSourceQuickInput, true)

	postQIError := func(seq uint64, err error) {
		if errors.Is(err, context.Canceled) || a.Dispatcher == nil {
			return
		}
		a.Dispatcher.Post(WindowRoleQuickInput, func() {
			a.pttStateMu.Lock()
			stale := a.quickInputPTTSeq != seq
			a.pttStateMu.Unlock()
			if stale {
				return
			}
			if a.QuickInput != nil && a.QuickInput.ErrorText != nil {
				iss := control.ClassifyError(err)
				a.QuickInput.ErrorText.Set(iss.Title(string(a.QuickInput.Lang.Get())))
			}
		})
	}

	go func(seq uint64, ctx context.Context, cancel context.CancelFunc) {
		defer cancel()
		clearAutoCancel := func() {
			if a.quickInputPTTSeq == seq {
				a.quickInputOpening = false
				a.quickInputAutoCancel = nil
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
				if errors.Is(err, tutor.ErrAudioInputNotSupported) {
					a.handleTextOnlyVoiceFallback()
					a.pttStateMu.Lock()
					clearAutoCancel()
					a.pttStateMu.Unlock()
					a.setVoiceConnecting(PTTSourceQuickInput, false)
					return
				}
				if !errors.Is(err, context.Canceled) && a.Logger != nil {
					a.Logger.Warn("auto-start live session from QuickInput PTT failed", "err", err)
				}
				a.pttStateMu.Lock()
				clearAutoCancel()
				a.pttStateMu.Unlock()
				a.setVoiceConnecting(PTTSourceQuickInput, false)
				postQIError(seq, err)
				return
			}
			a.triggerTrayRefresh()
			a.pttStateMu.Lock()
			canceled := a.quickInputPTTSeq != seq || !a.quickInputOpening || !a.islandHandoff.IsActive() || ctx.Err() != nil
			if canceled {
				clearAutoCancel()
			}
			a.pttStateMu.Unlock()
			if canceled {
				a.setVoiceConnecting(PTTSourceQuickInput, false)
				return
			}
			lease := a.Core.PTTLeaseSnapshot()
			if a.Core.Config().Audio.HandsFreeEnabled || (lease.Active && lease.Source == PTTSourceHandsFree) {
				a.pttStateMu.Lock()
				clearAutoCancel()
				a.pttStateMu.Unlock()
				a.setVoiceConnecting(PTTSourceQuickInput, false)
				return
			}
		}

		tok, err := a.Core.BeginPTT(PTTSourceQuickInput)
		a.pttStateMu.Lock()
		if err != nil {
			clearAutoCancel()
			a.pttStateMu.Unlock()
			a.setVoiceConnecting(PTTSourceQuickInput, false)
			if errors.Is(err, tutor.ErrAudioInputNotSupported) {
				a.handleTextOnlyVoiceFallback()
				return
			}
			postQIError(seq, err)
			return
		}
		if a.quickInputPTTSeq != seq || !a.quickInputOpening || !a.islandHandoff.IsActive() || ctx.Err() != nil {
			clearAutoCancel()
			a.pttStateMu.Unlock()
			a.setVoiceConnecting(PTTSourceQuickInput, false)
			a.Core.AbortPTT(PTTSourceQuickInput, tok, false)
			return
		}
		a.quickInputOpening = false
		a.quickInputAutoCancel = nil
		a.quickInputToken = tok
		a.pttStateMu.Unlock()
		a.capturePTTPointer()
		a.setVoiceConnecting(PTTSourceQuickInput, false)
	}(mySeq, autoCtx, autoCancel)
}

func (a *DesktopApp) handleLocalMute() {
	if a == nil || a.Core == nil {
		return
	}
	a.pttStateMu.Lock()
	wasOpeningHF := a.handsFreeOpening
	a.handsFreeSeq++
	a.handsFreeOpening = false
	a.pttStateMu.Unlock()

	lease := a.Core.PTTLeaseSnapshot()
	pol, hasPol := a.Core.ActivePolicy()
	liveActive := hasPol && a.Core.ActiveSandboxID() == ""
	cfg := a.Core.Config()
	wasHandsFree := wasOpeningHF ||
		(lease.Active && lease.Source == PTTSourceHandsFree) ||
		(liveActive && pol.HandsFreeAllowed() && cfg.Audio.HandsFreeEnabled)
	if wasHandsFree {
		a.handsFreeMutedByLocalCmd.Store(true)
	} else if lease.Active {
		a.handsFreeMutedByLocalCmd.Store(false)
	}
	a.Core.AbortPTT(PTTSourceAny, 0, false)
}

func (a *DesktopApp) handleLocalUnmute() {
	if a == nil || a.Core == nil {
		return
	}
	if a.Core.PTTLeaseSnapshot().Active {
		return
	}
	pol, hasPol := a.Core.ActivePolicy()
	liveActive := hasPol && a.Core.ActiveSandboxID() == ""
	cfg := a.Core.Config()
	hfWanted := a.handsFreeMutedByLocalCmd.Load() ||
		(liveActive && pol.HandsFreeAllowed() && cfg.Audio.HandsFreeEnabled)
	if hfWanted && liveActive && pol.HandsFreeAllowed() {
		a.pttStateMu.Lock()
		if a.handsFreeOpening {
			a.pttStateMu.Unlock()
			return
		}
		a.handsFreeSeq++
		seq := a.handsFreeSeq
		a.handsFreeOpening = true
		a.pttStateMu.Unlock()
		go a.startHandsFreeCapture(seq)
		return
	}
	a.handsFreeMutedByLocalCmd.Store(false)
	if a.QuickInput != nil && a.QuickInput.OnToggleMic != nil {
		a.QuickInput.OnToggleMic()
	}
}

func (a *DesktopApp) startHandsFreeCapture(seq uint64) bool {
	if a == nil || a.Core == nil {
		return false
	}
	clearOpening := func() {
		a.pttStateMu.Lock()
		if a.handsFreeSeq == seq {
			a.handsFreeOpening = false
		}
		a.pttStateMu.Unlock()
	}
	a.pttStateMu.Lock()
	cancelled := !a.handsFreeOpening || a.handsFreeSeq != seq
	a.pttStateMu.Unlock()
	if cancelled {
		return false
	}
	// Lease-first atomic start so a lease conflict never aborts another source's active mic.
	if err := a.Core.StartHandsFreeAtomic(); err != nil {
		clearOpening()
		if a.Dispatcher != nil {
			a.Dispatcher.Post(WindowRoleQuickInput, func() {
				if a.QuickInput != nil && a.QuickInput.ErrorText != nil {
					iss := control.ClassifyError(err)
					a.QuickInput.ErrorText.Set(iss.Title(string(a.QuickInput.Lang.Get())))
				}
			})
		}
		return false
	}
	a.pttStateMu.Lock()
	cancelledAfter := !a.handsFreeOpening || a.handsFreeSeq != seq
	if a.handsFreeSeq == seq {
		a.handsFreeOpening = false
	}
	a.pttStateMu.Unlock()
	if cancelledAfter {
		a.Core.AbortMicIfOwnedBy(PTTSourceHandsFree)
		return false
	}
	a.handsFreeMutedByLocalCmd.Store(false)
	return true
}

func emptyVoiceHintLabel(lang Language) string {
	switch lang {
	case LangZH:
		return "未听清有效语音，请重试"
	case LangZHTW:
		return "未聽清有效語音，請重試"
	case LangJA:
		return "音声を聞き取れませんでした。もう一度お試しください"
	case LangDE:
		return "Keine Sprache erkannt — bitte erneut versuchen"
	case LangKO:
		return "음성이 인식되지 않았습니다. 다시 시도해 주세요"
	case LangES:
		return "No se detectó voz — inténtalo de nuevo"
	case LangFR:
		return "Aucune voix détectée — veuillez réessayer"
	default:
		return "No speech detected — please try again"
	}
}

func resolveAudioBadgeMode(cfgEnabled, listening bool, stats mygoadapter.MicStats) string {
	if buildflags.IsStoreBuild() || !cfgEnabled || !listening {
		return AudioBadgeModeNone
	}
	if stats.SysDegraded {
		return AudioBadgeModeSysDegraded
	}
	if stats.SysOnly {
		return AudioBadgeModeSysOnly
	}
	if stats.SysActive {
		return AudioBadgeModeMicSys
	}
	return AudioBadgeModeNone
}

func (a *DesktopApp) syncLiveBarAudioBadgeFromCurrent() {
	if a == nil {
		return
	}
	listening := false
	if a.micAdapter != nil {
		listening = a.micAdapter.Stats().ActiveEpoch != 0
	} else {
		listening = a.currentActiveMicEpoch() != 0
	}
	a.postLiveBarAudioBadge(listening)
}

func (a *DesktopApp) postLiveBarAudioBadge(listening bool) {
	if a == nil || a.Dispatcher == nil || a.LiveBar == nil || a.LiveBar.AudioBadgeMode == nil {
		return
	}
	mode := AudioBadgeModeNone
	if !buildflags.IsStoreBuild() && listening && a.Core != nil && a.micAdapter != nil {
		cfgEnabled := a.Core.Config().Audio.EffectiveSystemAudioEnabled()
		mode = resolveAudioBadgeMode(cfgEnabled, listening, a.micAdapter.Stats())
	}
	a.Dispatcher.Post(WindowRoleLiveBar, func() {
		if a.LiveBar != nil && a.LiveBar.AudioBadgeMode != nil && a.LiveBar.AudioBadgeMode.Get() != mode {
			a.LiveBar.AudioBadgeMode.Set(mode)
		}
	})
}

func (a *DesktopApp) handleSystemAudioNotice(err error) {
	if a == nil || err == nil {
		return
	}
	if a.Logger != nil {
		a.Logger.Warn("system audio loopback unavailable; degraded to mic-only", "err", err)
	}
	msg := v092Label(a.currentLangSnapshot(), "system_audio_degraded")
	if a.Dispatcher == nil {
		return
	}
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
		a.syncLiveBarAudioBadgeFromCurrent()
	}
}

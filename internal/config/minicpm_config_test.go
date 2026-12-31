package config

import (
	"errors"
	"testing"
	"time"

	"github.com/web-casa/divemakeup/internal/domain"
)

func TestMiniCPMConfigValidationEndpointPolicyAndSecrets(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Provider.Active = ProviderMiniCPM
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default MiniCPM config must validate: %v", err)
	}
	if got := cfg.Provider.ActiveModel(); got != DefaultMiniCPMModel {
		t.Fatalf("ActiveModel()=%q want %q", got, DefaultMiniCPMModel)
	}
	if got := cfg.Provider.ActiveSecretKey(); got != SecretKeyMiniCPMAPIKey {
		t.Fatalf("ActiveSecretKey()=%q want %q", got, SecretKeyMiniCPMAPIKey)
	}
	if ep, err := ResolveVerifiedEndpoint(cfg.Provider); err != nil || ep != DefaultMiniCPMEndpoint {
		t.Fatalf("ResolveVerifiedEndpoint=(%q, %v) want (%q, nil)", ep, err, DefaultMiniCPMEndpoint)
	}
	if !IsKeylessMiniCPMEndpoint(DefaultMiniCPMEndpoint, false) {
		t.Fatal("default loopback MiniCPM endpoint must be keyless")
	}
	if !IsKeylessMiniCPMEndpoint("ws://127.0.0.1:19095/backend", false) {
		t.Fatal("direct /backend loopback endpoint must be keyless")
	}
	if IsKeylessMiniCPMEndpoint("wss://platform.modelbest.cn/v1/realtime", false) {
		t.Fatal("remote wss:// MiniCPM endpoint must NOT be keyless")
	}

	// Remote plaintext ws:// rejected by default.
	bad := cfg.Clone()
	bad.Provider.MiniCPMEndpoint = "ws://192.168.1.20:8066/v1/realtime"
	if err := bad.Validate(); !errors.Is(err, ErrDisallowedEndpoint) {
		t.Fatalf("expected LAN ws:// rejected without AllowLANPlaintextHTTP, got %v", err)
	}
	// LAN ws:// allowed strictly when AllowLANPlaintextHTTP is true and port is explicit.
	bad.Privacy.AllowLANPlaintextHTTP = true
	if err := bad.Validate(); err != nil {
		t.Fatalf("expected LAN ws:// allowed with AllowLANPlaintextHTTP, got %v", err)
	}
	if !IsKeylessMiniCPMEndpoint(bad.Provider.MiniCPMEndpoint, true) {
		t.Fatal("expected explicit-port RFC1918 LAN ws:// to be keyless when AllowLANPlaintextHTTP=true")
	}

	// Public ws:// rejected even when AllowLANPlaintextHTTP=true.
	pubWS := bad.Clone()
	pubWS.Provider.MiniCPMEndpoint = "ws://example.com:8066/v1/realtime"
	if err := pubWS.Validate(); !errors.Is(err, ErrDisallowedEndpoint) {
		t.Fatalf("expected public ws:// rejected even with AllowLANPlaintextHTTP, got %v", err)
	}

	// Userinfo & fragments rejected.
	for _, raw := range []string{
		"ws://user:pass@127.0.0.1:8066/v1/realtime",
		"wss://platform.modelbest.cn/v1/realtime#frag",
		"http://127.0.0.1:8066/v1/realtime",
	} {
		if _, err := VerifyMiniCPMWSEndpoint(raw); !errors.Is(err, ErrDisallowedEndpoint) {
			t.Fatalf("expected %q rejected, got %v", raw, err)
		}
	}

	// Provider CLI slot aliases.
	for _, alias := range []string{"minicpm", "cpm"} {
		sk, pid, err := ResolveProviderSecretSlot(alias)
		if err != nil || sk != SecretKeyMiniCPMAPIKey || pid != ProviderMiniCPM {
			t.Fatalf("ResolveProviderSecretSlot(%q) = (%q, %q, %v)", alias, sk, pid, err)
		}
	}

	// Model catalog entry.
	entry, ok := LookupModelCapability(DefaultMiniCPMModel)
	if !ok || entry.Provider != ProviderMiniCPM || entry.AudioInOut != CapSupported || entry.ScreenVision != CapSupported || entry.FunctionCalling != CapSupported {
		t.Fatalf("unexpected model catalog entry: ok=%v %+v", ok, entry)
	}

	// SessionPolicy reauth detection when endpoint changes.
	cfg.Share = ShareConfig{
		DefaultShareMode:     domain.SharePinnedDisplay,
		AuthorizedDisplayIDs: []string{"disp-1"},
	}
	pol1, err := BuildSessionPolicy(SessionPolicyInput{
		Config:          cfg,
		SessionID:       "s1",
		Epoch:           1,
		PinnedDisplayID: "disp-1",
		CreatedAt:       time.Now(),
	})
	if err != nil {
		t.Fatalf("BuildSessionPolicy pol1: %v", err)
	}
	if !pol1.MiniCPMAPIKeyOptional() {
		t.Fatal("expected pol1.MiniCPMAPIKeyOptional() == true for loopback")
	}

	cfg2 := cfg.Clone()
	cfg2.Provider.MiniCPMEndpoint = "ws://127.0.0.1:19095/backend"
	pol2, err := BuildSessionPolicy(SessionPolicyInput{
		Config:          cfg2,
		SessionID:       "s1",
		Epoch:           1,
		PinnedDisplayID: "disp-1",
		CreatedAt:       time.Now(),
	})
	if err != nil {
		t.Fatalf("BuildSessionPolicy pol2: %v", err)
	}
	if need, _ := pol1.RequiresReauthorization(pol2); !need {
		t.Fatal("expected changing MiniCPMEndpoint to require reauthorization")
	}
	if pol1.PolicyHash() == pol2.PolicyHash() {
		t.Fatal("expected PolicyHash to differ when MiniCPMEndpoint changes")
	}
}

func TestMiniCPMSessionIdentity(t *testing.T) {
	for _, tc := range []struct {
		message  string
		mismatch bool
	}{
		{`{"type":"session.created"}`, false},
		{`{"model":"minicpm-o-5.5"}`, false},
		{`{"model":"MiniCPM-o-4.5"}`, true},
		{`{"session":{"model_id":"MiniCPM-o-4.5"}}`, true},
		{`{"model":"MiniCPM-o-5.5","payload":{"model":"MiniCPM-o-4.5"}}`, true},
	} {
		err := VerifyMiniCPMSessionModel("MiniCPM-o-5.5", []byte(tc.message))
		if tc.mismatch && !errors.Is(err, ErrMiniCPMModelMismatch) || !tc.mismatch && err != nil {
			t.Errorf("model check for %s: %v", tc.message, err)
		}
	}
}

package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/yurika0211/luckyagent-runtime/config"
)

func TestVoiceProviderPolicy(t *testing.T) {
	// Do not inherit the test host's provider settings. Supply models and a voice
	// so that missing metadata cannot mask a destination-policy regression.
	for _, suffix := range []string{"ASR_BASE", "TTS_BASE", "ASR_KEY", "TTS_KEY", "PREVIEW"} {
		t.Setenv("LUCKYAGENT_VOICE_"+suffix, "")
	}
	t.Setenv("LUCKYAGENT_VOICE_ASR_MODEL", "recognizer")
	t.Setenv("LUCKYAGENT_VOICE_TTS_MODEL", "synthesizer")
	t.Setenv("LUCKYAGENT_VOICE_TTS_VOICE", "test")

	const localASR = "http://127.0.0.1:8001/v1"
	const localTTS = "http://[::1]:8002/v1"
	reject := func(t *testing.T, cfg *config.Config) {
		t.Helper()
		if p, ok := voiceSpeechConfig(cfg); ok || p != (speechService{}) {
			t.Fatal("unapproved or incomplete destination returned a usable speech service")
		}
	}

	t.Run("local ASR alone cannot activate default TTS", func(t *testing.T) {
		t.Setenv("LUCKYAGENT_VOICE_ASR_BASE", localASR)
		reject(t, config.DefaultConfig())
	})
	t.Run("local TTS alone cannot activate default ASR", func(t *testing.T) {
		t.Setenv("LUCKYAGENT_VOICE_TTS_BASE", localTTS)
		reject(t, config.DefaultConfig())
	})
	t.Run("each external base requires separate opt in", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Multimodal.APIBase, cfg.TTS.APIBase = "https://asr.invalid/v1", "https://tts.invalid/v1"
		cfg.Multimodal.APIKey, cfg.TTS.APIKey = "old-asr", "old-tts"
		t.Setenv("LUCKYAGENT_VOICE_ASR_BASE", localASR)
		t.Setenv("LUCKYAGENT_VOICE_TTS_BASE", "  ")
		t.Setenv("LUCKYAGENT_VOICE_TTS_KEY", "tts-only")
		reject(t, cfg)
		t.Setenv("LUCKYAGENT_VOICE_TTS_BASE", "https://tts.invalid/custom/v1/")
		t.Setenv("LUCKYAGENT_VOICE_ASR_BASE", "")
		reject(t, cfg)
		t.Setenv("LUCKYAGENT_VOICE_ASR_BASE", "https://asr.invalid/v1")
		p, ok := voiceSpeechConfig(cfg)
		if !ok || p.asr.base != "https://asr.invalid/v1" || p.tts.base != "https://tts.invalid/custom/v1" ||
			p.asr.key != "" || p.tts.key != "tts-only" {
			t.Fatal("explicit destinations or provider-specific credentials were not respected")
		}
	})
	t.Run("only loopback config can retain matching keys", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Multimodal.APIBase, cfg.TTS.APIBase = "https://localhost/asr", localTTS
		cfg.Multimodal.APIKey, cfg.TTS.APIKey = "asr-config", "tts-config"
		p, ok := voiceSpeechConfig(cfg)
		if !ok || p.asr.key != "asr-config" || p.tts.key != "tts-config" {
			t.Fatal("local configuration was not preserved")
		}
		t.Setenv("LUCKYAGENT_VOICE_ASR_BASE", localASR)
		t.Setenv("LUCKYAGENT_VOICE_TTS_BASE", localTTS)
		p, ok = voiceSpeechConfig(cfg)
		if !ok || p.asr.key != "" || p.tts.key != "" {
			t.Fatal("a base override inherited credentials")
		}
		for _, base := range []string{"http://tts.invalid", "https://user@tts.invalid", "https://tts.invalid?", "https://tts.invalid#"} {
			t.Setenv("LUCKYAGENT_VOICE_TTS_BASE", base)
			reject(t, cfg)
		}
	})
}

// Exercise the actual admission path without upgrading a socket or posting audio.
func TestVoiceProviderPolicyAdmission(t *testing.T) {
	f := newVoiceFixture(t, nil)
	t.Setenv("LUCKYAGENT_VOICE_TTS_BASE", "")
	r := httptest.NewRequest(http.MethodGet, "/api/v1/voice", nil)
	w := httptest.NewRecorder()
	f.server.handleVoice(w, r)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != "voice disabled or unconfigured\n" {
		t.Fatalf("missing TTS configuration must fail before upgrade, got HTTP %d", w.Code)
	}
	if f.asr.Load() != 0 || f.tts.Load() != 0 || f.chat.Load() != 0 {
		t.Fatal("voice admission contacted an upstream service")
	}
}

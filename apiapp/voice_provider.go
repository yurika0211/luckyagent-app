package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/yurika0211/luckyagent-runtime/config"
)

// Compatible with local Whisper servers and HTTP speech providers. No implicit
// fallback to chat credentials, outbound redirects, SDK logging or disk spool.
type speechEndpoint struct {
	base, key, model string
	explicitBase     bool
}

type speechService struct {
	asr, tts speechEndpoint
	voice    string
	preview  bool
}

func (s *Server) callSpeech() (speechService, bool) {
	if os.Getenv("LUCKYAGENT_VOICE") != "1" || s.agent == nil || s.agent.Config() == nil {
		return speechService{}, false
	}
	return voiceSpeechConfig(s.agent.Config().Get())
}

func voiceSpeechConfig(cfg *config.Config) (speechService, bool) {
	if cfg == nil {
		return speechService{}, false
	}
	a, t := cfg.Multimodal, cfg.TTS
	option := func(key, fallback string) string {
		if v := strings.TrimSpace(os.Getenv("LUCKYAGENT_VOICE_" + key)); v != "" {
			return v
		}
		return strings.TrimSpace(fallback)
	}
	endpoint := func(prefix, base, key, model string) speechEndpoint {
		override := option(prefix+"_BASE", "")
		if override != "" {
			// A voice-specific destination must supply its own credentials.
			base, key = override, ""
		}
		return speechEndpoint{
			base:         strings.TrimRight(strings.TrimSpace(base), "/"),
			key:          option(prefix+"_KEY", key),
			model:        option(prefix+"_MODEL", model),
			explicitBase: override != "",
		}
	}
	p := speechService{
		asr:     endpoint("ASR", a.APIBase, a.APIKey, a.TranscriptionModel),
		tts:     endpoint("TTS", t.APIBase, t.APIKey, t.Model),
		voice:   option("TTS_VOICE", t.Voice),
		preview: option("PREVIEW", "") == "1",
	}
	if !p.asr.valid() || !p.tts.valid() || p.voice == "" {
		return speechService{}, false
	}
	return p, true
}

func (e speechEndpoint) valid() bool {
	u, err := url.Parse(e.base)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(e.base, "?#") || e.model == "" {
		return false
	}
	// Runtime defaults can include public providers. Only inherit loopback URLs,
	// without DNS lookups. Both external destinations require independent opt-in.
	if u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback() {
		return u.Scheme == "https" || u.Scheme == "http"
	}
	return e.explicitBase && u.Scheme == "https"
}

var voiceHTTP = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
var errSpeech = errors.New("invalid speech response")

func (e speechEndpoint) post(ctx context.Context, path, kind string, body io.Reader) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, "POST", e.base+path, body)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", kind)
	if e.key != "" {
		r.Header.Set("Authorization", "Bearer "+e.key)
	}
	resp, err := voiceHTTP.Do(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, errSpeech
	}
	return resp, nil
}

func (p speechService) transcribe(ctx context.Context, pcm []byte) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var b bytes.Buffer
	form := multipart.NewWriter(&b)
	form.WriteField("model", p.asr.model)
	form.WriteField("response_format", "json")
	part, err := form.CreateFormFile("file", "utterance.wav")
	if err != nil {
		return "", err
	}
	// WAV, signed mono PCM16 at 16 kHz.
	header := []byte("RIFF....WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00data....")
	binary.LittleEndian.PutUint32(header[4:], uint32(36+len(pcm)))
	binary.LittleEndian.PutUint32(header[40:], uint32(len(pcm)))
	part.Write(header)
	part.Write(pcm)
	form.Close()
	resp, err := p.asr.post(ctx, "/audio/transcriptions", form.FormDataContentType(), &b)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var result struct{ Text string }
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32769))
	if err != nil || len(data) > 32768 || json.Unmarshal(data, &result) != nil || len(result.Text) > 8000 {
		return "", errSpeech
	}
	return strings.TrimSpace(result.Text), nil
}

func (p speechService) speak(ctx context.Context, text string, emit func([]byte) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if len([]rune(text)) > 4096 {
		return errSpeech
	}
	data, _ := json.Marshal(map[string]string{"model": p.tts.model, "voice": p.voice, "input": text, "response_format": "pcm"})
	resp, err := p.tts.post(ctx, "/audio/speech", "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	kind, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	switch kind {
	case "audio/pcm", "audio/raw", "application/octet-stream":
	default:
		return errSpeech
	}
	// Pace even providers that return the entire utterance in one HTTP write.
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for i := 0; ; i++ {
		frame := make([]byte, 960)
		n, err := io.ReadFull(resp.Body, frame)
		if i > 0 && err == io.EOF {
			return nil
		}
		if err != nil && err != io.ErrUnexpectedEOF || n%2 != 0 || (i == 0 && bytes.HasPrefix(frame, []byte("RIFF"))) {
			return errSpeech
		}
		if i != 0 {
			select {
			case <-tick.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := emit(frame[:n]); err != nil {
			return err
		}
		if n < 960 {
			return nil
		}
	}
}

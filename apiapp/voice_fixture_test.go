package server

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	appboot "github.com/yurika0211/luckyagent-app/bootstrap"
	"github.com/yurika0211/luckyagent-runtime/config"
)

// The only fakes sit on the upstream side of the normal HTTP providers.
// Return true from the optional hook to replace one of their responses.
type voiceFixture struct {
	URL     string `json:"url"`
	Session string `json:"session"`
	Key     string `json:"key"`

	server *Server
	asr    atomic.Int32
	chat   atomic.Int32
	tts    atomic.Int32
}

const (
	recognizePath  = "/audio/transcriptions"
	synthesizePath = "/audio/speech"
	streamPath     = "/chat/completions"
	playbackFrames = 110
	deniedReply    = "You denied the write, so I did not create the file."
)

type voiceResponseHook func(w http.ResponseWriter, r *http.Request, number int32) bool

func newVoiceFixture(t *testing.T, hook voiceResponseHook) *voiceFixture {
	t.Helper()
	f := &voiceFixture{Key: rand.Text()}
	// A pulse train with a changing envelope, independent of synthetic mic
	// input. Send in one write to exercise the real provider playback clock.
	pcm := make([]byte, playbackFrames*960)
	for i := 0; i < len(pcm)/2; i++ {
		phase := float64(i%160) / 160
		gain := .65 + .35*math.Sin(float64(i)/760)
		x := (math.Exp(-8*phase) - .125) * gain
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(int16(16000*x)))
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var number int32
		switch r.URL.Path {
		case recognizePath:
			if err := r.ParseMultipartForm(2 << 20); err != nil || r.FormValue("model") != "fake-asr" {
				http.Error(w, "expected WAV upload", 400)
				return
			}
			number = f.asr.Add(1)
		case synthesizePath:
			var payload struct{ Input, Voice, Model string }
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Voice != "fixture" || payload.Model != "fake-tts" || payload.Input == "" {
				http.Error(w, "expected speech request", 400)
				return
			}
			number = f.tts.Add(1)
		case streamPath:
			var payload struct {
				Stream   bool
				Messages []struct{ Content json.RawMessage }
			}
			if json.NewDecoder(r.Body).Decode(&payload) != nil {
				http.Error(w, "expected chat request", 400)
				return
			}
			if !payload.Stream {
				w.Header().Set("Content-Type", "application/json")
				answer := "ok"
				// Foreground tool turns are checked by a separate non-streaming
				// model call. Account for the actual denied operation in the
				// simulated review without claiming that a write succeeded.
				if n := len(payload.Messages); n > 0 {
					var body string
					var review struct {
						Candidate string                      `json:"candidate_answer"`
						Failed    []struct{ ID, Tool string } `json:"unresolved_failures"`
					}
					if json.Unmarshal(payload.Messages[n-1].Content, &body) == nil && json.Unmarshal([]byte(body), &review) == nil && review.Candidate == deniedReply && len(review.Failed) == 1 && review.Failed[0].Tool == "file_write" {
						answer = fmt.Sprintf(`{"status":"complete","reason":"The denial was honored","evidence":["The write did not execute"],"failures":[{"operation_id":%q,"status":"irrelevant","reason":"The user declined the optional write. No write is needed to report that decision."}]}`, review.Failed[0].ID)
					}
				}
				fmt.Fprintf(w, `{"choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":%q}}]}`, answer)
				return
			}
			number = f.chat.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
		default:
			http.NotFound(w, r)
			return
		}
		if hook != nil && hook(w, r, number) {
			return
		}
		switch r.URL.Path {
		case recognizePath:
			text := fmt.Sprintf("turn %d", number)
			switch number {
			case 1:
				text = "first"
			case 2:
				text = "second"
			}
			json.NewEncoder(w).Encode(map[string]string{"text": text})
		case synthesizePath:
			w.Header().Set("Content-Type", "audio/pcm")
			w.Write(pcm)
		case streamPath:
			fmt.Fprintf(w, "data: "+`{"choices":[{"index":0,"delta":{"content":"reply %d"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n", number)
		}
	}))
	t.Cleanup(upstream.Close)
	t.Setenv("LUCKYAGENT_VOICE", "1")
	t.Setenv("LUCKYAGENT_VOICE_PREVIEW", "0")
	for _, kind := range []string{"ASR", "TTS"} {
		t.Setenv("LUCKYAGENT_VOICE_"+kind+"_BASE", upstream.URL)
		t.Setenv("LUCKYAGENT_VOICE_"+kind+"_KEY", "fixture")
	}
	t.Setenv("LUCKYAGENT_VOICE_ASR_MODEL", "fake-asr")
	t.Setenv("LUCKYAGENT_VOICE_TTS_MODEL", "fake-tts")
	t.Setenv("LUCKYAGENT_VOICE_TTS_VOICE", "fixture")

	root := t.TempDir()
	if runtime.GOOS == "windows" {
		// The current session manager has no exported Close for its optional
		// SQLite index. Windows cannot remove that open file on cleanup.
		// Exercise the normal file-backed session store without the index.
		if err := os.MkdirAll(filepath.Join(root, "sessions", "index.db"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.NewManagerWithDir(root)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{"provider": "openai", "api_key": "fixture", "api_base": upstream.URL, "model": "gpt-test", "stream_mode": "native"} {
		if err := cfg.Set(k, v); err != nil {
			t.Fatal(err)
		}
	}
	a, err := appboot.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if err := a.SetSandboxMode("dev"); err != nil {
		t.Fatal(err)
	}
	f.Session = a.Sessions().NewWithTitle("voice loopback").ID
	sc := DefaultServerConfig()
	sc.Addr, sc.APIKeys = "127.0.0.1:0", []string{f.Key}
	f.server = New(a, sc)
	t.Cleanup(func() {
		if f.server.IsRunning() {
			if err := f.server.Stop(); err != nil {
				t.Error(err)
			}
		}
		f.waitReleased(t)
	})
	if err := f.server.Start(); err != nil {
		t.Fatal(err)
	}
	f.URL = "http://" + f.server.config.Addr
	return f
}

func (f *voiceFixture) waitReleased(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, active := f.server.voiceSessions.Load(f.Session)
		f.server.chatCancelMu.Lock()
		busy := f.server.chatCancels[f.Session] != nil
		f.server.chatCancelMu.Unlock()
		if !active && !busy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("call not released: session=%t, cancellation=%t", active, busy)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestVoiceFixture exposes the real authenticated app to a separate client
// process. Use a fresh path in a private temporary directory. The client
// signals completion with an adjacent .stop file. Never log its access key.
func TestVoiceFixture(t *testing.T) {
	path := os.Getenv("VOICE_FIXTURE_FILE")
	if path == "" {
		t.Skip("set VOICE_FIXTURE_FILE for cross-client tests")
	}
	f := newVoiceFixture(t, nil)
	out, err := os.CreateTemp(filepath.Dir(path), "voice-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(out.Name())
	if err := json.NewEncoder(out).Encode(f); err != nil {
		out.Close()
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(out.Name(), path); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(4 * time.Minute)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path + ".stop"); err == nil {
			return
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

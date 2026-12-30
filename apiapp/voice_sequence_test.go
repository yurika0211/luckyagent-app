package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	speechA          = "voice-sequence-alpha"
	speechB          = "voice-sequence-bravo"
	speechC          = "voice-sequence-charlie"
	skippedBeforeRun = "superseded_before_dispatch"
	skippedNotice    = "已取消：下一句语音打断了等待中的请求，本轮未执行。"
)

// Observe the model boundary independently from final events and session
// writes. A cancelled transcript can appear in context, so only the latest
// user input identifies which instruction the Agent actually submitted.
type sequenceModel struct {
	first, cancelled chan struct{}
	mu               sync.Mutex
	inputs           []string
	active, overlap  bool
}

func (m *sequenceModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Stream   bool
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if r.URL.Path != streamPath || json.NewDecoder(r.Body).Decode(&req) != nil {
		http.Error(w, "invalid chat request", 400)
		return
	}
	if !req.Stream {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}]}`)
		return
	}
	var input string
	for i := len(req.Messages) - 1; i >= 0 && input == ""; i-- {
		if req.Messages[i].Role != "user" {
			continue
		}
		for _, label := range []string{speechA, speechB, speechC} {
			if strings.Contains(string(req.Messages[i].Content), label) {
				input = label
				break
			}
		}
	}
	m.mu.Lock()
	m.inputs = append(m.inputs, input)
	first := len(m.inputs) == 1
	m.overlap = m.overlap || m.active
	m.active = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.active = false
		m.mu.Unlock()
	}()
	w.Header().Set("Content-Type", "text/event-stream")
	if first {
		w.(http.Flusher).Flush()
		close(m.first)
		select {
		case <-r.Context().Done():
			close(m.cancelled)
		case <-time.After(10 * time.Second):
		}
		return
	}
	fmt.Fprintf(w, "data: "+`{"choices":[{"index":0,"delta":{"content":%q},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n", "reply to "+input)
}

func (m *sequenceModel) check(t *testing.T, want ...string) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if !slices.Equal(m.inputs, want) || m.overlap {
		t.Fatalf("model inputs=%q, want %q, overlap=%t", m.inputs, want, m.overlap)
	}
}

func sequenceFixture(t *testing.T, failThird bool) (*voiceFixture, *sequenceModel) {
	t.Helper()
	model := &sequenceModel{first: make(chan struct{}), cancelled: make(chan struct{})}
	upstream := httptest.NewServer(model)
	t.Cleanup(upstream.Close)
	f := newVoiceFixture(t, func(w http.ResponseWriter, r *http.Request, n int32) bool {
		switch r.URL.Path {
		case recognizePath:
			if n > 3 || n == 3 && failThird {
				http.Error(w, "no transcript", 503)
				return true
			}
			json.NewEncoder(w).Encode(map[string]string{"text": []string{speechA, speechB, speechC}[n-1]})
		case synthesizePath:
			w.Header().Set("Content-Type", "audio/pcm")
			w.Write(make([]byte, 960))
		default:
			http.Error(w, "unexpected model endpoint", 400)
		}
		return true
	})
	a := f.server.agent
	if err := a.Config().Set("api_base", upstream.URL); err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyRuntimeConfig(a.Config().Get()); err != nil {
		t.Fatal(err)
	}
	return f, model
}

// Unload refuses to evict unsaved changes. Read back via the authenticated
// history endpoint so the cancellation must also be visible to the client.
func checkSequenceHistory(t *testing.T, f *voiceFixture, noticeText string, want ...string) {
	t.Helper()
	sess, ok := f.server.agent.Sessions().Get(f.Session)
	if !ok || !sess.Unload() {
		t.Fatal("transcript missing or not persisted")
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, f.URL+"/api/v1/sessions/"+f.Session+"?include=full", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-API-Key", f.Key)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var history struct{ Messages []sessionHistoryMessage }
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("history status=%d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&history); err != nil {
		t.Fatal(err)
	}
	var users, answers []string
	for i, msg := range history.Messages {
		switch msg.Role {
		case "user":
			users = append(users, msg.Content)
			if msg.Content == speechB && noticeText != "" {
				if msg.RunID == "" || msg.Status != "cancelled" || i+1 >= len(history.Messages) {
					t.Fatal("missing cancelled turn")
				}
				notice := history.Messages[i+1]
				if notice.Role != "assistant" || notice.Content != noticeText || notice.RunID != msg.RunID || notice.Status != "cancelled" {
					t.Fatal("missing cancellation notice paired with B")
				}
			}
		case "assistant":
			answers = append(answers, msg.Content)
		}
	}
	expected := []string{"reply to " + speechB}
	if noticeText != "" {
		expected = []string{noticeText}
		if len(want) == 3 {
			expected = append(expected, "reply to "+speechC)
		}
	}
	if !slices.Equal(users, want) || !slices.Equal(answers, expected) {
		t.Fatalf("persisted users=%q replies=%q, want %q and %q", users, answers, want, expected)
	}
}

func TestVoiceWaitingFinalInterrupted(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		lateDrain, failASR, noise bool
		wantASR, wantTTS          int32
	}{
		{name: "confirmed", wantASR: 3, wantTTS: 1},
		{name: "final_before_drain", lateDrain: true, wantASR: 3, wantTTS: 1},
		{name: "recognition_failure", failASR: true, wantASR: 3, wantTTS: 0},
		{name: "brief_noise", noise: true, wantASR: 2, wantTTS: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, model := sequenceFixture(t, tc.failASR)
			p := f.connect(t)
			p.say()
			p.expectText("final", 1, speechA)
			run := p.expect("thinking", 1).Run
			waitVoiceSignal(t, model.first)

			// Hold A at its final cancellation-entry cleanup. The request
			// itself still cancels normally. No sleeps or provider latency
			// determine whether B reaches final while A is draining.
			f.server.chatCancelMu.Lock()
			drain := sync.OnceFunc(f.server.chatCancelMu.Unlock)
			defer drain()
			p.say()
			p.expect("pause", 1)
			if e := p.expect("stop", 1); run == "" || e.Run != run {
				t.Fatal("wrong initial cancellation")
			}
			waitVoiceSignal(t, model.cancelled)
			p.expectText("final", 2, speechB)
			model.check(t, speechA)
			p.mic(3, true)
			if e := p.read(); e.Type != "pause" || e.Generation != 2 {
				t.Fatalf("expected paused B, got %+v", e)
			}

			finish := func(gen uint32, input string) {
				t.Helper()
				p.expect("thinking", gen)
				p.expectText("reply", gen, "reply to "+input)
				p.expect("pcm", gen)
				p.expect("end", gen)
				p.control("played", gen)
			}
			if tc.noise {
				drain()
				p.expect("cancelled", 1)
				p.mic(5, false)
				if e := p.read(); e.Type != "resume" || e.Generation != 2 {
					t.Fatalf("expected B to resume, got %+v", e)
				}
				finish(2, speechB)
			} else {
				p.mic(6, true)
				if e := p.read(); e.Type != "stop" || e.Generation != 2 || e.Code != skippedBeforeRun {
					t.Fatalf("missing explicit stop for B: %+v", e)
				}
				p.expect("speech", 3)
				if !tc.lateDrain {
					drain()
					p.expect("cancelled", 1)
				}
				p.mic(22, false)
				// The acknowledgement can race C's ASR. Both are required
				// before returning, even if C produces no transcript or TTS.
				var recorded, recognized bool
				for !recorded || !recognized {
					e := p.read()
					switch {
					case e.Type == "recognizing" && e.Generation == 3:
					case e.Type == "cancelled" && e.Generation == 2 && e.Code == skippedBeforeRun && !recorded:
						recorded = true
					case e.Type == "final" && e.Generation == 3 && e.Text == speechC && !tc.failASR && !recognized:
						recognized = true
						if tc.lateDrain {
							model.check(t, speechA)
							drain()
							p.expect("cancelled", 1)
						}
					case e.Type == "error" && e.Generation == 3 && e.Code == "asr_failed" && tc.failASR && !recognized:
						recognized = true
					default:
						t.Fatalf("unexpected event before turn reconciliation: %+v", e)
					}
				}
				if !tc.failASR {
					finish(3, speechC)
				}
			}
			p.control("hangup", 0)
			f.waitReleased(t)
			switch {
			case tc.noise:
				model.check(t, speechA, speechB)
				checkSequenceHistory(t, f, "", speechA, speechB)
			case tc.failASR:
				model.check(t, speechA)
				checkSequenceHistory(t, f, skippedNotice, speechA, speechB)
			default:
				model.check(t, speechA, speechC)
				checkSequenceHistory(t, f, skippedNotice, speechA, speechB, speechC)
			}
			if f.asr.Load() != tc.wantASR || f.tts.Load() != tc.wantTTS {
				t.Fatalf("unexpected ASR/TTS counts %d/%d", f.asr.Load(), f.tts.Load())
			}
		})
	}
}

func TestVoiceWaitingFinalTermination(t *testing.T) {
	for _, action := range []string{"interrupt", "hangup", "admission_race"} {
		t.Run(action, func(t *testing.T) {
			f, model := sequenceFixture(t, false)
			p := f.connect(t)
			if action != "admission_race" {
				p.say()
				p.expectText("final", 1, speechA)
				p.expect("thinking", 1)
				waitVoiceSignal(t, model.first)
			}
			// Block either the original turn's cleanup or the first admission.
			f.server.chatCancelMu.Lock()
			drain := sync.OnceFunc(f.server.chatCancelMu.Unlock)
			defer drain()
			p.say()
			if action == "admission_race" {
				p.expectText("final", 1, speechA)
				p.expect("thinking", 1)
				p.control("hangup", 0)
				p.expectClosed()
				drain()
				f.waitReleased(t)
				model.check(t)
				f.userMessages(t, speechA)
				if f.tts.Load() != 0 {
					t.Fatal("cancelled admission played audio")
				}
				return
			}
			p.expect("pause", 1)
			p.expect("stop", 1)
			waitVoiceSignal(t, model.cancelled)
			p.expectText("final", 2, speechB)
			notice := "已取消：通话已结束，等待中的请求未执行。"
			if action == "interrupt" {
				p.control("interrupt", 2)
				stop := p.expect("stop", 2)
				if stop.Code != "interrupted_before_dispatch" || stop.Run != "" {
					t.Fatalf("wrong stop for queued turn: %+v", stop)
				}
				p.expect("listening", 0)
				drain()
				p.expect("cancelled", 1)
				if e := p.expect("cancelled", 2); e.Code != stop.Code {
					t.Fatalf("wrong acknowledgement: %+v", e)
				}
				notice = "已取消：你停止了等待中的请求，本轮未执行。"
			}
			p.control("hangup", 0)
			p.expectClosed()
			drain()
			f.waitReleased(t)
			model.check(t, speechA)
			checkSequenceHistory(t, f, notice, speechA, speechB)
			if f.asr.Load() != 2 || f.tts.Load() != 0 {
				t.Fatalf("ASR=%d TTS=%d", f.asr.Load(), f.tts.Load())
			}
		})
	}
}

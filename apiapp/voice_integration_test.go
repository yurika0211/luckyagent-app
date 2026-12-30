package server

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

func (f *voiceFixture) socketURL() string {
	return "ws" + strings.TrimPrefix(f.URL, "http") + "/api/v1/voice"
}

type voicePeer struct {
	t                                 *testing.T
	ws                                *websocket.Conn
	micSeq, playing, playSeq, stopped uint32
	random                            *rand.Rand
	paused                            bool
}

func (f *voiceFixture) dial(t *testing.T, session string, version int) *voicePeer {
	t.Helper()
	ws, _, err := websocket.DefaultDialer.Dial(f.socketURL(), http.Header{"Authorization": {"Bearer " + f.Key}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	if err := ws.WriteJSON(map[string]any{"type": "start", "version": version, "session_id": session}); err != nil {
		t.Fatal(err)
	}
	return &voicePeer{t: t, ws: ws, random: rand.New(rand.NewPCG(1, 2))}
}

func (f *voiceFixture) connect(t *testing.T) *voicePeer {
	t.Helper()
	p := f.dial(t, f.Session, 1)
	p.expect("ready", 0)
	return p
}

func (p *voicePeer) control(kind string, gen uint32) {
	p.t.Helper()
	if err := p.ws.WriteJSON(voiceEvent{Type: kind, Generation: gen}); err != nil {
		p.t.Fatal(err)
	}
}

// Pace in small batches so a slow race build never floods the mic queue.
func (p *voicePeer) mic(frames int, voiced bool) {
	p.t.Helper()
	for i := 0; i < frames; i++ {
		packet := make([]byte, 644)
		binary.BigEndian.PutUint32(packet, p.micSeq)
		p.micSeq++
		if voiced {
			for offset := 4; offset < len(packet); offset += 2 {
				binary.LittleEndian.PutUint16(packet[offset:], uint16(p.random.IntN(10000)-5000))
			}
		}
		if err := p.ws.WriteMessage(websocket.BinaryMessage, packet); err != nil {
			p.t.Fatal(err)
		}
		if i%4 == 3 {
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func (p *voicePeer) say() {
	p.t.Helper()
	p.mic(12, true)
	p.mic(23, false)
}

// Validate binary packets even while waiting for a control event. A frame
// after pause, after stop, or from a previous generation is a failure.
func (p *voicePeer) read() voiceEvent {
	p.t.Helper()
	p.ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	kind, data, err := p.ws.ReadMessage()
	if err != nil {
		p.t.Fatal(err)
	}
	if kind == websocket.BinaryMessage {
		if len(data) != 968 {
			p.t.Fatalf("downlink bytes=%d", len(data))
		}
		gen, seq := binary.BigEndian.Uint32(data), binary.BigEndian.Uint32(data[4:])
		if p.paused || gen != p.playing || gen <= p.stopped || seq != p.playSeq {
			p.t.Fatalf("unexpected PCM %d/%d; play=%d/%d paused=%t stopped=%d", gen, seq, p.playing, p.playSeq, p.paused, p.stopped)
		}
		p.playSeq++
		return voiceEvent{Type: "pcm", Generation: gen}
	}
	var e voiceEvent
	if err := json.Unmarshal(data, &e); err != nil {
		p.t.Fatal(err)
	}
	if e.Generation != 0 && e.Generation <= p.stopped && e.Type != "cancelled" {
		p.t.Fatalf("stale event after generation %d: %+v", p.stopped, e)
	}
	switch e.Type {
	case "play":
		p.playing, p.playSeq = e.Generation, 0
	case "pause":
		p.paused = true
	case "resume", "speech":
		p.paused = false
	case "stop":
		p.paused = false
		p.stopped = e.Generation
		p.playing = 0
	case "end":
		p.playing = 0
	}
	return e
}

func (p *voicePeer) expect(kind string, gen uint32) voiceEvent {
	p.t.Helper()
	for {
		e := p.read()
		if e.Type == kind && e.Generation == gen {
			return e
		}
		switch e.Type {
		case "pcm", "delta", "progress", "recognizing", "thinking", "speech", "reply", "play":
		case "pause":
			if e.Generation != 0 {
				p.t.Fatalf("unexpected pause: %+v", e)
			}
		default:
			p.t.Fatalf("wanted %s generation %d, got %+v", kind, gen, e)
		}
	}
}

func (p *voicePeer) expectText(kind string, gen uint32, want string) {
	p.t.Helper()
	if e := p.expect(kind, gen); e.Text != want {
		p.t.Fatalf("wanted %q, got %+v", want, e)
	}
}

func (f *voiceFixture) userMessages(t *testing.T, want ...string) {
	t.Helper()
	s, ok := f.server.agent.Sessions().Get(f.Session)
	if !ok {
		t.Fatal("existing session disappeared")
	}
	// Drop the in-memory transcript after a completed turn. Unload refuses
	// to discard pending writes. Reading it back checks actual persistence.
	if len(want) > 0 && !s.Unload() {
		t.Fatal("completed voice turn not persisted")
	}
	messages, err := s.GetMessagesWithError()
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range messages {
		if m.Role == "user" {
			got = append(got, m.Content)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("user history=%q, want %q", got, want)
	}
}

func TestVoiceDuplex(t *testing.T) {
	f := newVoiceFixture(t, nil)
	p := f.connect(t)
	p.mic(12, true)
	p.mic(22, false)
	endpoint := time.Now()
	p.expectText("final", 1, "first")
	final := time.Now()
	first := p.expect("thinking", 1).Run
	p.expectText("delta", 1, "reply 1")
	delta := time.Now()
	p.expectText("reply", 1, "reply 1")
	if e := p.expect("play", 1); e.Run != first || first == "" {
		t.Fatalf("unexpected run id: %+v", e)
	}
	p.expect("pcm", 1)
	t.Logf("loopback mock providers, accelerated mic, host load affects timings; excludes 22 x 20ms silence: last quiet frame -> final %v, final -> delta %v, delta -> PCM %v", final.Sub(endpoint), delta.Sub(final), time.Since(delta))
	// A cough pauses and resumes the *same* sequence without another ASR.
	p.mic(3, true)
	p.expect("pause", 1)
	p.mic(6, false)
	p.expect("resume", 1)
	p.expect("pcm", 1)
	// Muting must also discard an unfinished segment and release pause.
	p.mic(3, true)
	p.expect("pause", 1)
	p.control("mute", 1)
	p.expect("resume", 1)
	p.expect("pcm", 1)
	if f.asr.Load() != 1 {
		t.Fatal("transcribed a cough or muted input")
	}

	// A sustained onset while playing interrupts the old generation. Read
	// the entire next playback to catch late frames and stale interrupt races.
	p.mic(2, true)
	candidate := time.Now()
	p.expect("pause", 1)
	pause := time.Since(candidate)
	p.mic(7, true)
	confirmed := time.Now()
	if e := p.expect("stop", 1); e.Run != first {
		t.Fatalf("wrong run stopped: %+v", e)
	}
	t.Logf("loopback after threshold frames, excludes 40ms/180ms of speech: second frame -> pause %v, ninth frame -> stop %v", pause, time.Since(confirmed))
	p.expect("speech", 2)
	p.mic(23, false)
	p.expectText("final", 2, "second")
	if e := p.expect("thinking", 2); e.Run == first || e.Run == "" {
		t.Fatalf("reused run: %+v", e)
	}
	p.expect("play", 2)
	p.expect("pcm", 2)
	p.control("interrupt", 1)
	p.control("played", 1)
	p.expect("end", 2)
	if p.playSeq != playbackFrames {
		t.Fatalf("received %d playback frames", p.playSeq)
	}
	p.control("played", 2)
	p.control("hangup", 2)
	f.waitReleased(t)
	f.userMessages(t, "first", "second")
}

// Admission must run before upgrading a socket or allocating call resources.
func TestVoiceAdmission(t *testing.T) {
	f := newVoiceFixture(t, nil)
	for _, tc := range []struct {
		key, query, origin string
		status             int
	}{
		{"", "", "", 401}, {"invalid", "", "", 403},
		{"", "?api_key=ignored", "", 401}, {f.Key, "?anything=1", "", 400},
		{f.Key, "", "https://example.invalid", 400},
	} {
		h := make(http.Header)
		if tc.key != "" {
			h.Set("X-API-Key", tc.key)
		}
		if tc.origin != "" {
			h.Set("Origin", tc.origin)
		}
		ws, resp, err := websocket.DefaultDialer.Dial(f.socketURL()+tc.query, h)
		if ws != nil {
			ws.Close()
		}
		if resp != nil {
			resp.Body.Close()
		}
		if err == nil || resp == nil || resp.StatusCode != tc.status {
			t.Fatalf("expected HTTP %d, got %v, %v", tc.status, resp, err)
		}
	}
	p := f.connect(t)
	for _, tc := range []struct {
		session string
		version int
		code    string
	}{
		{f.Session, 1, "session_busy"}, {f.Session, 2, "invalid_start"}, {"missing", 1, "session_missing"},
	} {
		reject := f.dial(t, tc.session, tc.version)
		if e := reject.expect("fatal", 0); e.Code != tc.code {
			t.Fatalf("want %s: %+v", tc.code, e)
		}
	}
	// A gap on the first packet is a protocol error. It must not be
	// replayed on the next connection or leave the session claimed.
	p.micSeq = 1
	p.mic(1, true)
	p.expectClosed()
	f.waitReleased(t)
	f.connect(t).control("hangup", 0)
	f.waitReleased(t)
	if f.asr.Load() != 0 {
		t.Fatal("transcribed invalid input")
	}
	t.Setenv("LUCKYAGENT_VOICE", "0")
	ws, resp, err := websocket.DefaultDialer.Dial(f.socketURL(), http.Header{"X-API-Key": {f.Key}})
	if ws != nil {
		ws.Close()
	}
	if resp != nil {
		resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != 503 {
		t.Fatalf("disabled voice: response %v, err %v", resp, err)
	}
}

func (p *voicePeer) expectClosed() {
	p.t.Helper()
	p.ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err := p.ws.ReadMessage()
	if err == nil || os.IsTimeout(err) {
		p.t.Fatalf("socket not closed: %v", err)
	}
}

// Withhold the entire first reply. The request must be cancelled via its
// own context before any tokens have reached the voice client.
func holdFirstStream(t *testing.T) (*voiceFixture, <-chan struct{}, <-chan struct{}) {
	t.Helper()
	opened, closed := make(chan struct{}), make(chan struct{})
	f := newVoiceFixture(t, func(w http.ResponseWriter, r *http.Request, n int32) bool {
		if r.URL.Path != streamPath || n != 1 {
			return false
		}
		w.(http.Flusher).Flush()
		close(opened)
		select {
		case <-r.Context().Done():
			close(closed)
		case <-time.After(12 * time.Second):
		}
		return true
	})
	return f, opened, closed
}

func waitVoiceSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for provider")
	}
}

func TestVoiceInterruptBeforeToken(t *testing.T) {
	f, opened, closed := holdFirstStream(t)
	p := f.connect(t)
	p.say()
	p.expectText("final", 1, "first")
	run := p.expect("thinking", 1).Run
	waitVoiceSignal(t, opened)
	p.mic(12, true)
	p.expect("pause", 1)
	if e := p.expect("stop", 1); e.Run == "" || e.Run != run {
		t.Fatalf("wrong run: %+v", e)
	}
	p.expect("speech", 2)
	p.expect("cancelled", 1)
	waitVoiceSignal(t, closed)
	p.mic(23, false)
	p.expectText("final", 2, "second")
	p.expect("pcm", 2)
	if f.tts.Load() != 1 {
		t.Fatalf("synthesized cancelled run: %d requests", f.tts.Load())
	}
	p.control("interrupt", 2)
	p.expect("stop", 2)
	p.expect("listening", 0)
	p.control("hangup", 0)
	f.waitReleased(t)
}

func TestVoiceCancellationOwnership(t *testing.T) {
	f, opened, closed := holdFirstStream(t)
	p := f.connect(t)
	p.say()
	p.expectText("final", 1, "first")
	p.expect("thinking", 1)
	waitVoiceSignal(t, opened)
	// Ordinary chat may replace voice. Its new cancellation entry must
	// survive delayed cleanup, new mic input, and the disconnect.
	ctx, cancel := f.server.registerChatCancellation(t.Context(), f.Session)
	defer cancel()
	waitVoiceSignal(t, closed)
	if e := p.expect("error", 1); e.Code != "cancelled" {
		t.Fatalf("unexpected event: %+v", e)
	}
	p.expect("listening", 1)
	p.say()
	p.expect("pause", 1)
	p.expect("stop", 1)
	p.expectText("final", 2, "second")
	if e := p.expect("error", 2); e.Code != "session_busy" {
		t.Fatalf("unexpected event: %+v", e)
	}
	p.expect("listening", 2)
	p.ws.Close()
	if ctx.Err() != nil || !f.server.cancelChat(f.Session) || ctx.Err() == nil {
		t.Fatal("voice cancelled or displaced unrelated chat")
	}
	cancel()
	f.waitReleased(t)
	if f.chat.Load() != 1 || f.tts.Load() != 0 {
		t.Fatal("busy session dispatched a second run")
	}
}

func TestVoiceDisconnectAndShutdown(t *testing.T) {
	f, opened, closed := holdFirstStream(t)
	p := f.connect(t)
	p.say()
	p.expectText("final", 1, "first")
	waitVoiceSignal(t, opened)
	p.ws.Close() // no hangup frame
	waitVoiceSignal(t, closed)
	f.waitReleased(t)
	p = f.connect(t)
	p.say()
	p.expectText("final", 1, "second")
	p.expect("pcm", 1)
	p.mic(2, true)
	p.expect("pause", 1)
	if err := f.server.Stop(); err != nil {
		t.Fatal(err)
	}
	p.expectClosed()
	f.waitReleased(t)
}

func TestVoiceProviderFailureRecovery(t *testing.T) {
	f := newVoiceFixture(t, func(w http.ResponseWriter, r *http.Request, n int32) bool {
		if n != 1 || r.URL.Path == streamPath {
			return false
		}
		http.Error(w, "sensitive upstream diagnostics", 502)
		return true
	})
	p := f.connect(t)
	p.say()
	if e := p.expect("error", 1); e.Code != "asr_failed" || e.Text != "" {
		t.Fatalf("ASR error: %+v", e)
	}
	f.userMessages(t)
	p.say()
	p.expect("pause", 1)
	p.expect("stop", 1)
	p.expectText("final", 2, "second")
	p.expectText("reply", 2, "reply 1")
	if e := p.expect("error", 2); e.Code != "tts_failed" || e.Text != "" {
		t.Fatalf("TTS error: %+v", e)
	}
	p.say()
	p.expect("pause", 2)
	p.expect("stop", 2)
	p.expectText("final", 3, "turn 3")
	p.expect("pcm", 3)
	p.control("hangup", 3)
	f.waitReleased(t)
	f.userMessages(t, "second", "turn 3")
}

func TestVoicePartialIsNeverSubmitted(t *testing.T) {
	f := newVoiceFixture(t, nil)
	t.Setenv("LUCKYAGENT_VOICE_PREVIEW", "1")
	p := f.connect(t)
	p.mic(76, true)
	p.expectText("partial", 1, "first")
	if f.chat.Load() != 0 {
		t.Fatal("started chat from preview")
	}
	f.userMessages(t)
	p.mic(23, false)
	p.expectText("final", 1, "second")
	p.expect("pcm", 1)
	p.control("hangup", 1)
	f.waitReleased(t)
	f.userMessages(t, "second")
}

// Request an approval-gated tool through real SSE. The registered handler
// is inert even if a regression accidentally auto-approves the request.
func TestVoiceApproval(t *testing.T) {
	f := newVoiceFixture(t, func(w http.ResponseWriter, r *http.Request, n int32) bool {
		if r.URL.Path != streamPath {
			return false
		}
		if n > 1 {
			fmt.Fprintf(w, "data: "+`{"choices":[{"index":0,"delta":{"content":%q},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n", deniedReply)
			return true
		}
		io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-test","type":"function","function":{"name":"file_write","arguments":"{\"path\":\"voice-fixture.txt\",\"content\":\"private input\"}"}}]},"finish_reason":"tool_calls"}]}

data: [DONE]

`)
		return true
	})
	var executed atomic.Bool
	f.server.agent.Tools().Register(&tool.Tool{
		Name: "file_write", Permission: tool.PermAuto,
		ContextDetailedHandler: func(tool.ExecutionContext, map[string]any) (tool.ToolCallResult, error) {
			executed.Store(true)
			return tool.ToolCallResult{Output: "stub"}, nil
		},
	})
	p := f.connect(t)
	p.say()
	p.expectText("final", 1, "first")
	event := p.expect("approval_required", 1)
	if event.Text != "" || event.Code != "" || executed.Load() || f.tts.Load() != 0 {
		t.Fatalf("approval bypassed or disclosed: %+v", event)
	}
	pending := f.server.agent.PendingApprovals()
	if len(pending) != 1 || pending[0].SessionID != f.Session {
		t.Fatalf("expected one approval scoped to the call, got %d", len(pending))
	}
	decision, err := json.Marshal(map[string]string{"approval_id": pending[0].ID, "provider": pending[0].Provider, "decision": "deny"})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.URL+"/api/v1/approvals/resolve", bytes.NewReader(decision))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-API-Key", f.Key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("approval resolution: %s", resp.Status)
	}
	p.expectText("reply", 1, deniedReply)
	p.expect("pcm", 1)
	p.control("hangup", 1)
	f.waitReleased(t)
	if executed.Load() || len(f.server.agent.PendingApprovals()) != 0 {
		t.Fatal("denied tool ran or approval survived call")
	}
}

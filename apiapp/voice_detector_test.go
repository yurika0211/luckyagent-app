package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"github.com/gorilla/websocket"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestVoiceDetectorDoubleTalkAndTransient(t *testing.T) {
	var d voiceDetector
	r := rand.New(rand.NewPCG(1, 2))
	playback := make([]byte, 960)
	residual := make([]byte, micSize)
	near := make([]byte, micSize)
	for i := 0; i < 480; i++ {
		binary.LittleEndian.PutUint16(playback[i*2:], uint16(r.IntN(18000)-9000))
	}
	for i := 0; i < 320; i++ {
		echo := int16(sample(playback, i*3/2) / 3)
		binary.LittleEndian.PutUint16(residual[i*2:], uint16(echo))
		binary.LittleEndian.PutUint16(near[i*2:], uint16(echo+int16(r.IntN(16000)-8000)))
	}
	var edges []voiceEdge
	push := func(frame []byte, n int) {
		for range n {
			d.remember(playback)
			if e, _ := d.push(frame); e != noEdge {
				edges = append(edges, e)
			}
		}
	}
	push(residual, 30)
	if len(edges) != 0 {
		t.Fatal("echo triggered VAD")
	}
	push(near, 4)
	push(residual, 6)
	push(near, 12)
	push(residual, 22)
	want := []voiceEdge{candidate, resume, candidate, confirmed, endpoint}
	if len(edges) != len(want) {
		t.Fatal(edges)
	}
	for i, v := range want {
		if edges[i] != v {
			t.Fatal(edges)
		}
	}
	for range 25 {
		d.push(make([]byte, micSize))
	}
	if !d.speech(residual) {
		t.Fatal("expired reference suppressed later speech")
	}
}

func TestVoiceCancelNeverTargetsSuccessor(t *testing.T) {
	s := &Server{}
	first, finish, ok := s.tryVoiceRun(t.Context(), "chat")
	if !ok {
		t.Fatal("unable to reserve chat")
	}
	if _, _, ok := s.tryVoiceRun(t.Context(), "chat"); ok {
		t.Fatal("stole active session")
	}
	second, release := s.registerChatCancellation(t.Context(), "chat")
	defer release()
	finish()
	if first.Err() == nil || second.Err() != nil || !s.cancelChat("chat") || second.Err() == nil {
		t.Fatal("lost successor or cancelled wrong request")
	}
}

func TestVoiceProviderBoundaries(t *testing.T) {
	for _, base := range []string{"http://external.example", "http://127.0.0.1@example.org", "https://example.org?credential=x", "file:///tmp"} {
		if (speechEndpoint{base: base, model: "fixture"}).valid() {
			t.Fatal("unsafe destination")
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/audio/transcriptions", func(w http.ResponseWriter, r *http.Request) {
		f, _, err := r.FormFile("file")
		if err != nil {
			t.Error(err)
			return
		}
		defer f.Close()
		wav, _ := io.ReadAll(f)
		if len(wav) != 684 || string(wav[:4]) != "RIFF" || binary.LittleEndian.Uint32(wav[24:]) != 16000 || binary.LittleEndian.Uint32(wav[40:]) != 640 {
			t.Error("bad wav")
		}
		io.WriteString(w, `{"text":"  你好  "}`)
	})
	mux.HandleFunc("/audio/speech", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		w.Write(bytes.Repeat([]byte{1}, 961))
	})
	upstream := httptest.NewServer(mux)
	defer upstream.Close()
	e := speechEndpoint{base: upstream.URL, model: "fixture"}
	p := speechService{asr: e, tts: e}
	if text, err := p.transcribe(t.Context(), make([]byte, micSize)); err != nil || text != "你好" {
		t.Fatalf("text=%q err=%v", text, err)
	}
	count := 0
	if err := p.speak(t.Context(), "hello", func([]byte) error { count++; return nil }); err == nil || count != 1 {
		t.Fatal("accepted malformed PCM")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	if _, err := p.transcribe(ctx, nil); err == nil {
		t.Fatal("ignored deadline")
	}
}

func TestVoiceLateASRAndRunMustDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var count atomic.Int32
	release := make(chan struct{})
	late := make(chan struct{})
	called := make(chan string, 4)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if count.Add(1) == 1 {
			close(late)
			<-r.Context().Done()
			return
		}
		io.WriteString(w, `{"text":"final"}`)
	}))
	defer provider.Close()
	runner := func(ctx context.Context, text string, emit func(voiceEvent)) (string, bool) {
		select {
		case called <- text:
		case <-ctx.Done():
			return "", false
		}
		<-ctx.Done()
		select {
		case <-release:
		case <-time.After(2 * time.Second):
		}
		return "", false
	}
	// Cancellation before the first Agent event and while a previous ASR
	// request is outstanding. No next turn can start while the old one drains.
	speech := speechService{asr: speechEndpoint{base: provider.URL, model: "test"}}
	dial := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		runVoice(ctx, cancel, ws, speech, runner, func(voiceFinal) error { t.Error("unexpected pre-dispatch cancellation"); return nil })
	}))
	defer dial.Close()
	ws, _, err := websocket.DefaultDialer.Dial("ws"+dial.URL[4:], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	var seq uint32
	read := func(kind string) {
		for {
			var e voiceEvent
			if err := ws.ReadJSON(&e); err != nil {
				t.Fatal(err)
			}
			if e.Type == kind {
				return
			}
		}
	}
	read("ready")
	say := func() {
		for i := 0; i < 34; i++ {
			p := make([]byte, micSize+4)
			if i < 12 {
				for j := 4; j < len(p); j += 2 {
					binary.LittleEndian.PutUint16(p[j:], 3000)
				}
			}
			binary.BigEndian.PutUint32(p, seq)
			seq++
			if err := ws.WriteMessage(websocket.BinaryMessage, p); err != nil {
				t.Fatal(err)
			}
			if i == 9 {
				read("speech")
			}
		}
		read("recognizing")
	}
	say()
	select {
	case <-late:
	case <-time.After(2 * time.Second):
		t.Fatal("ASR did not start")
	}
	say()
	read("thinking")
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("turn did not start")
	}
	say()
	read("final")
	select {
	case <-called:
		t.Fatal("submitted before cancellation settled")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	read("cancelled")
	read("thinking")
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("next turn did not start")
	}
}

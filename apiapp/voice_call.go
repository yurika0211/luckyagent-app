package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/yurika0211/luckyagent-runtime/logger"
	"github.com/yurika0211/luckyagent-runtime/session"
)

type voiceEvent struct {
	Type       string `json:"type"`
	Generation uint32 `json:"generation,omitempty"`
	Run        string `json:"run_id,omitempty"`
	Text       string `json:"text,omitempty"`
	Code       string `json:"code,omitempty"`
}

type voiceInput struct {
	Type       string
	Generation uint32
	PCM        []byte `json:"-"`
}

func readVoice(ctx context.Context, ws *websocket.Conn, in chan<- voiceInput) {
	var seq uint32
	for {
		ws.SetReadDeadline(time.Now().Add(12 * time.Second))
		kind, data, err := ws.ReadMessage()
		if err != nil {
			return
		}
		var e voiceInput
		if kind == websocket.BinaryMessage {
			if len(data) != micSize+4 || binary.BigEndian.Uint32(data) != seq {
				return
			}
			seq++
			e.PCM = data[4:]
		} else if json.Unmarshal(data, &e) != nil || (e.Type != "interrupt" && e.Type != "played" && e.Type != "mute") {
			return // Includes hangup. No replay after disconnect.
		}
		select {
		case in <- e:
		case <-ctx.Done():
			return
		default:
			return
		}
	}
}

type voiceAudio struct {
	gen uint32
	pcm []byte
}

// An acknowledged final outlives the corresponding playback. Once superseded
// it can only be saved as cancelled, never executed or spoken.
type voiceFinal struct {
	generation   uint32
	text, reason string
}

const maxVoiceFinals = 16

// The owner below is the sole WS writer and owns all mutable turn state.
// Blocking calls run on separate workers. Audio has no unbounded queue.
func runVoice(ctx context.Context, cancel context.CancelFunc, ws *websocket.Conn, p speechService, run voiceTurn, saveCancelled func(voiceFinal) error) {
	var workers sync.WaitGroup
	var pending []voiceFinal
	var saving bool
	shutdownReason := "disconnected_before_dispatch"
	record := func(f voiceFinal) string {
		if err := saveCancelled(f); err != nil {
			if !errors.Is(err, session.ErrSessionDeleted) {
				// On disconnect no client can receive the failure. Never log text.
				logger.Warn("voice cancellation history unavailable", "generation", f.generation)
			}
			return "history_failed"
		}
		return f.reason
	}
	defer func() {
		cancel()
		ws.Close()
		workers.Wait()
		// A disconnect must tear down capture and providers immediately. Only
		// after the last writer drains may we record unstarted finals.
		for _, f := range pending {
			if f.reason == "" {
				f.reason = shutdownReason
			}
			if record(f) == "history_failed" {
				break
			}
		}
	}()
	input := make(chan voiceInput, 24)
	updates := make(chan voiceEvent, 16)
	audio := make(chan voiceAudio)
	launch := func(f func()) { workers.Add(1); go func() { defer workers.Done(); f() }() }
	launch(func() { defer cancel(); readVoice(ctx, ws, input) })
	send := func(e voiceEvent) {
		ws.SetWriteDeadline(time.Now().Add(time.Second))
		if ws.WriteJSON(e) != nil {
			cancel()
		}
	}
	send(voiceEvent{Type: "ready"})
	var detector voiceDetector
	var gen, seq, playing, running uint32
	var paused, started bool
	var runID string
	var deadline <-chan time.Time
	var abortRun, abortASR, abortTTS context.CancelFunc
	stop := func(f *context.CancelFunc) {
		if *f != nil {
			(*f)()
			*f = nil
		}
	}
	defer stop(&abortRun)
	defer stop(&abortASR)
	defer stop(&abortTTS)
	advance := func(reason string) {
		old := gen
		gen++
		var code string
		if n := len(pending); n > 0 && pending[n-1].generation == old {
			pending[n-1].reason = reason
			code = reason
		}
		paused = false
		started = false
		playing = 0
		seq = 0
		stop(&abortASR)
		stop(&abortTTS)
		if abortRun != nil {
			stop(&abortRun)
			deadline = time.After(5 * time.Second)
		}
		if old != 0 {
			send(voiceEvent{Type: "stop", Generation: old, Run: runID, Code: code})
		}
		runID = ""
	}
	report := func(worker context.Context, e voiceEvent) {
		select {
		case updates <- e:
		case <-worker.Done():
		}
	}
	recognize := func(pcm []byte, partial bool) {
		stop(&abortASR)
		worker, c := context.WithCancel(ctx)
		abortASR = c
		id := gen
		if partial {
			pcm = append([]byte(nil), pcm...)
		}
		launch(func() {
			text, err := p.transcribe(worker, pcm)
			e := voiceEvent{Type: "final", Generation: id, Text: text}
			if partial {
				if err != nil || text == "" {
					return
				}
				e.Type = "partial"
			} else if err != nil || text == "" {
				e.Type = "error"
				e.Code = "asr_failed"
			}
			report(worker, e)
		})
	}
	begin := func() {
		if len(pending) == 0 || saving || running != 0 || ctx.Err() != nil || (paused && pending[0].reason == "") {
			return
		}
		f := pending[0]
		pending[0] = voiceFinal{}
		pending = pending[1:]
		if f.reason != "" {
			saving = true
			launch(func() {
				report(ctx, voiceEvent{Type: "recorded", Generation: f.generation, Code: record(f)})
			})
			return
		}
		text, id := f.text, f.generation
		running = id
		runID = rand.Text()
		worker, c := context.WithTimeout(ctx, 10*time.Minute)
		abortRun = c
		send(voiceEvent{Type: "thinking", Generation: id, Run: runID})
		launch(func() {
			answer, cancelledBeforeStart := run(worker, text, func(e voiceEvent) {
				e.Generation = id
				report(worker, e)
			})
			// This one signal must survive per-turn cancellation.
			settled := voiceEvent{Type: "settled", Generation: id, Text: answer}
			if cancelledBeforeStart {
				// Cancellation can win even between thinking and acquiring
				// the Agent slot. No stream exists to persist this final.
				f.reason = "cancelled_before_dispatch"
				settled.Code = record(f)
			} else if errors.Is(worker.Err(), context.DeadlineExceeded) {
				settled.Code = "agent_timeout"
			}
			report(ctx, settled)
		})
	}
	synthesize := func(id uint32, text string) {
		worker, c := context.WithCancel(ctx)
		abortTTS = c
		launch(func() {
			err := p.speak(worker, text, func(b []byte) error {
				select {
				case audio <- voiceAudio{id, b}:
					return nil
				case <-worker.Done():
					return worker.Err()
				}
			})
			if errors.Is(err, context.Canceled) {
				return
			}
			end := voiceEvent{Type: "end", Generation: id}
			if err != nil {
				end.Type = "error"
				end.Code = "tts_failed"
			}
			report(worker, end)
		})
	}
	var recognizing bool
	for ctx.Err() == nil {
		begin()
		frames := audio
		if paused {
			frames = nil
		}
		select {
		case <-ctx.Done():
			return
		case <-deadline:
			shutdownReason = "cancel_timeout"
			send(voiceEvent{Type: "fatal", Code: "cancel_timeout"})
			return
		case msg := <-input:
			switch msg.Type {
			case "played":
				if playing == msg.Generation {
					playing = 0
				}
				continue
			case "interrupt":
				if msg.Generation == gen && gen != 0 {
					advance("interrupted_before_dispatch")
					detector.reset()
					recognizing = false
					send(voiceEvent{Type: "listening"})
				}
				continue
			case "mute":
				if detector.voiced >= 9 {
					stop(&abortASR)
					recognizing = true
					send(voiceEvent{Type: "listening", Generation: gen})
				}
				detector.reset()
				if paused {
					paused = false
					send(voiceEvent{Type: "resume", Generation: gen})
				}
				continue
			}
			edge, pcm := detector.push(msg.PCM)
			switch edge {
			case candidate:
				paused = true
				send(voiceEvent{Type: "pause", Generation: gen})
			case resume:
				paused = false
				send(voiceEvent{Type: "resume", Generation: gen})
			case confirmed:
				advance("superseded_before_dispatch")
				recognizing = false
				send(voiceEvent{Type: "speech", Generation: gen})
			case preview:
				if p.preview {
					recognize(pcm, true)
				}
			case endpoint:
				recognizing = true
				stop(&abortASR)
				if pcm == nil {
					send(voiceEvent{Type: "error", Code: "too_long", Generation: gen})
					continue
				}
				send(voiceEvent{Type: "recognizing", Generation: gen})
				recognize(pcm, false)
			}
		case e := <-updates:
			// Only this completion may release the history writer. A newer
			// playback generation must not hide it or start an overlapping run.
			if e.Code == "history_failed" {
				send(voiceEvent{Type: "fatal", Code: e.Code})
				return
			}
			if e.Type == "recorded" {
				saving = false
				e.Type = "cancelled"
				send(e)
				continue
			}
			if e.Type == "settled" && running == e.Generation {
				running = 0
				deadline = nil
				stop(&abortRun)
				if e.Generation != gen {
					send(voiceEvent{Type: "cancelled", Generation: e.Generation, Code: e.Code})
					continue
				}
			}
			if e.Generation != gen {
				continue
			}
			e.Run = runID
			switch e.Type {
			case "partial":
				if recognizing {
					continue
				}
			case "final":
				stop(&abortASR)
				if len(pending) >= maxVoiceFinals {
					// Reject before acknowledging another final. No silent eviction.
					send(voiceEvent{Type: "fatal", Generation: gen, Code: "queue_full"})
					return
				}
				pending = append(pending, voiceFinal{generation: e.Generation, text: e.Text})
			case "settled":
				if e.Code == "agent_timeout" {
					send(voiceEvent{Type: "error", Generation: gen, Code: e.Code})
					continue
				}
				if e.Text == "" {
					send(voiceEvent{Type: "listening", Generation: gen})
					continue
				}
				e.Type = "reply"
				synthesize(gen, e.Text)
			case "end":
				stop(&abortTTS)
			case "error":
				if e.Code == "tts_failed" {
					stop(&abortTTS)
				}
			}
			send(e)
		case f := <-frames:
			if f.gen != gen {
				continue
			}
			if !started {
				started = true
				playing = gen
				send(voiceEvent{Type: "play", Generation: gen, Run: runID})
			}
			packet := make([]byte, 8+len(f.pcm))
			binary.BigEndian.PutUint32(packet, gen)
			binary.BigEndian.PutUint32(packet[4:], seq)
			seq++
			copy(packet[8:], f.pcm)
			ws.SetWriteDeadline(time.Now().Add(time.Second))
			if ws.WriteMessage(websocket.BinaryMessage, packet) != nil {
				return
			}
			detector.remember(f.pcm)
		}
	}
}

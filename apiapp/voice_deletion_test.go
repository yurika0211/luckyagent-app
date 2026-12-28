package server

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/yurika0211/luckyagent-runtime/session"
)

// Block the response body after receiving the full ASR upload. Start the calls
// in order so each upstream request context can be attributed to one socket,
// even though the speech provider never receives a session identifier.
func TestVoiceCancelBlockedASR(t *testing.T) {
	for _, action := range []string{"delete", "hangup"} {
		t.Run(action, func(t *testing.T) {
			requests := make(chan context.Context, 2)
			f := newVoiceFixture(t, func(w http.ResponseWriter, r *http.Request, n int32) bool {
				if r.URL.Path != recognizePath || n > 2 {
					http.Error(w, "unexpected provider request", http.StatusBadRequest)
					return true
				}
				w.(http.Flusher).Flush()
				requests <- r.Context()
				select {
				case <-r.Context().Done():
				case <-t.Context().Done():
				}
				return true
			})
			block := func(p *voicePeer) context.Context {
				t.Helper()
				p.say()
				p.expect("recognizing", 1)
				select {
				case ctx := <-requests:
					return ctx
				case <-time.After(3 * time.Second):
					t.Fatal("ASR request did not reach the provider")
					return nil
				}
			}

			sessions := f.server.agent.Sessions()
			original, ok := sessions.Get(f.Session)
			if !ok {
				t.Fatal("missing fixture session")
			}
			other := &voiceFixture{
				URL: f.URL, Key: f.Key, server: f.server,
				Session: sessions.NewWithTitle("unrelated voice call").ID,
			}
			target := f.connect(t)
			first := block(target)
			peer := other.connect(t)
			second := block(peer)
			if first.Err() != nil || second.Err() != nil {
				t.Fatal("ASR ended before cancellation")
			}

			started := time.Now()
			if action == "delete" {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, f.URL+"/api/v1/sessions/"+f.Session, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("X-API-Key", f.Key)
				resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("delete: %s", resp.Status)
				}
			} else {
				target.control("hangup", 1)
			}
			select {
			case <-first.Done():
				t.Logf("%s to blocked ASR cancellation on loopback: %v", action, time.Since(started))
			case <-time.After(3 * time.Second):
				t.Fatal("target ASR request survived call termination")
			}

			// Do not send this until cancellation is observed. New speech itself
			// interrupts ASR and could otherwise hide a missing deletion hook.
			sendLateVoiceInput(target)
			target.expectClosed()
			f.waitReleased(t)
			if second.Err() != nil {
				t.Fatal("terminating one call also cancelled the other session's ASR")
			}
			peer.control("interrupt", 1)
			peer.expect("stop", 1)
			peer.expect("listening", 0)
			waitVoiceSignal(t, second.Done())
			peer.control("hangup", 0)
			peer.expectClosed()
			other.waitReleased(t)
			other.userMessages(t)

			if action == "delete" {
				retry := f.dial(t, f.Session, 1)
				if e := retry.expect("fatal", 0); e.Code != "session_missing" {
					t.Fatalf("deleted session admitted again: %+v", e)
				}
				retry.expectClosed()
				if _, ok := sessions.Get(f.Session); ok {
					t.Fatal("deleted session reappeared")
				}
				if err := original.Save(); !errors.Is(err, session.ErrSessionDeleted) {
					t.Fatalf("stale handle save: %v", err)
				}
				for _, name := range []string{f.Session, f.Session + ".meta.json"} {
					if _, err := os.Stat(filepath.Join(sessions.Dir(), name)); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("deleted session storage %q: %v", name, err)
					}
				}
			} else {
				f.userMessages(t)
				f.connect(t).control("hangup", 0)
				f.waitReleased(t)
			}
			if f.asr.Load() != 2 || f.chat.Load() != 0 || f.tts.Load() != 0 {
				t.Fatalf("unexpected provider calls: ASR=%d chat=%d TTS=%d", f.asr.Load(), f.chat.Load(), f.tts.Load())
			}
		})
	}
}

// A write failure is expected on the terminated socket. If the transport
// still accepts data, send a complete utterance with the next valid sequence.
func sendLateVoiceInput(p *voicePeer) {
	var frame [micSize + 4]byte
	for i := range 35 {
		binary.BigEndian.PutUint32(frame[:], p.micSeq)
		p.micSeq++
		if i < 12 {
			for j := 4; j < len(frame); j += 2 {
				binary.LittleEndian.PutUint16(frame[j:], uint16(p.random.IntN(10000)-5000))
			}
		} else {
			clear(frame[4:])
		}
		if err := p.ws.WriteMessage(websocket.BinaryMessage, frame[:]); err != nil {
			return
		}
		if i%4 == 3 {
			time.Sleep(5 * time.Millisecond)
		}
	}
}

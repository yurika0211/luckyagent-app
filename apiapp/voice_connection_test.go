package server

import (
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestVoiceReaderConnection(t *testing.T) {
	dial := func(t *testing.T, input chan voiceInput) (*websocket.Conn, <-chan string, context.CancelFunc) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan string, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upgrader := websocket.Upgrader{}
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			stop := context.AfterFunc(ctx, func() { ws.Close() })
			defer stop()
			done <- readVoice(ctx, ws, input)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(cancel)
		ws, _, err := websocket.DefaultDialer.Dial("ws"+server.URL[4:], nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ws.Close() })
		return ws, done, cancel
	}
	send := func(t *testing.T, ws *websocket.Conn, n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			var frame [micSize + 4]byte
			binary.BigEndian.PutUint32(frame[:4], uint32(i))
			binary.LittleEndian.PutUint16(frame[4:6], uint16(i))
			if err := ws.WriteMessage(websocket.BinaryMessage, frame[:]); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Run("burst_preserves_frame_order", func(t *testing.T) {
		input := make(chan voiceInput, 24)
		ws, done, _ := dial(t, input)
		send(t, ws, 50)
		deadline := time.After(2 * time.Second)
		for len(input) < cap(input) {
			select {
			case reason := <-done:
				t.Fatalf("closed during burst: %s", reason)
			case <-deadline:
				t.Fatal("reader never filled the queue")
			case <-time.After(time.Millisecond):
			}
		}
		for i := 0; i < 50; i++ {
			select {
			case e := <-input:
				if got := binary.LittleEndian.Uint16(e.PCM); got != uint16(i) {
					t.Fatalf("frame %d arrived as %d", i, got)
				}
			case reason := <-done:
				t.Fatalf("closed before frame %d: %s", i, reason)
			case <-deadline:
				t.Fatal("queued frames did not drain")
			}
		}
	})
	t.Run("blocked_consumer_is_bounded", func(t *testing.T) {
		input := make(chan voiceInput, 24)
		ws, done, _ := dial(t, input)
		send(t, ws, 25)
		select {
		case reason := <-done:
			if reason != "input_backpressure" || len(input) != cap(input) {
				t.Fatalf("reason=%s queue=%d", reason, len(input))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocked consumer left the connection open")
		}
	})
	t.Run("hangup_releases_full_queue_and_new_socket_starts_clean", func(t *testing.T) {
		input := make(chan voiceInput, 24)
		ws, done, cancel := dial(t, input)
		send(t, ws, 25)
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for len(input) < cap(input) {
			select {
			case reason := <-done:
				t.Fatalf("closed before cancellation: %s", reason)
			case <-deadline.C:
				t.Fatal("reader never filled the queue")
			case <-tick.C:
			}
		}
		cancel()
		select {
		case reason := <-done:
			if reason != "context_done" {
				t.Fatalf("unexpected cancellation reason %s", reason)
			}
		case <-deadline.C:
			t.Fatal("reader failed to exit after cancellation")
		}
		next := make(chan voiceInput, 1)
		second, _, _ := dial(t, next)
		send(t, second, 1)
		select {
		case e := <-next:
			if got := binary.LittleEndian.Uint16(e.PCM); got != 0 {
				t.Fatalf("replacement socket received stale frame %d", got)
			}
		case <-deadline.C:
			t.Fatal("replacement socket fell out of sequence")
		}
	})
	t.Run("heartbeat_renews_idle_read_deadline", func(t *testing.T) {
		input := make(chan voiceInput, 1)
		ws, done, _ := dial(t, input)
		defer ws.SetWriteDeadline(time.Time{})
		ws.SetWriteDeadline(time.Now().Add(20 * time.Second))
		ws.SetReadDeadline(time.Now().Add(20 * time.Second))
		pongs := make(chan string, 4)
		ws.SetPongHandler(func(data string) error {
			pongs <- data
			return nil
		})
		go func() { _, _, _ = ws.ReadMessage() }()
		now := time.Now()
		for i := 0; i < 4; i++ {
			wait := time.NewTimer(time.Until(now.Add(time.Duration(i) * 5 * time.Second)))
			select {
			case <-wait.C:
			case reason := <-done:
				wait.Stop()
				t.Fatalf("closed despite heartbeats: %s", reason)
			}
			if err := ws.WriteControl(websocket.PingMessage, []byte(strconv.Itoa(i)), time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			select {
			case p := <-pongs:
				if p != strconv.Itoa(i) {
					t.Fatalf("unexpected pong %q", p)
				}
			case reason := <-done:
				t.Fatalf("closed despite heartbeats: %s", reason)
			case <-time.After(2 * time.Second):
				t.Fatal("no pong")
			}
		}
	})
}

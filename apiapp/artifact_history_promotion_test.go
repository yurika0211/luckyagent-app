package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/gateway"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

func TestHistoryRechecksPersistedDeliverableIDs(t *testing.T) {
	s := New(newMinimalTestAgent(t), DefaultServerConfig())
	t.Cleanup(func() { _ = s.Stop() })
	stored := writeDeliverableForTest(t, s.agent, "workspace/deliverables/ab123.txt")
	upload := writeDeliverableForTest(t, s.agent, "uploads/ab123.txt")
	attachments := []gateway.Attachment{
		{FilePath: stored, FileURL: s.artifactURLForPath(stored)},
		{FilePath: upload, FileID: "upload-id"},
		{FilePath: stored, FileURL: "https://example.org/report", FileID: "remote-id"},
		{FileURL: s.artifactURLForPath(stored)},
	}
	rows := s.historyMessages([]provider.Message{{Role: "assistant", Attachments: attachments}})
	got := rows[0].Attachments
	if len(got) != len(attachments) || got[0].FileID != "ab123.txt" || attachments[0].FileID != "" {
		t.Fatalf("unexpected projected attachments: %+v", got)
	}
	for i := 1; i < len(got); i++ {
		if got[i].FileID != attachments[i].FileID {
			t.Errorf("ordinary attachment ID changed: %+v", got[i])
		}
	}
}

func TestSessionHistoryOnlyAttachesDeliveredFiles(t *testing.T) {
	const id = "history-delivered-files"
	const fileName = "report.html"
	const fileURL = "/api/v1/artifacts?path=workspace%2Fdeliverables%2F84e254eec0a6e3d5.html"
	server := seedHistorySession(t, id, 0)
	sess, ok := server.agent.Sessions().Get(id)
	if !ok {
		t.Fatal("session missing")
	}
	// The old text scanner recognizes paths containing this workspace prefix.
	terminalPath := writeDeliverableForTest(t, server.agent, "workspace/.luckyagent/workspace/build-output.html")
	deliveredPath := writeDeliverableForTest(t, server.agent, "workspace/deliverables/84e254eec0a6e3d5.html")
	readResult, err := json.Marshal(map[string]string{"path": terminalPath})
	if err != nil {
		t.Fatal(err)
	}
	sendResult, err := json.Marshal(map[string]string{"file_path": deliveredPath, "file_name": fileName})
	if err != nil {
		t.Fatal(err)
	}
	messages := []provider.Message{
		{Role: "user", Content: "Send me the report."},
		{Role: "assistant", ToolCalls: []provider.ToolCall{
			{ID: "terminal-call", Name: "terminal"},
			{ID: "read-call", Name: "file_read"},
			{ID: "send-call", Name: "file_send"},
		}},
		{Role: "tool", Name: "terminal", ToolCallID: "terminal-call", Content: "Build output:\n" + terminalPath},
		{Role: "tool", Name: "file_read", ToolCallID: "read-call", Content: string(readResult)},
		{Role: "tool", Name: "file_send", ToolCallID: "send-call", Content: string(sendResult)},
		{Role: "assistant", Content: "I sent the report. Build output:\n" + terminalPath},
	}
	for _, message := range messages {
		sess.AddProviderMessage(message)
	}

	page := fetchHistory(t, server, id, "?limit=40&include=full")
	if len(page.Messages) != len(messages) {
		t.Fatalf("got %d messages, want %d", len(page.Messages), len(messages))
	}
	for i, got := range page.Messages {
		if got.Content != messages[i].Content {
			t.Errorf("message %d content = %q, want %q", i, got.Content, messages[i].Content)
		}
		if messages[i].Name != "file_send" && i != len(messages)-1 {
			if len(got.Attachments) != 0 {
				t.Errorf("message %d (%s %s) attachments = %+v, want none", i, got.Role, got.Name, got.Attachments)
			}
			continue
		}
		if len(got.Attachments) != 1 || got.Attachments[0].FileName != fileName || got.Attachments[0].FileURL != fileURL || got.Attachments[0].FileID != filepath.Base(deliveredPath) {
			t.Errorf("message %d (%s %s) attachments = %+v, want only %s at %s", i, got.Role, got.Name, got.Attachments, fileName, fileURL)
		}
	}
	// The same checks on the file path and ID must hold when the tool is hidden.
	got := fetchHistory(t, server, id, "?limit=1").Messages
	if len(got) != 1 || len(got[0].Attachments) != 1 || got[0].Attachments[0].FileID != filepath.Base(deliveredPath) || got[0].Attachments[0].FileURL != fileURL {
		t.Fatalf("wrong delivery on answer-only page: %+v", got)
	}
}

func TestSessionHistoryKeepsUnifiedImageGeneration(t *testing.T) {
	const id = "history-image-generation"
	const fileURL = "/api/v1/artifacts?path=workspace%2Fgenerated-images%2Fpreview.png"
	server := seedHistorySession(t, id, 0)
	sess, ok := server.agent.Sessions().Get(id)
	if !ok {
		t.Fatal("session missing")
	}
	sourcePath := writeDeliverableForTest(t, server.agent, "workspace/source.png")
	generatedPath := writeDeliverableForTest(t, server.agent, "workspace/generated-images/preview.png")
	analysis, err := json.Marshal(map[string]string{"path": sourcePath, "summary": "The source is a diagram."})
	if err != nil {
		t.Fatal(err)
	}
	generation, err := json.Marshal(map[string][]string{"paths": {generatedPath}})
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []provider.Message{
		{Role: "user", Content: "Create a preview of the diagram."},
		{Role: "assistant", ToolCalls: []provider.ToolCall{
			{ID: "analysis", Name: "image"},
			{ID: "generation", Name: "image"},
		}},
		{Role: "tool", Name: "image", ToolCallID: "analysis", Content: string(analysis)},
		{Role: "tool", Name: "image", ToolCallID: "generation", Content: string(generation)},
		{Role: "assistant", Content: "I generated the preview."},
	} {
		sess.AddProviderMessage(message)
	}

	page := fetchHistory(t, server, id, "?limit=3&include=full")
	if len(page.Messages) != 3 {
		t.Fatalf("got %d messages, want the two tool results and final answer", len(page.Messages))
	}
	if got := page.Messages[0]; got.Content != string(analysis) || len(got.Attachments) != 0 {
		t.Errorf("image analysis content=%q attachments=%+v", got.Content, got.Attachments)
	}
	for _, got := range page.Messages[1:] {
		if len(got.Attachments) != 1 {
			t.Errorf("%s attachments = %+v, want the generated image", got.Role, got.Attachments)
			continue
		}
		attachment := got.Attachments[0]
		if attachment.Type != "image" || attachment.FilePath != generatedPath || attachment.FileURL != fileURL || attachment.FileID != "" {
			t.Errorf("%s attachment = %+v, want generated image at %s", got.Role, attachment, fileURL)
		}
	}
}

func TestSessionHistoryRecoversFileSendWithoutToolName(t *testing.T) {
	const id = "history-unnamed-file-send"
	const fileName = "original.html"
	const fileURL = "/api/v1/artifacts?path=workspace%2Fdeliverables%2F90b11e5.html"
	server := seedHistorySession(t, id, 0)
	sess, ok := server.agent.Sessions().Get(id)
	if !ok {
		t.Fatal("session missing")
	}
	path := writeDeliverableForTest(t, server.agent, "workspace/deliverables/90b11e5.html")
	result, err := json.Marshal(map[string]string{"file_path": path, "file_name": fileName})
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []provider.Message{
		{Role: "user", Content: "Send the original file."},
		{Role: "assistant", ToolCalls: []provider.ToolCall{{ID: "send-call", Name: "file_send"}}},
		{Role: "tool", ToolCallID: "send-call", Content: string(result)},
		{Role: "assistant", Content: "I sent the original file."},
		{Role: "user", Content: "Thanks."},
	} {
		sess.AddProviderMessage(message)
	}

	for _, tc := range []struct {
		name     string
		limit    int
		returned int
		hasMore  bool
	}{
		{name: "tool call in page", limit: 40, returned: 4},
		{name: "tool call on earlier page", limit: 2, returned: 2, hasMore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const offset = 1
			query := fmt.Sprintf("?limit=%d&offset=%d&include=full", tc.limit, offset)
			page := fetchHistory(t, server, id, query)
			if page.MessageCount != 5 || page.Limit != tc.limit || page.Offset != offset || page.Returned != tc.returned || page.HasMore != tc.hasMore || len(page.Messages) != tc.returned {
				t.Fatalf("unexpected pagination: %+v", page)
			}
			for _, got := range page.Messages[len(page.Messages)-2:] {
				if len(got.Attachments) != 1 || got.Attachments[0].FileName != fileName || got.Attachments[0].FileURL != fileURL {
					t.Errorf("%s attachments = %+v, want %s at %s", got.Role, got.Attachments, fileName, fileURL)
				}
			}
		})
	}

	t.Run("interrupted lookup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/sessions/"+id+"?limit=2&offset=1&include=full", nil)
		response := httptest.NewRecorder()
		server.handleSessionByID(response, req)
		if response.Code != http.StatusOK || response.Header().Get("ETag") != "" || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("status=%d headers=%v body=%s", response.Code, response.Header(), response.Body.String())
		}
		var page historyPage
		if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		if len(page.Messages) != 2 || page.Messages[0].Content != string(result) || page.Messages[1].Content != "I sent the original file." {
			t.Fatalf("unexpected history page: %+v", page)
		}
	})

	t.Run("call in previous user turn", func(t *testing.T) {
		sess.AddProviderMessage(provider.Message{Role: "tool", ToolCallID: "send-call", Content: string(result)})
		sess.AddProviderMessage(provider.Message{Role: "assistant", Content: "You're welcome."})
		page := fetchHistory(t, server, id, "?limit=2&include=full")
		if len(page.Messages) != 2 {
			t.Fatalf("got %d messages, want 2", len(page.Messages))
		}
		for _, got := range page.Messages {
			if len(got.Attachments) != 0 {
				t.Errorf("%s attachments = %+v, want none for an unmatched call in this turn", got.Role, got.Attachments)
			}
		}
	})
}

// writeDeliverableForTest creates a file under the agent workspace so it is
// reachable through the artifact endpoint, mirroring how file_send stores an
// attachment (random on-disk name, human name reported separately).
func writeDeliverableForTest(t *testing.T, a *agent.Agent, relative string) string {
	t.Helper()
	path := filepath.Join(a.Config().HomeDir(), filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte("<html></html>"), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// TestHistoryPromotesFileSendAttachmentToAssistant is the regression for #611:
// a delivered file must land on the assistant answer, not only inside the
// collapsed file_send tool card.
func TestHistoryPromotesFileSendAttachmentToAssistant(t *testing.T) {
	a := createTestAgent(t)
	s := New(a, DefaultServerConfig())
	path := writeDeliverableForTest(t, a, "workspace/deliverables/84e254eec0a6e3d5.html")

	toolContent := `{"file_name":"pelican-bike.html","mime_type":"text/html; charset=utf-8","file_size":17755,` +
		`"file_path":"` + path + `",` +
		`"file_url":"/api/v1/artifacts?path=workspace%2Fdeliverables%2F84e254eec0a6e3d5.html"}`

	messages := s.historyMessages([]provider.Message{
		{Role: "user", Content: "帮我做一个 html"},
		{Role: "assistant", Content: "我来做", ToolCalls: []provider.ToolCall{{ID: "call_1", Name: "file_send"}}},
		{Role: "tool", Name: "file_send", ToolCallID: "call_1", Content: toolContent},
		{Role: "assistant", Content: "已发送 pelican-bike.html"},
	})

	answer := messages[len(messages)-1]
	if len(answer.Attachments) != 1 {
		t.Fatalf("assistant attachments = %+v, want the delivered file", answer.Attachments)
	}
	attachment := answer.Attachments[0]
	if attachment.FileName != "pelican-bike.html" {
		t.Fatalf("display name = %q, want pelican-bike.html (not the hashed on-disk name)", attachment.FileName)
	}
	if attachment.FileURL == "" {
		t.Fatalf("attachment url is empty: %+v", attachment)
	}
	if toolRow := messages[2]; len(toolRow.Attachments) != 1 {
		t.Fatalf("tool row attachments = %+v, want the card kept for the expanded tool call", toolRow.Attachments)
	}
}

// A tool that only reports a URL has no local path to stat. The live websocket
// path still shows the file, so history must not silently drop it.
func TestHistoryKeepsFileSendAttachmentWhenOnlyURLIsReported(t *testing.T) {
	a := createTestAgent(t)
	s := New(a, DefaultServerConfig())

	toolContent := `{"file_name":"pelican-bike.html","mime_type":"text/html; charset=utf-8","file_size":17755,` +
		`"file_url":"/api/v1/artifacts?path=workspace%2Fdeliverables%2F84e254eec0a6e3d5.html"}`

	messages := s.historyMessages([]provider.Message{
		{Role: "user", Content: "帮我做一个 html"},
		{Role: "assistant", Content: "我来做", ToolCalls: []provider.ToolCall{{ID: "call_1", Name: "file_send"}}},
		{Role: "tool", Name: "file_send", ToolCallID: "call_1", Content: toolContent},
		{Role: "assistant", Content: "已发送 pelican-bike.html"},
	})

	toolRow := messages[2]
	if len(toolRow.Attachments) != 1 || toolRow.Attachments[0].FileURL == "" {
		t.Fatalf("tool row attachments = %+v, want one url-only attachment", toolRow.Attachments)
	}
	if toolRow.Attachments[0].FileName != "pelican-bike.html" {
		t.Fatalf("url-only display name = %q, want pelican-bike.html", toolRow.Attachments[0].FileName)
	}
	answer := messages[len(messages)-1]
	if len(answer.Attachments) != 1 {
		t.Fatalf("assistant attachments = %+v, want the url-only deliverable", answer.Attachments)
	}
}

// Commentary rows that still call tools must not own the deliverable.
func TestHistoryPromotionSkipsIntermediateAssistantRows(t *testing.T) {
	a := createTestAgent(t)
	s := New(a, DefaultServerConfig())
	path := writeDeliverableForTest(t, a, "workspace/deliverables/interleaved.html")

	messages := s.historyMessages([]provider.Message{
		{Role: "user", Content: "做个页面"},
		{Role: "assistant", Content: "先写文件", ToolCalls: []provider.ToolCall{{ID: "call_1", Name: "file_send"}}},
		{Role: "tool", Name: "file_send", ToolCallID: "call_1", Content: `{"file_path":"` + path + `"}`},
		{Role: "assistant", Content: "再看看别的", ToolCalls: []provider.ToolCall{{ID: "call_2", Name: "file_read"}}},
		{Role: "tool", Name: "file_read", ToolCallID: "call_2", Content: `{"content":"ok"}`},
		{Role: "assistant", Content: "做好了"},
	})

	if len(messages[3].Attachments) != 0 {
		t.Fatalf("intermediate assistant attachments = %+v, want none", messages[3].Attachments)
	}
	final := messages[len(messages)-1]
	if len(final.Attachments) != 1 {
		t.Fatalf("final answer attachments = %+v, want the deliverable", final.Attachments)
	}
}

// The assistant row may already carry the same artifact through a MEDIA
// directive. Promotion must not add a second card.
func TestHistoryPromotionDoesNotDuplicateExistingAttachment(t *testing.T) {
	a := createTestAgent(t)
	s := New(a, DefaultServerConfig())
	path := writeDeliverableForTest(t, a, "workspace/deliverables/directive.html")

	messages := s.historyMessages([]provider.Message{
		{Role: "user", Content: "做个页面"},
		{Role: "assistant", Content: "写好了", ToolCalls: []provider.ToolCall{{ID: "call_1", Name: "file_send"}}},
		{Role: "tool", Name: "file_send", ToolCallID: "call_1", Content: `{"file_path":"` + path + `"}`},
		{Role: "assistant", Content: "做好了\nMEDIA:" + path},
	})

	final := messages[len(messages)-1]
	if len(final.Attachments) != 1 {
		t.Fatalf("final answer attachments = %+v, want a single deduplicated card", final.Attachments)
	}
}

// A turn that never produced a final answer must not lose the file: the tool
// row keeps its card.
func TestHistoryKeepsToolAttachmentWhenTurnHasNoAnswer(t *testing.T) {
	a := createTestAgent(t)
	s := New(a, DefaultServerConfig())
	path := writeDeliverableForTest(t, a, "workspace/deliverables/interrupted.html")

	messages := s.historyMessages([]provider.Message{
		{Role: "user", Content: "做个页面"},
		{Role: "assistant", Content: "写好了", ToolCalls: []provider.ToolCall{{ID: "call_1", Name: "file_send"}}},
		{Role: "tool", Name: "file_send", ToolCallID: "call_1", Content: `{"file_path":"` + path + `"}`},
	})

	if len(messages[2].Attachments) != 1 {
		t.Fatalf("tool row attachments = %+v, want the card preserved", messages[2].Attachments)
	}
}

func TestSessionHistoryAnswerAtPageBoundary(t *testing.T) {
	const id = "history-attachment-boundary"
	const url = "/api/v1/artifacts?path=workspace%2Fdeliverables%2F0123456789abcdef.html"
	const payload = `{"file_name":"sample.html","file_url":"` + url + `","file_size":17,"mime_type":"text/html"}`
	s := seedHistorySession(t, id, 0)
	sess, ok := s.agent.Sessions().Get(id)
	if !ok {
		t.Fatal("missing session")
	}
	for _, msg := range []provider.Message{
		{Role: "user", Content: "test", Attachments: []gateway.Attachment{{FileName: "upload.txt", FileURL: "/api/v1/artifacts?path=uploads%2Fupload.txt"}}},
		{Role: "assistant", ToolCalls: []provider.ToolCall{{ID: "c1", Name: "file_send"}}},
		{Role: "tool", ToolCallID: "c1", Name: "file_send", Content: payload},
		{Role: "assistant", Content: "done"},
	} {
		sess.AddProviderMessage(msg)
	}
	for i := 0; i < 39; i++ {
		sess.AddProviderMessage(provider.Message{Role: "user", Content: "later turn"})
	}
	full := fetchHistory(t, s, id, "?limit=50&include=full")
	if len(full.Messages) != 43 || len(full.Messages[0].Attachments) != 1 || full.Messages[0].Attachments[0].FileName != "upload.txt" {
		t.Fatal("invalid reference page or missing upload")
	}
	if len(full.Messages[2].Attachments) != 1 || len(full.Messages[3].Attachments) != 1 || full.Messages[3].Attachments[0].FileURL != url {
		t.Fatal("invalid reference page")
	}
	for _, q := range []struct {
		query         string
		count, offset int
	}{
		{"?limit=40&include=full", 40, 0},
		{"?limit=40", 40, 0},
		{"?limit=1&offset=39&include=full", 1, 39},
	} {
		page := fetchHistory(t, s, id, q.query)
		if page.Returned != q.count || len(page.Messages) != q.count || page.MessageCount != 43 ||
			page.Offset != q.offset || !page.HasMore || page.Messages[0].Content != "done" {
			t.Fatalf("%s changed page bounds", q.query)
		}
		if got := page.Messages[0].Attachments; len(got) != 1 || got[0].FileName != "sample.html" || got[0].FileURL != url {
			t.Errorf("%s: got %d attachments, want same file as limit=50", q.query, len(got))
		}
	}
}

func TestSessionHistoryDeliveryLookbackStopsAtTurnBoundary(t *testing.T) {
	const id = "history-attachment-turns"
	s := seedHistorySession(t, id, 0)
	sess, ok := s.agent.Sessions().Get(id)
	if !ok {
		t.Fatal("missing session")
	}
	const first = `{"file_name":"first.txt","file_url":"/api/v1/artifacts?path=first.txt"}`
	const second = `{"file_name":"second.txt","file_url":"/api/v1/artifacts?path=second.txt"}`
	sess.AddProviderMessage(provider.Message{Role: "user", Content: "files"})
	sess.AddProviderMessage(provider.Message{Role: "assistant", ToolCalls: []provider.ToolCall{{ID: "first", Name: "file_send"}}})
	sess.AddProviderMessage(provider.Message{Role: "tool", ToolCallID: "first", Content: first})
	for i := 0; i < defaultHistoryLimit; i++ {
		sess.AddProviderMessage(provider.Message{Role: "tool", Name: "file_read", Content: `{"file_url":"/api/v1/artifacts?path=unrelated.txt"}`})
	}
	sess.AddProviderMessage(provider.Message{Role: "assistant", Content: "progress", ToolCalls: []provider.ToolCall{{ID: "second", Name: "file_send"}}})
	sess.AddProviderMessage(provider.Message{Role: "tool", ToolCallID: "second", Content: second})
	sess.AddProviderMessage(provider.Message{Role: "assistant", Content: "done"})
	for _, limit := range []int{1, 2, 3} {
		page := fetchHistory(t, s, id, fmt.Sprintf("?limit=%d&include=full", limit))
		if len(page.Messages) != limit {
			t.Fatal("wrong page length")
		}
		if got := page.Messages[limit-1].Attachments; len(got) != 2 || got[0].FileName != "first.txt" || got[1].FileName != "second.txt" {
			t.Errorf("limit=%d: missing or reordered deliveries: %+v", limit, got)
		}
		if limit == 3 && len(page.Messages[0].Attachments) != 0 {
			t.Error("intermediate assistant claimed the attachment")
		}
	}
	sess.AddProviderMessage(provider.Message{Role: "assistant", Content: "later answer"})
	if p := fetchHistory(t, s, id, "?limit=1"); len(p.Messages[0].Attachments) != 0 {
		t.Error("previous answer's deliveries repeated")
	}
	sess.AddProviderMessage(provider.Message{Role: "tool", Name: "file_send", Content: first})
	sess.AddProviderMessage(provider.Message{Role: "user", Content: "new turn"})
	sess.AddProviderMessage(provider.Message{Role: "assistant", Content: "fresh"})
	if p := fetchHistory(t, s, id, "?limit=1"); len(p.Messages[0].Attachments) != 0 {
		t.Error("previous turn's delivery crossed user boundary")
	}
}

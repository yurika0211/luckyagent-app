package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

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

package server

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-app/appservice"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

const syntheticQueueText = `Error: {"code":"tool_schema_queued","executed":false}`

func TestSchemaQueuedSSEFrames(t *testing.T) {
	call := chatEventFrame(agent.ChatEvent{Type: agent.ChatEventToolCall, Name: "terminal", ToolCallID: "a"})
	if call["tool_call_id"] != "a" || call["type"] != "act" || call["status"] != nil || call["success"] != nil {
		t.Fatal(call)
	}
	for _, tc := range []struct {
		status, output string
		success        bool
	}{
		{agent.ToolStatusSchemaQueued, syntheticQueueText, false},
		{"error", syntheticQueueText, false},
		{"ok", syntheticQueueText, false},
		{"", syntheticQueueText, false},
		{"", "legacy", true},
		{"ok", "fresh", true},
		{"timeout", "", false},
	} {
		result := chatEventFrame(agent.ChatEvent{Type: agent.ChatEventToolResult, Name: "terminal", ToolCallID: "a", ToolStatus: tc.status, Result: tc.output})
		if result["tool_call_id"] != "a" || result["type"] != "observe" || result["success"] != tc.success || result["result"] != tc.output {
			t.Fatal(result)
		}
		if status, _ := result["status"].(string); status != tc.status {
			t.Fatal(result)
		}
		if (result["display"] == appservice.ToolSchemaQueuedDisplay) != (tc.status == agent.ToolStatusSchemaQueued) {
			t.Fatal(result)
		}
	}
}

func TestSchemaQueuedHistoryAndTraceHTTP(t *testing.T) {
	a := createTestAgent(t)
	cfg := DefaultServerConfig()
	cfg.Addr = "127.0.0.1:0"
	s := New(a, cfg)
	defer s.Stop()
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	sess := a.Sessions().Ensure("schema-status-http")
	call := func(run, id, args string) provider.Message {
		return provider.Message{Role: "assistant", RunID: run, ToolCalls: []provider.ToolCall{{ID: id, Name: "terminal", Arguments: args}}}
	}
	result := func(run, id, status, content string) provider.Message {
		return provider.Message{Role: "tool", RunID: run, ToolCallID: id, Name: "terminal", Status: status, Content: content}
	}
	for _, msg := range []provider.Message{
		{Role: "user", Content: "synthetic"},
		call("one", "a", "original"),
		call("two", "a", "other"),
		result("one", "a", agent.ToolStatusSchemaQueued, syntheticQueueText),
		result("two", "a", "error", syntheticQueueText),
		call("one", "b", "fresh"),
		result("one", "b", "ok", "real output"),
		result("one", "unexpected", "", syntheticQueueText),
		call("one", "unused", "unresolved"),
		result("one", "unmatched", "timeout", "no reply"),
	} {
		if err := sess.AddProviderMessageWithError(msg); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Save(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	get := func(suffix string, out any) {
		t.Helper()
		res, err := client.Get("http://" + s.config.Addr + "/api/v1/sessions/" + sess.ID + suffix)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatal(res.StatusCode)
		}
		if err := json.NewDecoder(res.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
	for _, suffix := range []string{"?include=full", "?limit=7"} {
		var history struct{ Messages []provider.Message }
		get(suffix, &history)
		row := history.Messages[len(history.Messages)-7]
		if row.Status != "tool_schema_queued" || row.ToolCallID != "a" || row.RunID != "one" || row.Content != syntheticQueueText {
			t.Fatal(row)
		}
	}
	var trace struct {
		Tools               []sessionTraceRecord
		Successes, Failures int
		Count               int     `json:"total_calls"`
		Pending             int     `json:"pending_calls"`
		Queued              int     `json:"queued_calls"`
		Rate                float64 `json:"success_rate"`
	}
	get("/tools", &trace)
	if trace.Count != 6 || len(trace.Tools) != 6 || trace.Pending != 1 || trace.Queued != 1 || trace.Successes != 1 || trace.Failures != 3 || trace.Rate != 0.25 {
		t.Fatalf("trace: %+v", trace)
	}
	first, foreign, retry := trace.Tools[0], trace.Tools[1], trace.Tools[2]
	if first.RunID != "one" || first.ID != "a" || first.Arguments != "original" || first.Result != syntheticQueueText || first.Status != agent.ToolStatusSchemaQueued || first.Success || first.Error != "" || first.Annotation != appservice.ToolSchemaQueuedDisplay {
		t.Fatalf("queued: %+v", first)
	}
	if foreign.RunID != "two" || foreign.ID != "a" || foreign.Status != "error" || foreign.Success || foreign.Arguments != "other" {
		t.Fatal(foreign)
	}
	if retry.RunID != "one" || retry.ID != "b" || retry.Arguments != "fresh" || retry.Status != "ok" || !retry.Success {
		t.Fatal(retry)
	}
	if trace.Tools[3].Status != "failed" || trace.Tools[4].Status != "pending" || trace.Tools[5].ID != "unmatched" {
		t.Fatal(trace.Tools)
	}
}

func TestSchemaQueuedTraceLegacyAndUntrustedOutput(t *testing.T) {
	calls := []provider.ToolCall{{Name: "terminal", Arguments: "a"}}
	records := sessionToolTraceRecords([]provider.Message{
		{Role: "assistant", ToolCalls: calls},
		{Role: "tool", Name: "terminal", Content: "output"},
		{Role: "assistant", ToolCalls: calls},
		{Role: "user", Content: "next"},
		{Role: "tool", Name: "terminal", Content: syntheticQueueText, Status: "ok"},
		{Role: "tool", Name: "terminal", Content: syntheticQueueText, Status: agent.ToolStatusSchemaQueued},
	}, map[string]string{"terminal": "attempted action"})
	if len(records) != 4 || !records[0].Success || records[1].Status != "pending" || records[2].Success || records[2].Status == agent.ToolStatusSchemaQueued || records[3].Annotation != appservice.ToolSchemaQueuedDisplay {
		t.Fatalf("legacy or conflicting output: %+v", records)
	}
}

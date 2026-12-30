package websocket

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/openui"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

func newTestWebWidgetHandler(started chan<- agent.UserTurnInput) *AgentHandler {
	runtime := &stubAgentRuntime{
		tools: tool.NewRegistry(),
		chatStreamInputFn: func(ctx context.Context, _ string, input agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
			if started != nil {
				started <- input
			}
			out := make(chan agent.ChatEvent, 1)
			out <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "done"}
			close(out)
			return out, nil
		},
	}
	return NewAgentHandler(runtime)
}

func TestHandleUIActionAcceptsHtmlAndWebWidgetActions(t *testing.T) {
	cases := []struct {
		name     string
		nodeType string
		props    map[string]any
		wire     map[string]any
		wantText []string
	}{
		{
			name:     "WebWidget with payload",
			nodeType: "WebWidget",
			props:    map[string]any{"html": "<div>widget</div>", "title": "表单组件"},
			wire: map[string]any{
				"tree_id":   "tree-ww",
				"widget_id": "widget-1",
				"payload":   map[string]any{"step": "submit", "count": 2},
			},
			wantText: []string{"[OpenUI action]", "表单组件", `"step":"submit"`, "tree-ww", "widget-1"},
		},
		{
			name:     "Html with action_id",
			nodeType: "Html",
			props:    map[string]any{"content": "<button>Go</button>", "label": "HTML 按钮"},
			wire: map[string]any{
				"tree_id":   "tree-ww",
				"widget_id": "widget-1",
				"action_id": "act-html-1",
			},
			wantText: []string{"[OpenUI action]", "HTML 按钮", `"action_id":"act-html-1"`},
		},
		{
			name:     "WebWidget with operation",
			nodeType: "WebWidget",
			props:    map[string]any{"source": "<section>ok</section>"},
			wire: map[string]any{
				"tree_id":   "tree-ww",
				"widget_id": "widget-1",
				"operation": "filter_changed",
			},
			wantText: []string{"[OpenUI action]", "filter_changed", `"operation":"filter_changed"`, "widget-1"},
		},
		{
			name:     "WebWidget with apply operation and payload",
			nodeType: "WebWidget",
			props:    map[string]any{"markup": "<div>apply</div>"},
			wire: map[string]any{
				"tree_id":   "tree-ww",
				"widget_id": "widget-1",
				"operation": "apply",
				"payload":   map[string]any{"selected": true},
			},
			wantText: []string{"[OpenUI action]", `"operation":"apply"`, `"selected":true`},
		},
		{
			name:     "Html with values only",
			nodeType: "Html",
			props:    map[string]any{"html": "<form></form>"},
			wire: map[string]any{
				"tree_id":   "tree-ww",
				"widget_id": "widget-1",
				"values":    map[string]any{"filter": "recent"},
			},
			wantText: []string{"[OpenUI action]", `"filter":"recent"`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan agent.UserTurnInput, 1)
			h := newTestWebWidgetHandler(started)
			h.recordUIDelta("ui-session", openui.Delta{
				TreeID: "tree-ww",
				State:  openui.StateComplete,
				Nodes: []openui.Node{{
					ID:     "widget-1",
					Type:   tc.nodeType,
					Policy: openui.PolicyInspect,
					Props:  tc.props,
				}},
			})
			client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 16)}
			data, err := json.Marshal(tc.wire)
			if err != nil {
				t.Fatal(err)
			}
			h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "ww-1", Data: data})

			select {
			case input := <-started:
				for _, want := range tc.wantText {
					if !strings.Contains(input.RoutingText, want) {
						t.Fatalf("RoutingText = %q, want substring %q", input.RoutingText, want)
					}
				}
			case <-time.After(2 * time.Second):
				t.Fatal("validated webwidget action did not start a run")
			}
			if !h.WaitSession(client.SessionID, 2*time.Second) {
				t.Fatal("webwidget action run did not finish")
			}
		})
	}
}

func TestHandleUIActionRejectsDisabledReadonlyExpiredInvalidPayloadAndMissing(t *testing.T) {
	t.Run("allow_actions false", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-1",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-disabled",
				Type:   "WebWidget",
				Policy: openui.PolicyInspect,
				Props:  map[string]any{"html": "<div/>", "allow_actions": false},
			}},
		})
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data, _ := json.Marshal(map[string]any{"tree_id": "tree-1", "widget_id": "w-disabled", "action_id": "a1"})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m1", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "not an action")
	})

	t.Run("allowActions false camelCase", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-1",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-disabled-camel",
				Type:   "Html",
				Policy: openui.PolicyInspect,
				Props:  map[string]any{"html": "<div/>", "allowActions": false},
			}},
		})
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data, _ := json.Marshal(map[string]any{"tree_id": "tree-1", "widget_id": "w-disabled-camel", "operation": "click"})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m2", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "not an action")
	})

	t.Run("policy readonly", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-1",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-readonly",
				Type:   "WebWidget",
				Policy: "readonly",
				Props:  map[string]any{"html": "<div/>"},
			}},
		})
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data, _ := json.Marshal(map[string]any{"tree_id": "tree-1", "widget_id": "w-readonly", "payload": map[string]any{"k": "v"}})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m3", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "not an action")
	})

	t.Run("empty action_id operation payload and values", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-1",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-1",
				Type:   "WebWidget",
				Policy: openui.PolicyInspect,
				Props:  map[string]any{"html": "<div/>"},
			}},
		})
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data := []byte(`{"tree_id":"tree-1","widget_id":"w-1","payload":null}`)
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m4", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "not an action")
	})

	t.Run("expired TTL", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-expired",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-1",
				Type:   "WebWidget",
				Policy: openui.PolicyInspect,
				Props:  map[string]any{"html": "<div/>"},
			}},
		})
		h.mu.Lock()
		entry := h.uiTrees["ui-session"]["tree-expired"]
		entry.updatedAt = time.Now().Add(-openUIActionTTL - time.Second)
		h.uiTrees["ui-session"]["tree-expired"] = entry
		h.mu.Unlock()

		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data, _ := json.Marshal(map[string]any{"tree_id": "tree-expired", "widget_id": "w-1", "action_id": "a1"})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m5", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "unavailable or expired")
	})

	t.Run("invalid payload JSON", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-1",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-1",
				Type:   "WebWidget",
				Policy: openui.PolicyInspect,
				Props:  map[string]any{"html": "<div/>"},
			}},
		})
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		raw := []byte(`{"tree_id":"tree-1","widget_id":"w-1","payload":{invalid}`)
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m6", Data: raw})
		assertUIActionError(t, client, "INVALID_DATA", "invalid ui action")

		if _, ok := findUIWebWidgetAction(openui.Node{ID: "w-1", Type: "WebWidget", Policy: openui.PolicyInspect}, openui.Action{
			TreeID:   "tree-1",
			WidgetID: "w-1",
			Payload:  json.RawMessage(`{invalid`),
		}); ok {
			t.Fatal("findUIWebWidgetAction should reject invalid JSON payload")
		}
	})

	t.Run("oversized payload", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-1",
			State:  openui.StateComplete,
			Nodes: []openui.Node{{
				ID:     "w-1",
				Type:   "WebWidget",
				Policy: openui.PolicyInspect,
				Props:  map[string]any{"html": "<div/>"},
			}},
		})
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data, _ := json.Marshal(map[string]any{
			"tree_id":   "tree-1",
			"widget_id": "w-1",
			"payload":   map[string]any{"blob": strings.Repeat("a", 70000)},
		})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m7", Data: data})
		assertUIActionError(t, client, "INVALID_DATA", "exceeds")
	})

	t.Run("missing tree or missing widget", func(t *testing.T) {
		h := newTestWebWidgetHandler(nil)
		client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 4)}
		data, _ := json.Marshal(map[string]any{"tree_id": "no-tree", "widget_id": "w-1", "action_id": "a1"})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m8", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "unavailable")

		h.recordUIDelta("ui-session", openui.Delta{
			TreeID: "tree-present",
			State:  openui.StateComplete,
			Nodes:  []openui.Node{{ID: "w-1", Type: "Html", Policy: openui.PolicyInspect, Props: map[string]any{"html": "<p>ok</p>"}}},
		})
		data, _ = json.Marshal(map[string]any{"tree_id": "tree-present", "widget_id": "missing-widget", "action_id": "a1"})
		h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "m9", Data: data})
		assertUIActionError(t, client, "UI_ACTION_REJECTED", "not an action")
	})
}

func TestFormatWebWidgetActionPromptRedactsAndBounds(t *testing.T) {
	started := make(chan agent.UserTurnInput, 1)
	h := newTestWebWidgetHandler(started)
	h.recordUIDelta("ui-session", openui.Delta{
		TreeID: "tree-sec",
		State:  openui.StateComplete,
		Nodes: []openui.Node{{
			ID:     "widget-sec",
			Type:   "WebWidget",
			Policy: openui.PolicyInspect,
			Props:  map[string]any{"html": "<div/>", "title": "Auth https://alice:superpass@example.com"},
		}},
	})
	client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 16)}
	largeText := strings.Repeat("hello-world-", 300)
	data, err := json.Marshal(map[string]any{
		"tree_id":   "tree-sec",
		"widget_id": "widget-sec",
		"action_id": "act-sec",
		"operation": "submit",
		"values": map[string]any{
			"api_key": "secret-key-123",
			"note":    "Bearer my-jwt-token-xyz",
		},
		"payload": map[string]any{
			"token":   "ghp_secretToken123456",
			"raw":     "sk-projSecretKey9999",
			"content": largeText,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "sec-1", Data: data})

	select {
	case input := <-started:
		prompt := input.RoutingText
		for _, leaked := range []string{"superpass", "secret-key-123", "my-jwt-token-xyz", "ghp_secretToken123456", "sk-projSecretKey9999"} {
			if strings.Contains(prompt, leaked) {
				t.Fatalf("prompt leaked secret %q: %s", leaked, prompt)
			}
		}
		if !strings.Contains(prompt, "[REDACTED]") {
			t.Fatalf("expected [REDACTED] in prompt: %s", prompt)
		}
		if !strings.Contains(prompt, `"truncated":true`) {
			t.Fatalf("expected bounded truncation marker in prompt: %s", prompt)
		}
		if len(prompt) > maxWebWidgetPromptActionBytes+512 {
			t.Fatalf("prompt length %d exceeded bound", len(prompt))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("webwidget action did not start a run")
	}
	if !h.WaitSession(client.SessionID, 2*time.Second) {
		t.Fatal("webwidget action run did not finish")
	}
}

func TestHandleUIActionBackwardCompatibilityActionsAndChart(t *testing.T) {
	started := make(chan agent.UserTurnInput, 2)
	h := newTestWebWidgetHandler(started)
	h.recordUIDelta("ui-session", openui.Delta{
		TreeID: "tree-compat",
		State:  openui.StateWaitingInput,
		Nodes: []openui.Node{
			{
				ID:     "choices",
				Type:   "Actions",
				Policy: openui.PolicyMutate,
				Props: map[string]any{
					"items": []any{map[string]any{"id": "go", "label": "继续"}},
				},
			},
			{
				ID:   "chart-1",
				Type: "Chart",
				Props: map[string]any{
					"chart_id":       "trend",
					"schema_version": 1,
					"data_version":   2,
					"mode":           "teaching",
					"kind":           "line",
					"series":         []any{},
				},
			},
		},
	})
	client := &Client{ID: "web", SessionID: "ui-session", Send: make(chan *Message, 16)}

	choiceData, _ := json.Marshal(UIActionData{
		TreeID:   "tree-compat",
		WidgetID: "go",
		Values:   map[string]any{"label": "继续"},
	})
	h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "compat-choice", Data: choiceData})
	select {
	case input := <-started:
		if !strings.Contains(input.RoutingText, "The user selected \"继续\"") {
			t.Fatalf("unexpected choice prompt: %q", input.RoutingText)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("choice action did not start a run")
	}
	if !h.WaitSession(client.SessionID, 2*time.Second) {
		t.Fatal("choice run did not finish")
	}

	chartData, _ := json.Marshal(UIActionData{
		TreeID:        "tree-compat",
		WidgetID:      "chart-1",
		ActionID:      "chart-act-1",
		ChartID:       "trend",
		SchemaVersion: 1,
		DataVersion:   2,
		Operation:     "apply",
		Values:        map[string]any{"window": "7d"},
	})
	h.HandleMessage(client, &Message{Type: TypeUIAction, SessionID: client.SessionID, ID: "compat-chart", Data: chartData})
	select {
	case input := <-started:
		if !strings.Contains(input.RoutingText, "The user applied chart parameters") || !strings.Contains(input.RoutingText, `"chart_id":"trend"`) {
			t.Fatalf("unexpected chart prompt: %q", input.RoutingText)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("chart action did not start a run")
	}
	if !h.WaitSession(client.SessionID, 2*time.Second) {
		t.Fatal("chart run did not finish")
	}
}

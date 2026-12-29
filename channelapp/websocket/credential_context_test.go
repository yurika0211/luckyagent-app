package websocket

import (
	"context"
	"testing"

	"github.com/yurika0211/lucky-agent/agent"
	transport "github.com/yurika0211/luckyagent-api"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

type credentialMarker struct{}
type credentialProbe struct {
	*stubAgentRuntime
	replied bool
}

func (p *credentialProbe) RespondApprovalWithInput(ctx context.Context, provider, id, decision, input string) (tool.PendingApproval, error) {
	p.replied = ctx.Value(credentialMarker{}) == "server" && decision == "allow_session" && id == "once"
	return tool.PendingApproval{}, nil
}
func TestCredentialContextOnChatAndResolution(t *testing.T) {
	p := &credentialProbe{stubAgentRuntime: &stubAgentRuntime{}}
	h := &AgentHandler{agent: p}
	h.SetCredentialContext(func(ctx context.Context, principal transport.Principal) context.Context {
		if principal.ID() != "" {
			t.Fatal("unverified identity")
		}
		return agent.WithCredentialPrincipal(context.WithValue(ctx, credentialMarker{}, "server"), "synthetic")
	})
	c := &Client{SessionID: "demo", ID: "not-a-principal", Send: make(chan *Message, 4)}
	ctx := h.bindRetrievalConnection(context.Background(), c, nil, nil)
	if ctx.Value(credentialMarker{}) != "server" {
		t.Fatal("credential binder lost")
	}
	m, err := NewMessage(TypeApprovalResponse, "demo", ApprovalResponseData{Provider: "runtime", RequestID: "once", Decision: "allow_session"})
	if err != nil {
		t.Fatal(err)
	}
	h.handleApprovalResponse(c, m)
	if !p.replied {
		t.Fatal("resolver bypassed host context")
	}
}

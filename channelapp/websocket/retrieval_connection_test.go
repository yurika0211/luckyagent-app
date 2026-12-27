package websocket

import (
	"context"
	"testing"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

type connectionTestKey struct{}
type connectionProbe struct {
	*sessionHandoffRuntime
	owner, execution *session.Session
	received         string
}

func (p *connectionProbe) WithRetrievalConnection(ctx context.Context, id string, owner, execution *session.Session) context.Context {
	p.owner, p.execution = owner, execution
	return context.WithValue(ctx, connectionTestKey{}, id)
}
func (p *connectionProbe) RunLoopWithSessionInput(ctx context.Context, s *session.Session, _ agent.UserTurnInput, _ agent.LoopConfig) (*agent.LoopResult, error) {
	if s == p.execution {
		p.received = ctx.Value(connectionTestKey{}).(string)
	}
	return &agent.LoopResult{Response: "ok"}, nil
}
func (p *connectionProbe) ChatWithSessionStreamForSession(ctx context.Context, s *session.Session, _ agent.UserTurnInput, _ agent.LoopConfig) (<-chan agent.ChatEvent, error) {
	if s == p.execution {
		p.received = ctx.Value(connectionTestKey{}).(string)
	}
	ch := make(chan agent.ChatEvent, 1)
	ch <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "ok"}
	close(ch)
	return ch, nil
}
func TestRetrievalConnectionHandoff(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sess := mgr.New()
	stub := &stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}
	for _, stream := range []bool{false, true} {
		for _, concurrent := range []bool{false, true} {
			for _, id := range []string{"ws-A", "ws-B", ""} {
				probe := &connectionProbe{sessionHandoffRuntime: &sessionHandoffRuntime{stubAgentRuntime: stub}, received: "unset"}
				h := NewAgentHandler(probe)
				client := &Client{SessionID: sess.ID, ID: id, Send: make(chan *Message, 16)}
				data := ChatData{Message: "untrusted client ID"}
				run := h.syncChatRunConcurrent
				if stream {
					run = h.streamChatRunConcurrent
				}
				if err := run(context.Background(), client, data, "untrusted parent", "", concurrent); err != nil {
					t.Fatal(err)
				}
				if probe.received != id || probe.owner != sess || probe.execution == nil || (probe.execution != sess) != concurrent {
					t.Fatalf("wrong connection or session handle: stream=%v concurrent=%v id=%q", stream, concurrent, id)
				}
			}
		}
	}
	ctx := context.Background()
	if NewAgentHandler(stub).bindRetrievalConnection(ctx, &Client{}, sess, sess) != ctx {
		t.Fatal("legacy runtime changed")
	}
}

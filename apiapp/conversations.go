package server

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	transport "github.com/yurika0211/luckyagent-api"
	"github.com/yurika0211/luckyagent-orchestrator/autonomy"
	"github.com/yurika0211/luckyagent-runtime/logger"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/sandbox"
	"github.com/yurika0211/luckyagent-runtime/session"
)

const localConversationOwner = "local-runtime-owner"

type conversationService struct {
	store  *session.ConversationDelivery
	mu     sync.Mutex
	last   map[string]session.ConversationTask
	cancel context.CancelFunc
	done   chan struct{}

	returnRequests atomic.Uint64
	returnOffers   atomic.Uint64
	returnNanos    atomic.Uint64
}

func (s *Server) initConversations(home string) {
	if home == "" {
		return
	}
	store, err := session.OpenConversationDelivery(filepath.Join(home, "runtime", "conversation-delivery.db"))
	if err != nil {
		logger.Warn("conversation delivery unavailable", "error", err)
		return
	}
	s.conversations = &conversationService{store: store, last: make(map[string]session.ConversationTask)}
}

func (s *Server) startConversationProjection() {
	c := s.conversations
	q := s.conversationQueue()
	if c == nil || q == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel, c.done = cancel, make(chan struct{})
	ticker := time.NewTicker(5 * time.Second)
	go func() {
		defer close(c.done)
		defer ticker.Stop()
		var previousFailure bool
		for {
			c.mu.Lock()
			err := s.projectConversationTasks(ctx, q)
			c.mu.Unlock()
			if err != nil && !previousFailure && ctx.Err() == nil {
				logger.Warn("conversation delivery will retry", "error", err)
			}
			previousFailure = err != nil
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *Server) stopConversationProjection() {
	if c := s.conversations; c != nil && c.cancel != nil {
		c.cancel()
		<-c.done
	}
}

func (s *Server) closeConversations() error {
	if c := s.conversations; c != nil {
		return c.store.Close()
	}
	return nil
}

func (s *Server) conversationQueue() *autonomy.TaskQueue {
	if s.agent == nil || s.agent.Autonomy() == nil {
		return nil
	}
	return s.agent.Autonomy().Queue()
}

func (s *Server) conversationOwner(principal transport.Principal) string {
	if principal.Configured() {
		return "key:" + principal.ID()
	}
	if len(s.config.APIKeys) == 0 {
		return localConversationOwner
	}
	// When keys are configured, the transport only supplies an
	// unconfigured principal for an authenticated, locally-issued QR key.
	if principal.ID() != "" {
		return s.behaviorConversationOwner()
	}
	return ""
}

func (s *Server) behaviorConversationOwner() string {
	if len(s.config.APIKeys) == 0 {
		return localConversationOwner
	}
	return "key:" + transport.CredentialBucketKey(s.config.APIKeys[0])
}

func (s *Server) mainConversation(ctx context.Context, owner string) (string, error) {
	c := s.conversations
	if c == nil || owner == "" || s.agent == nil || s.agent.Sessions() == nil {
		return "", nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	id, err := c.store.MainID(ctx, owner, true)
	if err != nil || id == "" {
		return id, err
	}
	sess, exists := s.agent.Sessions().Get(id)
	if !exists {
		sess = s.agent.Sessions().Ensure(id)
		sess.SetTitle("主会话")
	}
	// The API owns this session. Do not inherit the service checkout or a
	// shared artifact root. Existing workspaces and sandbox grants stay intact.
	var workspace string
	if sess.GetCwd() == "" {
		switch s.agent.SandboxMode() {
		case sandbox.ModeWorkspaceWrite, sandbox.ModeIso:
			home := s.agent.Config().HomeDir()
			if !filepath.IsAbs(home) {
				return "", fmt.Errorf("main conversation requires an absolute home")
			}
			workspace, err = os.MkdirTemp(home, "main-workspace-")
			if err != nil {
				return "", err
			}
			sess.SetCwd(workspace)
		}
	}
	if !exists || workspace != "" {
		if err := sess.SaveMetadata(); err != nil {
			if workspace != "" && sess.GetCwd() == workspace {
				sess.SetCwd("")
				_ = os.Remove(workspace) // only our newly created, empty directory
			}
			return "", err
		}
	}
	return id, nil
}

func (s *Server) allowConversation(ctx context.Context, principal transport.Principal, id string) bool {
	// Worker sessions routed to a protected main conversation inherit its owner.
	if q := s.conversationQueue(); q != nil && id != "" && !strings.HasPrefix(id, session.MainConversationPrefix) {
		if task, ok := q.DeliveryByExecution(id); ok {
			if task.ScopeID != "" && (s.conversationOwner(principal) != s.behaviorConversationOwner() ||
				!s.taskGrantValid(ctx, task)) {
				return false
			}
			id = task.DeliverySessionID
		}
	}
	if !strings.HasPrefix(id, session.MainConversationPrefix) {
		return true
	}
	owner := s.conversationOwner(principal)
	if s.conversations == nil || owner == "" {
		return false
	}
	stored, err := s.conversations.store.MainOwner(ctx, id)
	return err == nil && stored == owner
}

func (s *Server) canReadConversation(r *http.Request, id string) bool {
	return s.allowConversation(r.Context(), transport.AuthenticatedPrincipal(r.Context()), id)
}

func (s *Server) handleMainConversation(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.conversations == nil {
		s.sendError(w, "conversation delivery unavailable", http.StatusServiceUnavailable, "")
		return
	}
	id, err := s.mainConversation(r.Context(), s.conversationOwner(transport.AuthenticatedPrincipal(r.Context())))
	if err != nil {
		s.sendError(w, "main conversation unavailable", http.StatusServiceUnavailable, "")
		return
	}
	if id == "" {
		s.sendError(w, "main conversation not found", http.StatusNotFound, "")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.sendJSON(w, http.StatusOK, transport.MainConversationResponse{SessionID: id})
}

func (s *Server) projectConversationTasks(ctx context.Context, q *autonomy.TaskQueue) error {
	for _, task := range q.DeliveryTasks() {
		if err := s.projectConversationTask(ctx, task); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) taskGrantValid(ctx context.Context, task autonomy.TaskDeliverySnapshot) bool {
	return s.deliveryGrantValid(ctx, task.ScopeID, task.ID)
}

func (s *Server) deliveryGrantValid(ctx context.Context, scopeID, taskID string) bool {
	if scopeID == "" {
		return true
	}
	if s.behaviorStore == nil || scopeID != s.behaviorScopeID {
		return false
	}
	binding, err := s.behaviorStore.GetProactiveTaskBinding(ctx, taskID)
	if err != nil || binding.ScopeID != scopeID || binding.GrantGeneration == 0 {
		return false
	}
	ok, err := s.behaviorStore.CanReadTaskBinding(ctx, binding)
	return err == nil && ok
}

func (s *Server) projectConversationTask(ctx context.Context, task autonomy.TaskDeliverySnapshot) error {
	view := conversationTaskView(task)
	if !s.taskGrantValid(ctx, task) {
		view.Title, view.Summary, view.ExecutionSessionID = "", "", ""
		view.Status = "withheld"
	}
	c := s.conversations
	if earlier, exists := c.last[task.ID]; exists && earlier == view {
		return nil
	}
	if err := c.store.ProjectTask(ctx, view, time.Now()); err != nil {
		return err
	}
	c.last[task.ID] = view
	return nil
}

func conversationTaskView(task autonomy.TaskDeliverySnapshot) session.ConversationTask {
	title, _ := behavior.SanitizeAndRedactSummary(task.Title, 80)
	out := session.ConversationTask{
		TaskID: task.ID, Title: title, ExecutionSessionID: task.ExecutionSessionID, OriginSessionID: task.OriginSessionID,
		DeliverySessionID: task.DeliverySessionID, DeliveryScopeID: task.ScopeID,
		RunGeneration: task.RunGeneration, Status: string(task.State),
	}
	switch task.State {
	case autonomy.TaskReady:
		out.Status = "queued"
	case autonomy.TaskInProgress:
		out.Status = "running"
	case autonomy.TaskDone:
		out.Status = "unverified"
		if task.Verified && !task.HasError && (task.ScopeID == "" || task.ObservedToolResult) {
			if summary, ok := behavior.SanitizeAndRedactSummary(task.Result, 280); ok {
				out.Status, out.Summary = "completed", summary
			}
		}
	case autonomy.TaskBlocked:
		switch task.OutcomeKind {
		case autonomy.OutcomeWaitingApproval, autonomy.OutcomeCancelled:
			out.Status = task.OutcomeKind
		case autonomy.OutcomeUnverified:
			out.Status = "unverified"
		case autonomy.OutcomePartial:
			out.Status = "partial"
			out.Summary, _ = behavior.SanitizeAndRedactSummary(task.Result, 280)
		}
	}
	return out
}

func (s *Server) handleConversationDelivery(w http.ResponseWriter, r *http.Request, id string, action string) {
	c := s.conversations
	if c == nil {
		s.sendError(w, "conversation delivery unavailable", http.StatusServiceUnavailable, "")
		return
	}
	ctx := r.Context()
	w.Header().Set("Cache-Control", "no-store")
	if action == "" && r.Method == http.MethodGet {
		inbox, err := c.store.Inbox(ctx, id, 40)
		if err == nil {
			items := inbox.Items[:0]
			for _, item := range inbox.Items {
				if item.Status == "withheld" || !s.deliveryGrantValid(ctx, item.DeliveryScopeID, item.TaskID) {
					continue
				}
				items = append(items, item)
			}
			inbox.Items = items
		}
		s.conversationResult(w, inbox, err)
		return
	}
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	switch action {
	case "read":
		var req transport.ConversationReadRequest
		if !s.decodeConversation(w, r, &req) {
			return
		}
		ok, err := c.store.AckInbox(ctx, id, req.Through)
		s.conversationResult(w, map[string]bool{"acked": ok}, err)
	case "cancel":
		var req transport.ConversationCancelRequest
		if !s.decodeConversation(w, r, &req) {
			return
		}
		s.stopConversationTask(w, r, id, req.TaskID)
	default:
		s.sendError(w, "conversation delivery route not found", http.StatusNotFound, "")
	}
}

func (s *Server) stopConversationTask(w http.ResponseWriter, r *http.Request, id, taskID string) {
	ctx := r.Context()
	c := s.conversations
	c.mu.Lock()
	defer c.mu.Unlock()
	q := s.conversationQueue()
	if q == nil || s.agent.Autonomy().Pool() == nil {
		s.sendError(w, "task queue unavailable", http.StatusServiceUnavailable, "")
		return
	}
	task, ok := q.DeliveryTask(taskID)
	if !ok || task.DeliverySessionID != id {
		s.sendError(w, "task not found for this conversation", http.StatusNotFound, "")
		return
	}
	err := s.agent.Autonomy().Pool().StopTask(taskID, "cancelled by the user")
	if err != nil {
		s.conversationResult(w, nil, err)
		return
	}
	task, ok = q.DeliveryTask(taskID)
	if !ok || task.OutcomeKind != autonomy.OutcomeCancelled {
		s.sendError(w, "task is already terminal", http.StatusConflict, "")
		return
	}
	s.conversationResult(w, map[string]bool{"cancelled": true}, s.projectConversationTask(ctx, task))
}

func (s *Server) handleConversationReturn(w http.ResponseWriter, r *http.Request, sess *session.Session, action string) {
	c := s.conversations
	if c == nil || !strings.HasPrefix(sess.ID, session.MainConversationPrefix) {
		s.sendError(w, "main conversation not found", http.StatusNotFound, "")
		return
	}
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	ctx := r.Context()
	now := time.Now()
	w.Header().Set("Cache-Control", "no-store")
	switch action {
	case "claim":
		var req transport.ConversationReturnRequest
		if !s.decodeConversation(w, r, &req) || !validConversationDevice(w, req.DeviceID) {
			return
		}
		if req.Mode != "quiet" && req.Mode != "brief" {
			s.sendError(w, "invalid return mode", http.StatusBadRequest, "")
			return
		}
		c.returnRequests.Add(1)
		defer func() { c.returnNanos.Add(uint64(time.Since(now))) }()
		var interval time.Duration
		var recap string
		var recapAt time.Time
		if req.LowFrequency {
			interval = 24 * time.Hour
		}
		if req.Mode == "brief" {
			current, updated := sess.Recap()
			recap, _ = behavior.SanitizeAndRedactSummary(current, 160)
			if updated != nil {
				recapAt = *updated
			}
		}
		c.mu.Lock()
		offer, err := c.store.ClaimReturn(ctx, sess.ID, req.DeviceID, now, interval, recap, recapAt, req.Mode == "brief")
		if offer != nil && !s.returnTasksCurrent(ctx, offer.Items) {
			_, err = c.store.SettleReturn(ctx, sess.ID, req.DeviceID, offer.Ticket, time.Now(), false)
			offer = nil
		}
		c.mu.Unlock()
		if offer != nil {
			c.returnOffers.Add(1)
		}
		s.conversationResult(w, map[string]any{"offer": offer}, err)
	case "ack":
		var req transport.ConversationReturnAck
		if !s.decodeConversation(w, r, &req) || !validConversationDevice(w, req.DeviceID) {
			return
		}
		c.mu.Lock()
		items, err := c.store.ReturnTasks(ctx, sess.ID, req.DeviceID, req.Ticket)
		if err == nil {
			var shown bool
			shown, err = c.store.SettleReturn(ctx, sess.ID, req.DeviceID, req.Ticket, now, req.Show && s.returnTasksCurrent(ctx, items))
			c.mu.Unlock()
			s.conversationResult(w, map[string]bool{"shown": shown}, err)
		} else {
			c.mu.Unlock()
			s.conversationResult(w, nil, err)
		}
	case "feedback":
		var req transport.ConversationReturnFeedback
		if !s.decodeConversation(w, r, &req) {
			return
		}
		if req.Helpful == nil && req.Intrusive == nil {
			s.sendError(w, "feedback is required", http.StatusBadRequest, "")
			return
		}
		ok, err := c.store.ReturnFeedback(ctx, sess.ID, req.Ticket, req.Helpful, req.Intrusive)
		s.conversationResult(w, map[string]bool{"recorded": ok}, err)
	default:
		s.sendError(w, "conversation return route not found", http.StatusNotFound, "")
	}
}

func (s *Server) returnTasksCurrent(ctx context.Context, items []session.ConversationTask) bool {
	q := s.conversationQueue()
	for _, item := range items {
		if !s.deliveryGrantValid(ctx, item.DeliveryScopeID, item.TaskID) {
			return false
		}
		if q != nil {
			task, ok := q.DeliveryTask(item.TaskID)
			item.Sequence = 0
			if ok && conversationTaskView(task) != item {
				return false
			}
		}
	}
	return true
}

func validConversationDevice(w http.ResponseWriter, id string) bool {
	if id == "" || len(id) > 120 || id != strings.TrimSpace(id) {
		transport.SendError(w, "invalid device id", http.StatusBadRequest, "")
		return false
	}
	return true
}

func (s *Server) decodeConversation(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := jsonAPI.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(dst); err != nil {
		s.sendError(w, "invalid conversation request", http.StatusBadRequest, "")
		return false
	}
	return true
}

func (s *Server) conversationResult(w http.ResponseWriter, payload any, err error) {
	if err != nil {
		logger.Warn("conversation delivery request failed", "error", err)
		s.sendError(w, "conversation delivery unavailable", http.StatusServiceUnavailable, "")
		return
	}
	s.sendJSON(w, http.StatusOK, payload)
}

func (s *Server) conversationMetrics() string {
	if c := s.conversations; c != nil {
		return fmt.Sprintf("conversation_return_claims_total %d\nconversation_return_offers_total %d\nconversation_return_claim_seconds_sum %.6f\n",
			c.returnRequests.Load(), c.returnOffers.Load(), float64(c.returnNanos.Load())/float64(time.Second))
	}
	return ""
}

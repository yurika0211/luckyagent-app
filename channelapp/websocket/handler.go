package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	transport "github.com/yurika0211/luckyagent-api"
	"mime"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-app/appservice"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/gateway"
	luckycollector "github.com/yurika0211/luckyagent-runtime/gateway/collector"
	"github.com/yurika0211/luckyagent-runtime/logger"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

type agentRuntime interface {
	Chat(ctx context.Context, userInput string) (string, error)
	ChatWithSession(ctx context.Context, sessionID, userInput string) (string, error)
	ChatWithSessionStream(ctx context.Context, sessionID, userInput string) (<-chan agent.ChatEvent, error)
	ChatWithSessionInput(ctx context.Context, sessionID string, input agent.UserTurnInput) (string, error)
	ChatWithSessionStreamInput(ctx context.Context, sessionID string, input agent.UserTurnInput) (<-chan agent.ChatEvent, error)
	Sessions() *session.Manager
	Tools() *tool.Registry
	RespondApprovalWithInput(ctx context.Context, providerName, approvalID, decision, input string) (tool.PendingApproval, error)
}

type runtimeConfigProvider interface {
	Config() *config.Manager
}

type taskRelationPlanner interface {
	PlanTaskRelation(context.Context, []string, string) (agent.TaskRelationPlan, error)
}

type progressFeedbackRuntime interface {
	ProgressFeedbackWithPrompt(ctx context.Context, userInput string, round int, observations []string, presentationPrompt string) (string, error)
}

type queuedRun struct {
	id       string
	parentID string
	data     ChatData
	resume   bool
	// parallel is set only after the main model's dependency decision. It lets
	// independent same-session work overlap while ordinary turns remain FIFO.
	parallel bool
	// waiting is set when the model named a dependency. An idle session must
	// not treat that as permission to start the dependent step.
	waiting bool
	// planned is true once task relation planning has completed (or was not needed).
	planned bool
	// planning is true while an async PlanTaskRelation call is in flight.
	planning bool
	// dependsOn records the dependency IDs or task descriptions this run waits on.
	dependsOn []string
	// awaitResume is set only for work discovered after a process restart. It
	// remains visible and queryable, but a reconnect or a new chat cannot start
	// it without an explicit ResumeSession call.
	awaitResume bool
	// held is set when the user stopped this run. Restart and re-entry must
	// not release it until ResumeSession is called for this run.
	held bool
	// child marks a delegated task that shares the session runner. Stopping
	// the main task must not cancel it.
	child bool
	// resuming is set for the one continue that has already started this run.
	// A second continue returns failure and does not start another copy.
	resuming bool
	client   *Client
	// Bind an accepted turn to its original handle. A deleted session ID may
	// later be reused, but queued work must not create or adopt that new session.
	session *session.Session
	// Protected by AgentHandler.mu. Storage failures must win over cancellation
	// caused by stopping an execution whose output could not be persisted.
	persistErr error
}

type sessionRunner struct {
	queue         []*queuedRun
	active        *queuedRun
	cancel        context.CancelFunc
	cancelled     bool
	activeRuns    map[string]*queuedRun
	cancels       map[string]context.CancelFunc
	cancelledRuns map[string]bool
	planCancel    context.CancelFunc
}

func ensureRunnerMaps(runner *sessionRunner) {
	if runner.activeRuns == nil {
		runner.activeRuns = make(map[string]*queuedRun)
	}
	if runner.cancels == nil {
		runner.cancels = make(map[string]context.CancelFunc)
	}
	if runner.cancelledRuns == nil {
		runner.cancelledRuns = make(map[string]bool)
	}
}

func runnerHasActive(runner *sessionRunner) bool {
	return runner != nil && (runner.active != nil || len(runner.activeRuns) > 0)
}

type clientReplayLock struct {
	mu    sync.Mutex
	users int
}

// AgentHandler 将 WebSocket 消息桥接到 Agent Loop
type AgentHandler struct {
	credentialContext func(context.Context, transport.Principal) context.Context
	agent             agentRuntime
	pending           map[string]context.CancelFunc // sessionID → cancel
	done              map[string]chan struct{}      // sessionID → handler goroutine completion
	runners           map[string]*sessionRunner
	cancelledWork     map[string][]string
	store             *runStore
	eventSink         func(string, *Message)
	lucky             *luckycollector.Lucky
	uiTrees           map[string]map[string]uiTreeEntry
	charts            *chartLifecycle
	taskWaits         map[string]string
	pendingCharts     map[string]pendingChartApply

	recoveryMu      sync.Mutex
	started         bool
	recoveryPending bool
	recovered       map[[2]string]bool

	replays    map[*Client]*clientReplayLock
	runReplays map[string]*clientReplayLock
	historyMus map[string]*sync.Mutex
	mu         sync.Mutex
}

// NewAgentHandler 创建 Agent 消息处理器
func NewAgentHandler(a agentRuntime) *AgentHandler {
	storeRoot := ""
	if provider, ok := a.(runtimeConfigProvider); ok && provider.Config() != nil {
		storeRoot = filepath.Join(provider.Config().HomeDir(), "runtime", "websocket")
	}
	chartRoot := ""
	if storeRoot != "" {
		chartRoot = filepath.Join(storeRoot, "charts")
	}
	return &AgentHandler{
		agent:         a,
		pending:       make(map[string]context.CancelFunc),
		done:          make(map[string]chan struct{}),
		runners:       make(map[string]*sessionRunner),
		cancelledWork: map[string][]string{},
		store:         newRunStore(storeRoot),
		lucky:         luckycollector.NewLucky(),
		uiTrees:       make(map[string]map[string]uiTreeEntry),
		charts:        newChartLifecycle(chartRoot),
		historyMus:    make(map[string]*sync.Mutex),
	}
}

// SetEventSink makes agent output independent from the client that submitted it.
// The HTTP server wires this to Hub.SendToSession so reconnecting clients receive
// the same durable stream.
func (h *AgentHandler) SetEventSink(sink func(string, *Message)) {
	h.mu.Lock()
	h.eventSink = sink
	h.mu.Unlock()
}

func runnerActiveCount(runner *sessionRunner) int {
	if runner == nil {
		return 0
	}
	count := len(runner.activeRuns)
	if runner.active != nil {
		if _, ok := runner.activeRuns[runner.active.id]; !ok {
			count++
		}
	}
	return count
}

func (h *AgentHandler) maxConcurrentRuns() int {
	const defaultMaxConcurrent = 3
	if provider, ok := h.agent.(runtimeConfigProvider); ok && provider != nil && provider.Config() != nil {
		if n := provider.Config().Get().Delegate.MaxConcurrent; n > 0 {
			return n
		}
	}
	return defaultMaxConcurrent
}

func (h *AgentHandler) sessionHistoryMu(sessionID string) *sync.Mutex {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.historyMus == nil {
		h.historyMus = make(map[string]*sync.Mutex)
	}
	mu := h.historyMus[sessionID]
	if mu == nil {
		mu = &sync.Mutex{}
		h.historyMus[sessionID] = mu
	}
	return mu
}

func (h *AgentHandler) clearTaskWaitsLocked(sessionID string) {
	prefix := sessionID + "\n"
	for k := range h.taskWaits {
		if strings.HasPrefix(k, prefix) {
			delete(h.taskWaits, k)
		}
	}
}

func (h *AgentHandler) isSessionDeleted(sessionID string, bound *session.Session) bool {
	if bound != nil {
		if _, err := bound.GetMessagesWithError(1); errors.Is(err, session.ErrSessionDeleted) {
			return true
		}
	}
	if h.agent != nil && h.agent.Sessions() != nil {
		if sess, ok := h.agent.Sessions().Get(sessionID); ok && sess != nil {
			if _, err := sess.GetMessagesWithError(1); errors.Is(err, session.ErrSessionDeleted) {
				return true
			}
		}
	}
	return false
}

func (h *AgentHandler) sessionExists(sessionID string) bool {
	if h.agent == nil || h.agent.Sessions() == nil {
		return true
	}
	sess, ok := h.agent.Sessions().Get(sessionID)
	if !ok || sess == nil {
		return false
	}
	if _, err := sess.GetMessagesWithError(1); errors.Is(err, session.ErrSessionDeleted) {
		return false
	}
	return true
}

func (h *AgentHandler) taskCanRunParallel(sessionID, next string) bool {
	parallel, _, _ := h.planTaskRelation(context.Background(), sessionID, next, nil)
	return parallel
}

func (h *AgentHandler) planTaskRelation(ctx context.Context, sessionID, next string, bound *session.Session) (bool, []string, string) {
	if h.isSessionDeleted(sessionID, bound) {
		return false, nil, ""
	}
	h.mu.Lock()
	runner := h.runners[sessionID]
	if runner != nil && runner.cancelled {
		h.mu.Unlock()
		return false, nil, ""
	}
	var active []string
	var activeIDs []string
	if runner != nil {
		seen := map[string]struct{}{}
		add := func(run *queuedRun) {
			if run == nil {
				return
			}
			if run.id != "" {
				activeIDs = append(activeIDs, run.id)
			}
			text := strings.TrimSpace(run.data.Message)
			if text == "" {
				return
			}
			if _, ok := seen[text]; ok {
				return
			}
			seen[text] = struct{}{}
			active = append(active, text)
		}
		add(runner.active)
		for _, run := range runner.activeRuns {
			add(run)
		}
	}
	cancelled := map[string]bool{}
	if runner != nil {
		for id, stopped := range runner.cancelledRuns {
			if !stopped {
				continue
			}
			// startNext records every live run as false. Only a run that is no
			// longer executing counts as cancelled input for the planner.
			if _, live := runner.activeRuns[id]; live {
				continue
			}
			if runner.active != nil && runner.active.id == id {
				continue
			}
			cancelled[id] = true
			active = append(active, id)
			for _, run := range append(append([]*queuedRun{}, runner.queue...), runner.active) {
				if run != nil && run.id == id {
					text := strings.TrimSpace(run.data.Message)
					if text != "" {
						cancelled[text] = true
						active = append(active, text)
					}
				}
			}
		}
	}
	remembered := append([]string{}, h.cancelledWork[sessionID]...)
	h.mu.Unlock()
	for _, item := range remembered {
		active = append(active, item)
		cancelled[item] = true
	}
	if len(active) == 0 {
		return true, nil, ""
	}
	planner, ok := h.agent.(taskRelationPlanner)
	if !ok || planner == nil {
		// No planner means FIFO wait while active work runs; do not mark as
		// explicitly dependency-blocked unless a planner named a dependency.
		return false, nil, ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil || h.isSessionDeleted(sessionID, bound) {
		return false, nil, ""
	}
	planCtx, planCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer planCancel()
	plan, err := planner.PlanTaskRelation(planCtx, active, next)
	if ctx.Err() != nil || h.isSessionDeleted(sessionID, bound) {
		return false, nil, ""
	}
	collectDeps := func() []string {
		var deps []string
		for _, dep := range plan.DependsOn {
			if t := strings.TrimSpace(dep); t != "" {
				deps = append(deps, t)
			}
		}
		if len(deps) == 0 {
			h.mu.Lock()
			if r := h.runners[sessionID]; r != nil && r.active != nil {
				if msg := strings.TrimSpace(r.active.data.Message); msg != "" {
					deps = append(deps, msg)
				} else if r.active.id != "" {
					deps = append(deps, r.active.id)
				}
			}
			h.mu.Unlock()
		}
		return deps
	}
	if err != nil || !plan.Parallel {
		h.rememberTaskWait(sessionID, next, plan)
		return false, collectDeps(), h.taskWaitMessage(sessionID, next)
	}
	for _, dep := range plan.DependsOn {
		if cancelled[dep] || cancelled[strings.TrimSpace(dep)] {
			h.rememberTaskWait(sessionID, next, plan)
			return false, collectDeps(), h.taskWaitMessage(sessionID, next)
		}
	}
	if len(plan.DependsOn) != 0 {
		h.rememberTaskWait(sessionID, next, plan)
		return false, collectDeps(), h.taskWaitMessage(sessionID, next)
	}
	return true, nil, ""
}

func (h *AgentHandler) rememberTaskWait(sessionID, next string, plan agent.TaskRelationPlan) {
	if h == nil {
		return
	}
	reason := strings.TrimSpace(plan.Reason)
	if reason == "" {
		reason = "dependent work stays queued"
	}
	waiting := strings.Join(plan.DependsOn, ",")
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.taskWaits == nil {
		h.taskWaits = map[string]string{}
	}
	if waiting == "" {
		if runner := h.runners[sessionID]; runner != nil && runner.active != nil {
			waiting = strings.TrimSpace(runner.active.data.Message)
		}
	}
	if waiting == "" {
		return
	}
	h.taskWaits[sessionID+"\n"+strings.TrimSpace(next)] = "waiting for " + waiting + ": " + reason
}

func (h *AgentHandler) taskWaitMessage(sessionID, next string) string {
	if h == nil {
		return ""
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.taskWaits[sessionID+"\n"+strings.TrimSpace(next)]
}

func (h *AgentHandler) takeTaskWait(sessionID, next string) string {
	message := h.taskWaitMessage(sessionID, next)
	if message == "" {
		return ""
	}
	h.mu.Lock()
	delete(h.taskWaits, sessionID+"\n"+strings.TrimSpace(next))
	h.mu.Unlock()
	return message
}

// staleRunTTL is how long a queued or running websocket checkpoint may sit
// before a process restart refuses to resume it. Discovery still lists it;
// Start marks it interrupted so the next boot does not pick it up.
const staleRunTTL = 30 * time.Minute

// Start restores queued and interrupted runs after the runtime process starts.
func (h *AgentHandler) Start() {
	h.recoverRuns(false)
}

func (h *AgentHandler) recoverRuns(retryOnly bool) {
	// Serialize retries without holding h.mu during disk I/O. A partial
	// scan must not permanently mark startup complete or re-queue healthy
	// runs which were already resumed or cancelled.
	h.recoveryMu.Lock()
	defer h.recoveryMu.Unlock()
	if h.started || (retryOnly && !h.recoveryPending) {
		return
	}
	runs, err := h.store.RestoreableWithError()
	h.recoveryPending = err != nil
	if err != nil {
		logger.Warn("websocket startup recovery incomplete", "error", err)
		if h.recovered == nil {
			h.recovered = make(map[[2]string]bool)
		}
	}
	now := time.Now()
	for _, persisted := range runs {
		key := [2]string{persisted.SessionID, persisted.ID}
		if h.recovered[key] {
			continue
		}
		if h.recoveryPending {
			h.recovered[key] = true
		}
		if runIsStale(persisted, now, staleRunTTL) {
			h.expireStaleRun(persisted, now)
			continue
		}
		data := ChatData{
			Message:     persisted.Message,
			Stream:      persisted.Stream,
			MaxIter:     persisted.MaxIter,
			ProfileID:   persisted.ProfileID,
			Attachments: persisted.Attachments,
		}
		run := &queuedRun{id: persisted.ID, parentID: persisted.ParentID, data: data, awaitResume: true}
		if strings.HasPrefix(persisted.Message, heldRunPrefix) {
			run.held = true
			run.data.Message = strings.TrimPrefix(run.data.Message, heldRunPrefix)
		}
		if h.agent != nil && h.agent.Sessions() != nil {
			run.session = h.agent.Sessions().Ensure(persisted.SessionID)
		}
		if persisted.TaskID != "" {
			run.data.Message = "继续前台任务 " + persisted.TaskID
			run.data.Attachments = nil
			run.resume = true
		}
		h.mu.Lock()
		runner := h.runners[persisted.SessionID]
		if runner == nil {
			runner = &sessionRunner{}
			h.runners[persisted.SessionID] = runner
		}
		// Chats accepted while a failed startup scan was being repaired
		// already belong to the live runner.
		known := runner.activeRuns[run.id] != nil
		for _, queued := range runner.queue {
			if queued != nil && queued.id == run.id {
				known = true
				break
			}
		}
		if !known {
			runner.queue = append(runner.queue, run)
		}
		h.mu.Unlock()
	}
	if !h.recoveryPending {
		h.started = true
		h.recovered = nil
	}
}

// ResumeSession explicitly releases one restart-recovered run for execution.
// It is intentionally separate from Start and reconnect handling so polling or
// resubmitting the original request cannot authorize another provider call.
func (h *AgentHandler) ResumeSession(sessionID, runID string) bool {
	sessionID = strings.TrimSpace(sessionID)
	runID = strings.TrimSpace(runID)
	if sessionID == "" {
		return false
	}
	h.recoverRuns(true)
	h.mu.Lock()
	runner := h.runners[sessionID]
	if runner == nil {
		h.mu.Unlock()
		return false
	}
	resumed := false
	for _, run := range runner.queue {
		if runID != "" && run.id != runID {
			continue
		}
		if !run.awaitResume && !run.held {
			continue
		}
		if run.held {
			h.mu.Unlock()
			note, blocked := h.releaseHeldWorktree(sessionID, run.id)
			h.mu.Lock()
			if runner = h.runners[sessionID]; runner == nil {
				h.mu.Unlock()
				return false
			}
			if blocked {
				h.mu.Unlock()
				h.emit(run.client, sessionID, run.id, terminalStatus(sessionID, run.parentID, run.id, "conflict: "+note))
				return false
			}
		}
		if run.resuming {
			h.mu.Unlock()
			return false
		}
		run.resuming = true
		run.awaitResume = false
		run.held = false
		resumed = true
		break
	}
	h.mu.Unlock()
	if !resumed {
		return false
	}
	h.startNext(sessionID)
	h.mu.Lock()
	if runner = h.runners[sessionID]; runner != nil {
		for _, run := range runner.queue {
			if runID == "" || run.id == runID {
				run.resuming = false
			}
		}
		for _, run := range runner.activeRuns {
			if run != nil && (runID == "" || run.id == runID) {
				run.resuming = false
			}
		}
	}
	h.mu.Unlock()
	return true
}

// EnqueueBackgroundTaskResult hands a completed background delegate back to
// the main model in its owning session. The stable handoff id makes repeated
// task events and reconnects idempotent; the ordinary session runner keeps the
// handoff behind a user reply that is already in progress.
func (h *AgentHandler) EnqueueBackgroundTaskResult(sessionID, taskID, description, result string) bool {
	sessionID = strings.TrimSpace(sessionID)
	taskID = strings.TrimSpace(taskID)
	if h == nil || h.agent == nil || sessionID == "" || taskID == "" {
		return false
	}
	runID := "handoff-" + taskID
	failed := handoffReportsFailure(result)
	message := fmt.Sprintf("A background delegated task has reached a terminal state. Review its evidence in the original session and report the result; do not claim success without checking failures or missing deliverables.\nTask: %s\nResult:\n%s", strings.TrimSpace(description), trimRunMessage(result, 12000))
	if failed {
		message = fmt.Sprintf("A background delegated task failed. Report the failure. Do not describe this task as done or successful.\nTask: %s\nError:\n%s", strings.TrimSpace(description), trimRunMessage(result, 12000))
	}
	run := &queuedRun{id: runID, parentID: taskID, data: ChatData{Message: message, Stream: true}, resume: false, parallel: false, child: true}
	if sessions := h.agent.Sessions(); sessions != nil {
		run.session, _ = sessions.Get(sessionID)
		if run.session == nil {
			return false
		}
	}
	h.mu.Lock()
	runner := h.runners[sessionID]
	busy := runnerHasActive(runner)
	if busy && runner != nil {
		for _, queued := range runner.queue {
			if queued.id == runID {
				h.mu.Unlock()
				return true
			}
		}
	}
	h.mu.Unlock()
	stored, created, err := h.store.CreateRun(persistedRun{
		ID: runID, SessionID: sessionID, ParentID: taskID, Message: message,
		Stream: true, State: "queued", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !created {
		return created && stored.ID == runID
	}
	h.mu.Lock()
	runner = h.runners[sessionID]
	if runner == nil {
		runner = &sessionRunner{}
		h.runners[sessionID] = runner
	}
	runner.queue = append(runner.queue, run)
	busy = runnerHasActive(runner)
	h.mu.Unlock()
	if !busy {
		h.startNext(sessionID)
	}
	return true
}

func handoffReportsFailure(result string) bool {
	lower := strings.ToLower(result)
	return strings.Contains(lower, "status=failed") || strings.Contains(lower, "\"status\":\"failed\"") || strings.Contains(lower, "error=")
}

func trimRunMessage(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 || len(value) <= limit {
		return value
	}
	return value[:limit] + "\n[truncated]"
}

func runIsStale(run persistedRun, now time.Time, ttl time.Duration) bool {
	stamp := run.UpdatedAt
	if stamp.IsZero() {
		stamp = run.CreatedAt
	}
	if stamp.IsZero() {
		return true
	}
	return now.Sub(stamp) > ttl
}

func (h *AgentHandler) expireStaleRun(run persistedRun, now time.Time) {
	age := now.Sub(run.UpdatedAt)
	if run.UpdatedAt.IsZero() {
		age = now.Sub(run.CreatedAt)
	}
	logger.Warn("expire stale websocket run", "session_id", run.SessionID, "run_id", run.ID, "state", run.State, "age", age.String())
	if err := h.store.UpdateRun(run.SessionID, run.ID, func(record *persistedRun) {
		record.State = "interrupted"
	}); err != nil {
		logger.Warn("persist stale websocket run failed", "session_id", run.SessionID, "run_id", run.ID, "error", err)
	}
}

// HandleMessage 处理来自 WebSocket 客户端的消息
func (h *AgentHandler) HandleMessage(client *Client, msg *Message) {
	switch msg.Type {
	case TypeChat:
		h.handleChat(client, msg)
	case TypeLucky:
		h.handleLucky(client, msg)
	case TypeCancel:
		h.handleCancel(client, msg)
	case TypeApprovalResponse:
		h.handleApprovalResponse(client, msg)
	case TypeUIAction:
		h.handleUIAction(client, msg)
	case TypeReconnect:
		h.HandleReconnect(client, msg)
	case TypeStreamAck:
		// 流式确认，暂不处理
		logger.Debug("stream ack received", "client_id", client.ID, "msg_id", msg.ID)
	default:
		logger.Warn("unknown message type", "type", msg.Type, "client_id", client.ID)
	}
}

func (h *AgentHandler) handleApprovalResponse(client *Client, msg *Message) {
	var data ApprovalResponseData
	if err := msg.ParseData(&data); err != nil {
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: "INVALID_DATA", Message: "invalid approval response: " + err.Error()})
		client.TrySend(errMsg)
		return
	}
	if h.agent == nil {
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: "UNAVAILABLE", Message: "agent unavailable"})
		client.TrySend(errMsg)
		return
	}
	resolved, err := h.agent.RespondApprovalWithInput(h.approvalContext(context.Background(), client), data.Provider, data.RequestID, data.Decision, data.Input)
	if err != nil {
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: "APPROVAL_FAILED", Message: "resolve approval failed: " + err.Error()})
		client.TrySend(errMsg)
		return
	}
	status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{
		State:   "approval_resolved",
		Message: resolved.Summary,
	})
	client.TrySend(status)
}

func firstNonEmptyWS(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// HandleReconnect replays events after the supplied cursor. Without a usable
// cursor it only replays events belonging to runs that are still active.
func (h *AgentHandler) HandleReconnect(client *Client, msg *Message) {
	unlock := h.lockClientReplay(client)
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.BeginReplay(); err != nil {
		client.Close()
		return
	}
	delivered := make(map[string]bool)
	defer func() {
		if err := client.EndReplay(ctx, delivered); err != nil {
			client.Close()
		}
	}()
	send := func(event *Message) bool {
		if err := client.SendReliable(ctx, event); err != nil {
			client.Close()
			return false
		}
		if event.EventID != "" {
			delivered[event.EventID] = true
		} else if event.ID != "" {
			delivered[event.ID] = true
		}
		return true
	}
	var data ReconnectData
	if len(msg.Data) > 0 && msg.ParseData(&data) != nil {
		data.LastMessageID = ""
	}
	events, err := h.store.ReplayForReconnectWithError(client.SessionID, strings.TrimSpace(data.LastMessageID))
	if err != nil {
		h.sendChatError(client, msg.ID, "RECOVERY_FAILED", "could not load durable session events")
		return
	}
	for _, event := range events {
		if !send(replayed(event)) {
			return
		}
	}
	for _, run := range h.store.ActiveRuns(client.SessionID) {
		status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{State: runActivityState(run.State), Message: runActivityMessage(run.State)})
		status = withReplay(status)
		status.ParentID = run.ParentID
		status.RunID = run.ID
		status.ID = ""
		status.EventID = ""
		if !send(status) {
			return
		}
	}
	status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{
		State:   "connected",
		Message: "reconnected",
	})
	status.ID = ""
	status.EventID = ""
	if !send(status) {
		return
	}
	logger.Info("client reconnecting", "client_id", client.ID, "last_msg", data.LastMessageID)
}

// handleCancel 取消指定 session 的进行中请求。客户端 Stop 必须走这条路径，
// 只关 WebSocket 不会停止已经跑起来的 agent turn。
func (h *AgentHandler) handleCancel(client *Client, msg *Message) {
	var data CancelData
	if len(msg.Data) > 0 {
		if err := msg.ParseData(&data); err != nil {
			errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{
				Code:    "INVALID_DATA",
				Message: fmt.Sprintf("invalid cancel data: %v", err),
			})
			client.TrySend(errMsg)
			return
		}
	}
	// A frame may omit its session ID for compatibility. Neither the frame
	// nor its payload may redirect a cancellation to a different connection.
	sessionID := client.SessionID
	frameID, payloadID := strings.TrimSpace(msg.SessionID), strings.TrimSpace(data.SessionID)
	if sessionID == "" || (frameID != "" && frameID != sessionID) || (payloadID != "" && payloadID != sessionID) {
		errMsg, _ := NewMessage(TypeError, sessionID, ErrorData{Code: "INVALID_DATA", Message: "cancel requires the connected session"})
		client.TrySend(errMsg)
		return
	}
	// A run id targets that run only. Frames without one keep the session-wide
	// stop so older clients that omit the field still cancel in-flight work.
	if msg != nil && strings.TrimSpace(msg.RunID) != "" {
		h.cancelRun(client, sessionID, strings.TrimSpace(msg.RunID), msg.ID)
		return
	}
	cancelled := h.cancelSession(sessionID)
	if len(cancelled) == 0 {
		status, _ := NewMessage(TypeStatus, sessionID, StatusData{
			State:   "cancelled",
			Message: "cancelled",
		})
		if msg != nil {
			status.ParentID = msg.ID
		}
		h.emit(client, sessionID, "", status)
	} else {
		for _, run := range cancelled {
			status, _ := NewMessage(TypeStatus, sessionID, StatusData{
				State:   "cancelled",
				Message: "cancelled",
			})
			status.ParentID = run.parentID
			status.RunID = run.id
			h.emit(client, sessionID, run.id, status)
		}
	}
	logger.Info("session cancelled", "session", sessionID)
}

// handleChat 处理聊天消息
func (h *AgentHandler) luckyCollector() *luckycollector.Lucky {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lucky == nil {
		h.lucky = luckycollector.NewLucky()
	}
	return h.lucky
}

func luckySessionKey(sessionID string) string {
	return "websocket|session:" + strings.TrimSpace(sessionID)
}

func (h *AgentHandler) emitLucky(client *Client, parentID, text string) {
	status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{State: "lucky", Message: text})
	status.ParentID = parentID
	status.ID = ""
	status.EventID = ""
	h.emit(client, client.SessionID, "", status)
}

func (h *AgentHandler) handleLucky(client *Client, msg *Message) {
	var data LuckyData
	if len(msg.Data) > 0 {
		if err := msg.ParseData(&data); err != nil {
			errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: "INVALID_DATA", Message: fmt.Sprintf("invalid lucky data: %v", err)})
			client.TrySend(errMsg)
			return
		}
	}
	sessionID := strings.TrimSpace(msg.SessionID)
	if sessionID == "" {
		sessionID = strings.TrimSpace(client.SessionID)
	}
	if sessionID == "" {
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: "INVALID_DATA", Message: "lucky requires a session id"})
		client.TrySend(errMsg)
		return
	}
	key := luckySessionKey(sessionID)
	collector := h.luckyCollector()
	switch luckycollector.ParseLuckyAction(data.Action) {
	case luckycollector.LuckyActionOn:
		status, err := collector.Start(key)
		if errors.Is(err, luckycollector.ErrAlreadyActive) {
			h.emitLucky(client, msg.ID, fmt.Sprintf("Lucky 已经在收集中：当前 %d 段，附件 %d 个。发送 /lucky off 提交，/lucky cancel 放弃。", status.SegmentCount, status.AttachmentCount))
			return
		}
		if err != nil {
			h.emitLucky(client, msg.ID, "Lucky 开启失败："+err.Error())
			return
		}
		h.emitLucky(client, msg.ID, "Lucky 已开启。接下来发送的多段消息会先被收集；发送 /lucky off 后再统一交给 agent。")
	case luckycollector.LuckyActionStatus:
		status := collector.Status(key)
		if !status.Active {
			h.emitLucky(client, msg.ID, "Lucky 未开启。发送 /lucky on 开始收集多段消息。")
			return
		}
		h.emitLucky(client, msg.ID, fmt.Sprintf("Lucky 正在收集：%d 段，附件 %d 个。发送 /lucky off 提交，/lucky cancel 放弃。", status.SegmentCount, status.AttachmentCount))
	case luckycollector.LuckyActionCancel:
		status, ok := collector.Cancel(key)
		if !ok {
			h.emitLucky(client, msg.ID, "当前没有正在进行的 Lucky 收集。")
			return
		}
		h.emitLucky(client, msg.ID, fmt.Sprintf("已取消 Lucky 收集，丢弃 %d 段消息和 %d 个附件。", status.SegmentCount, status.AttachmentCount))
	case luckycollector.LuckyActionOff:
		batch, err := collector.Finish(key)
		if errors.Is(err, luckycollector.ErrInactive) {
			h.emitLucky(client, msg.ID, "当前没有正在进行的 Lucky 收集。发送 /lucky on 开始。")
			return
		}
		if errors.Is(err, luckycollector.ErrEmptyBatch) {
			h.emitLucky(client, msg.ID, "没有收集到消息，已退出 Lucky 收集模式。")
			return
		}
		if err != nil {
			h.emitLucky(client, msg.ID, "Lucky 提交失败："+err.Error())
			return
		}
		h.emitLucky(client, msg.ID, fmt.Sprintf("Lucky 已提交 %d 段消息。", len(batch.Segments)))
		input := agent.UserTurnInputFromTurn(batch.UserTurnInput())
		chat := &Message{
			Type:      TypeChat,
			SessionID: sessionID,
			ID:        msg.ID,
			Data: mustChatData(ChatData{
				Message:     input.RoutingText,
				Stream:      true,
				Attachments: batch.Attachments(),
			}),
		}
		h.handleChat(client, chat)
	default:
		h.emitLucky(client, msg.ID, "用法：/lucky on | /lucky off | /lucky status | /lucky cancel")
	}
}

func mustChatData(data ChatData) json.RawMessage {
	raw, err := json.Marshal(data)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return raw
}

func (h *AgentHandler) handleChat(client *Client, msg *Message) {
	var data ChatData
	if err := msg.ParseData(&data); err != nil {
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{
			Code:    "INVALID_DATA",
			Message: fmt.Sprintf("invalid chat data: %v", err),
		})
		client.TrySend(errMsg)
		return
	}
	if data.MaxIter < 0 || data.MaxIter > 300 || (strings.TrimSpace(data.Message) == "" && len(data.Attachments) == 0) {
		h.sendChatError(client, msg.ID, "INVALID_DATA", "message or attachments are required and max_iterations must be between 0 and 300")
		return
	}
	if data.ProfileID != "" {
		h.sendChatError(client, msg.ID, "UNSUPPORTED_PARAMETER", "profile_id is not supported for a per-request model selection; use the model profile API")
		return
	}
	if data.MaxIter > 0 {
		if _, ok := h.agent.(loopConfigRuntime); !ok {
			h.sendChatError(client, msg.ID, "UNSUPPORTED_PARAMETER", "this runtime cannot apply max_iterations")
			return
		}
	}
	if h.agent == nil {
		h.sendChatError(client, msg.ID, "UNAVAILABLE", "agent runtime unavailable")
		return
	}

	run := &queuedRun{
		id:       msg.ID,
		parentID: msg.ID,
		data:     data,
		client:   client,
	}
	if run.id == "" {
		run.id = generateID()
		run.parentID = run.id
	}
	if h.collectLuckyChat(client, msg, data) {
		return
	}
	persisted := persistedRun{
		ID:          run.id,
		SessionID:   client.SessionID,
		ParentID:    run.parentID,
		Message:     data.Message,
		Stream:      data.Stream,
		MaxIter:     data.MaxIter,
		ProfileID:   data.ProfileID,
		Attachments: data.Attachments,
		State:       "queued",
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
	}
	// Capture an existing handle before durable acceptance, so a concurrent
	// deletion during the store write cannot make this turn recreate its ID.
	if sessions := h.agent.Sessions(); sessions != nil {
		run.session, _ = sessions.Get(client.SessionID)
	}
	stored, created, err := h.store.CreateRun(persisted)
	if err != nil {
		logger.Error("persist websocket run failed", "op", "create", "session", client.SessionID, "run_id", run.id, "path", persistencePath(err), "error", err)
		// The store error carries the host's file paths; only the log keeps it.
		if errors.Is(err, errRunConflict) {
			h.sendChatError(client, run.parentID, "REQUEST_CONFLICT", "run id already used with different input")
			return
		}
		h.sendChatError(client, run.parentID, "PERSIST_FAILED", persistenceFailureMessage(err))
		return
	}
	if !created {
		h.replayAcceptedRun(client, stored)
		return
	}
	if run.session == nil && h.agent.Sessions() != nil {
		run.session = h.agent.Sessions().Ensure(client.SessionID)
	}
	h.mu.Lock()
	runner := h.runners[client.SessionID]
	if runner == nil {
		runner = &sessionRunner{}
		h.runners[client.SessionID] = runner
	}
	ensureRunnerMaps(runner)
	wasBusy := runnerHasActive(runner)
	if !wasBusy {
		runner.cancelled = false
		for _, queued := range runner.queue {
			if queued != nil && !queued.awaitResume && !runner.cancelledRuns[queued.id] {
				wasBusy = true
				break
			}
		}
	}
	hasCancelled := len(runner.cancelledRuns) > 0 || len(h.cancelledWork[client.SessionID]) > 0
	if !wasBusy && !hasCancelled {
		run.planned = true
		run.parallel = true
		run.waiting = false
	}
	runner.queue = append(runner.queue, run)
	h.mu.Unlock()
	queueMessage := map[bool]string{true: "message queued", false: "processing your message"}[wasBusy]
	queued, _ := NewMessage(TypeStatus, client.SessionID, StatusData{
		State:   "queued",
		Message: queueMessage,
	})
	queued.ParentID = run.parentID
	queued.RunID = run.id
	h.emit(client, client.SessionID, run.id, queued)
	h.startNext(client.SessionID)
}

func (h *AgentHandler) collectLuckyChat(client *Client, msg *Message, data ChatData) bool {
	sessionID := strings.TrimSpace(client.SessionID)
	if sessionID == "" {
		return false
	}
	collector := h.luckyCollector()
	key := luckySessionKey(sessionID)
	if !collector.Status(key).Active {
		return false
	}
	segment := &gateway.Message{
		ID:          msg.ID,
		Text:        data.Message,
		Chat:        gateway.Chat{ID: sessionID, Type: gateway.ChatPrivate},
		Attachments: data.Attachments,
	}
	status, err := collector.Append(key, segment)
	if err != nil {
		h.emitLucky(client, msg.ID, "这段没有送进 Lucky 收集："+err.Error())
		return true
	}
	h.emitLucky(client, msg.ID, fmt.Sprintf("已收集第 %d 段，附件 %d 个。发送 /lucky off 后一次提交。", status.SegmentCount, status.AttachmentCount))
	return true
}

func (h *AgentHandler) startNext(sessionID string) {
	maxConcurrent := h.maxConcurrentRuns()
	type startedRun struct {
		run        *queuedRun
		ctx        context.Context
		cancel     context.CancelFunc
		concurrent bool
	}
	var toStart []startedRun
	var toPlan []*queuedRun
	var planCtx context.Context

	h.mu.Lock()
	runner := h.runners[sessionID]
	if runner == nil || len(runner.queue) == 0 {
		h.mu.Unlock()
		return
	}
	ensureRunnerMaps(runner)
	for {
		activeCount := runnerActiveCount(runner)
		if maxConcurrent > 0 && activeCount >= maxConcurrent {
			break
		}
		busy := activeCount > 0
		index := -1
		for i, candidate := range runner.queue {
			if candidate == nil || candidate.awaitResume || candidate.held {
				continue
			}
			if !candidate.planned {
				if !busy && len(runner.cancelledRuns) == 0 && len(h.cancelledWork[sessionID]) == 0 {
					candidate.planned = true
					candidate.parallel = true
				} else {
					continue
				}
			}
			if !candidate.waiting && (!busy || candidate.parallel) {
				index = i
				break
			}
		}
		if index < 0 {
			break
		}
		run := runner.queue[index]
		runner.queue = append(runner.queue[:index], runner.queue[index+1:]...)
		ctx, cancel := context.WithCancel(context.Background())
		concurrent := busy
		runner.activeRuns[run.id] = run
		runner.cancels[run.id] = cancel
		runner.cancelledRuns[run.id] = false
		if !busy {
			runner.active = run
			runner.cancel = cancel
			runner.cancelled = false
			h.pending[sessionID] = cancel
		}
		if h.done[sessionID] == nil {
			h.done[sessionID] = make(chan struct{})
		}
		toStart = append(toStart, startedRun{
			run:        run,
			ctx:        ctx,
			cancel:     cancel,
			concurrent: concurrent,
		})
	}
	for _, candidate := range runner.queue {
		if candidate != nil && !candidate.planned && !candidate.planning && !candidate.awaitResume && !candidate.held {
			candidate.planning = true
			toPlan = append(toPlan, candidate)
		}
	}
	if len(toPlan) > 0 {
		if runner.planCancel != nil {
			runner.planCancel()
		}
		var pCancel context.CancelFunc
		planCtx, pCancel = context.WithCancel(context.Background())
		runner.planCancel = pCancel
	}
	h.mu.Unlock()

	for _, item := range toStart {
		item := item
		go func() {
			defer item.cancel()
			var err error
			client := item.run.client
			if client == nil {
				client = &Client{SessionID: sessionID, Send: make(chan *Message, 1)}
			}
			if err = h.runPersistenceError(sessionID, item.run.id); err != nil {
				h.finishRun(sessionID, item.run, err)
				return
			}
			if err = h.store.UpdateRun(sessionID, item.run.id, func(record *persistedRun) { record.State = "running" }); err != nil {
				h.failPersistence(client, sessionID, item.run.id, item.run.parentID, err)
				h.finishRun(sessionID, item.run, err)
				return
			}
			if item.run.data.Stream {
				err = h.streamChatRunConcurrent(item.ctx, client, item.run.data, item.run.parentID, item.run.id, item.concurrent)
			} else {
				err = h.syncChatRunConcurrent(item.ctx, client, item.run.data, item.run.parentID, item.run.id, item.concurrent)
			}
			h.finishRun(sessionID, item.run, err)
		}()
	}

	if len(toPlan) > 0 {
		go h.planQueuedRuns(sessionID, toPlan, planCtx)
	}
}

func (h *AgentHandler) planQueuedRuns(sessionID string, runs []*queuedRun, ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	for _, run := range runs {
		if ctx.Err() != nil || h.isSessionDeleted(sessionID, run.session) {
			h.mu.Lock()
			run.planning = false
			h.mu.Unlock()
			return
		}
		parallel, deps, waitMsg := h.planTaskRelation(ctx, sessionID, run.data.Message, run.session)
		if ctx.Err() != nil || h.isSessionDeleted(sessionID, run.session) {
			h.mu.Lock()
			run.planning = false
			h.mu.Unlock()
			return
		}
		h.mu.Lock()
		runner := h.runners[sessionID]
		stillQueued := false
		if runner != nil && !runner.cancelled {
			for _, q := range runner.queue {
				if q == run {
					stillQueued = true
					break
				}
			}
		}
		run.planning = false
		if !stillQueued {
			h.mu.Unlock()
			continue
		}
		run.planned = true
		run.parallel = parallel
		run.dependsOn = deps
		run.waiting = !parallel && (len(deps) > 0 || waitMsg != "")
		h.mu.Unlock()

		if !parallel && waitMsg != "" {
			h.takeTaskWait(sessionID, run.data.Message)
			status, _ := NewMessage(TypeStatus, sessionID, StatusData{
				State:   "queued",
				Message: waitMsg,
			})
			status.ParentID = run.parentID
			status.RunID = run.id
			h.emit(run.client, sessionID, run.id, status)
		}
		h.startNext(sessionID)
	}
}

func (h *AgentHandler) finishRun(sessionID string, run *queuedRun, err error) {
	h.mu.Lock()
	runner := h.runners[sessionID]
	if runner == nil {
		h.mu.Unlock()
		return
	}
	ensureRunnerMaps(runner)
	if _, ok := runner.activeRuns[run.id]; !ok && runner.active != run {
		h.mu.Unlock()
		return
	}
	wasCancelled := runner.cancelledRuns[run.id] || (runner.active == run && runner.cancelled)
	if wasCancelled {
		if h.cancelledWork == nil {
			h.cancelledWork = map[string][]string{}
		}
		h.cancelledWork[sessionID] = append(h.cancelledWork[sessionID], run.id, strings.TrimSpace(run.data.Message))
	}
	persistErr := run.persistErr
	h.mu.Unlock()
	state := "completed"
	if persistErr != nil {
		state = "error"
	} else if wasCancelled || errors.Is(err, context.Canceled) {
		state = "cancelled"
	} else if err != nil {
		state = "error"
	}
	if updateErr := h.store.UpdateRun(sessionID, run.id, func(record *persistedRun) { record.State = state }); updateErr != nil {
		h.failPersistence(run.client, sessionID, run.id, run.parentID, updateErr)
	} else if persistErr == nil {
		// The run record is already terminal. Losing this frame must not leave
		// the activity query saying the session is still working.
		h.emit(run.client, sessionID, run.id, terminalStatus(sessionID, run.parentID, run.id, state))
	}
	h.mu.Lock()
	ensureRunnerMaps(runner)
	delete(runner.activeRuns, run.id)
	delete(runner.cancels, run.id)
	delete(runner.cancelledRuns, run.id)
	if runner.active == run {
		runner.active = nil
		runner.cancel = nil
		runner.cancelled = false
		for _, remaining := range runner.activeRuns {
			runner.active = remaining
			runner.cancel = runner.cancels[remaining.id]
			break
		}
	}
	delete(h.taskWaits, sessionID+"\n"+strings.TrimSpace(run.data.Message))
	if state == "completed" {
		finishedID := run.id
		finishedMsg := strings.TrimSpace(run.data.Message)
		cancelledSet := make(map[string]bool, len(h.cancelledWork[sessionID])+len(runner.cancelledRuns))
		for _, item := range h.cancelledWork[sessionID] {
			if t := strings.TrimSpace(item); t != "" {
				cancelledSet[t] = true
			}
		}
		for id, stopped := range runner.cancelledRuns {
			if stopped {
				cancelledSet[id] = true
			}
		}
		noActive := !runnerHasActive(runner)
		for _, queued := range runner.queue {
			if queued == nil || !queued.waiting {
				continue
			}
			var remainingDeps []string
			hasCancelledDep := false
			for _, dep := range queued.dependsOn {
				d := strings.TrimSpace(dep)
				if d == "" {
					continue
				}
				if d == finishedID || (finishedMsg != "" && d == finishedMsg) {
					continue
				}
				if cancelledSet[d] {
					hasCancelledDep = true
				}
				remainingDeps = append(remainingDeps, d)
			}
			queued.dependsOn = remainingDeps
			if !hasCancelledDep && (len(remainingDeps) == 0 || noActive) {
				queued.waiting = false
				queued.dependsOn = nil
				delete(h.taskWaits, sessionID+"\n"+strings.TrimSpace(queued.data.Message))
			}
		}
	}
	if !runnerHasActive(runner) {
		delete(h.pending, sessionID)
	}
	sessionGone := !h.sessionExists(sessionID)
	if len(runner.queue) == 0 && !runnerHasActive(runner) {
		h.clearTaskWaitsLocked(sessionID)
		if sessionGone {
			delete(h.cancelledWork, sessionID)
			delete(h.historyMus, sessionID)
			delete(h.runners, sessionID)
		}
		if done := h.done[sessionID]; done != nil {
			close(done)
			delete(h.done, sessionID)
		}
	} else if runner.cancelled && !runnerHasActive(runner) {
		if done := h.done[sessionID]; done != nil {
			close(done)
			delete(h.done, sessionID)
		}
	}
	h.mu.Unlock()
	h.settleChartApply(run.id, state)
	h.startNext(sessionID)
}

// runLocked finds both active and accepted queued runs. Queued status events are
// persisted before startNext, so their write failures must also prevent execution.
func (h *AgentHandler) runLocked(sessionID, runID string) *queuedRun {
	if runID == "" {
		return nil
	}
	if runner := h.runners[sessionID]; runner != nil {
		if runner.active != nil && runner.active.id == runID {
			return runner.active
		}
		if run := runner.activeRuns[runID]; run != nil {
			return run
		}
		for _, run := range runner.queue {
			if run.id == runID {
				return run
			}
		}
	}
	return nil
}

func (h *AgentHandler) runPersistenceError(sessionID, runID string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if run := h.runLocked(sessionID, runID); run != nil {
		return run.persistErr
	}
	return nil
}

func persistencePath(err error) string {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Path
	}
	return ""
}

// storageErrorCategory names a storage failure without exposing its path or
// text. The full error belongs in the server log, never in a client frame.
func storageErrorCategory(err error) string {
	switch {
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
		return "disk full"
	case errors.Is(err, os.ErrPermission):
		return "permission denied"
	default:
		return "storage error"
	}
}

func persistenceFailureMessage(err error) string {
	return "run persistence failed (" + storageErrorCategory(err) + "); execution stopped"
}

func (h *AgentHandler) failPersistence(client *Client, sessionID, runID, parentID string, err error) {
	h.mu.Lock()
	var cancel context.CancelFunc
	if run := h.runLocked(sessionID, runID); run != nil {
		if run.persistErr != nil {
			h.mu.Unlock()
			return
		}
		run.persistErr = err
		if runner := h.runners[sessionID]; runner != nil {
			if runner.cancels != nil {
				cancel = runner.cancels[run.id]
			}
			if cancel == nil && runner.active == run {
				cancel = runner.cancel
			}
		}
	}
	sink := h.eventSink
	h.mu.Unlock()
	logger.Error("persist websocket run failed", "op", "update", "session", sessionID, "run_id", runID, "path", persistencePath(err), "error", err)
	if cancel != nil {
		cancel()
	}
	// This notification cannot use emit: the same failing store must not hide
	// the error or recursively try to persist it. It has no durable replay cursor.
	msg, _ := NewMessage(TypeError, sessionID, ErrorData{Code: "PERSIST_FAILED", Message: persistenceFailureMessage(err)})
	msg.RunID, msg.ParentID = runID, parentID
	msg.ID, msg.EventID = "", ""
	// The terminal frame is best-effort and not replayable. emit would write
	// through the same failing store and could hide the original failure.
	// The activity query still reads the terminal record written before this call.
	terminal := terminalStatus(sessionID, parentID, runID, "error")
	terminal.ID, terminal.EventID = "", ""
	if sink != nil {
		sink(sessionID, msg)
		sink(sessionID, terminal)
	} else if client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.SendReliable(ctx, msg); err != nil {
			client.Close()
			return
		}
		if err := client.SendReliable(ctx, terminal); err != nil {
			client.Close()
		}
	}
}

func (h *AgentHandler) emit(client *Client, sessionID, runID string, msg *Message) {
	if msg == nil || h.runPersistenceError(sessionID, runID) != nil {
		return
	}
	msg.SessionID = sessionID
	if runID != "" {
		msg.RunID = runID
	}
	if err := h.store.AppendEvent(sessionID, runID, msg); err != nil {
		h.failPersistence(client, sessionID, runID, msg.ParentID, err)
		return
	}
	h.mu.Lock()
	sink := h.eventSink
	h.mu.Unlock()
	if sink != nil {
		sink(sessionID, msg)
		return
	}
	if client != nil {
		client.TrySend(msg)
	}
}

// syncChat 同步聊天（等待完整响应）
func (h *AgentHandler) syncChat(ctx context.Context, client *Client, data ChatData, parentID string) {
	_ = h.syncChatRun(ctx, client, data, parentID, "")
}

func (h *AgentHandler) prepareExecutionSession(sessionID string, sess *session.Session, concurrent bool) (*session.Session, func() error, error) {
	if !concurrent || sess == nil {
		return sess, nil, nil
	}
	historyMu := h.sessionHistoryMu(sessionID)
	historyMu.Lock()
	msgs, err := sess.GetMessagesWithError()
	cwd := sess.GetCwd()
	historyMu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	execSess := session.NewSession(sess.ID, "")
	if len(msgs) > 0 {
		execSess.Messages = append([]provider.Message(nil), msgs...)
	}
	if cwd != "" {
		execSess.SetCwd(cwd)
	}
	baseline := len(msgs)
	commit := func() error {
		execMsgs, err := execSess.GetMessagesWithError()
		if err != nil {
			return err
		}
		if len(execMsgs) <= baseline {
			return nil
		}
		historyMu.Lock()
		defer historyMu.Unlock()
		for _, m := range execMsgs[baseline:] {
			if err := sess.AddProviderMessageWithError(m); err != nil {
				return err
			}
		}
		return nil
	}
	return execSess, commit, nil
}

func (h *AgentHandler) syncChatRun(ctx context.Context, client *Client, data ChatData, parentID, runID string) error {
	return h.syncChatRunConcurrent(ctx, client, data, parentID, runID, false)
}

func (h *AgentHandler) syncChatRunConcurrent(ctx context.Context, client *Client, data ChatData, parentID, runID string, concurrent bool) error {
	// 发送 executing 状态
	status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{
		State:   "running",
		Message: "agent is running",
	})
	status.ParentID = parentID
	h.emit(client, client.SessionID, runID, status)
	if ctx.Err() != nil {
		h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
		return ctx.Err()
	}

	sess, err := h.sessionForRun(ctx, client.SessionID, runID)
	if err != nil {
		if ctx.Err() == nil {
			h.sendSessionHistoryError(client, runID, parentID, err)
		} else {
			h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
		}
		return err
	}
	sessionID := client.SessionID
	if sess != nil {
		sessionID = sess.ID
	}
	execSess, commitHistory, err := h.prepareExecutionSession(sessionID, sess, concurrent)
	if err != nil {
		h.sendSessionHistoryError(client, runID, parentID, err)
		return err
	}
	ctx = h.bindRetrievalConnection(ctx, client, sess, execSess)
	turn := agent.MultimodalUserTurnInput(data.Message, data.Attachments)
	result, iterations, err := h.syncTurn(ctx, execSess, sessionID, turn, data)
	if err != nil {
		if ctx.Err() != nil {
			h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
			return ctx.Err()
		}
		if errors.Is(err, session.ErrSessionDeleted) {
			h.sendSessionHistoryError(client, runID, parentID, err)
			return err
		}
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{
			Code:    "AGENT_ERROR",
			Message: err.Error(),
		})
		errMsg.ParentID = parentID
		h.emit(client, client.SessionID, runID, errMsg)
		h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "error"))
		return err
	}
	if commitHistory != nil {
		if err := commitHistory(); err != nil {
			h.sendSessionHistoryError(client, runID, parentID, err)
			return err
		}
	}
	var createdAt *time.Time
	var usage *provider.TokenUsage
	if sessions := h.agent.Sessions(); sessions != nil {
		targetSess := execSess
		ok := targetSess != nil
		if !ok {
			targetSess, ok = sessions.Get(sessionID)
		}
		var messages []provider.Message
		var historyErr error
		if !ok {
			historyErr = fmt.Errorf("%w: %s", session.ErrSessionDeleted, sessionID)
		} else {
			messages, historyErr = targetSess.GetMessagesWithError()
		}
		if historyErr != nil {
			h.sendSessionHistoryError(client, runID, parentID, historyErr)
			return historyErr
		}
		if len(messages) > 0 && messages[len(messages)-1].Role == "assistant" {
			createdAt = messages[len(messages)-1].CreatedAt
			usage = messages[len(messages)-1].Usage
		}
	}

	// 发送完整响应
	response, responseAttachments := h.attachmentsFromResponse(result)
	endMsg, _ := NewMessage(TypeStreamEnd, client.SessionID, StreamEndData{
		FullResponse: response,
		Iterations:   iterations,
		CreatedAt:    createdAt,
		Usage:        provider.ToTurnTokenUsage(usage),
		Attachments:  appendUniqueAttachments(h.attachmentsFromToolResult("", result), responseAttachments...),
	})
	endMsg.ParentID = parentID
	h.emit(client, client.SessionID, runID, endMsg)

	// Queued runs publish their terminal status after the state is persisted.
	if runID == "" {
		h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "completed"))
	}
	return nil
}

// streamChat 流式聊天（逐块推送）
func (h *AgentHandler) streamChat(ctx context.Context, client *Client, data ChatData, parentID string) {
	_ = h.streamChatRun(ctx, client, data, parentID, "")
}

func (h *AgentHandler) streamChatRun(ctx context.Context, client *Client, data ChatData, parentID, runID string) error {
	return h.streamChatRunConcurrent(ctx, client, data, parentID, runID, false)
}

func (h *AgentHandler) streamChatRunConcurrent(ctx context.Context, client *Client, data ChatData, parentID, runID string, concurrent bool) error {
	// 发送 executing 状态
	status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{
		State:   "running",
		Message: "agent is streaming",
	})
	status.ParentID = parentID
	h.emit(client, client.SessionID, runID, status)
	if ctx.Err() != nil {
		h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
		return ctx.Err()
	}

	sess, err := h.sessionForRun(ctx, client.SessionID, runID)
	if err != nil {
		if ctx.Err() == nil {
			h.sendSessionHistoryError(client, runID, parentID, err)
		} else {
			h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
		}
		return err
	}
	sessionID := client.SessionID
	if sess != nil {
		sessionID = sess.ID
	}
	execSess, commitHistory, err := h.prepareExecutionSession(sessionID, sess, concurrent)
	if err != nil {
		h.sendSessionHistoryError(client, runID, parentID, err)
		return err
	}
	ctx = h.bindRetrievalConnection(ctx, client, sess, execSess)
	turn := agent.MultimodalUserTurnInput(data.Message, data.Attachments)
	var streamCh <-chan agent.ChatEvent
	cfg := h.chatLoopConfig(data)
	cfg.RunID = runID
	if runtime, ok := h.agent.(boundStreamRuntime); ok && execSess != nil {
		streamCh, err = runtime.ChatWithSessionStreamForSession(ctx, execSess, turn, cfg)
	} else if runtime, ok := h.agent.(loopConfigRuntime); ok {
		streamCh, err = runtime.ChatWithSessionStreamInputWithLoopConfig(ctx, sessionID, turn, cfg)
	} else {
		streamCh, err = h.agent.ChatWithSessionStreamInput(ctx, sessionID, turn)
	}
	if err != nil {
		if ctx.Err() != nil {
			h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
			return ctx.Err()
		}
		if errors.Is(err, session.ErrSessionDeleted) {
			h.sendSessionHistoryError(client, runID, parentID, err)
			return err
		}
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{
			Code:    "AGENT_ERROR",
			Message: err.Error(),
		})
		errMsg.ParentID = parentID
		h.emit(client, client.SessionID, runID, errMsg)
		h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "error"))
		return err
	}

	var fullResponse strings.Builder
	currentRound := 0
	toolSeq := 0
	var pendingSteps []toolStepState
	var turnAttachments []gateway.Attachment
	progressSummaryEnabled, progressSummaryPrompt := h.progressSummaryConfig()
	var roundObservations []string
	var progressHistory []string
	lastProgress := ""

	emitRoundProgress := func(round int) bool {
		if !progressSummaryEnabled || len(roundObservations) == 0 {
			return false
		}
		runtime, ok := h.agent.(progressFeedbackRuntime)
		if !ok {
			return false
		}
		observations := append([]string(nil), roundObservations...)
		for _, previous := range progressHistory {
			if previous = strings.TrimSpace(previous); previous != "" {
				observations = append([]string{"Previous user-facing update: " + previous}, observations...)
			}
		}
		summaryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		summary, err := runtime.ProgressFeedbackWithPrompt(summaryCtx, data.Message, round, observations, progressSummaryPrompt)
		cancel()
		if err != nil {
			return false
		}
		summary = strings.TrimSpace(summary)
		if summary == "" || summary == lastProgress {
			return false
		}
		msg, _ := NewMessage(TypeReasoning, client.SessionID, ReasoningData{
			Summary: summary,
			Round:   round,
			Stage:   "progress",
		})
		msg.ParentID = parentID
		h.emit(client, client.SessionID, runID, msg)
		lastProgress = summary
		progressHistory = append(progressHistory, summary)
		return true
	}

	sendError := func(err error) {
		if err == nil {
			err = errors.New("agent stream failed")
		}
		errMsg, _ := NewMessage(TypeError, client.SessionID, ErrorData{
			Code:    "AGENT_ERROR",
			Message: err.Error(),
		})
		errMsg.ParentID = parentID
		h.emit(client, client.SessionID, runID, errMsg)
		h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "error"))
	}

	for {
		var evt agent.ChatEvent
		select {
		case <-ctx.Done():
			h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
			return ctx.Err()
		case next, ok := <-streamCh:
			if !ok {
				if ctx.Err() != nil {
					h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
					return ctx.Err()
				}
				err = errors.New("agent stream ended without a completed result")
				sendError(err)
				return err
			}
			evt = next
		}
		if ctx.Err() != nil {
			h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
			return ctx.Err()
		}
		switch evt.Type {
		case agent.ChatEventThinking:
			if evt.Name == "skill_use" && strings.TrimSpace(evt.Content) != "" {
				msg, _ := NewMessage(TypeReasoning, client.SessionID, ReasoningData{Summary: evt.Content, Content: evt.Content, Stage: "skill_use"})
				msg.ParentID = parentID
				h.emit(client, client.SessionID, runID, msg)
				continue
			}
			if evt.TaskID != "" && runID != "" {
				if err := h.store.UpdateRun(client.SessionID, runID, func(record *persistedRun) { record.TaskID = evt.TaskID }); err != nil {
					h.failPersistence(client, client.SessionID, runID, parentID, err)
					return err
				}
			}
			reasoning, ok := reasoningDataForEvent(evt.Content)
			if !ok {
				continue
			}
			if reasoning.Round > currentRound {
				emittedSummary := false
				if currentRound > 0 {
					emittedSummary = emitRoundProgress(currentRound)
				}
				roundObservations = nil
				currentRound = reasoning.Round
				if emittedSummary {
					continue
				}
			}
			msg, _ := NewMessage(TypeReasoning, client.SessionID, reasoning)
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventReasoningContent:
			round := evt.Round
			if round == 0 {
				round = currentRound
			} else if currentRound == 0 {
				currentRound = round
			}
			msg, _ := NewMessage(TypeReasoning, client.SessionID, ReasoningData{
				Content: evt.Content,
				Round:   round,
				Stage:   "content",
			})
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventApprovalRequired:
			data := ApprovalRequestData{
				Provider: "runtime",
				Summary:  evt.Content,
				Tool:     evt.Name,
				Kind:     "approval",
			}
			if evt.Approval != nil {
				data.RequestID = evt.Approval.RequestID
				data.Tool = firstNonEmptyWS(evt.Approval.Tool, evt.Name)
				data.Action = evt.Approval.Action
				data.Reason = evt.Approval.Reason
				data.Prompt = evt.Approval.Prompt
				data.Secure = evt.Approval.Secure
				data.Fields = evt.Approval.Fields
				if evt.Approval.Kind != "" {
					data.Kind = evt.Approval.Kind
				}
			}
			msg, _ := NewMessage(TypeApproval, client.SessionID, data)
			msg.ParentID = parentID
			// Never persist or fan out a credential prompt to other clients in a room.
			// Authenticated reconnects can retrieve a scoped view via HTTP.
			if data.Kind == "credential" || data.Action == "credential_action" || data.Tool == "credential_find" || strings.Contains(data.Tool, "credential_") {
				client.TrySend(msg)
			} else {
				h.emit(client, client.SessionID, runID, msg)
			}

		case agent.ChatEventToolCall:
			if currentRound == 0 {
				currentRound = 1
			}
			toolSeq++
			groupID := fmt.Sprintf("round-%d", currentRound)
			step := toolStepState{
				ToolCallID: evt.ToolCallID,
				Name:       evt.Name,
				GroupID:    groupID,
				StepID:     fmt.Sprintf("%s-tool-%d", groupID, toolSeq),
				Visibility: h.toolVisibility(evt.Name),
			}
			pendingSteps = append(pendingSteps, step)
			if progressSummaryEnabled {
				roundObservations = append(roundObservations, fmt.Sprintf("Tool call: %s", formatToolCallDisplay(evt.Name, evt.Args)))
			}
			msg, _ := NewMessage(TypeToolCall, client.SessionID, toolCallEventData{
				ToolCallID: evt.ToolCallID,
				ToolCallData: ToolCallData{
					Name:       evt.Name,
					Params:     parseToolParams(evt.Args),
					Args:       evt.Args,
					Display:    formatToolCallDisplay(evt.Name, evt.Args),
					Phase:      "start",
					Round:      currentRound,
					GroupID:    step.GroupID,
					StepID:     step.StepID,
					Visibility: step.Visibility,
				},
			})
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventToolResult:
			if currentRound == 0 {
				currentRound = 1
			}
			step := matchPendingToolStep(&pendingSteps, evt.Name, evt.ToolCallID, currentRound)
			output := evt.Result
			var attachments []gateway.Attachment
			var display string
			if evt.ToolStatus == agent.ToolStatusSchemaQueued {
				// No tool ran. Do not derive an artifact or a failure summary.
				display = appservice.ToolSchemaQueuedDisplay
				output = display
			} else {
				display = formatToolResultDisplay(evt.Name, evt.Result)
				attachments = h.attachmentsFromToolResult(evt.Name, evt.Result)
				turnAttachments = appendUniqueAttachments(turnAttachments, attachments...)
			}
			if progressSummaryEnabled {
				result := strings.TrimSpace(output)
				if len(result) > 600 {
					result = result[:600] + "..."
				}
				roundObservations = append(roundObservations, fmt.Sprintf("Tool result (%s): %s", evt.Name, result))
			}
			msg, _ := NewMessage(TypeToolResult, client.SessionID, toolResultEventData{
				ToolCallID: evt.ToolCallID,
				Status:     evt.ToolStatus,
				ToolResultData: ToolResultData{
					Name:        evt.Name,
					Success:     appservice.ToolResultSucceeded(evt.ToolStatus, evt.Result),
					Output:      evt.Result,
					Display:     display,
					Round:       currentRound,
					GroupID:     step.GroupID,
					StepID:      step.StepID,
					Visibility:  step.Visibility,
					Attachments: attachments,
					DurationMS:  evt.Duration.Milliseconds(),
				},
			})
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventUIDelta:
			if evt.UI == nil || len(evt.UI.Nodes) == 0 {
				continue
			}
			h.recordUIDelta(client.SessionID, *evt.UI)
			nodes := make([]UINodeData, 0, len(evt.UI.Nodes))
			for _, node := range evt.UI.Nodes {
				nodes = append(nodes, UINodeData{ID: node.ID, Type: node.Type, Policy: node.Policy, Props: node.Props, Children: node.Children})
			}
			msg, _ := NewMessage(TypeUIDelta, client.SessionID, UIDeltaData{TreeID: evt.UI.TreeID, State: evt.UI.State, Nodes: nodes, Patch: evt.UI.Patch})
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventContent:
			fullResponse.WriteString(evt.Content)
			msg, _ := NewMessage(TypeStreamChunk, client.SessionID, StreamChunkData{
				Content: evt.Content,
				Done:    false,
			})
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventCompact:
			data := CompactData{Phase: "progress", Message: evt.Content}
			if evt.Compact != nil {
				data = CompactData{
					Phase:               evt.Compact.Phase,
					Trigger:             evt.Compact.Trigger,
					Message:             evt.Compact.Message,
					BoundaryID:          evt.Compact.BoundaryID,
					SummarySource:       evt.Compact.SummarySource,
					Chunk:               evt.Compact.Chunk,
					Chunks:              evt.Compact.Chunks,
					PreTokenEstimate:    evt.Compact.PreTokenEstimate,
					PostTokenEstimate:   evt.Compact.PostTokenEstimate,
					DroppedMessages:     evt.Compact.DroppedMessages,
					RetainedMessages:    evt.Compact.RetainedMessages,
					RestoredAttachments: evt.Compact.RestoredAttachments,
					Model:               evt.Compact.Model,
					Error:               evt.Compact.Error,
				}
				if data.Message == "" {
					data.Message = evt.Content
				}
				if data.Phase == "" {
					data.Phase = evt.Name
				}
			}
			if data.Phase == "" {
				data.Phase = "progress"
			}
			msg, _ := NewMessage(TypeCompact, client.SessionID, data)
			msg.ParentID = parentID
			h.emit(client, client.SessionID, runID, msg)

		case agent.ChatEventDone:
			if _, err := h.sessionForRun(ctx, client.SessionID, runID); err != nil {
				if ctx.Err() == nil {
					h.sendSessionHistoryError(client, runID, parentID, err)
				} else {
					h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
				}
				return err
			}
			if commitHistory != nil {
				if err := commitHistory(); err != nil {
					h.sendSessionHistoryError(client, runID, parentID, err)
					return err
				}
			}
			emitRoundProgress(max(currentRound, 1))
			if evt.Content != "" {
				fullResponse.Reset()
				fullResponse.WriteString(evt.Content)
			}
			response, responseAttachments := h.attachmentsFromResponse(fullResponse.String())
			turnAttachments = appendUniqueAttachments(turnAttachments, responseAttachments...)
			endMsg, _ := NewMessage(TypeStreamEnd, client.SessionID, StreamEndData{
				FullResponse: response,
				Iterations:   max(currentRound, 1),
				CreatedAt:    evt.CreatedAt,
				Usage:        provider.ToTurnTokenUsage(evt.Usage),
				Attachments:  turnAttachments,
			})
			endMsg.ParentID = parentID
			h.emit(client, client.SessionID, runID, endMsg)
			// Queued runs publish their terminal status after the state is persisted.
			if runID == "" {
				h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "completed"))
			}
			return nil

		case agent.ChatEventError:
			if ctx.Err() != nil {
				h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "cancelled"))
				return ctx.Err()
			}
			streamErr := evt.Err
			if streamErr == nil {
				streamErr = errors.New("agent stream failed")
			}
			sendError(streamErr)
			return streamErr
		}
	}
}

type toolAttachmentPayload struct {
	Paths       []string             `json:"paths"`
	Path        string               `json:"path"`
	OutputPath  string               `json:"output_path"`
	FilePath    string               `json:"file_path"`
	FileName    string               `json:"file_name"`
	URL         string               `json:"url"`
	FileURL     string               `json:"file_url"`
	DownloadURL string               `json:"download_url"`
	URLs        []string             `json:"urls"`
	FileURLs    []string             `json:"file_urls"`
	Attachments []gateway.Attachment `json:"attachments"`
}

func (h *AgentHandler) attachmentsFromToolResult(toolName, raw string) []gateway.Attachment {
	var payload toolAttachmentPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return nil
	}

	fallbackType := gateway.AttachmentDocument
	switch strings.ToLower(strings.TrimSpace(toolName)) {
	case "image_generate":
		fallbackType = gateway.AttachmentImage
	case "text_to_speech":
		fallbackType = gateway.AttachmentAudio
	}

	attachments := make([]gateway.Attachment, 0, len(payload.Paths)+len(payload.Attachments)+len(payload.URLs)+len(payload.FileURLs)+4)
	for _, attachment := range payload.Attachments {
		if normalized, ok := normalizeRemoteAttachment(attachment, fallbackType); ok {
			attachments = appendUniqueAttachments(attachments, normalized)
			continue
		}
		if normalized, ok := h.attachmentForLocalPath(attachment.FilePath, fallbackType); ok {
			attachments = appendUniqueAttachments(attachments, normalized)
		}
	}
	for _, path := range append([]string{}, payload.Paths...) {
		if attachment, ok := h.attachmentForLocalPath(path, fallbackType); ok {
			attachments = appendUniqueAttachments(attachments, attachment)
		}
	}
	for _, path := range []string{payload.Path, payload.OutputPath, payload.FilePath} {
		if attachment, ok := h.attachmentForLocalPath(path, fallbackType); ok {
			// file_send stores under a random name and reports the name the user
			// should see in file_name. The on-disk name stays the download path.
			if path == payload.FilePath {
				if name := displayFileName(payload.FileName); name != "" {
					attachment.FileName = name
				}
			}
			attachments = appendUniqueAttachments(attachments, attachment)
		}
	}
	for _, rawURL := range append(append([]string{}, payload.URLs...), payload.FileURLs...) {
		if attachment, ok := remoteAttachment(rawURL, fallbackType); ok {
			attachments = appendUniqueAttachments(attachments, attachment)
		}
	}
	for _, rawURL := range []string{payload.URL, payload.FileURL, payload.DownloadURL} {
		if attachment, ok := remoteAttachment(rawURL, fallbackType); ok {
			attachments = appendUniqueAttachments(attachments, attachment)
		}
	}
	return attachments
}

func (h *AgentHandler) attachmentsFromResponse(raw string) (string, []gateway.Attachment) {
	references := append(agent.MediaReferences(raw), agent.ArtifactReferences(raw)...)
	if len(references) == 0 {
		return raw, nil
	}

	resolved := make([]string, 0, len(references))
	attachments := make([]gateway.Attachment, 0, len(references))
	for _, reference := range references {
		var attachment gateway.Attachment
		var ok bool
		if strings.HasPrefix(strings.ToLower(reference), "http://") || strings.HasPrefix(strings.ToLower(reference), "https://") {
			attachment, ok = remoteAttachment(reference, gateway.AttachmentDocument)
		} else {
			attachment, ok = h.attachmentForLocalPath(reference, gateway.AttachmentDocument)
		}
		if !ok {
			continue
		}
		attachments = appendUniqueAttachments(attachments, attachment)
		resolved = append(resolved, reference)
	}
	return agent.StripMediaReferences(raw, resolved), attachments
}

// displayFileName keeps only the last path segment of a tool-supplied name, so a
// value like "../secret" cannot change which file is served.
func displayFileName(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	name = filepath.Base(strings.ReplaceAll(name, "\\", "/"))
	if name == "" || name == "." || name == ".." || name == string(filepath.Separator) {
		return ""
	}
	return name
}

func (h *AgentHandler) attachmentForLocalPath(path string, fallbackType gateway.AttachmentType) (gateway.Attachment, bool) {
	path = strings.TrimSpace(path)
	if path == "" {
		return gateway.Attachment{}, false
	}
	provider, ok := h.agent.(runtimeConfigProvider)
	if !ok || provider.Config() == nil {
		return gateway.Attachment{}, false
	}
	home := strings.TrimSpace(provider.Config().HomeDir())
	if home == "" {
		return gateway.Attachment{}, false
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return gateway.Attachment{}, false
	}
	roots := []struct {
		prefix string
		path   string
	}{
		{prefix: "workspace", path: filepath.Join(home, "workspace")},
		{prefix: "uploads", path: filepath.Join(home, "uploads")},
	}
	if cwd, err := os.Getwd(); err == nil && safeCwdArtifactRoot(cwd) {
		roots = append(roots, struct {
			prefix string
			path   string
		}{prefix: "cwd", path: cwd})
	}
	for _, root := range roots {
		rootPath, err := filepath.Abs(root.path)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(rootPath, absPath)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		if !localPathStaysInRoot(rootPath, absPath) {
			continue
		}
		info, err := os.Stat(absPath)
		if err != nil || !info.Mode().IsRegular() {
			return gateway.Attachment{}, false
		}
		mimeType := mime.TypeByExtension(filepath.Ext(absPath))
		attachmentType := attachmentTypeForMIME(mimeType, fallbackType)
		return gateway.Attachment{
			Type:     attachmentType,
			FileID:   appservice.DeliverableFileID(home, absPath),
			FileURL:  "/api/v1/artifacts?path=" + url.QueryEscape(root.prefix+"/"+filepath.ToSlash(rel)),
			FilePath: absPath,
			FileName: filepath.Base(absPath),
			MimeType: mimeType,
			FileSize: info.Size(),
		}, true
	}
	return gateway.Attachment{}, false
}

func localPathStaysInRoot(rootPath, target string) bool {
	realRoot, err := filepath.EvalSymlinks(rootPath)
	if err != nil {
		return false
	}
	realTarget, err := filepath.EvalSymlinks(target)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(realRoot, realTarget)
	if err != nil || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

// safeCwdArtifactRoot refuses a working directory that would expose the whole
// filesystem or the user's home tree as downloadable artifacts.
func safeCwdArtifactRoot(cwd string) bool {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		return false
	}
	abs, err := filepath.Abs(cwd)
	if err != nil {
		return false
	}
	if abs == string(filepath.Separator) {
		return false
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return true
	}
	home, err = filepath.Abs(home)
	if err != nil {
		return true
	}
	return abs != home
}

func remoteAttachment(rawURL string, fallbackType gateway.AttachmentType) (gateway.Attachment, bool) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return gateway.Attachment{}, false
	}
	name := filepath.Base(parsed.Path)
	if name == "." || name == "/" || name == "" {
		name = "attachment"
	}
	mimeType := mime.TypeByExtension(filepath.Ext(name))
	return gateway.Attachment{
		Type:     attachmentTypeForMIME(mimeType, fallbackType),
		FileURL:  parsed.String(),
		FileName: name,
		MimeType: mimeType,
	}, true
}

func normalizeRemoteAttachment(attachment gateway.Attachment, fallbackType gateway.AttachmentType) (gateway.Attachment, bool) {
	if strings.TrimSpace(attachment.FileURL) == "" {
		return gateway.Attachment{}, false
	}
	normalized, ok := remoteAttachment(attachment.FileURL, fallbackType)
	if !ok {
		return gateway.Attachment{}, false
	}
	normalized.Type = attachmentTypeForMIME(attachment.MimeType, attachment.Type)
	if normalized.Type == "" {
		normalized.Type = attachmentTypeForMIME(normalized.MimeType, fallbackType)
	}
	normalized.FileID = attachment.FileID
	normalized.FileName = firstNonEmptyAttachmentString(attachment.FileName, normalized.FileName)
	normalized.MimeType = firstNonEmptyAttachmentString(attachment.MimeType, normalized.MimeType)
	normalized.FileSize = attachment.FileSize
	normalized.Metadata = attachment.Metadata
	return normalized, true
}

func attachmentTypeForMIME(mimeType string, fallback gateway.AttachmentType) gateway.AttachmentType {
	switch {
	case strings.HasPrefix(strings.ToLower(mimeType), "image/"):
		return gateway.AttachmentImage
	case strings.HasPrefix(strings.ToLower(mimeType), "audio/"):
		return gateway.AttachmentAudio
	case strings.HasPrefix(strings.ToLower(mimeType), "video/"):
		return gateway.AttachmentVideo
	default:
		return fallback
	}
}

func firstNonEmptyAttachmentString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func appendUniqueAttachments(attachments []gateway.Attachment, candidates ...gateway.Attachment) []gateway.Attachment {
	for _, candidate := range candidates {
		key := candidate.FileURL
		if key == "" {
			key = candidate.FilePath
		}
		if key == "" {
			continue
		}
		duplicate := false
		for _, existing := range attachments {
			existingKey := existing.FileURL
			if existingKey == "" {
				existingKey = existing.FilePath
			}
			if existingKey == key {
				duplicate = true
				break
			}
		}
		if !duplicate {
			attachments = append(attachments, candidate)
		}
	}
	return attachments
}

// CancelSession 取消指定 session 的进行中请求
func (h *AgentHandler) CancelSession(sessionID string) {
	h.cancelSession(sessionID)
}

// cancelRun stops one accepted run and leaves every other run in the session
// running. A missing run still gets a cancelled status so the caller can tell
// the frame was applied to that id.
func (h *AgentHandler) cancelRun(client *Client, sessionID, runID, parentID string) {
	h.mu.Lock()
	runner := h.runners[sessionID]
	var target *queuedRun
	var queued bool
	var cancel context.CancelFunc
	if runner != nil {
		ensureRunnerMaps(runner)
		if active := runner.activeRuns[runID]; active != nil {
			target = active
			cancel = runner.cancels[runID]
			runner.cancelledRuns[runID] = true
		} else if runner.active != nil && runner.active.id == runID {
			target = runner.active
			cancel = runner.cancel
			runner.cancelledRuns[runID] = true
		} else {
			kept := runner.queue[:0]
			for _, queuedRun := range runner.queue {
				if queuedRun != nil && queuedRun.id == runID && target == nil {
					target = queuedRun
					queued = true
					continue
				}
				kept = append(kept, queuedRun)
			}
			runner.queue = kept
		}
	}
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if target == nil {
		// A run that already finished keeps its recorded outcome. Announcing
		// cancelled would contradict the stream_end or error it delivered.
		if run, ok, err := h.store.GetRun(sessionID, runID); err == nil && ok && runTerminal(run.State) {
			logger.Info("run cancel ignored, run already finished", "session", sessionID, "run_id", runID, "state", run.State)
			return
		}
		status, _ := NewMessage(TypeStatus, sessionID, StatusData{State: "cancelled", Message: "cancelled"})
		status.ParentID = parentID
		status.RunID = runID
		h.emit(client, sessionID, runID, status)
		logger.Info("run cancel missed", "session", sessionID, "run_id", runID)
		return
	}
	if queued {
		if err := h.store.UpdateRun(sessionID, target.id, func(record *persistedRun) {
			record.State = "cancelled"
			record.Message = heldRunPrefix + strings.TrimPrefix(record.Message, heldRunPrefix)
		}); err != nil {
			h.failPersistence(target.client, sessionID, target.id, target.parentID, err)
		}
	}
	if queued {
		// finishRun only retires a started run. A queued target never entered
		// activeRuns, so record the stop here for dependency planning.
		h.mu.Lock()
		if h.cancelledWork == nil {
			h.cancelledWork = map[string][]string{}
		}
		h.cancelledWork[sessionID] = append(h.cancelledWork[sessionID], target.id, strings.TrimSpace(target.data.Message))
		h.mu.Unlock()
		h.emit(client, sessionID, target.id, terminalStatus(sessionID, target.parentID, target.id, "cancelled"))
	}
	status, _ := NewMessage(TypeStatus, sessionID, StatusData{State: "cancelled", Message: "cancelled"})
	status.ParentID = target.parentID
	status.RunID = target.id
	h.emit(client, sessionID, target.id, status)
	logger.Info("run cancelled", "session", sessionID, "run_id", runID)
}

func (h *AgentHandler) cancelSession(sessionID string) []*queuedRun {
	h.mu.Lock()
	runner := h.runners[sessionID]
	// pending and runner.cancel are aliases of the primary run, which
	// may itself be a child after a prior primary finished.
	exists := h.sessionExists(sessionID)
	primaryChild := exists && runner != nil && runner.active != nil && runner.active.child
	var cancels []context.CancelFunc
	var queued []*queuedRun
	var cancelled []*queuedRun
	if runner != nil {
		ensureRunnerMaps(runner)
		runner.cancelled = !primaryChild
		if runner.active != nil && !primaryChild {
			cancelled = append(cancelled, runner.active)
		}
		for id, active := range runner.activeRuns {
			if exists && active != nil && active.child {
				continue
			}
			if active != runner.active {
				cancelled = append(cancelled, active)
			}
			runner.cancelledRuns[id] = true
			if cancel := runner.cancels[id]; cancel != nil {
				cancels = append(cancels, cancel)
			}
		}
		if runner.cancel != nil && !primaryChild {
			cancels = append(cancels, runner.cancel)
		}
		if runner.planCancel != nil {
			cancels = append(cancels, runner.planCancel)
			runner.planCancel = nil
		}
		kept := runner.queue[:0]
		for _, run := range runner.queue {
			if exists && run != nil && run.child {
				// A result handoff waits for the main run to finish. The
				// cancelled foreground planner cannot release it afterwards.
				run.planned = true
				run.parallel = false
				run.planning = false
				kept = append(kept, run)
			} else if run != nil {
				queued = append(queued, run)
			}
		}
		clear(runner.queue[len(kept):])
		runner.queue = kept
	}
	if cancel := h.pending[sessionID]; cancel != nil && !primaryChild {
		cancels = append(cancels, cancel)
	}
	if !primaryChild {
		delete(h.pending, sessionID)
	}
	h.clearTaskWaitsLocked(sessionID)
	if !exists {
		delete(h.cancelledWork, sessionID)
		delete(h.historyMus, sessionID)
		if !runnerHasActive(runner) {
			delete(h.runners, sessionID)
		}
	}
	if !runnerHasActive(runner) && (runner == nil || len(runner.queue) == 0) {
		if done := h.done[sessionID]; done != nil {
			close(done)
			delete(h.done, sessionID)
		}
	}
	h.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, run := range append(cancelled, queued...) {
		if err := h.store.UpdateRun(sessionID, run.id, func(record *persistedRun) {
			record.State = "cancelled"
			record.Message = heldRunPrefix + strings.TrimPrefix(record.Message, heldRunPrefix)
		}); err != nil {
			h.failPersistence(run.client, sessionID, run.id, run.parentID, err)
		}
	}
	cancelled = append(cancelled, queued...)
	return cancelled
}

const heldRunPrefix = "\x00held "

func (h *AgentHandler) heldPath(sessionID, runID string) string {
	root := ""
	if h != nil && h.store != nil {
		root = h.store.root
	}
	if root == "" {
		if provider, ok := h.agent.(runtimeConfigProvider); ok && provider.Config() != nil {
			root = filepath.Join(provider.Config().HomeDir(), "runtime", "websocket")
		}
	}
	if root == "" {
		root = os.TempDir()
	}
	return filepath.Join(root, "held", sessionID+"-"+runID)
}

func (h *AgentHandler) markRunHeld(sessionID, runID string) {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(runID) == "" {
		return
	}
	path := h.heldPath(sessionID, runID)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	_ = os.WriteFile(path, []byte("held\n"), 0o600)
}

func (h *AgentHandler) runHeld(sessionID, runID string) bool {
	_, err := os.Stat(h.heldPath(sessionID, runID))
	return err == nil
}

func (h *AgentHandler) clearRunHeld(sessionID, runID string) {
	_ = os.Remove(h.heldPath(sessionID, runID))
}

// releaseHeldWorktree merges a retained child checkout before a held run
// continues. A conflict stops the resume and tells the caller.
func (h *AgentHandler) releaseHeldWorktree(sessionID, runID string) (string, bool) {
	reviewer, ok := h.agent.(interface {
		ReviewDelegatedTask(context.Context, string, map[string]any) (string, error)
	})
	if !ok || reviewer == nil {
		h.clearRunHeld(sessionID, runID)
		return "", false
	}
	raw, err := reviewer.ReviewDelegatedTask(context.Background(), sessionID, map[string]any{
		"task_id": runID, "action": "merge",
	})
	if err != nil {
		if strings.Contains(err.Error(), "task not found") || strings.Contains(err.Error(), "no retained") {
			h.clearRunHeld(sessionID, runID)
			return "", false
		}
		return err.Error(), true
	}
	if strings.Contains(raw, `"conflict":true`) {
		return raw, true
	}
	h.clearRunHeld(sessionID, runID)
	return raw, false
}

// PendingCount 返回进行中的请求数
func (h *AgentHandler) PendingCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	count := len(h.pending)
	for sessionID, runner := range h.runners {
		if _, ok := h.pending[sessionID]; ok {
			continue
		}
		if runner != nil {
			count += len(runner.activeRuns)
		}
	}
	return count
}

// WaitSession waits for the handler goroutine to exit after cancellation.
// It is useful to make resource cleanup deterministic for callers that own
// temporary runtime directories.
func (h *AgentHandler) WaitSession(sessionID string, timeout time.Duration) bool {
	h.mu.Lock()
	done := h.done[sessionID]
	h.mu.Unlock()
	if done == nil {
		return true
	}
	if timeout <= 0 {
		<-done
		return true
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

func (h *AgentHandler) ensureSession(sessionID string) string {
	if h.agent == nil || h.agent.Sessions() == nil {
		return sessionID
	}
	if strings.TrimSpace(sessionID) == "" {
		return h.agent.Sessions().New().ID
	}
	return h.agent.Sessions().Ensure(sessionID).ID
}

func (h *AgentHandler) sessionForRun(ctx context.Context, sessionID, runID string) (*session.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bound := h.boundRunSession(sessionID, runID)
	if bound != nil {
		if _, err := bound.GetMessagesWithError(1); err != nil {
			return nil, err
		}
		return bound, nil
	}
	// Legacy direct syncChat/streamChat callers have no queued run to bind.
	if h.agent == nil || h.agent.Sessions() == nil {
		return nil, nil
	}
	return h.agent.Sessions().Ensure(sessionID), nil
}

func (h *AgentHandler) boundRunSession(sessionID, runID string) *session.Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	if run := h.runLocked(sessionID, runID); run != nil {
		return run.session
	}
	return nil
}

func (h *AgentHandler) sendSessionHistoryError(client *Client, runID, parentID string, err error) {
	code, category := "SESSION_HISTORY_FAILED", storageErrorCategory(err)
	if errors.Is(err, session.ErrSessionDeleted) {
		code, category = "SESSION_DELETED", "session deleted"
	}
	logger.Error("load session history failed", "session", client.SessionID, "run_id", runID, "error", err)
	msg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: code, Message: "load session history failed (" + category + ")"})
	msg.ParentID = parentID
	h.emit(client, client.SessionID, runID, msg)
	h.emit(client, client.SessionID, runID, terminalStatus(client.SessionID, parentID, runID, "error"))
}

// SessionActivity returns unfinished chat runs for a session. Completed history
// is omitted. A store error is returned instead of an empty working set.
func (h *AgentHandler) activeRuns(sessionID string) ([]persistedRun, error) {
	if _, _, err := h.store.GetRun(sessionID, "activity-probe"); err != nil {
		return nil, err
	}
	return h.store.ActiveRuns(sessionID), nil
}

func (h *AgentHandler) SessionActivity(sessionID string) ([]SessionActivity, error) {
	if h == nil || h.store == nil {
		return nil, nil
	}
	runs, err := h.activeRuns(sessionID)
	if err != nil {
		return nil, err
	}
	activity := make([]SessionActivity, 0, len(runs))
	for _, run := range runs {
		activity = append(activity, SessionActivity{
			RunID:     run.ID,
			State:     runActivityState(run.State),
			UpdatedAt: run.UpdatedAt.UTC(),
		})
	}
	return activity, nil
}

// SessionActivity is one unfinished chat run. State is only queued or running.
type SessionActivity struct {
	RunID     string    `json:"run_id"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
}

func runActivityState(state string) string {
	if state == "running" {
		return "running"
	}
	return "queued"
}

func runActivityMessage(state string) string {
	if state == "running" {
		return "agent is running"
	}
	return "message queued"
}

func terminalStatus(sessionID, parentID, runID, state string) *Message {
	message := "completed"
	switch state {
	case "cancelled":
		message = "cancelled"
	case "error":
		message = "run failed"
	}
	status, _ := NewMessage(TypeStatus, sessionID, StatusData{State: state, Message: message})
	status.ParentID = parentID
	status.RunID = runID
	return status
}

// replayed marks an outbound copy. The stored event stays unmarked so a later
// reconnect does not persist the replay flag back into the journal.
func replayed(event *Message) *Message {
	if event == nil || event.Type != TypeStatus {
		return event
	}
	return withReplay(event)
}

func withReplay(event *Message) *Message {
	if event == nil {
		return nil
	}
	copyMsg := *event
	var payload map[string]any
	if len(event.Data) > 0 && json.Unmarshal(event.Data, &payload) != nil {
		return event
	}
	if payload == nil {
		payload = map[string]any{}
	}
	payload["replay"] = true
	raw, err := json.Marshal(payload)
	if err != nil {
		return event
	}
	copyMsg.Data = raw
	return &copyMsg
}

func replayMarked(event *Message) bool {
	var payload struct {
		Replay bool `json:"replay"`
	}
	return event != nil && event.ParseData(&payload) == nil && payload.Replay
}

func reasoningDataForEvent(content string) (ReasoningData, bool) {
	content = strings.TrimSpace(content)
	if content == "" {
		return ReasoningData{}, false
	}
	if round := extractRoundNumber(content); round > 0 {
		summary := "Analyzing the request"
		stage := "start"
		if round > 1 {
			summary = "Continuing reasoning after tool results"
			stage = "continue"
		}
		return ReasoningData{Summary: summary, Round: round, Stage: stage}, true
	}
	return ReasoningData{Summary: content, Stage: "update"}, true
}

func (h *AgentHandler) progressSummaryConfig() (bool, string) {
	provider, ok := h.agent.(runtimeConfigProvider)
	if !ok || provider.Config() == nil {
		return false, ""
	}
	cfg := provider.Config().Get()
	return cfg.Server.ProgressSummaryWithLLM, strings.TrimSpace(cfg.Server.ProgressSummaryPrompt)
}

func extractRoundNumber(thinking string) int {
	var round int
	if _, err := fmt.Sscanf(strings.TrimSpace(thinking), "Thinking... (round %d)", &round); err == nil && round > 0 {
		return round
	}
	return 0
}

func parseToolParams(raw string) map[string]interface{} {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var params map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &params); err != nil {
		return nil
	}
	return params
}

func formatToolCallDisplay(name, rawArgs string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "unknown_tool"
	}
	if rawArgs == "" {
		return name
	}
	return fmt.Sprintf("%s %s", name, rawArgs)
}

func formatToolResultDisplay(name, result string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "tool"
	}
	trimmed := strings.TrimSpace(result)
	if len(trimmed) > 160 {
		trimmed = trimmed[:157] + "..."
	}
	if trimmed == "" {
		return fmt.Sprintf("%s completed", name)
	}
	return fmt.Sprintf("%s: %s", name, trimmed)
}

// Keep the public transport aliases source-compatible. New fields are
// optional so clients can replay older frames without inventing call IDs.
type toolCallEventData struct {
	ToolCallData
	ToolCallID string `json:"tool_call_id,omitempty"`
}

type toolResultEventData struct {
	ToolResultData
	ToolCallID string `json:"tool_call_id,omitempty"`
	Status     string `json:"status,omitempty"`
}

type toolStepState struct {
	Name       string
	ToolCallID string
	GroupID    string
	StepID     string
	Visibility string
}

func matchPendingToolStep(pending *[]toolStepState, name, callID string, round int) toolStepState {
	// pending belongs to this run only. Never consume a different step to
	// resolve an unmatched event (for example a separate memory trace).
	if pending != nil {
		steps := *pending
		for i, step := range steps {
			if step.Name == name && step.ToolCallID == callID {
				*pending = append(steps[:i], steps[i+1:]...)
				return step
			}
		}
	}
	groupID := fmt.Sprintf("round-%d", max(round, 1))
	return toolStepState{
		Name:       name,
		GroupID:    groupID,
		StepID:     groupID + "-tool-unknown",
		Visibility: "visible",
	}
}

func (h *AgentHandler) toolVisibility(name string) string {
	if h.agent == nil {
		return classifyToolVisibility(nil, name)
	}
	return classifyToolVisibility(h.agent.Tools(), name)
}

func classifyToolVisibility(reg *tool.Registry, name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "visible"
	}

	if reg != nil {
		if meta, ok := reg.Get(name); ok && meta != nil {
			if meta.HiddenFromModel || meta.Category == tool.CatSkill || meta.Category == tool.CatDelegate {
				return "hidden"
			}
		}
	}

	lower := strings.ToLower(name)
	switch {
	case lower == "request_credential":
		return "hidden"
	case lower == "skill_read",
		lower == "remember",
		lower == "recall",
		lower == "rag_search",
		lower == "rag_index",
		strings.HasPrefix(lower, "cron"):
		return "compact"
	case strings.HasPrefix(lower, "skill_"),
		strings.HasPrefix(lower, "delegate_"),
		strings.HasPrefix(lower, "autonomy_"),
		strings.HasPrefix(lower, "heartbeat_"):
		return "hidden"
	default:
		return "visible"
	}
}

// SetCredentialContext is called once before the websocket hub starts.
func (h *AgentHandler) SetCredentialContext(bind func(context.Context, transport.Principal) context.Context) {
	h.credentialContext = bind
}
func (h *AgentHandler) approvalContext(ctx context.Context, c *Client) context.Context {
	if c == nil || h.credentialContext == nil {
		return ctx
	}
	return h.credentialContext(ctx, c.Principal())
}

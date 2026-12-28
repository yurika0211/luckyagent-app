package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-orchestrator/autonomy"
	"github.com/yurika0211/luckyagent-runtime/bootstrap"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/logger"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
)

const defaultBehaviorScopeID = "default"
const defaultAttentionDailyLimit = 5

func (s *Server) initProactiveBehavior() {
	if s == nil || s.agent == nil || s.agent.Config() == nil {
		return
	}
	s.sessionOwnership = agent.NewSessionOwnershipRegistry()
	cfg := s.agent.Config().Get()
	if err := config.ValidateProactiveEnablement(cfg.Proactive, cfg.Behavior); err != nil {
		logger.Warn("proactive behavior pipeline disabled due to config conflict", "error", err)
		return
	}
	homeDir := s.agent.Config().HomeDir()
	if strings.TrimSpace(homeDir) == "" {
		return
	}

	scopeID := strings.TrimSpace(cfg.Behavior.ScopeID)
	if scopeID == "" {
		scopeID = defaultBehaviorScopeID
	}

	var (
		store      *behavior.Store
		collector  *behavior.Collector
		controller *behavior.Controller
		err        error
	)

	if cfg.Behavior.Enabled {
		store, collector, controller, err = bootstrap.StartBehaviorPipeline(
			homeDir,
			cfg.Proactive,
			cfg.Behavior,
			s.agent.Provider(),
			s.agent.Sessions(),
		)
		if err != nil {
			logger.Warn("proactive behavior pipeline failed to start", "error", err)
			return
		}
	} else if !cfg.Proactive.Enabled {
		store, err = behavior.Open(filepath.Join(homeDir, "runtime", "behavior.db"))
		if err != nil {
			logger.Warn("proactive behavior store unavailable", "error", err)
			return
		}
		collector, err = behavior.NewCollector(store, &behavior.Filter{
			SensitiveApps: winhost.DefaultSensitiveApps(),
		}, nil, 24*time.Hour)
		if err != nil {
			_ = store.Close()
			logger.Warn("proactive behavior collector unavailable", "error", err)
			return
		}
	}

	token := ""
	if len(s.config.APIKeys) > 0 {
		token = strings.TrimSpace(s.config.APIKeys[0])
	}
	if token == "" && len(cfg.Server.APIKeys) > 0 {
		token = strings.TrimSpace(cfg.Server.APIKeys[0])
	}
	ctx, cancel := context.WithCancel(context.Background())

	s.behaviorStore = store
	s.behaviorCollector = collector
	s.behaviorController = controller
	s.behaviorScopeID = scopeID
	s.behaviorStop = cancel
	var statusProvider func() behavior.FocusProviderStatus
	if controller != nil {
		if cap := controller.LocalCapturer(); cap != nil {
			statusProvider = cap.ProviderStatus
		}
	}
	s.behaviorIngress = &behavior.Ingress{
		Collector:      collector,
		Store:          store,
		ScopeID:        scopeID,
		Token:          token,
		StatusProvider: statusProvider,
	}

	if controller != nil {
		if kit := s.agent.Autonomy(); kit != nil {
			if q := kit.Queue(); q != nil {
				bgCfg := autonomy.BackgroundBudgetConfig{
					BackgroundMaxConcurrency: 1,
					TaskMaxActiveTime:        5 * time.Minute,
				}
				if cfg.Behavior.DailyTokenLimit != nil && *cfg.Behavior.DailyTokenLimit > 0 {
					bgCfg.SharedTokenHardCap = *cfg.Behavior.DailyTokenLimit
					bgCfg.BackgroundTokenCap = *cfg.Behavior.DailyTokenLimit
					bgCfg.TaskMaxTokens = *cfg.Behavior.DailyTokenLimit
				}
				if cfg.Behavior.ForegroundReserve != nil && *cfg.Behavior.ForegroundReserve > 0 {
					bgCfg.ForegroundReservedTokens = *cfg.Behavior.ForegroundReserve
				}
				if cfg.Behavior.BackgroundMaxConcurrency != nil && *cfg.Behavior.BackgroundMaxConcurrency > 0 {
					bgCfg.BackgroundMaxConcurrency = *cfg.Behavior.BackgroundMaxConcurrency
				}
				q.SetBackgroundBudget(bgCfg)
			}
			s.agent.SetProactivePauseChecker(proactivePauseChecker(store, scopeID, kit.Queue()))
			if err := s.agent.StartAutonomy(ctx); err != nil {
				logger.Warn("proactive autonomy worker pool start skipped", "error", err)
			}
		}
		if err := controller.Start(ctx); err != nil {
			if strings.Contains(err.Error(), "address already in use") {
				// Agent already owns the standalone behavior listener; keep syncing proposals and recommendations.
				go s.syncProposalsToQueue(ctx, store, scopeID)
			} else {
				logger.Warn("proactive behavior controller start failed", "error", err)
			}
		} else {
			go s.syncProposalsToQueue(ctx, store, scopeID)
		}
	}
}

func proactivePauseChecker(store *behavior.Store, scopeID string, q *autonomy.TaskQueue) func(string, int64) (string, bool) {
	return func(taskID string, generation int64) (string, bool) {
		reason := proactivePauseReason(store, scopeID, taskID)
		if reason == "" {
			return "", false
		}

		// The durable loop has already checkpointed before this call boundary.
		// Suspend the current claim now: returning just a pause error lets the
		// worker retry it as a failure before the next reconciliation tick.
		// Suspension retains the checkpoint and fences late writes and settlement.
		if q == nil {
			return reason, true
		}
		task, ok := q.Get(taskID)
		if !ok || task.State != autonomy.TaskInProgress || task.ExecutionGeneration != generation ||
			task.IntentSeq <= 0 || task.Metadata["proposal_id"] == "" {
			return reason, true
		}
		if err := q.SuspendProactive(taskID, reason, task.IntentSeq); err != nil {
			logger.Warn("proactive checkpoint suspension failed", "task", taskID, "error", err)
		}
		return reason, true
	}
}

func proactivePauseReason(store *behavior.Store, scopeID, taskID string) string {
	checkCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	binding, err := store.GetProactiveTaskBinding(checkCtx, taskID)
	if err != nil || binding.ScopeID != scopeID || binding.State != behavior.TaskBindingRunning {
		return "proactive grant binding unavailable"
	}
	if binding.PauseRequested || binding.NeedsRevalidation {
		return "proactive pause requested"
	}
	if ok, err := store.CanResumeSnapshot(checkCtx, binding.ScopeID, binding.SnapshotSeq, time.Now().UTC()); err != nil || !ok {
		return "intent expired or unauthorized"
	}
	return ""
}

func (s *Server) closeProactiveBehavior() error {
	if s == nil {
		return nil
	}
	if s.behaviorController != nil {
		s.behaviorController.Stop()
		s.behaviorController = nil
	}
	if s.behaviorStop != nil {
		s.behaviorStop()
		s.behaviorStop = nil
	}
	if s.behaviorStore != nil {
		err := s.behaviorStore.Close()
		s.behaviorStore = nil
		return err
	}
	return nil
}

func (s *Server) recordBehaviorUserActivity() {
	if s == nil {
		return
	}
	s.behaviorLastChatUnix.Store(time.Now().UTC().UnixNano())
}

func (s *Server) behaviorActivityState(now time.Time) string {
	if s == nil || now.IsZero() {
		return "unknown"
	}
	if last := s.behaviorLastChatUnix.Load(); last > 0 {
		if now.Sub(time.Unix(0, last).UTC()) < 30*time.Second {
			return "busy"
		}
	}
	return "idle"
}

type proactiveReconcileOptions struct {
	ActivityState string
	TaskValidity  time.Duration
	MaxTokens     int
	MaxActiveTime time.Duration
	WorthFn       behavior.WorthSendingFunc
	retired       map[string]string // last successful closes, scoped to this sync loop
}

func (s *Server) syncProposalsToQueue(ctx context.Context, store *behavior.Store, scopeID string) {
	if store == nil || s.agent == nil || s.agent.Autonomy() == nil {
		return
	}
	retired := make(map[string]string)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			q := s.agent.Autonomy().Queue()
			if q == nil {
				continue
			}
			now := time.Now().UTC()
			opts := proactiveReconcileOptions{
				ActivityState: s.behaviorActivityState(now),
				MaxActiveTime: 5 * time.Minute,
				WorthFn:       s.productionRecommendationWorthGate(),
				retired:       retired,
			}
			if s.agent.Config() != nil {
				bcfg := s.agent.Config().Get().Behavior
				if bcfg.TaskValiditySeconds != nil && *bcfg.TaskValiditySeconds > 0 {
					opts.TaskValidity = time.Duration(*bcfg.TaskValiditySeconds) * time.Second
				}
				if bcfg.DailyTokenLimit != nil && *bcfg.DailyTokenLimit > 0 {
					opts.MaxTokens = *bcfg.DailyTokenLimit
				}
			}
			if reconcileProactiveTasksAndRecommendations(ctx, store, q, scopeID, now, opts) {
				s.deliverEligibleOutOfApp(ctx, store, scopeID, now)
			}
		}
	}
}

func reconcileProactiveTasksAndRecommendations(
	ctx context.Context,
	store *behavior.Store,
	q *autonomy.TaskQueue,
	scopeID string,
	now time.Time,
	opts proactiveReconcileOptions,
) bool {
	if store == nil || q == nil {
		return false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	activityState := strings.TrimSpace(opts.ActivityState)

	// A proposal outlives the in-memory queue. Retire its exact occurrence
	// before submitting work, including expired rows absent from ListProposals.
	// Suspended tasks must retain the proposal for an authorized resume.
	done := q.ListByState(autonomy.TaskDone)
	retired := make(map[string]string)
	for _, tasks := range [][]*autonomy.QueueTask{q.ListByState(autonomy.TaskBlocked), q.ListByState(autonomy.TaskExpired), done} {
		for _, task := range tasks {
			if task == nil || task.IntentSeq <= 0 {
				continue
			}
			id := task.Metadata["proposal_id"]
			if id == "" {
				continue
			}
			if opts.retired[task.ID] != id {
				b, err := store.GetProactiveTaskBinding(ctx, task.ID)
				if err != nil || b.ScopeID != scopeID || b.ProposalID != id {
					continue
				}
				if err := store.CloseProposal(ctx, scopeID, id); err != nil {
					continue
				}
			}
			retired[task.ID] = id
		}
	}

	headSnap, hasHeadSnap, _ := store.LatestSnapshot(ctx, scopeID, now)

	// 1. Enqueue open research proposals only after verifying snapshot validity,
	// active grant authorization, and head intent match.
	if proposals, err := store.ListProposals(ctx, scopeID, true); err == nil {
		for _, prop := range proposals {
			title := strings.TrimSpace(prop.Question)
			if title == "" {
				title = strings.TrimSpace(prop.Goal)
			}
			if title == "" || prop.SnapshotSeq == 0 {
				continue
			}
			if !hasHeadSnap || headSnap.Seq != prop.SnapshotSeq {
				continue
			}
			if canResume, _ := store.CanResumeSnapshot(ctx, scopeID, prop.SnapshotSeq, now); !canResume {
				continue
			}

			var taskOpts autonomy.ProactiveTaskOptions
			if opts.MaxTokens > 0 {
				taskOpts.MaxTokens = opts.MaxTokens
			}
			if opts.MaxActiveTime > 0 {
				taskOpts.MaxActiveTime = opts.MaxActiveTime
			}
			expectedOutput := prop.ExpectedOutput
			if prop.Mode == behavior.ActionInvestigate {
				if taskOpts.MaxActiveTime == 0 || taskOpts.MaxActiveTime > 60*time.Second {
					taskOpts.MaxActiveTime = 60 * time.Second
				}
				if limit := taskOpts.MaxTokens; limit > 0 {
					// Keep a useful floor without expanding a smaller hard cap.
					taskOpts.MaxTokens = min(limit, 24000, max(4000, limit/4))
				} else {
					taskOpts.MaxTokens = 24000
				}
				expectedOutput = "[MODE: investigate — READ-ONLY] Run at most 2-3 read-only tool calls (e.g. file_read, grep_search) to inspect the target path and verify the hypothesis, then immediately summarize concrete findings concisely. Do NOT loop directory listings.\n" + expectedOutput
			}
			if opts.TaskValidity > 0 {
				taskOpts.ValidUntil = now.Add(opts.TaskValidity)
			}
			if !headSnap.ValidUntil.IsZero() {
				if taskOpts.ValidUntil.IsZero() || headSnap.ValidUntil.Before(taskOpts.ValidUntil) {
					taskOpts.ValidUntil = headSnap.ValidUntil
				}
			}

			task, _, err := q.SubmitProactiveWithOptions(prop.ProposalID, title, expectedOutput, int64(prop.SnapshotSeq), taskOpts)
			if err != nil || task == nil {
				continue
			}
			if task.State == autonomy.TaskBlocked || task.State == autonomy.TaskExpired || task.State == autonomy.TaskDone {
				// The task may have terminated since we took the queue snapshot.
				delete(retired, task.ID)
				continue
			}

			existing, bindErr := store.GetProactiveTaskBinding(ctx, task.ID)
			if bindErr != nil && !errors.Is(bindErr, sql.ErrNoRows) {
				continue
			}
			if bindErr == nil && (existing.ScopeID != scopeID || existing.ProposalID != prop.ProposalID ||
				existing.State != behavior.TaskBindingRunning || existing.PauseRequested || existing.NeedsRevalidation) {
				continue
			}

			grantSource := existing.GrantSource
			grantDeviceID := existing.GrantDeviceID
			grantGen := existing.GrantGeneration
			if grantSource == "" {
				grantSource = headSnap.Source
			}
			if grantDeviceID == "" {
				grantDeviceID = headSnap.DeviceID
			}
			if grantGen == 0 {
				grantGen = headSnap.GrantGeneration
			}

			_ = store.BindProactiveTask(ctx, behavior.ProactiveTaskBinding{
				TaskID:          task.ID,
				ScopeID:         scopeID,
				ProposalID:      prop.ProposalID,
				SnapshotSeq:     prop.SnapshotSeq,
				GrantSource:     grantSource,
				GrantDeviceID:   grantDeviceID,
				GrantGeneration: grantGen,
				State:           behavior.TaskBindingRunning,
			}, now)
		}
	}

	if opts.retired != nil {
		// Bound the cache to tasks still retained by this queue.
		clear(opts.retired)
		for taskID, proposalID := range retired {
			opts.retired[taskID] = proposalID
		}
	}

	// 1b. Enforce intent-change / revocation pause:
	// - TaskReady pauses immediately via SuspendProactive.
	// - TaskInProgress marks PauseRequested so the worker pauses cleanly at its next safe checkpoint.
	for _, state := range []autonomy.TaskState{autonomy.TaskReady, autonomy.TaskInProgress} {
		for _, task := range q.ListByState(state) {
			if task == nil || task.ID == "" {
				continue
			}
			binding, err := store.GetProactiveTaskBinding(ctx, task.ID)
			if err != nil {
				if task.IntentSeq > 0 {
					if state == autonomy.TaskReady {
						_ = q.SuspendProactive(task.ID, "proactive grant binding unavailable", task.IntentSeq)
					} else {
						_ = store.RequestProactivePause(ctx, task.ID, now)
					}
				}
				continue
			}
			if binding.ScopeID != scopeID || binding.State == behavior.TaskBindingCompleted {
				continue
			}
			canResume, _ := store.CanResumeSnapshot(ctx, scopeID, binding.SnapshotSeq, now)
			if !binding.PauseRequested && canResume {
				continue
			}
			if state == autonomy.TaskReady {
				_ = q.SuspendProactive(task.ID, "grant revoked or intent changed", int64(binding.SnapshotSeq))
				binding.State = behavior.TaskBindingSuspended
				_ = store.BindProactiveTask(ctx, binding, now)
			} else {
				_ = store.RequestProactivePause(ctx, task.ID, now)
			}
		}
	}

	// 1c. Resume suspended proactive tasks when a newer valid head snapshot
	// matches the task's proposal fingerprint and retains active grant authorization.
	for _, task := range q.ListByState(autonomy.TaskSuspended) {
		if task == nil || task.ID == "" {
			continue
		}
		binding, err := store.GetProactiveTaskBinding(ctx, task.ID)
		if err != nil || binding.ScopeID != scopeID || binding.State == behavior.TaskBindingCompleted ||
			task.IntentSeq <= 0 || binding.ProposalID == "" || binding.ProposalID != task.Metadata["proposal_id"] {
			continue
		}
		matched, headSeq, err := store.MatchProposalHead(ctx, scopeID, binding.ProposalID, now)
		if err != nil || !matched || !hasHeadSnap || headSnap.Seq != headSeq ||
			headSeq <= uint64(task.IntentSeq) || headSeq < binding.SnapshotSeq {
			continue
		}

		// Persist the new binding before the worker can claim the task. Otherwise
		// the worker can see the old pause and immediately suspend the new intent.
		if headSeq > binding.SnapshotSeq {
			binding.SnapshotSeq = headSeq
			binding.State = behavior.TaskBindingRunning
			binding.PauseRequested = false
			binding.NeedsRevalidation = false
			binding.GrantSource = headSnap.Source
			binding.GrantDeviceID = headSnap.DeviceID
			binding.GrantGeneration = headSnap.GrantGeneration
			if err := store.BindProactiveTask(ctx, binding, now); err != nil {
				continue
			}
		} else if binding.State != behavior.TaskBindingRunning || binding.PauseRequested || binding.NeedsRevalidation {
			// An interrupted resume may have committed only the binding. Never
			// clear a newer pause when retrying that queue transition.
			continue
		}
		if err := q.ResumeProactive(task.ID, int64(headSeq)); err != nil {
			continue
		}
	}

	// 2. Stage recommendations for newly completed bound proactive tasks.
	// StageRecommendation runs BEFORE marking TaskBindingCompleted so a transient
	// staging failure retries cleanly on the next tick instead of losing results.
	for _, task := range done {
		if task == nil || task.ID == "" {
			continue
		}
		binding, err := store.GetProactiveTaskBinding(ctx, task.ID)
		if err != nil || binding.ScopeID != scopeID {
			continue
		}
		if binding.State == behavior.TaskBindingCompleted {
			continue
		}
		// For investigate tasks, require real tool-execution evidence (completed
		// operations + non-empty result + no error), never Token usage alone.
		isInvestigate := strings.EqualFold(strings.TrimSpace(task.Metadata["proactive_mode"]), behavior.ActionInvestigate) ||
			strings.HasPrefix(strings.TrimSpace(task.Description), "[MODE: investigate")
		if isInvestigate {
			completedOps := 0
			for _, op := range task.Operations {
				if op.State == "completed" && !op.Failed {
					completedOps++
				}
			}
			if completedOps == 0 || strings.TrimSpace(task.Result) == "" || strings.TrimSpace(task.Error) != "" {
				continue
			}
		}
		safeTitle := sanitizeRecommendationText(task.Title, 80)
		if safeTitle == "" {
			safeTitle = "主动研究推荐"
		}
		rawResult := strings.TrimSpace(task.Result)
		safeSummary, cleanOK := behavior.SanitizeAndRedactSummary(rawResult, 280)
		if !cleanOK {
			// Do not promote raw tool output or secret-bearing text as a safe summary.
			continue
		}

		grantSource := binding.GrantSource
		grantDeviceID := binding.GrantDeviceID
		grantGen := binding.GrantGeneration
		if hasHeadSnap && headSnap.Seq == binding.SnapshotSeq {
			if grantSource == "" {
				grantSource = headSnap.Source
			}
			if grantDeviceID == "" {
				grantDeviceID = headSnap.DeviceID
			}
			if grantGen == 0 {
				grantGen = headSnap.GrantGeneration
			}
		}

		if _, err := store.StageRecommendation(ctx, behavior.Recommendation{
			RecommendationID: "rec-" + task.ID,
			ScopeID:          scopeID,
			TaskID:           task.ID,
			SessionID:        strings.TrimSpace(task.SessionID),
			ResultRef:        "task:" + task.ID,
			SafeTitle:        safeTitle,
			SafeSummary:      safeSummary,
			GrantSource:      grantSource,
			GrantDeviceID:    grantDeviceID,
			GrantGeneration:  grantGen,
		}, now); err != nil {
			continue
		}

		binding.GrantSource = grantSource
		binding.GrantDeviceID = grantDeviceID
		binding.GrantGeneration = grantGen
		binding.State = behavior.TaskBindingCompleted
		binding.ResultSummary = safeSummary
		_ = store.BindProactiveTask(ctx, binding, now)
	}

	// 3. Evaluate held/eligible recommendations through the three gates.
	// Returning an error from the callback rolls back SQLite and can leave
	// an old Eligible row deliverable. Hold it until gate inputs change.
	worthFn := func(c context.Context, rec behavior.Recommendation) (bool, error) {
		if opts.WorthFn == nil {
			return false, nil
		}
		ok, err := opts.WorthFn(c, rec)
		if err != nil {
			logger.Warn("proactive worth check unavailable, holding recommendation")
			return false, nil
		}
		return ok, nil
	}
	activityFn := func(activity string) bool {
		return activity == "idle"
	}
	for _, state := range []string{behavior.RecStateHeld, behavior.RecStateEligible} {
		recs, err := store.ListRecommendations(ctx, scopeID, state)
		if err != nil {
			return false
		}
		for _, rec := range recs {
			// Re-evaluate eligibility cached before strict provider decisions.
			if _, err := store.EvaluateRecommendation(ctx, scopeID, rec.RecommendationID, activityState, "v2", worthFn, activityFn, now); err != nil {
				return false
			}
		}
	}
	return true
}

func (s *Server) productionRecommendationWorthGate() behavior.WorthSendingFunc {
	return func(ctx context.Context, rec behavior.Recommendation) (bool, error) {
		ok, err := defaultRecommendationWorthGate(ctx, rec)
		if err != nil || !ok {
			return false, err
		}
		if s == nil || s.agent == nil {
			return false, errors.New("worth gate: agent unavailable")
		}
		p := s.agent.Provider()
		if p == nil {
			return false, errors.New("worth gate: provider unavailable")
		}
		evalCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		resp, callErr := p.Chat(evalCtx, []provider.Message{
			{
				Role:    "system",
				Content: "Decide if this proactive recommendation answers a real user need or provides genuinely useful, actionable findings worth delivering. Reply strictly YES or NO.",
			},
			{
				Role:    "user",
				Content: "Title: " + rec.SafeTitle + "\nSummary: " + rec.SafeSummary,
			},
		})
		if callErr != nil {
			return false, callErr
		}
		if err := evalCtx.Err(); err != nil {
			return false, err
		}
		if resp == nil {
			return false, errors.New("worth gate: empty provider response")
		}
		return strings.EqualFold(strings.TrimSpace(resp.Content), "YES"), nil
	}
}

func defaultRecommendationWorthGate(_ context.Context, rec behavior.Recommendation) (bool, error) {
	title := strings.TrimSpace(rec.SafeTitle)
	summary, cleanOK := behavior.SanitizeAndRedactSummary(rec.SafeSummary, 280)
	if !cleanOK || title == "" || summary == "" {
		return false, nil
	}
	if strings.EqualFold(summary, title) {
		return false, nil
	}
	if len([]rune(summary)) < 12 {
		return false, nil
	}
	lower := strings.ToLower(summary)
	for _, marker := range []string{"error:", "failed:", "panic:", "timed out", "unauthorized", "completed", "task done"} {
		if lower == marker || strings.HasPrefix(lower, marker) {
			return false, nil
		}
	}
	return true, nil
}

func sanitizeRecommendationText(raw string, maxRunes int) string {
	cleaned := strings.ReplaceAll(raw, "tool_output:", "")
	cleaned = strings.ReplaceAll(cleaned, "raw_stdout:", "")
	cleaned = strings.Join(strings.Fields(strings.TrimSpace(cleaned)), " ")
	if maxRunes <= 0 {
		return cleaned
	}
	runes := []rune(cleaned)
	if len(runes) <= maxRunes {
		return cleaned
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}

func (s *Server) registerProactiveBehaviorRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/behavior/grant", s.handleBehaviorIngress)
	mux.HandleFunc("/behavior/grant/status", s.handleBehaviorIngress)
	mux.HandleFunc("/behavior/events", s.handleBehaviorIngress)
	mux.HandleFunc(recommendationListPath, s.handleProactiveRecommendations)
	mux.HandleFunc("/api/v1/proactive/recommendations/claim", s.handleProactiveRecommendationClaim)
	mux.HandleFunc("/api/v1/proactive/recommendations/ack", s.handleProactiveRecommendationAck)
	mux.HandleFunc("/api/v1/proactive/recommendations/reconcile", s.handleProactiveRecommendationReconcile)
	mux.HandleFunc("/api/v1/proactive/delivery/grant", s.handleProactiveDeliveryGrant)
	mux.HandleFunc("/api/v1/proactive/delivery/log", s.handleProactiveDeliveryLog)
}

func (s *Server) handleBehaviorIngress(w http.ResponseWriter, r *http.Request) {
	if s.behaviorIngress == nil {
		s.sendError(w, "behavior ingress is unavailable", http.StatusServiceUnavailable, "")
		return
	}
	s.behaviorIngress.ServeHTTP(w, r)
}

func (s *Server) effectiveScopeID(raw string) string {
	if v := strings.TrimSpace(raw); v != "" {
		return v
	}
	if strings.TrimSpace(s.behaviorScopeID) != "" {
		return s.behaviorScopeID
	}
	return defaultBehaviorScopeID
}

func (s *Server) handleProactiveRecommendations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.behaviorStore == nil {
		listObservationFor(r).set("store", "unavailable")
		s.sendError(w, "proactive behavior store is unavailable", http.StatusServiceUnavailable, "")
		return
	}
	s.serveRecommendationList(w, r, s.behaviorStore)
}

type recommendationReader interface {
	ListRecommendations(context.Context, string, string) ([]behavior.Recommendation, error)
	ListDeviceClaims(context.Context, string, string) ([]behavior.DeliveryClaim, error)
}

func (s *Server) serveRecommendationList(w http.ResponseWriter, r *http.Request, store recommendationReader) {
	scopeID := s.effectiveScopeID(r.URL.Query().Get("scope_id"))
	state := strings.TrimSpace(r.URL.Query().Get("state"))
	deviceID := strings.TrimSpace(r.URL.Query().Get("device_id"))
	obs := listObservationFor(r)
	ctx := r.Context()
	recs, err := readRecommendationStage(ctx, obs, "recommendations", func() ([]behavior.Recommendation, error) {
		return store.ListRecommendations(ctx, scopeID, state)
	})
	if err != nil {
		s.sendListReadError(w, obs, err, "list recommendations failed")
		return
	}
	claims, err := readRecommendationStage(ctx, obs, "claims", func() ([]behavior.DeliveryClaim, error) {
		return store.ListDeviceClaims(ctx, scopeID, deviceID)
	})
	if err != nil {
		s.sendListReadError(w, obs, err, "list recommendation claims failed")
		return
	}
	obs.set("complete", "ok")
	s.sendJSON(w, http.StatusOK, map[string]any{
		"scope_id":        scopeID,
		"recommendations": recs,
		"claims":          claims,
	})
}

func (s *Server) handleProactiveRecommendationClaim(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.behaviorStore == nil {
		s.sendError(w, "proactive behavior store is unavailable", http.StatusServiceUnavailable, "")
		return
	}
	var req struct {
		ScopeID          string `json:"scope_id"`
		RecommendationID string `json:"recommendation_id"`
		DeviceID         string `json:"device_id"`
		DailyLimit       int    `json:"daily_limit"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendError(w, "invalid request body", http.StatusBadRequest, err.Error())
		return
	}
	limit := req.DailyLimit
	if limit <= 0 {
		limit = defaultAttentionDailyLimit
	}
	claim, claimed, err := s.behaviorStore.ClaimRecommendation(
		r.Context(),
		s.effectiveScopeID(req.ScopeID),
		strings.TrimSpace(req.RecommendationID),
		strings.TrimSpace(req.DeviceID),
		limit,
		time.Now().UTC(),
	)
	if err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, behavior.ErrAlreadyClaimed), errors.Is(err, behavior.ErrRecommendationNot):
			status = http.StatusConflict
		case errors.Is(err, behavior.ErrAttentionQuota):
			status = http.StatusTooManyRequests
		}
		s.sendError(w, "claim failed", status, err.Error())
		return
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"claimed": claimed,
		"claim":   claim,
	})
}

func (s *Server) handleProactiveRecommendationAck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.behaviorStore == nil {
		s.sendError(w, "proactive behavior store is unavailable", http.StatusServiceUnavailable, "")
		return
	}
	var req struct {
		ScopeID          string `json:"scope_id"`
		RecommendationID string `json:"recommendation_id"`
		DeviceID         string `json:"device_id"`
		ClaimToken       string `json:"claim_token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendError(w, "invalid request body", http.StatusBadRequest, err.Error())
		return
	}
	alreadyAcked, err := s.behaviorStore.AckDelivery(
		r.Context(),
		s.effectiveScopeID(req.ScopeID),
		strings.TrimSpace(req.RecommendationID),
		strings.TrimSpace(req.DeviceID),
		strings.TrimSpace(req.ClaimToken),
		time.Now().UTC(),
	)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, behavior.ErrDeviceMismatch) {
			status = http.StatusForbidden
		}
		s.sendError(w, "ack failed", status, err.Error())
		return
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"acked":         true,
		"already_acked": alreadyAcked,
	})
}

func (s *Server) handleProactiveRecommendationReconcile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.behaviorStore == nil {
		s.sendError(w, "proactive behavior store is unavailable", http.StatusServiceUnavailable, "")
		return
	}
	var req struct {
		ScopeID          string `json:"scope_id"`
		RecommendationID string `json:"recommendation_id"`
		DeviceID         string `json:"device_id"`
		ClaimToken       string `json:"claim_token"`
		Outcome          string `json:"outcome"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendError(w, "invalid request body", http.StatusBadRequest, err.Error())
		return
	}
	if err := s.behaviorStore.ReconcileUnknownDelivery(
		r.Context(),
		s.effectiveScopeID(req.ScopeID),
		strings.TrimSpace(req.RecommendationID),
		strings.TrimSpace(req.DeviceID),
		strings.TrimSpace(req.ClaimToken),
		strings.TrimSpace(req.Outcome),
		time.Now().UTC(),
	); err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, behavior.ErrDeviceMismatch) {
			status = http.StatusForbidden
		}
		s.sendError(w, "reconcile failed", status, err.Error())
		return
	}
	s.sendJSON(w, http.StatusOK, map[string]any{"reconciled": true})
}

func (s *Server) handleSessionViewed(w http.ResponseWriter, r *http.Request, sess *session.Session) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.sessionOwnership == nil {
		s.sessionOwnership = agent.NewSessionOwnershipRegistry()
	}
	snap := s.sessionOwnership.MarkViewed(sess.ID, time.Now().UTC())
	s.sendJSON(w, http.StatusOK, map[string]any{
		"session_id":     sess.ID,
		"viewed":         snap.Viewed,
		"owner":          snap.Owner,
		"generation":     snap.Generation,
		"last_viewed_at": snap.LastViewedAt.Format(time.RFC3339Nano),
	})
}

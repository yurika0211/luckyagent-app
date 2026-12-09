package server

import (
	"context"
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
			SensitiveApps: map[string]bool{
				"keepassxc": true, "org.keepassxc.keepassxc": true,
				"gnome-keyring": true, "1password": true, "bitwarden": true,
			},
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
	s.behaviorIngress = &behavior.Ingress{
		Collector: collector,
		Store:     store,
		ScopeID:   scopeID,
		Token:     token,
	}

	if controller != nil {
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

func (s *Server) syncProposalsToQueue(ctx context.Context, store *behavior.Store, scopeID string) {
	if store == nil || s.agent == nil || s.agent.Autonomy() == nil {
		return
	}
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
			reconcileProactiveTasksAndRecommendations(ctx, store, q, scopeID, time.Now().UTC())
		}
	}
}

func reconcileProactiveTasksAndRecommendations(
	ctx context.Context,
	store *behavior.Store,
	q *autonomy.TaskQueue,
	scopeID string,
	now time.Time,
) {
	if store == nil || q == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	// 1. Enqueue open research proposals idempotently.
	if proposals, err := store.ListProposals(ctx, scopeID, true); err == nil {
		for _, prop := range proposals {
			title := strings.TrimSpace(prop.Question)
			if title == "" {
				title = strings.TrimSpace(prop.Goal)
			}
			if title == "" || prop.SnapshotSeq == 0 {
				continue
			}
			task, _, err := q.SubmitProactive(prop.ProposalID, title, prop.ExpectedOutput, int64(prop.SnapshotSeq))
			if err != nil || task == nil {
				continue
			}
			if existing, bindErr := store.GetProactiveTaskBinding(ctx, task.ID); bindErr == nil && existing.State == behavior.TaskBindingCompleted {
				continue
			}
			_ = store.BindProactiveTask(ctx, behavior.ProactiveTaskBinding{
				TaskID:      task.ID,
				ScopeID:     scopeID,
				ProposalID:  prop.ProposalID,
				SnapshotSeq: prop.SnapshotSeq,
				State:       behavior.TaskBindingRunning,
			}, now)
		}
	}

	// 2. Stage recommendations for newly completed bound proactive tasks.
	for _, task := range q.ListByState(autonomy.TaskDone) {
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
		safeTitle := sanitizeRecommendationText(task.Title, 80)
		if safeTitle == "" {
			safeTitle = "主动研究推荐"
		}
		rawResult := strings.TrimSpace(task.Result)
		if rawResult == "" {
			rawResult = task.Title
		}
		safeSummary := sanitizeRecommendationText(rawResult, 280)
		if safeSummary == "" {
			safeSummary = safeTitle
		}

		binding.State = behavior.TaskBindingCompleted
		binding.ResultSummary = safeSummary
		if err := store.BindProactiveTask(ctx, binding, now); err != nil {
			continue
		}
		_, _ = store.StageRecommendation(ctx, behavior.Recommendation{
			RecommendationID:   "rec-" + task.ID,
			ScopeID:            scopeID,
			TaskID:             task.ID,
			SessionID:          strings.TrimSpace(task.SessionID),
			ResultRef:          "task:" + task.ID,
			SafeTitle:          safeTitle,
			SafeSummary:        safeSummary,
			EvaluatedIntentSeq: binding.SnapshotSeq,
			GrantSource:        binding.GrantSource,
			GrantDeviceID:      binding.GrantDeviceID,
			GrantGeneration:    binding.GrantGeneration,
		}, now)
	}

	// 3. Evaluate held/eligible recommendations through the three gates.
	worthFn := func(_ context.Context, rec behavior.Recommendation) (bool, error) {
		return strings.TrimSpace(rec.SafeTitle) != "" && strings.TrimSpace(rec.SafeSummary) != "", nil
	}
	activityFn := func(activity string) bool {
		return activity != "dnd" && activity != "busy"
	}
	for _, state := range []string{behavior.RecStateHeld, behavior.RecStateEligible} {
		recs, err := store.ListRecommendations(ctx, scopeID, state)
		if err != nil {
			continue
		}
		for _, rec := range recs {
			_, _ = store.EvaluateRecommendation(ctx, scopeID, rec.RecommendationID, "idle", "v1", worthFn, activityFn, now)
		}
	}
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
	mux.HandleFunc("/api/v1/proactive/recommendations", s.handleProactiveRecommendations)
	mux.HandleFunc("/api/v1/proactive/recommendations/claim", s.handleProactiveRecommendationClaim)
	mux.HandleFunc("/api/v1/proactive/recommendations/ack", s.handleProactiveRecommendationAck)
	mux.HandleFunc("/api/v1/proactive/recommendations/reconcile", s.handleProactiveRecommendationReconcile)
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
		s.sendError(w, "proactive behavior store is unavailable", http.StatusServiceUnavailable, "")
		return
	}
	scopeID := s.effectiveScopeID(r.URL.Query().Get("scope_id"))
	state := strings.TrimSpace(r.URL.Query().Get("state"))
	deviceID := strings.TrimSpace(r.URL.Query().Get("device_id"))

	recs, err := s.behaviorStore.ListRecommendations(r.Context(), scopeID, state)
	if err != nil {
		s.sendError(w, "list recommendations failed", http.StatusInternalServerError, err.Error())
		return
	}
	claims, err := s.behaviorStore.ListDeviceClaims(r.Context(), scopeID, deviceID)
	if err != nil {
		s.sendError(w, "list recommendation claims failed", http.StatusInternalServerError, err.Error())
		return
	}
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

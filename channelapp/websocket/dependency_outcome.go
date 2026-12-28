package websocket

import "strings"

// failedPrerequisite is recorded on the owning session runner. Its ID remains
// unambiguous when a later request retries the same instruction.
type failedPrerequisite struct {
	text      string
	cancelled bool
}

// Recovery payloads require explicit resume. Background handoff bodies are
// results, not user instructions. Keep cancellation by ID for both.
func (run *queuedRun) dependencyText() string {
	if run.held || run.awaitResume || run.child {
		return ""
	}
	return strings.TrimSpace(run.data.Message)
}

func (r *sessionRunner) rememberFailure(run *queuedRun, cancelled bool) {
	if r.failures == nil {
		r.failures = make(map[string]failedPrerequisite)
	}
	if _, exists := r.failures[run.id]; !exists {
		r.failureOrder = append(r.failureOrder, run.id)
	}
	r.failures[run.id] = failedPrerequisite{text: run.dependencyText(), cancelled: cancelled}
}

func (r *sessionRunner) completed(run *queuedRun) {
	// A successful resubmission supersedes a textual reference only. An
	// explicit reference to the old cancelled ID must still be rejected.
	text := run.dependencyText()
	for id, failure := range r.failures {
		if text != "" && failure.text == text {
			failure.text = ""
			r.failures[id] = failure
		}
	}
}

// Dependencies returned by the planner are bound to the runs in its input
// snapshot. A reply can race a cancellation, another chat or a completion.
// Never use an unrelated completion as evidence of success.
func (r *sessionRunner) resolveDependencies(run *queuedRun) (waiting bool, code string) {
	if run.persistErr != nil {
		return false, ""
	}
	for _, dep := range run.dependsOn {
		if dep == "" {
			return false, "DEPENDENCY_FAILED"
		}
		if r.cancelledRuns[dep] {
			return false, "DEPENDENCY_CANCELLED"
		}
		if failure, ok := r.failures[dep]; ok {
			if failure.cancelled {
				return false, "DEPENDENCY_CANCELLED"
			}
			return false, "DEPENDENCY_FAILED"
		}
		if r.activeRuns[dep] != nil || (r.active != nil && r.active.id == dep) {
			waiting = true
			continue
		}
		for _, q := range r.queue {
			if q == run {
				break
			}
			if q != nil && q.id == dep {
				waiting = true
				break
			}
		}
	}
	return waiting, ""
}

// Retire failed dependents in FIFO order, so an already planned chain can
// settle in one pass. No provider slot is needed to publish a failure.
func (r *sessionRunner) retireDependencies() []*queuedRun {
	var failed []*queuedRun
	kept := r.queue[:0]
	for _, run := range r.queue {
		if run != nil && run.planned && run.waiting && !run.held && !run.awaitResume && !run.planning {
			waiting, code := r.resolveDependencies(run)
			run.waiting = waiting
			if code != "" {
				run.dependencyError = code
				r.rememberFailure(run, false)
				if r.retiring == nil {
					r.retiring = make(map[string]*queuedRun)
				}
				r.retiring[run.id] = run
				failed = append(failed, run)
				continue
			}
		}
		kept = append(kept, run)
	}
	clear(r.queue[len(kept):])
	r.queue = kept
	return failed
}

// Serialize with retry-settlement so a concurrent duplicate request cannot
// synthesize a generic RUN_FAILED between the state and the specific error.
func (h *AgentHandler) finishDependency(sessionID string, run *queuedRun) {
	unlock := h.lockRunReplay(sessionID, run.id)
	if err := h.store.UpdateRun(sessionID, run.id, func(record *persistedRun) { record.State = "error" }); err != nil {
		h.failPersistence(run.client, sessionID, run.id, run.parentID, err)
	} else {
		message := "前置请求执行失败，无法继续。请重新提交前置请求或补充所需文件。"
		if run.dependencyError == "DEPENDENCY_CANCELLED" {
			message = "前置请求已取消，无法继续。请重新提交前置请求或补充所需文件。"
		}
		failure, _ := NewMessage(TypeError, sessionID, ErrorData{Code: run.dependencyError, Message: message})
		failure.ParentID = run.parentID
		h.emit(run.client, sessionID, run.id, failure)
		status, _ := NewMessage(TypeStatus, sessionID, StatusData{State: "error", Message: message})
		status.ParentID = run.parentID
		h.emit(run.client, sessionID, run.id, status)
	}
	unlock()
	h.settleChartApply(run.id, "error")
	h.mu.Lock()
	if runner := h.runners[sessionID]; runner != nil && runner.retiring[run.id] == run {
		delete(runner.retiring, run.id)
		h.finishIdleRunnerLocked(sessionID, runner)
	}
	h.mu.Unlock()
}

func (h *AgentHandler) finishIdleRunnerLocked(sessionID string, r *sessionRunner) {
	if runnerHasActive(r) || len(r.retiring) > 0 || len(r.queue) > 0 {
		return
	}
	// Bound the prompt history between turns. Do not forget an outcome
	// while an accepted plan may still refer to it.
	const keepFailures = 32
	if trim := len(r.failureOrder) - keepFailures; trim > 0 {
		for _, id := range r.failureOrder[:trim] {
			delete(r.failures, id)
		}
		r.failureOrder = append([]string(nil), r.failureOrder[trim:]...)
	}
	if r.planCancel != nil {
		r.planCancel()
		r.planCancel = nil
		r.planCtx = nil
	}
	if !h.sessionExists(sessionID) {
		delete(h.historyMus, sessionID)
		delete(h.runners, sessionID)
	}
	if done := h.done[sessionID]; done != nil {
		close(done)
		delete(h.done, sessionID)
	}
}

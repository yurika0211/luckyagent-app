package server

import (
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-app/appservice"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

// handleSessionToolTrace returns an annotated trace reconstructed
// from the session's persisted provider messages.
func (s *Server) handleSessionToolTrace(w http.ResponseWriter, r *http.Request, sess *session.Session) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}

	var templates map[string]string
	if s.agent != nil && s.agent.Config() != nil {
		templates = s.agent.Config().Get().ToolTrace.Templates
	}
	turn := r.URL.Query().Get("turn")
	if turn != "" && turn != "first" {
		s.sendError(w, "turn must be first or omitted", http.StatusBadRequest, "")
		return
	}
	messages, err := sess.GetMessagesWithError()
	if err != nil {
		s.sendError(w, "load session history failed", sessionStorageStatus(err), err.Error())
		return
	}
	if turn == "first" {
		// Legacy compaction can remove the original turn. Do not relabel a
		// follow-up as the delegated execution merely because it is now first.
		for _, message := range messages {
			if message.Role == "user" {
				break
			}
			if session.IsCompactBoundary(message) {
				s.sendError(w, "original execution turn is no longer available", http.StatusGone, "")
				return
			}
		}
		messages = firstSessionTurn(messages)
	}
	allRecords := sessionToolTraceRecords(messages, templates)
	successes := 0
	failures := 0
	pending := 0
	queued := 0
	for _, record := range allRecords {
		if record.Status == agent.ToolStatusSchemaQueued {
			queued++
		} else if record.Status == "pending" {
			pending++
		} else if record.Success {
			successes++
		} else {
			failures++
		}
	}
	rate := 0.0
	if finished := successes + failures; finished > 0 {
		rate = float64(successes) / float64(finished)
	}
	limit := boundedQueryInt(r, "limit", defaultToolTraceLimit, 1, maxToolTraceLimit)
	offset := boundedQueryInt(r, "offset", 0, 0, 1_000_000)
	start, end := tracePageBounds(len(allRecords), limit, offset)
	records := truncateTraceRecords(allRecords[start:end])

	s.sendJSON(w, http.StatusOK, map[string]any{
		"session_id":    sess.ID,
		"turn":          turn,
		"tools":         records,
		"total_calls":   len(allRecords),
		"successes":     successes,
		"failures":      failures,
		"pending_calls": pending,
		"queued_calls":  queued,
		"success_rate":  rate,
		"limit":         limit,
		"offset":        offset,
		"returned":      len(records),
		"has_more":      start > 0,
	})
}

// A delegated execution owns the first user turn of its execution session.
// Later follow-up conversations must not appear as work done by that task.
func firstSessionTurn(messages []provider.Message) []provider.Message {
	start := -1
	for i, message := range messages {
		if message.Role != "user" {
			continue
		}
		if start >= 0 {
			return messages[start:i]
		}
		start = i
	}
	if start < 0 {
		return nil
	}
	return messages[start:]
}

func tracePageBounds(total, limit, offset int) (int, int) {
	if total <= 0 || offset >= total {
		return total, total
	}
	end := total - offset
	start := end - limit
	if start < 0 {
		start = 0
	}
	return start, end
}

const (
	traceArgumentMaxChars   = 4096
	traceResultMaxChars     = 4096
	traceAnnotationMaxChars = 1024
	traceErrorMaxChars      = 1024
)

type sessionTraceRecord struct {
	tool.TraceRecord
	RunID string `json:"run_id,omitempty"`
}

func truncateTraceRecords(records []sessionTraceRecord) []sessionTraceRecord {
	result := make([]sessionTraceRecord, len(records))
	for i, record := range records {
		record.Arguments = truncateTraceText(record.Arguments, traceArgumentMaxChars)
		record.Result = truncateTraceText(record.Result, traceResultMaxChars)
		record.Annotation = truncateTraceText(record.Annotation, traceAnnotationMaxChars)
		record.Error = truncateTraceText(record.Error, traceErrorMaxChars)
		result[i] = record
	}
	return result
}

func truncateTraceText(text string, maxChars int) string {
	if maxChars <= 0 || utf8.RuneCountInString(text) <= maxChars {
		return text
	}
	marker := "\n...[truncated]"
	keep := maxChars - utf8.RuneCountInString(marker)
	if keep < 0 {
		keep = 0
	}
	return string([]rune(text)[:keep]) + marker
}

func sessionToolTraceRecords(messages []provider.Message, templateSets ...map[string]string) []sessionTraceRecord {
	records := make([]sessionTraceRecord, 0)
	var templates map[string]string
	if len(templateSets) > 0 {
		templates = templateSets[0]
	}
	// A call ID identifies an attempt only within its run. Older messages
	// may lack both IDs; limit their name-based matching to the current turn.
	type key struct{ run, id string }
	pending := make(map[key]int)
	legacy := make(map[string][]int)
	for _, message := range messages {
		if message.Role == "user" {
			for _, calls := range legacy {
				for _, idx := range calls {
					delete(pending, key{id: records[idx].ID})
				}
			}
			clear(legacy)
		}
		if message.Role == "assistant" {
			for _, call := range message.ToolCalls {
				record := tool.NewTraceRecordWithTemplates(call.Name, call.Arguments, "", 0, templates)
				record.ID, record.Status, record.Success = call.ID, "pending", false
				records = append(records, sessionTraceRecord{TraceRecord: record, RunID: message.RunID})
				index := len(records) - 1
				if call.ID != "" {
					pending[key{message.RunID, call.ID}] = index
				}
				if message.RunID == "" {
					legacy[record.Name] = append(legacy[record.Name], index)
				}
			}
			continue
		}
		if message.Role != "tool" {
			continue
		}

		id, name, args := message.ToolCallID, strings.TrimSpace(message.Name), ""
		index, found := pending[key{message.RunID, id}]
		if !found && message.RunID == "" && id == "" {
			for _, candidate := range legacy[name] {
				if records[candidate].Status == "pending" {
					index, found = candidate, true
					break
				}
			}
		}
		if found {
			call := records[index]
			id, name, args = call.ID, call.Name, call.Arguments
			delete(pending, key{message.RunID, id})
		}
		duration := time.Duration(message.DurationMS) * time.Millisecond
		record := tool.NewTraceRecordWithTemplates(name, args, message.Content, duration, templates)
		record.ID = id
		if message.Status == agent.ToolStatusSchemaQueued {
			// Never infer this from content, tool templates or error prefixes.
			record.Status = message.Status
			record.Success = false
			record.Error = ""
			record.Annotation = appservice.ToolSchemaQueuedDisplay
		} else if message.Status != "" {
			record.Status = message.Status
			record.Success = record.Success && appservice.ToolResultSucceeded(message.Status, message.Content)
		}
		entry := sessionTraceRecord{TraceRecord: record, RunID: message.RunID}
		if found {
			records[index] = entry
		} else {
			records = append(records, entry)
		}
	}
	return records
}

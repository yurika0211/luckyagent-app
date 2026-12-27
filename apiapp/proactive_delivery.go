package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

const (
	grantOutOfAppNotify = "out_of_app_notify"
	grantOutOfAppIM     = "out_of_app_im"
	defaultDailyAttnCap = 3
)

// ProactiveDeliveryLogEntry records one out-of-app notification delivery
// attempt, distinguishing daemon acceptance (with notification_id) from failure.
type ProactiveDeliveryLogEntry struct {
	RecommendationID string `json:"recommendation_id"`
	Channel          string `json:"channel"`
	DeviceID         string `json:"device_id"`
	NotificationID   uint64 `json:"notification_id,omitempty"`
	Status           string `json:"status"` // accepted_by_daemon | failed
	Error            string `json:"error,omitempty"`
	DeliveredAt      string `json:"delivered_at"`
}

// ProactiveOutOfAppChannel delivers an eligible, globally claimed recommendation
// outside the LuckyAgent chat window (e.g. Linux desktop notification or IM).
type ProactiveOutOfAppChannel interface {
	Name() string
	DeviceID() string
	Authorized(ctx context.Context, store *behavior.Store, scopeID string) bool
	Deliver(ctx context.Context, rec behavior.Recommendation) error
}

// RegisterOutOfAppChannel adds an authorized out-of-app delivery channel.
func (s *Server) RegisterOutOfAppChannel(ch ProactiveOutOfAppChannel) {
	if s == nil || ch == nil {
		return
	}
	s.outOfAppMu.Lock()
	defer s.outOfAppMu.Unlock()
	s.outOfAppChannels = append(s.outOfAppChannels, ch)
}

func (s *Server) outOfAppChannelList() []ProactiveOutOfAppChannel {
	if s == nil {
		return nil
	}
	s.outOfAppMu.RLock()
	channels := append([]ProactiveOutOfAppChannel(nil), s.outOfAppChannels...)
	s.outOfAppMu.RUnlock()
	if len(channels) == 0 {
		if winhost.IsWSL() {
			homeDir := ""
			var notifier behavior.WindowsNotifier
			if s.agent != nil && s.agent.Config() != nil {
				homeDir = s.agent.Config().HomeDir()
			}
			if s.behaviorController != nil {
				notifier = s.behaviorController.WindowsNotifier()
			}
			channels = append(channels, &WindowsDesktopNotifier{
				Notifier: notifier,
				HomeDir:  homeDir,
			})
		} else {
			channels = append(channels, &LinuxDesktopNotifier{})
		}
	}
	return channels
}

// ErrNotificationNotSubmitted is only for adapters which can prove that
// no send was attempted. Ordinary transport errors are ambiguous.
var ErrNotificationNotSubmitted = errors.New("notification not submitted")

// LinuxDesktopNotifier delivers OS notifications via notify-send on Linux
// desktop sessions when out_of_app_notify is explicitly authorized.
type LinuxDesktopNotifier struct {
	NotifyFunc         func(ctx context.Context, title, body string) error
	LastNotificationID uint64
}

func (n *LinuxDesktopNotifier) Name() string     { return "linux_desktop_notify" }
func (n *LinuxDesktopNotifier) DeviceID() string { return "desktop-os-notify" }

func (n *LinuxDesktopNotifier) Authorized(ctx context.Context, store *behavior.Store, scopeID string) bool {
	if store == nil {
		return false
	}
	gen, auth, paused, err := store.DeviceGrantState(ctx, scopeID, grantOutOfAppNotify, "desktop")
	if err != nil || !auth || paused || gen == 0 {
		return false
	}
	if n.NotifyFunc != nil {
		return true
	}
	return strings.TrimSpace(os.Getenv("DISPLAY")) != "" || strings.TrimSpace(os.Getenv("DBUS_SESSION_BUS_ADDRESS")) != ""
}

func (n *LinuxDesktopNotifier) Deliver(ctx context.Context, rec behavior.Recommendation) error {
	if n.NotifyFunc != nil {
		return n.NotifyFunc(ctx, rec.SafeTitle, rec.SafeSummary)
	}
	notifyCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(notifyCtx, "notify-send", "--print-id", "--app-name=LuckyAgent", rec.SafeTitle, rec.SafeSummary)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if cmd.Process == nil {
			return fmt.Errorf("%w: %w", ErrNotificationNotSubmitted, err)
		}
		return fmt.Errorf("notify-send failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	id, parseErr := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	if parseErr != nil || id == 0 {
		return fmt.Errorf("notify-send did not return a valid notification id: %q", strings.TrimSpace(string(out)))
	}
	n.LastNotificationID = id
	return nil
}

// WindowsDesktopNotifier delivers native Windows desktop notifications from a
// WSL Runtime using the host lh-capture.exe session when out_of_app_notify is authorized.
type WindowsDesktopNotifier struct {
	Notifier           behavior.WindowsNotifier
	HomeDir            string
	NotifyFunc         func(ctx context.Context, title, body, appName string) (uint64, error)
	LastNotificationID uint64
}

func (n *WindowsDesktopNotifier) Name() string     { return "windows_desktop_notify" }
func (n *WindowsDesktopNotifier) DeviceID() string { return "desktop-win-notify" }

func (n *WindowsDesktopNotifier) Authorized(ctx context.Context, store *behavior.Store, scopeID string) bool {
	if store == nil {
		return false
	}
	gen, auth, paused, err := store.DeviceGrantState(ctx, scopeID, grantOutOfAppNotify, "desktop")
	if err != nil || !auth || paused || gen == 0 {
		return false
	}
	if n.NotifyFunc != nil || n.Notifier != nil {
		return true
	}
	if !winhost.IsWSL() {
		return false
	}
	_, findErr := winhost.FindCaptureExe(n.HomeDir)
	return findErr == nil
}

func (n *WindowsDesktopNotifier) Deliver(ctx context.Context, rec behavior.Recommendation) error {
	var (
		id  uint64
		err error
	)
	if n.NotifyFunc != nil {
		id, err = n.NotifyFunc(ctx, rec.SafeTitle, rec.SafeSummary, "LuckyAgent")
	} else if n.Notifier != nil {
		id, err = n.Notifier.Notify(ctx, rec.SafeTitle, rec.SafeSummary, "LuckyAgent")
	} else {
		p := behavior.NewWindowsHostFocusProvider(n.HomeDir)
		defer p.Close()
		id, err = p.Notify(ctx, rec.SafeTitle, rec.SafeSummary, "LuckyAgent")
	}
	if err != nil {
		return err
	}
	if id == 0 {
		return fmt.Errorf("windows desktop notify did not return a valid notification id")
	}
	n.LastNotificationID = id
	return nil
}

// IMOutOfAppChannel delivers eligible recommendations to an authorized IM chat.
type IMOutOfAppChannel struct {
	ChannelName string
	ChatID      string
	SendFunc    func(ctx context.Context, chatID, message string) error
}

func (c *IMOutOfAppChannel) Name() string {
	if strings.TrimSpace(c.ChannelName) == "" {
		return "im_channel"
	}
	return c.ChannelName
}

func (c *IMOutOfAppChannel) DeviceID() string {
	return "im:" + c.Name() + ":" + strings.TrimSpace(c.ChatID)
}

func (c *IMOutOfAppChannel) Authorized(ctx context.Context, store *behavior.Store, scopeID string) bool {
	if store == nil || c.SendFunc == nil || strings.TrimSpace(c.ChatID) == "" {
		return false
	}
	gen, auth, paused, err := store.DeviceGrantState(ctx, scopeID, grantOutOfAppIM, strings.TrimSpace(c.ChatID))
	return err == nil && auth && !paused && gen > 0
}

func (c *IMOutOfAppChannel) Deliver(ctx context.Context, rec behavior.Recommendation) error {
	msg := fmt.Sprintf("【%s】\n%s", rec.SafeTitle, rec.SafeSummary)
	return c.SendFunc(ctx, strings.TrimSpace(c.ChatID), msg)
}

// deliverEligibleOutOfApp claims Eligible recommendations through the single
// global Claim + AttentionReservation + ACK pipeline and delivers them to the
// first authorized out-of-app channel.
func (s *Server) deliverEligibleOutOfApp(ctx context.Context, store *behavior.Store, scopeID string, now time.Time) {
	if s == nil || store == nil {
		return
	}
	channels := s.outOfAppChannelList()
	var active []ProactiveOutOfAppChannel
	for _, ch := range channels {
		if ch != nil && ch.Authorized(ctx, store, scopeID) {
			active = append(active, ch)
		}
	}
	if len(active) == 0 {
		return
	}
	eligible, err := store.ListRecommendations(ctx, scopeID, behavior.RecStateEligible)
	if err != nil || len(eligible) == 0 {
		return
	}
	for _, rec := range eligible {
		for _, ch := range active {
			claim, claimed, err := store.ClaimRecommendation(ctx, scopeID, rec.RecommendationID, ch.DeviceID(), defaultDailyAttnCap, now)
			if err != nil || !claimed || claim.RecommendationID == "" {
				continue
			}
			// The grant may change while this batch is being delivered.
			var delErr error
			if ctx.Err() != nil || !ch.Authorized(ctx, store, scopeID) {
				delErr = ErrNotificationNotSubmitted
			} else {
				delErr = ch.Deliver(ctx, rec)
			}
			entry := ProactiveDeliveryLogEntry{
				RecommendationID: rec.RecommendationID,
				Channel:          ch.Name(),
				DeviceID:         ch.DeviceID(),
				DeliveredAt:      now.UTC().Format(time.RFC3339Nano),
			}
			// Once submitted, request cancellation must not lose the ACK.
			settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			var settleErr error
			if delErr == nil {
				switch notifier := ch.(type) {
				case *LinuxDesktopNotifier:
					entry.NotificationID = notifier.LastNotificationID
				case *WindowsDesktopNotifier:
					entry.NotificationID = notifier.LastNotificationID
				}
				entry.Status = "accepted_by_daemon"
				_, settleErr = store.AckDelivery(settle, scopeID, rec.RecommendationID, claim.DeviceID, claim.ClaimToken, now)
			} else {
				entry.Status = "failed"
				entry.Error = delErr.Error()
				if errors.Is(delErr, ErrNotificationNotSubmitted) {
					settleErr = store.ReconcileUnknownDelivery(settle, scopeID, rec.RecommendationID, claim.DeviceID, claim.ClaimToken, behavior.ReconcileNeverSubmitted, now)
				} else {
					settleErr = store.MarkDeliveryUnknown(settle, scopeID, rec.RecommendationID, claim.DeviceID, claim.ClaimToken, now)
				}
			}
			cancel()
			if settleErr != nil {
				entry.Error = strings.TrimSpace(entry.Error + " delivery reconciliation pending")
			}
			s.appendDeliveryLog(entry)
			break
		}
	}
}

func (s *Server) appendDeliveryLog(entry ProactiveDeliveryLogEntry) {
	if s == nil {
		return
	}
	s.outOfAppMu.Lock()
	defer s.outOfAppMu.Unlock()
	s.outOfAppDeliveryLogs = append(s.outOfAppDeliveryLogs, entry)
	if len(s.outOfAppDeliveryLogs) > 200 {
		s.outOfAppDeliveryLogs = s.outOfAppDeliveryLogs[len(s.outOfAppDeliveryLogs)-200:]
	}
}

func (s *Server) handleProactiveDeliveryLog(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	s.outOfAppMu.RLock()
	logs := append([]ProactiveDeliveryLogEntry(nil), s.outOfAppDeliveryLogs...)
	s.outOfAppMu.RUnlock()
	s.sendJSON(w, http.StatusOK, map[string]any{"deliveries": logs})
}

func (s *Server) handleProactiveDeliveryGrant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	if s.behaviorStore == nil {
		s.sendError(w, "behavior store unavailable", http.StatusServiceUnavailable, "")
		return
	}
	var body struct {
		ScopeID  string `json:"scope_id"`
		Source   string `json:"source"`
		DeviceID string `json:"device_id"`
		Confirm  bool   `json:"confirm"`
		Revoke   bool   `json:"revoke"`
		Pause    bool   `json:"pause"`
		Resume   bool   `json:"resume"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		s.sendError(w, "invalid json", http.StatusBadRequest, err.Error())
		return
	}
	src := strings.TrimSpace(body.Source)
	if src == "" {
		src = grantOutOfAppNotify
	}
	if src != grantOutOfAppNotify && src != grantOutOfAppIM {
		s.sendError(w, "unsupported delivery grant source", http.StatusBadRequest, src)
		return
	}
	dev := strings.TrimSpace(body.DeviceID)
	if dev == "" && src == grantOutOfAppNotify {
		dev = "desktop"
	}
	scopeID := s.effectiveScopeID(body.ScopeID)
	now := time.Now().UTC()
	var (
		gen uint64
		ok  bool
		err error
	)
	switch {
	case body.Revoke:
		if !body.Confirm {
			s.sendJSON(w, http.StatusOK, map[string]any{"authorized": false, "reason": "confirm is required"})
			return
		}
		if _, err := s.behaviorCollector.RevokeDevice(r.Context(), scopeID, behavior.SourceKind(src), dev, now); err != nil {
			s.sendError(w, "revoke delivery grant failed", http.StatusInternalServerError, err.Error())
			return
		}
		gen, _, _, _ = s.behaviorStore.DeviceGrantState(r.Context(), scopeID, src, dev)
		s.sendJSON(w, http.StatusOK, map[string]any{"source": src, "device_id": dev, "generation": gen, "authorized": false, "revoked": true})
	case body.Pause:
		gen, ok, err = s.behaviorStore.SetGrantPaused(r.Context(), scopeID, src, dev, true, now.Format(time.RFC3339Nano))
		if err != nil {
			s.sendError(w, "pause delivery grant failed", http.StatusInternalServerError, err.Error())
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{"source": src, "device_id": dev, "generation": gen, "authorized": false, "paused": ok})
	case body.Resume:
		gen, ok, err = s.behaviorStore.SetGrantPaused(r.Context(), scopeID, src, dev, false, now.Format(time.RFC3339Nano))
		if err != nil {
			s.sendError(w, "resume delivery grant failed", http.StatusInternalServerError, err.Error())
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{"source": src, "device_id": dev, "generation": gen, "authorized": ok, "paused": false})
	default:
		if !body.Confirm {
			s.sendJSON(w, http.StatusOK, map[string]any{"authorized": false, "reason": "confirm is required"})
			return
		}
		gen, err = s.behaviorCollector.AuthorizeDevice(r.Context(), scopeID, behavior.SourceKind(src), dev, now)
		if err != nil {
			s.sendError(w, "authorize delivery grant failed", http.StatusInternalServerError, err.Error())
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{"source": src, "device_id": dev, "generation": gen, "authorized": true, "paused": false})
	}
}

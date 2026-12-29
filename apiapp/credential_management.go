package server

import (
	"context"
	"net/http"
	"strings"

	"github.com/yurika0211/lucky-agent/agent"
	transport "github.com/yurika0211/luckyagent-api"
	"github.com/yurika0211/luckyagent-runtime/credentials"
)

// Authentication has already succeeded. A paired identity is valid only for
// the remaining lifetime of its pairing, even on a long-lived websocket.
func (s *Server) credentialContext(ctx context.Context, p transport.Principal) context.Context {
	if p.ID() == "" {
		return ctx
	}
	ctx = agent.WithCredentialPrincipal(ctx, p.ID())
	return agent.WithCredentialGuard(ctx, func() bool {
		if p.Configured() {
			for _, key := range s.config.APIKeys {
				if key != "" && transport.CredentialBucketKey(key) == p.ID() {
					return true
				}
			}
			return false
		}
		if s.pairing == nil {
			return false
		}
		s.pairing.mu.Lock()
		defer s.pairing.mu.Unlock()
		now := s.pairing.now()
		for _, item := range s.pairing.keys {
			if item.ExpiresAt.After(now) && transport.CredentialBucketKey(item.Key) == p.ID() {
				return true
			}
		}
		return false
	})
}

const bindingPrefix = "/api/v1/credential-bindings/"
const rulePath = "/api/v1/credential-rules"

func (s *Server) handleCredentialManagement(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	// No pairing, anonymous loopback, browser cross-origin or link credentials
	// for management. The local CLI is available without a configured API key.
	if !transport.AuthenticatedPrincipal(r.Context()).Configured() || r.Header.Get("Origin") != "" {
		s.sendError(w, "configured management key required", http.StatusForbidden, "")
		return
	}
	if s.agent == nil || s.agent.Config() == nil {
		s.sendError(w, "management unavailable", 503, "")
		return
	}
	ctx := r.Context()
	principal := transport.AuthenticatedPrincipal(ctx).ID()
	home := s.agent.Config().HomeDir()
	store, err := credentials.NewStore(home)
	if err != nil {
		s.sendError(w, "management unavailable", 503, "")
		return
	}
	defer store.Close()
	reject := func() { s.sendError(w, "credential operation not permitted", 409, "") }
	if r.URL.Path == rulePath {
		switch r.Method {
		case http.MethodGet:
			rules, err := store.RulesFor(ctx, principal)
			if err != nil {
				reject()
				return
			}
			s.sendJSON(w, 200, map[string]any{"rules": rules})
		case http.MethodDelete:
			var req struct {
				ID string `json:"id"`
			}
			if err := transport.DecodeJSON(w, r, &req, 4096); err != nil {
				transport.SendRequestError(w, err)
				return
			}
			if store.RevokeRuleFor(ctx, req.ID, principal) != nil {
				reject()
				return
			}
			s.sendJSON(w, 200, map[string]bool{"revoked": true})
		default:
			s.sendError(w, "method not allowed", 405, "")
		}
		return
	}
	name := strings.TrimPrefix(r.URL.Path, bindingPrefix)
	if !managedPluginName.MatchString(name) {
		s.sendError(w, "invalid plugin name", 400, "")
		return
	}
	if r.Method == http.MethodDelete {
		if store.UnbindPluginFor(ctx, name, principal) != nil {
			reject()
			return
		}
		s.sendJSON(w, 200, map[string]bool{"bound": false})
		return
	}
	g, err := agent.ResolvePluginGrant(home, name)
	g = g.ForPrincipal(principal)
	if err != nil {
		reject()
		return
	}
	switch r.Method {
	case http.MethodGet:
		state, err := store.PluginBindingState(ctx, g)
		if err != nil {
			reject()
			return
		}
		kind := "managed_http"
		if g.IsNetEaseMail() {
			kind = credentials.NetEaseMailKind
		}
		s.sendJSON(w, 200, map[string]any{"requirement": g, "kind": kind, "state": state, "bound": store.PluginBound(ctx, g)})
	case http.MethodPost:
		var req struct {
			ID      string `json:"credential_id"`
			Digest  string `json:"digest"`
			Scope   string `json:"scope"`
			Confirm bool   `json:"confirm"`
		}
		if err := transport.DecodeJSON(w, r, &req, 4096); err != nil {
			transport.SendRequestError(w, err)
			return
		}
		if !req.Confirm || req.Digest != g.Digest || req.Scope != g.Scope || store.BindPlugin(ctx, g, req.ID) != nil {
			reject()
			return
		}
		s.sendJSON(w, 200, map[string]bool{"bound": true})
	default:
		s.sendError(w, "method not allowed", 405, "")
	}
}

package server

import (
	"net/http"
	"path"
	"strings"

	transport "github.com/yurika0211/luckyagent-api"
	"github.com/yurika0211/luckyagent-runtime/telemetry"
)

type ServerConfig = transport.Config
type ErrorResponse = transport.ErrorResponse
type rateLimiter = transport.Limiter

var DefaultServerConfig = transport.DefaultConfig
var newRateLimiter = transport.NewLimiter
var requestRemoteIP = transport.RemoteIP
var publicServerURL = transport.PublicServerURL

func (s *Server) transportPolicy() *transport.Middleware {
	return transport.NewMiddleware(s.config, s.rateLimiter, s.pairingKeyValid, s.countHTTPPanic)
}

func (s *Server) countHTTPPanic() {
	s.statsMu.Lock()
	s.stats.ErrorReqs++
	s.statsMu.Unlock()
}

func (s *Server) protectedHTTPHandler(mux http.Handler) http.Handler {
	standard := s.transportPolicy().Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := s.credentialContext(r.Context(), transport.AuthenticatedPrincipal(r.Context()))
		mux.ServeHTTP(w, r.WithContext(ctx))
	}))
	// This independent policy can only dispatch to the link handler. A link
	// credential must never authenticate requests to the application mux.
	cfg := s.config
	cfg.APIKeys = nil
	links := transport.NewMiddleware(cfg, s.rateLimiter, s.knownDeliverableToken, s.countHTTPPanic)
	download := links.Protect(http.HandlerFunc(s.handleDeliverableLinkByToken))
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token := r.PathValue("deliverableLink"); r.Method == http.MethodGet && validDeliverableToken(token) {
			r.Header.Set("X-API-Key", token)
			download.ServeHTTP(w, r)
			return
		}
		standard.ServeHTTP(w, r)
	})
	if s.config.EnableCORS {
		handler = s.corsMiddleware(handler)
	}
	if s.telemetryOn {
		handler = telemetry.HTTPMiddleware(handler)
	}
	return redactDeliverablePath(s.observeRecommendationList(s.loggingMiddleware(handler)))
}

// Keep credentials out of access logs, rejection logs and telemetry spans,
// including DELETE by token and malformed requests.
func redactDeliverablePath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.URL.Path
		clean := path.Clean(raw)
		value, direct := strings.CutPrefix(raw, deliverableLinkPrefix)
		if direct || strings.HasPrefix(clean, deliverableLinkPrefix) ||
			(raw != clean && clean == strings.TrimSuffix(deliverableLinkPrefix, "/")) {
			r = r.Clone(r.Context())
			// Do not let ServeMux redirect a malformed path to a working URL
			// or use its normalized token to revoke a link.
			if direct && raw == clean && r.URL.RawPath == "" {
				r.SetPathValue("deliverableLink", value)
			}
			r.URL.Path = deliverableLinkPrefix + "redacted"
			r.URL.RawPath = ""
			r.RequestURI = r.URL.RequestURI()
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return s.transportPolicy().CORS(next)
}
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return s.transportPolicy().Authenticate(next)
}
func (s *Server) rateLimitMiddleware(next http.Handler) http.Handler {
	return s.transportPolicy().RateLimit(next)
}
func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return s.transportPolicy().Log(next)
}
func (s *Server) recoveryMiddleware(next http.Handler) http.Handler {
	return s.transportPolicy().Recover(next)
}

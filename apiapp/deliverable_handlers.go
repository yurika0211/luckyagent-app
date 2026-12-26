package server

import (
	"archive/zip"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	transport "github.com/yurika0211/luckyagent-api"
	toolkit "github.com/yurika0211/luckyagent-tools"
)

const (
	deliverableLinksFileName    = "deliverable_links.json"
	deliverableLinkPrefix       = "/api/v1/deliverables/links/"
	defaultDeliverableLinkTTL   = 900
	minDeliverableLinkTTL       = 60
	maxDeliverableLinkTTL       = 604800
	deliverableTokenBytes       = 32
	maxDeliverableBundleFiles   = 50
	maxDeliverableBundleBytes   = 64 << 20
	defaultDeliverableListLimit = 200
)

var errLinkAlreadyCreated = errors.New("link request already completed, check the deliverables list")

type deliverableLinkRecord struct {
	ID              string    `json:"id"`
	TokenHash       string    `json:"token_hash"`
	IdempotencyKey  string    `json:"idempotency_key,omitempty"`
	DeliverableName string    `json:"deliverable_name"`
	ExpiresAt       time.Time `json:"expires_at"`
	Revoked         bool      `json:"revoked"`
	CreatedAt       time.Time `json:"created_at"`
}

type deliverableLinkSummary struct {
	ID          string    `json:"id"`
	Deliverable string    `json:"deliverable"`
	ExpiresAt   time.Time `json:"expires_at"`
	Revoked     bool      `json:"revoked"`
}

type deliverableLinksFile struct {
	Version int                     `json:"version"`
	Links   []deliverableLinkRecord `json:"links"`
}

type deliverableLinkStore struct {
	mu    sync.RWMutex
	path  string
	links []deliverableLinkRecord
	now   func() time.Time
}

func openDeliverableLinkStore(homeDir string) (*deliverableLinkStore, error) {
	homeDir = strings.TrimSpace(homeDir)
	if homeDir == "" {
		return nil, errors.New("luckyagent home is empty")
	}
	storePath := filepath.Join(homeDir, deliverableLinksFileName)
	store := &deliverableLinkStore{
		path: storePath,
		now:  func() time.Time { return time.Now().UTC() },
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *deliverableLinkStore) load() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.links = nil
			return nil
		}
		return fmt.Errorf("read deliverable links: %w", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		s.links = nil
		return nil
	}
	var file deliverableLinksFile
	if err := json.Unmarshal(data, &file); err != nil {
		return fmt.Errorf("parse deliverable links: %w", err)
	}
	s.links = append([]deliverableLinkRecord(nil), file.Links...)
	return nil
}

func (s *deliverableLinkStore) saveLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create deliverable links dir: %w", err)
	}
	payload := deliverableLinksFile{
		Version: 1,
		Links:   s.links,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("encode deliverable links: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".deliverable_links.*.tmp")
	if err != nil {
		return fmt.Errorf("create temp deliverable links: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp deliverable links: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write temp deliverable links: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp deliverable links: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp deliverable links: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("replace deliverable links: %w", err)
	}
	cleanup = false
	return nil
}

func (s *deliverableLinkStore) create(deliverable string, ttlSeconds int, key string) (deliverableLinkRecord, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A committed request remains consumed after expiry, revocation or
	// deletion of the original file. Never persist a replayable token.
	if key != "" {
		for _, existing := range s.links {
			if existing.IdempotencyKey == key {
				return deliverableLinkRecord{}, "", errLinkAlreadyCreated
			}
		}
	}
	resolvedPath, _, err := toolkit.ResolveDeliverablePath(deliverable)
	if err != nil {
		return deliverableLinkRecord{}, "", err
	}
	tokenBytes := make([]byte, deliverableTokenBytes)
	if _, err := rand.Read(tokenBytes); err != nil {
		return deliverableLinkRecord{}, "", fmt.Errorf("generate token: %w", err)
	}
	idBytes := make([]byte, 8)
	if _, err := rand.Read(idBytes); err != nil {
		return deliverableLinkRecord{}, "", fmt.Errorf("generate link id: %w", err)
	}

	rawToken := base64.RawURLEncoding.EncodeToString(tokenBytes)
	now := s.now().UTC()
	rec := deliverableLinkRecord{
		ID:              "dl_" + hex.EncodeToString(idBytes),
		TokenHash:       hashDeliverableToken(rawToken),
		IdempotencyKey:  key,
		DeliverableName: filepath.Base(resolvedPath),
		ExpiresAt:       now.Add(time.Duration(ttlSeconds) * time.Second),
		Revoked:         false,
		CreatedAt:       now,
	}

	s.links = append(s.links, rec)
	if err := s.saveLocked(); err != nil {
		s.links = s.links[:len(s.links)-1]
		return deliverableLinkRecord{}, "", err
	}
	return rec, rawToken, nil
}

func (s *deliverableLinkStore) list() []deliverableLinkSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]deliverableLinkSummary, 0, len(s.links))
	for _, rec := range s.links {
		out = append(out, deliverableLinkSummary{
			ID:          rec.ID,
			Deliverable: rec.DeliverableName,
			ExpiresAt:   rec.ExpiresAt,
			Revoked:     rec.Revoked,
		})
	}
	return out
}

func (s *deliverableLinkStore) lookupByToken(rawToken string) (deliverableLinkRecord, bool) {
	targetHash := []byte(hashDeliverableToken(rawToken))
	s.mu.RLock()
	defer s.mu.RUnlock()
	var matched deliverableLinkRecord
	found := false
	for _, rec := range s.links {
		if len(rec.TokenHash) == len(targetHash) && subtle.ConstantTimeCompare([]byte(rec.TokenHash), targetHash) == 1 {
			matched = rec
			found = true
		}
	}
	return matched, found
}

func (s *deliverableLinkStore) revoke(tokenOrID string) (bool, error) {
	targetHash := []byte(hashDeliverableToken(tokenOrID))
	s.mu.Lock()
	defer s.mu.Unlock()

	idx := -1
	for i, rec := range s.links {
		if (len(rec.TokenHash) == len(targetHash) && subtle.ConstantTimeCompare([]byte(rec.TokenHash), targetHash) == 1) ||
			rec.ID == tokenOrID {
			idx = i
		}
	}
	if idx < 0 {
		return false, nil
	}
	prev := s.links[idx].Revoked
	s.links[idx].Revoked = true
	if err := s.saveLocked(); err != nil {
		s.links[idx].Revoked = prev
		return false, err
	}
	return true, nil
}

func hashDeliverableToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

type deliverableStageRequest struct {
	Path string `json:"path"`
	Name string `json:"name"`
}

type deliverableLinkRequest struct {
	Deliverable string `json:"deliverable"`
	TTLSeconds  int    `json:"ttl_seconds"`
}

type deliverableBundleRequest struct {
	Deliverables []string `json:"deliverables"`
	BundleName   string   `json:"bundle_name"`
}

func (s *Server) registerDeliverableRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/deliverables", s.handleDeliverables)
	mux.HandleFunc("/api/v1/deliverables/stage", s.handleDeliverableStage)
	mux.HandleFunc("/api/v1/deliverables/links", s.handleDeliverableLinks)
	mux.HandleFunc(deliverableLinkPrefix, s.handleDeliverableLinkByToken)
	mux.HandleFunc("/api/v1/deliverables/bundle", s.handleDeliverablesBundle)
}

func (s *Server) ensureDeliverableLinkStore() (*deliverableLinkStore, error) {
	s.mu.RLock()
	store := s.deliverableLinks
	s.mu.RUnlock()
	if store != nil {
		return store, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deliverableLinks != nil {
		return s.deliverableLinks, nil
	}
	homeDir := ""
	if s.agent != nil && s.agent.Config() != nil {
		homeDir = strings.TrimSpace(s.agent.Config().HomeDir())
	}
	if homeDir == "" {
		return nil, errors.New("deliverable link store unavailable")
	}
	opened, err := openDeliverableLinkStore(homeDir)
	if err != nil {
		return nil, err
	}
	s.deliverableLinks = opened
	return opened, nil
}

func (s *Server) handleDeliverables(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	deliverables, err := toolkit.ListDeliverables(defaultDeliverableListLimit)
	if err != nil {
		s.sendDeliverableError(w, err)
		return
	}
	if deliverables == nil {
		deliverables = []toolkit.DeliverableEntry{}
	}
	links := []deliverableLinkSummary{}
	if store, err := s.ensureDeliverableLinkStore(); err == nil && store != nil {
		links = store.list()
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"deliverables": deliverables,
		"links":        links,
	})
}

func (s *Server) handleDeliverableStage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	var req deliverableStageRequest
	if err := transport.DecodeJSON(w, r, &req, 64<<10); err != nil {
		transport.SendRequestError(w, err)
		return
	}
	if strings.TrimSpace(req.Path) == "" {
		s.sendError(w, "path is required", http.StatusBadRequest, "")
		return
	}
	entry, err := toolkit.StageDeliverable(req.Path, req.Name)
	if err != nil {
		s.sendDeliverableError(w, err)
		return
	}
	s.sendJSON(w, http.StatusCreated, map[string]any{
		"deliverable": entry,
	})
}

func (s *Server) handleDeliverableLinks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	store, err := s.ensureDeliverableLinkStore()
	if err != nil {
		s.sendError(w, err.Error(), http.StatusServiceUnavailable, "")
		return
	}
	var req deliverableLinkRequest
	if err := transport.DecodeJSON(w, r, &req, 64<<10); err != nil {
		transport.SendRequestError(w, err)
		return
	}
	deliverable := strings.TrimSpace(req.Deliverable)
	if deliverable == "" {
		s.sendError(w, "deliverable is required", http.StatusBadRequest, "")
		return
	}
	ttl := req.TTLSeconds
	if ttl == 0 {
		ttl = defaultDeliverableLinkTTL
	} else if ttl < minDeliverableLinkTTL || ttl > maxDeliverableLinkTTL {
		s.sendError(w, fmt.Sprintf("ttl_seconds must be between %d and %d", minDeliverableLinkTTL, maxDeliverableLinkTTL), http.StatusBadRequest, "")
		return
	}

	var key string
	if values := r.Header.Values("Idempotency-Key"); len(values) != 0 {
		id, err := uuid.Parse(values[0])
		if len(values) != 1 || len(values[0]) != 36 || err != nil {
			s.sendError(w, "Idempotency-Key must be a single UUID", http.StatusBadRequest, "")
			return
		}
		key = id.String()
	}

	rec, rawToken, err := store.create(deliverable, ttl, key)
	if errors.Is(err, errLinkAlreadyCreated) {
		s.sendError(w, err.Error(), http.StatusConflict, "GET /api/v1/deliverables")
		return
	}
	if err != nil {
		s.sendDeliverableError(w, err)
		return
	}
	s.sendJSON(w, http.StatusCreated, map[string]any{
		"id":         rec.ID,
		"token":      rawToken,
		"url":        deliverableLinkPrefix + rawToken,
		"expires_at": rec.ExpiresAt,
	})
}

func validDeliverableToken(token string) bool {
	if len(token) != base64.RawURLEncoding.EncodedLen(deliverableTokenBytes) {
		return false
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(token)
	return err == nil && len(decoded) == deliverableTokenBytes
}

func (s *Server) knownDeliverableToken(token string) bool {
	store, err := s.ensureDeliverableLinkStore()
	if err != nil {
		return false
	}
	_, ok := store.lookupByToken(token)
	return ok
}

func (s *Server) handleDeliverableLinkByToken(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("deliverableLink")
	if token == "" || strings.Contains(token, "/") || token == "." || token == ".." {
		s.sendError(w, "invalid deliverable link token", http.StatusBadRequest, "")
		return
	}

	store, err := s.ensureDeliverableLinkStore()
	if err != nil {
		s.sendError(w, err.Error(), http.StatusServiceUnavailable, "")
		return
	}

	switch r.Method {
	case http.MethodGet:
		rec, ok := store.lookupByToken(token)
		if !ok {
			s.sendError(w, "deliverable link not found", http.StatusNotFound, "")
			return
		}
		if rec.Revoked {
			s.sendError(w, "deliverable link has been revoked", http.StatusGone, "")
			return
		}
		if !rec.ExpiresAt.After(store.now().UTC()) {
			s.sendError(w, "deliverable link has expired", http.StatusGone, "")
			return
		}

		filePath, entry, err := toolkit.ResolveDeliverablePath(rec.DeliverableName)
		if err != nil {
			s.sendDeliverableError(w, err)
			return
		}
		// Resolution also accepts display names. Never follow a fallback
		// match to a different file after the original has been removed.
		if filepath.Base(filePath) != rec.DeliverableName {
			s.sendError(w, "deliverable not found", http.StatusNotFound, "")
			return
		}
		info, err := os.Lstat(filePath)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			s.sendError(w, "deliverable not found", http.StatusNotFound, "")
			return
		}

		downloadName := sanitizeAttachmentFilename(entry.FileName, filepath.Base(filePath))
		if entry.MimeType != "" {
			w.Header().Set("Content-Type", entry.MimeType)
		}
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", downloadName))
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		// Keep ServeFile on ResponseWriter.Write. The transport logger's
		// optional ReadFrom recurses if the underlying writer lacks ReadFrom.
		http.ServeFile(struct{ http.ResponseWriter }{w}, r, filePath)

	case http.MethodDelete:
		revoked, err := store.revoke(token)
		if err != nil {
			s.sendError(w, "revoke deliverable link failed", http.StatusInternalServerError, err.Error())
			return
		}
		if !revoked {
			s.sendError(w, "deliverable link not found", http.StatusNotFound, "")
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{
			"revoked": true,
		})

	default:
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
	}
}

func (s *Server) handleDeliverablesBundle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	var req deliverableBundleRequest
	if err := transport.DecodeJSON(w, r, &req, 64<<10); err != nil {
		transport.SendRequestError(w, err)
		return
	}
	if len(req.Deliverables) == 0 {
		s.sendError(w, "deliverables is required", http.StatusBadRequest, "")
		return
	}
	if len(req.Deliverables) > maxDeliverableBundleFiles {
		s.sendError(w, fmt.Sprintf("bundle exceeds maximum of %d files", maxDeliverableBundleFiles), http.StatusBadRequest, "")
		return
	}

	bundleName := sanitizeBundleFilename(req.BundleName)
	type resolvedBundleItem struct {
		path      string
		entryName string
		size      int64
	}
	items := make([]resolvedBundleItem, 0, len(req.Deliverables))
	usedNames := make(map[string]struct{}, len(req.Deliverables))
	var totalUncompressed int64

	for _, name := range req.Deliverables {
		filePath, entry, err := toolkit.ResolveDeliverablePath(name)
		if err != nil {
			s.sendDeliverableError(w, err)
			return
		}
		info, err := os.Lstat(filePath)
		if err != nil {
			s.sendDeliverableError(w, err)
			return
		}
		if info.Mode()&os.ModeSymlink != 0 {
			s.sendError(w, "access denied: symlink deliverable is not allowed", http.StatusForbidden, "")
			return
		}
		if !info.Mode().IsRegular() {
			s.sendError(w, "deliverable is not a regular file", http.StatusBadRequest, "")
			return
		}
		if info.Size() > maxDeliverableBundleBytes || totalUncompressed+info.Size() > maxDeliverableBundleBytes {
			s.sendError(w, fmt.Sprintf("bundle exceeds maximum uncompressed size (%d bytes)", maxDeliverableBundleBytes), http.StatusBadRequest, "")
			return
		}
		totalUncompressed += info.Size()

		baseName := sanitizeAttachmentFilename(entry.FileName, filepath.Base(filePath))
		zipName := uniqueZipEntryName(usedNames, baseName)
		items = append(items, resolvedBundleItem{
			path:      filePath,
			entryName: zipName,
			size:      info.Size(),
		})
	}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	var copiedTotal int64
	for _, item := range items {
		f, err := os.Open(item.path)
		if err != nil {
			_ = zw.Close()
			s.sendDeliverableError(w, err)
			return
		}
		fw, err := zw.Create(item.entryName)
		if err != nil {
			_ = f.Close()
			_ = zw.Close()
			s.sendError(w, "create zip entry failed", http.StatusInternalServerError, err.Error())
			return
		}
		remain := maxDeliverableBundleBytes - copiedTotal
		n, copyErr := io.Copy(fw, io.LimitReader(f, remain+1))
		_ = f.Close()
		if copyErr != nil {
			_ = zw.Close()
			s.sendError(w, "read deliverable failed", http.StatusInternalServerError, copyErr.Error())
			return
		}
		if n > remain {
			_ = zw.Close()
			s.sendError(w, fmt.Sprintf("bundle exceeds maximum uncompressed size (%d bytes)", maxDeliverableBundleBytes), http.StatusBadRequest, "")
			return
		}
		copiedTotal += n
	}
	if err := zw.Close(); err != nil {
		s.sendError(w, "finalize zip bundle failed", http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", bundleName))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

func (s *Server) sendDeliverableError(w http.ResponseWriter, err error) {
	msg := err.Error()
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "access denied"), strings.Contains(lower, "symlink"):
		s.sendError(w, msg, http.StatusForbidden, "")
	case strings.Contains(lower, "not_found"), errors.Is(err, os.ErrNotExist), strings.Contains(lower, "no such file"), strings.Contains(lower, "cannot find the file"):
		s.sendError(w, msg, http.StatusNotFound, "")
	case strings.Contains(lower, "invalid"),
		strings.Contains(lower, "required"),
		strings.Contains(lower, "is a directory"),
		strings.Contains(lower, "not a regular file"),
		strings.Contains(lower, "too large"):
		s.sendError(w, msg, http.StatusBadRequest, "")
	default:
		s.sendError(w, msg, http.StatusInternalServerError, "")
	}
}

func sanitizeAttachmentFilename(reported, fallback string) string {
	candidate := displayHistoryFileName(reported)
	if candidate == "" {
		candidate = displayHistoryFileName(fallback)
	}
	if candidate == "" {
		candidate = "download"
	}
	candidate = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, candidate)
	return candidate
}

func sanitizeBundleFilename(raw string) string {
	name := sanitizeAttachmentFilename(raw, "bundle.zip")
	if name == "download" {
		name = "bundle.zip"
	}
	if !strings.HasSuffix(strings.ToLower(name), ".zip") {
		name += ".zip"
	}
	return name
}

func uniqueZipEntryName(used map[string]struct{}, baseName string) string {
	key := strings.ToLower(baseName)
	if _, exists := used[key]; !exists {
		used[key] = struct{}{}
		return baseName
	}
	ext := filepath.Ext(baseName)
	stem := strings.TrimSuffix(baseName, ext)
	for i := 2; ; i++ {
		candidate := stem + "_" + strconv.Itoa(i) + ext
		candKey := strings.ToLower(candidate)
		if _, exists := used[candKey]; !exists {
			used[candKey] = struct{}{}
			return candidate
		}
	}
}

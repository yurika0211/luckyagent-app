package server

import (
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-app/appservice"
	"github.com/yurika0211/luckyagent-runtime/gateway"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
)

type artifactRoot struct {
	prefix string
	path   string
}

type sessionHistoryMessage struct {
	provider.Message
	Attachments []gateway.Attachment `json:"attachments,omitempty"`
}

// historyToolAttachmentPayload holds the structured file fields supported by
// history. A delivery tool can report a display name and URL separately from
// its local file path.
type historyToolAttachmentPayload struct {
	Paths      []string `json:"paths"`
	Path       string   `json:"path"`
	OutputPath string   `json:"output_path"`
	FilePath   string   `json:"file_path"`
	FileName   string   `json:"file_name"`
	FileURL    string   `json:"file_url"`
	MimeType   string   `json:"mime_type"`
	FileSize   int64    `json:"file_size"`
}

func (s *Server) historyMessages(messages []provider.Message) []sessionHistoryMessage {
	return s.historyMessagesWithOptions(messages, true, 0, nil)
}

// historyMessagesWithOptions builds API history payloads. When includeFull is
// false, each message body is capped at previewChars (runes).
func (s *Server) historyMessagesWithOptions(messages []provider.Message, includeFull bool, previewChars int, prefix []provider.Message) []sessionHistoryMessage {
	if previewChars <= 0 {
		previewChars = 4000
	}
	if len(prefix) != 0 {
		messages = append(prefix, messages...)
	}
	toolCallNames := make(map[string]string)
	result := make([]sessionHistoryMessage, 0, len(messages))
	for _, message := range messages {
		item := sessionHistoryMessage{
			Message:     message,
			Attachments: append([]gateway.Attachment(nil), message.Attachments...),
		}
		// Preserve opaque IDs owned by uploads and other channels. Only
		// project a stored filename for a confirmed local deliverable.
		for i := range item.Attachments {
			attachment := &item.Attachments[i]
			id := appservice.DeliverableFileID(s.artifactHome(), attachment.FilePath)
			if id != "" && (attachment.FileURL == "" || attachment.FileURL == s.artifactURLForPath(attachment.FilePath)) {
				attachment.FileID = id
			}
		}
		switch strings.ToLower(strings.TrimSpace(message.Role)) {
		case "user":
			clear(toolCallNames)
		case "tool":
			name := message.Name
			// Older results may carry the assistant's call ID without a tool name.
			if strings.TrimSpace(name) == "" {
				name = toolCallNames[message.ToolCallID]
			}
			item.Attachments = s.appendHistoryToolAttachments(item.Attachments, name, message.Content)
		case "assistant":
			for _, call := range message.ToolCalls {
				if call.ID != "" {
					toolCallNames[call.ID] = call.Name
				}
			}
			if len(message.ToolCalls) == 0 {
				content, attachments := s.attachmentsFromMediaDirectives(message.Content)
				item.Content = content
				for _, attachment := range attachments {
					item.Attachments = appendUniqueHistoryAttachments(item.Attachments, attachment)
				}
			}
		}
		for _, part := range message.ContentParts {
			if part.Image == nil {
				continue
			}
			if attachment, ok := s.attachmentForArtifact(part.Image.FilePath, gateway.AttachmentImage); ok {
				item.Attachments = appendUniqueHistoryAttachments(item.Attachments, attachment)
			}
		}
		if !includeFull {
			item.Content = truncateHistoryContent(item.Content, previewChars)
			item.ReasoningContent = truncateHistoryContent(item.ReasoningContent, previewChars/2)
		}
		result = append(result, item)
	}
	promoteToolAttachmentsToAssistant(result)
	return result[len(prefix):]
}

// Only the turn before the first visible user can depend on earlier pages.
// Its unnamed results need call names and its answer can own earlier deliveries.
func historyPageNeeds(messages []provider.Message) (map[string]struct{}, bool) {
	for i, message := range messages {
		if strings.EqualFold(strings.TrimSpace(message.Role), "user") {
			messages = messages[:i]
			break
		}
	}
	missing := make(map[string]struct{})
	var deliveries bool
	for i := len(messages) - 1; i >= 0; i-- {
		message := messages[i]
		switch strings.ToLower(strings.TrimSpace(message.Role)) {
		case "tool":
			if message.ToolCallID != "" && strings.TrimSpace(message.Name) == "" {
				missing[message.ToolCallID] = struct{}{}
			}
		case "assistant":
			if len(message.ToolCalls) == 0 && strings.TrimSpace(message.Content) != "" {
				deliveries = true
			}
			for _, call := range message.ToolCalls {
				delete(missing, call.ID)
			}
		}
	}
	return missing, deliveries
}

// historyPagePrefix recovers only the calls and tool results needed to project
// the leading turn. Reuse the normal attachment checks and promotion in order,
// then omit the prefix from the response. Never cache an interrupted lookup.
func (s *Server) historyPagePrefix(ctx context.Context, sess *session.Session, messages []provider.Message, offset, total int) ([]provider.Message, bool) {
	missing, deliveries := historyPageNeeds(messages)
	var prefix []provider.Message
scan:
	for olderOffset := offset + len(messages); olderOffset < total && (deliveries || len(missing) > 0); {
		if ctx.Err() != nil {
			return nil, false
		}
		older, olderTotal, _, err := sess.GetMessagesPage(defaultHistoryLimit, olderOffset)
		if err != nil || olderTotal != total || len(older) == 0 {
			// A changed total can shift offsets working back from the newest end.
			return nil, false
		}
		for i := len(older) - 1; i >= 0; i-- {
			message := older[i]
			switch strings.ToLower(strings.TrimSpace(message.Role)) {
			case "user":
				break scan
			case "assistant":
				if deliveries && len(message.ToolCalls) == 0 {
					// A preceding answer already claimed all deliveries before it.
					content, _ := s.attachmentsFromMediaDirectives(message.Content)
					deliveries = strings.TrimSpace(content) == ""
				}
				for _, call := range message.ToolCalls {
					if _, wanted := missing[call.ID]; wanted {
						prefix = append(prefix, provider.Message{Role: "assistant", ToolCalls: []provider.ToolCall{{ID: call.ID, Name: call.Name}}})
						delete(missing, call.ID)
					}
				}
			case "tool":
				if !deliveries {
					continue
				}
				name := strings.ToLower(strings.TrimSpace(message.Name))
				if name == "" && message.ToolCallID != "" {
					missing[message.ToolCallID] = struct{}{}
				} else if historyDeliveryType(name) == "" && len(message.Attachments) == 0 && len(message.ContentParts) == 0 {
					continue
				}
				prefix = append(prefix, message)
			}
			if !deliveries && len(missing) == 0 {
				break scan
			}
		}
		olderOffset += len(older)
	}
	slices.Reverse(prefix)
	return prefix, true
}

func historyDeliveryType(name string) gateway.AttachmentType {
	switch name {
	case "file_send":
		return gateway.AttachmentDocument
	case "image", "image_generate":
		return gateway.AttachmentImage
	case "text_to_speech":
		return gateway.AttachmentAudio
	default:
		return ""
	}
}

func (s *Server) appendHistoryToolAttachments(attachments []gateway.Attachment, name, raw string) []gateway.Attachment {
	name = strings.ToLower(strings.TrimSpace(name))
	fallbackType := historyDeliveryType(name)
	if fallbackType == "" {
		return attachments
	}

	var payload historyToolAttachmentPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return attachments
	}
	if name == "image" {
		// The unified image tool reports generated files in paths.
		payload = historyToolAttachmentPayload{Paths: payload.Paths}
	}
	paths := append(payload.Paths, payload.Path, payload.OutputPath, payload.FilePath)
	resolvedFromPath := false
	for _, path := range paths {
		attachment, ok := s.attachmentForArtifact(path, fallbackType)
		if !ok {
			continue
		}
		if path == payload.FilePath {
			attachment = withHistoryDisplayName(attachment, payload.FileName)
		}
		resolvedFromPath = true
		attachments = appendUniqueHistoryAttachments(attachments, attachment)
	}
	if !resolvedFromPath {
		if attachment, ok := historyAttachmentFromURL(payload, fallbackType); ok {
			attachments = appendUniqueHistoryAttachments(attachments, attachment)
		}
	}
	return attachments
}

// promoteToolAttachmentsToAssistant copies attachments reported by a tool onto
// the assistant answer that closes the same turn.
//
// A live turn already puts these on stream_end, but the persisted assistant row
// never carries provider.Message.Attachments, so a reloaded session used to show
// a delivered file only inside the collapsed tool card (see #611 and #88). Tool
// rows keep their copy so an expanded tool card still lists the artifact.
func promoteToolAttachmentsToAssistant(items []sessionHistoryMessage) {
	var pending []gateway.Attachment
	for index := range items {
		item := &items[index]
		switch strings.ToLower(strings.TrimSpace(item.Role)) {
		case "user":
			pending = nil
		case "tool":
			for _, attachment := range item.Attachments {
				pending = appendUniqueHistoryAttachments(pending, attachment)
			}
		case "assistant":
			// Only the row that ends the turn owns the deliverable; a row that
			// still calls tools is intermediate commentary.
			if len(pending) == 0 || len(item.ToolCalls) > 0 || strings.TrimSpace(item.Content) == "" {
				continue
			}
			for _, attachment := range pending {
				item.Attachments = appendUniqueHistoryAttachments(item.Attachments, attachment)
			}
			pending = nil
		}
	}
}

// displayHistoryFileName accepts a filesystem- or URL-shaped name from a tool
// result and reduces it to the base name shown to the user.
func displayHistoryFileName(name string) string {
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

// withHistoryDisplayName swaps the hashed on-disk name for the name the tool
// reported, keeping the URL derived from the real path.
func withHistoryDisplayName(attachment gateway.Attachment, reported string) gateway.Attachment {
	if name := displayHistoryFileName(reported); name != "" {
		attachment.FileName = name
	}
	return attachment
}

// historyAttachmentFromURL rebuilds an attachment from a tool-reported URL when
// no local path could be inspected. Absolute http(s) URLs and the API-relative
// artifact URLs this server hands out are both accepted, matching the live
// websocket path.
func historyAttachmentFromURL(payload historyToolAttachmentPayload, fallbackType gateway.AttachmentType) (gateway.Attachment, bool) {
	rawURL := strings.TrimSpace(payload.FileURL)
	if rawURL == "" {
		return gateway.Attachment{}, false
	}
	lowered := strings.ToLower(rawURL)
	external := strings.HasPrefix(lowered, "http://") || strings.HasPrefix(lowered, "https://")
	if external {
		parsed, err := url.Parse(rawURL)
		if err != nil || parsed.Host == "" {
			return gateway.Attachment{}, false
		}
	} else if !strings.HasPrefix(rawURL, "/") {
		return gateway.Attachment{}, false
	}

	name := displayHistoryFileName(payload.FileName)
	if name == "" {
		if parsed, err := url.Parse(rawURL); err == nil {
			candidate := parsed.Query().Get("path")
			if candidate == "" {
				candidate = parsed.Path
			}
			name = displayHistoryFileName(filepath.Base(filepath.FromSlash(candidate)))
		}
	}
	if name == "" {
		name = "attachment"
	}
	mimeType := strings.TrimSpace(payload.MimeType)
	if mimeType == "" {
		mimeType = mime.TypeByExtension(filepath.Ext(name))
	}
	return gateway.Attachment{
		Type:     attachmentTypeForMIME(mimeType, fallbackType),
		FileURL:  rawURL,
		FileName: name,
		MimeType: mimeType,
		FileSize: payload.FileSize,
	}, true
}

func truncateHistoryContent(text string, maxChars int) string {
	if maxChars <= 0 || text == "" {
		return text
	}
	runes := []rune(text)
	if len(runes) <= maxChars {
		return text
	}
	marker := fmt.Sprintf("\n\n...[truncated %d chars; pass include=full for complete body]...", len(runes)-maxChars)
	keep := maxChars - len([]rune(marker))
	if keep < 64 {
		keep = maxChars
		if keep > len(runes) {
			keep = len(runes)
		}
		return string(runes[:keep])
	}
	return string(runes[:keep]) + marker
}

func (s *Server) attachmentsFromMediaDirectives(raw string) (string, []gateway.Attachment) {
	references := agent.MediaReferences(raw)
	if len(references) == 0 {
		return raw, nil
	}
	resolved := make([]string, 0, len(references))
	attachments := make([]gateway.Attachment, 0, len(references))
	for _, reference := range references {
		if strings.HasPrefix(strings.ToLower(reference), "http://") || strings.HasPrefix(strings.ToLower(reference), "https://") {
			parsed, err := url.Parse(reference)
			if err != nil || parsed.Host == "" {
				continue
			}
			name := filepath.Base(parsed.Path)
			if name == "." || name == "/" || name == "" {
				name = "attachment"
			}
			mimeType := mime.TypeByExtension(filepath.Ext(name))
			attachments = appendUniqueHistoryAttachments(attachments, gateway.Attachment{
				Type:     attachmentTypeForMIME(mimeType, gateway.AttachmentDocument),
				FileURL:  parsed.String(),
				FileName: name,
				MimeType: mimeType,
			})
			resolved = append(resolved, reference)
			continue
		}
		if attachment, ok := s.attachmentForArtifact(reference, gateway.AttachmentDocument); ok {
			attachments = appendUniqueHistoryAttachments(attachments, attachment)
			resolved = append(resolved, reference)
		}
	}
	return agent.StripMediaReferences(raw, resolved), attachments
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

func appendUniqueHistoryAttachments(attachments []gateway.Attachment, candidate gateway.Attachment) []gateway.Attachment {
	for _, existing := range attachments {
		if existing.FileURL == candidate.FileURL {
			return attachments
		}
	}
	return append(attachments, candidate)
}

func (s *Server) artifactHome() string {
	if s.agent != nil && s.agent.Config() != nil {
		return strings.TrimSpace(s.agent.Config().HomeDir())
	}
	return ""
}

func (s *Server) artifactRoots() []artifactRoot {
	home := s.artifactHome()
	if home == "" {
		return nil
	}
	roots := []artifactRoot{
		{prefix: "workspace", path: filepath.Join(home, "workspace")},
		{prefix: "uploads", path: filepath.Join(home, "uploads")},
	}
	// Generated files are often left in the service's checkout (for example
	// an APK under build/outputs). Keep that directory explicit and bounded;
	// accepting arbitrary absolute paths here would turn the artifact endpoint
	// into a file browser.
	if cwd, err := os.Getwd(); err == nil && safeCwdArtifactRoot(cwd) {
		roots = append(roots, artifactRoot{prefix: "cwd", path: cwd})
	}
	return roots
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

func (s *Server) handleArtifact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	relative := strings.TrimSpace(r.URL.Query().Get("path"))
	if relative == "" {
		s.sendError(w, "artifact path is required", http.StatusBadRequest, "")
		return
	}
	_, target, err := s.resolveArtifactPath(relative)
	if err != nil {
		s.sendError(w, "invalid artifact path", http.StatusForbidden, err.Error())
		return
	}
	info, err := os.Stat(target)
	if err != nil || !info.Mode().IsRegular() {
		s.sendError(w, "artifact not found", http.StatusNotFound, "")
		return
	}

	w.Header().Set("Cache-Control", "private, max-age=3600")
	if contentType := mime.TypeByExtension(filepath.Ext(target)); contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=%q", filepath.Base(target)))
	http.ServeFile(w, r, target)
}

func (s *Server) resolveArtifactPath(relative string) (artifactRoot, string, error) {
	if filepath.IsAbs(filepath.FromSlash(relative)) || strings.HasPrefix(relative, "~/") {
		absolute := filepath.FromSlash(relative)
		if strings.HasPrefix(relative, "~/") {
			home, err := os.UserHomeDir()
			if err != nil {
				return artifactRoot{}, "", err
			}
			absolute = filepath.Join(home, strings.TrimPrefix(relative, "~/"))
		}
		return s.resolveAbsoluteArtifactPath(absolute)
	}
	relative = filepath.ToSlash(filepath.Clean(filepath.FromSlash(relative)))
	for _, root := range s.artifactRoots() {
		prefix := root.prefix + "/"
		if relative == root.prefix || !strings.HasPrefix(relative, prefix) {
			continue
		}
		child := strings.TrimPrefix(relative, prefix)
		if child == "" || filepath.IsAbs(child) || child == "." || strings.HasPrefix(child, "../") || strings.Contains(child, "/../") {
			return artifactRoot{}, "", fmt.Errorf("path escapes artifact root")
		}
		rootPath, err := filepath.Abs(root.path)
		if err != nil {
			return artifactRoot{}, "", err
		}
		return resolveArtifactWithinRoot(root, rootPath, filepath.Join(rootPath, filepath.FromSlash(child)))
	}
	return artifactRoot{}, "", fmt.Errorf("unsupported artifact root")
}

func (s *Server) resolveAbsoluteArtifactPath(path string) (artifactRoot, string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return artifactRoot{}, "", err
	}
	for _, root := range s.artifactRoots() {
		rootPath, err := filepath.Abs(root.path)
		if err != nil {
			continue
		}
		if rootPath == abs || strings.HasPrefix(abs, rootPath+string(filepath.Separator)) {
			return resolveArtifactWithinRoot(root, rootPath, abs)
		}
	}
	return artifactRoot{}, "", fmt.Errorf("unsupported artifact root")
}

func resolveArtifactWithinRoot(root artifactRoot, rootPath, target string) (artifactRoot, string, error) {
	rootPath, err := filepath.Abs(rootPath)
	if err != nil {
		return artifactRoot{}, "", err
	}
	target, err = filepath.Abs(target)
	if err != nil {
		return artifactRoot{}, "", err
	}
	if target != rootPath && !strings.HasPrefix(target, rootPath+string(filepath.Separator)) {
		return artifactRoot{}, "", fmt.Errorf("path escapes artifact root")
	}
	realRoot, err := filepath.EvalSymlinks(rootPath)
	if err != nil {
		return artifactRoot{}, "", err
	}
	realTarget, err := filepath.EvalSymlinks(target)
	if err != nil {
		return artifactRoot{}, "", err
	}
	rel, err := filepath.Rel(realRoot, realTarget)
	if err != nil || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return artifactRoot{}, "", fmt.Errorf("path escapes artifact root through symlink")
	}
	return root, target, nil
}

func (s *Server) artifactURLForPath(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		return ""
	}
	for _, root := range s.artifactRoots() {
		rootPath, err := filepath.Abs(root.path)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(rootPath, abs)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		return "/api/v1/artifacts?path=" + url.QueryEscape(root.prefix+"/"+filepath.ToSlash(rel))
	}
	return ""
}

func (s *Server) attachmentForArtifact(path string, fallbackType gateway.AttachmentType) (gateway.Attachment, bool) {
	path = strings.TrimSpace(path)
	if path == "" {
		return gateway.Attachment{}, false
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return gateway.Attachment{}, false
	}
	fileURL := s.artifactURLForPath(path)
	if fileURL == "" {
		return gateway.Attachment{}, false
	}
	mimeType := mime.TypeByExtension(filepath.Ext(path))
	typeValue := fallbackType
	switch {
	case strings.HasPrefix(mimeType, "image/"):
		typeValue = gateway.AttachmentImage
	case strings.HasPrefix(mimeType, "audio/"):
		typeValue = gateway.AttachmentAudio
	case strings.HasPrefix(mimeType, "video/"):
		typeValue = gateway.AttachmentVideo
	}
	return gateway.Attachment{
		Type:     typeValue,
		FileID:   appservice.DeliverableFileID(s.artifactHome(), path),
		FileURL:  fileURL,
		FilePath: path,
		FileName: filepath.Base(path),
		MimeType: mimeType,
		FileSize: info.Size(),
	}, true
}

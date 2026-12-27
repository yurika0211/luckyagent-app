package server

import "net/http"

func (s *Server) handleSkills(w http.ResponseWriter, r *http.Request) {
	s.resourceController().HandleSkills(w, r)
}

func (s *Server) handleSkillRoutes(w http.ResponseWriter, r *http.Request) {
	s.resourceController().HandleSkillRoutes(w, r)
}

// Package web serves the shared-scan dashboard and its JSON API.
package web

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"

	"sharedscan/engine"
)

//go:embed static/*
var staticFS embed.FS

// staticSubFS roots the file server at the embedded static directory.
func staticSubFS() fs.FS {
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		panic(err)
	}
	return sub
}

// Server wraps an engine with the dashboard handlers.
type Server struct {
	eng *engine.Engine
	mux *http.ServeMux
}

// NewServer builds the HTTP handler tree.
func NewServer(eng *engine.Engine) *Server {
	s := &Server{eng: eng, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /api/snapshot", s.handleSnapshot)
	s.mux.HandleFunc("POST /api/sharing", s.handleSetSharing)
	s.mux.Handle("GET /", http.FileServerFS(staticSubFS()))
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	snap := s.eng.Snapshot()
	writeJSON(w, snap)
}

func (s *Server) handleSetSharing(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Sharing bool `json:"sharing"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.eng.SetSharing(body.Sharing)
	writeJSON(w, map[string]bool{"sharing": s.eng.Sharing()})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

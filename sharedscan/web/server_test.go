package web

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sharedscan/engine"
	"sharedscan/storage"
)

func newTestEngine(t *testing.T) *engine.Engine {
	t.Helper()
	dir := t.TempDir()
	if _, err := storage.Generate(storage.GenConfig{
		Dir: dir, TotalRows: 5000, RowsPerBlock: 1000, Seed: 1, Schema: storage.DefaultSchema(),
	}); err != nil {
		t.Fatal(err)
	}
	e := engine.New(2)
	if err := e.RegisterTable("t", dir); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestSnapshotServesJSON(t *testing.T) {
	srv := NewServer(newTestEngine(t))
	req := httptest.NewRequest(http.MethodGet, "/api/snapshot", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("content-type=%q", ct)
	}
	var snap map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, ok := snap["physicalReadBytes"]; !ok {
		t.Fatal("snapshot missing physicalReadBytes field")
	}
	if _, ok := snap["queries"]; !ok {
		t.Fatal("snapshot missing queries field")
	}
}

func TestSharingToggle(t *testing.T) {
	e := newTestEngine(t)
	srv := NewServer(e)
	if !e.Sharing() {
		t.Fatal("sharing should default to on")
	}

	body := strings.NewReader(`{"sharing":false}`)
	req := httptest.NewRequest(http.MethodPost, "/api/sharing", body)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if e.Sharing() {
		t.Fatal("engine sharing was not turned off by API")
	}

	// Bad payload must be rejected, not panic.
	bad := httptest.NewRequest(http.MethodPost, "/api/sharing", strings.NewReader("{not json"))
	bad.Header.Set("Content-Type", "application/json")
	badRec := httptest.NewRecorder()
	srv.ServeHTTP(badRec, bad)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed body, got %d", badRec.Code)
	}
}

func TestStaticIndexServed(t *testing.T) {
	srv := NewServer(newTestEngine(t))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "<html") {
		t.Fatal("index HTML not served")
	}
}

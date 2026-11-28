package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestRecordHitAndLeaderboard(t *testing.T) {
	store := newStatsStore(100, 100)
	h := newHandler(store, false, "secret")

	sendHit := func(ua, remoteAddr string) {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("User-Agent", ua)
		req.RemoteAddr = remoteAddr
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("expected 204, got %d", rec.Code)
		}
	}

	sendHit("AzestKingscrown", "34.64.1.2:12345")
	sendHit("AzestKingscrown", "34.64.9.8:12345")
	sendHit("AzestKingscrown", "35.208.1.1:12345")
	sendHit("mikuchandaisuki", "218.235.10.20:1111")
	sendHit("mikuchandaisuki", "218.235.10.20:1111")
	sendHit("", "1.2.3.4:5555")

	// Viewing /rank must not pollute stats
	rankReq := httptest.NewRequest(http.MethodGet, "/rank", nil)
	rankReq.Header.Set("User-Agent", "Mozilla/5.0")
	rankRec := httptest.NewRecorder()
	h.ServeHTTP(rankRec, rankReq)
	if rankRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /rank, got %d", rankRec.Code)
	}

	store.tickRPS()

	statsReq := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	statsRec := httptest.NewRecorder()
	h.ServeHTTP(statsRec, statsReq)
	if statsRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/stats, got %d", statsRec.Code)
	}

	var resp statsResponse
	if err := json.Unmarshal(statsRec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal stats: %v", err)
	}

	if resp.Total != 6 {
		t.Fatalf("expected total 6, got %d", resp.Total)
	}
	if resp.TotalUsers != 3 {
		t.Fatalf("expected 3 users, got %d", resp.TotalUsers)
	}
	if resp.Users[0].Name != "AzestKingscrown" || resp.Users[0].Count != 3 || resp.Users[0].IPCount != 3 {
		t.Fatalf("unexpected top user: %+v", resp.Users[0])
	}
	if resp.Users[0].TopIPs[0].IP != "34.64.*.*" || resp.Users[0].TopIPs[0].Count != 2 {
		t.Fatalf("unexpected masked IP aggregation: %+v", resp.Users[0].TopIPs)
	}
	if resp.Users[2].Name != "anonymous" {
		t.Fatalf("expected empty UA to map to anonymous, got %q", resp.Users[2].Name)
	}

	// Reset requires token
	badReset := httptest.NewRequest(http.MethodPost, "/api/reset", nil)
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, badReset)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", badRec.Code)
	}

	goodReset := httptest.NewRequest(http.MethodPost, "/api/reset", nil)
	goodReset.Header.Set("Authorization", "Bearer secret")
	goodRec := httptest.NewRecorder()
	h.ServeHTTP(goodRec, goodReset)
	if goodRec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on reset, got %d", goodRec.Code)
	}

	if got := store.snapshotStats().Total; got != 0 {
		t.Fatalf("expected total 0 after reset, got %d", got)
	}
}

func TestSnapshotSaveLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats.json")
	s1 := newStatsStore(100, 100)
	s1.recordHit("beam", "112.168.1.1")
	s1.recordHit("beam", "112.168.1.1")
	if err := s1.saveToFile(path); err != nil {
		t.Fatalf("save: %v", err)
	}

	s2 := newStatsStore(100, 100)
	if err := s2.loadFromFile(path); err != nil {
		t.Fatalf("load: %v", err)
	}
	snap := s2.snapshotStats()
	if snap.Total != 2 || len(snap.Users) != 1 || snap.Users[0].Name != "beam" || snap.Users[0].Count != 2 {
		t.Fatalf("unexpected loaded snapshot: %+v", snap)
	}
}

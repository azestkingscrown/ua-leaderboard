package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"
)

//go:embed index.html
var indexHTML []byte

const (
	rpsWindowSeconds = 5
	topLimit         = 50
	topIPLimit       = 3
)

type ipSummary struct {
	IP    string `json:"ip"`
	Count uint64 `json:"count"`
}

type userSummary struct {
	Name    string      `json:"name"`
	Count   uint64      `json:"count"`
	IPCount int         `json:"ipCount"`
	RPS     float64     `json:"rps"`
	TopIPs  []ipSummary `json:"topIps"`
}

type statsResponse struct {
	Total      uint64        `json:"total"`
	TotalRPS   float64       `json:"totalRps"`
	TotalUsers int           `json:"totalUsers"`
	Users      []userSummary `json:"users"`
}

type userSnapshot struct {
	Count uint64            `json:"count"`
	IPs   map[string]uint64 `json:"ips"`
}

type storeSnapshot struct {
	Total uint64                  `json:"total"`
	Users map[string]userSnapshot `json:"users"`
}

type userEntry struct {
	count   atomic.Uint64
	mu      sync.RWMutex
	ips     map[string]*atomic.Uint64
	samples [rpsWindowSeconds + 1]uint64
	rps     float64
}

type statsStore struct {
	mu            sync.RWMutex
	users         map[string]*userEntry
	total         atomic.Uint64
	totalSamples  [rpsWindowSeconds + 1]uint64
	totalRPS      float64
	sampleIdx     int
	sampleCount   int
	maxUsers      int
	maxIPsPerUser int
}

func newStatsStore(maxUsers, maxIPsPerUser int) *statsStore {
	return &statsStore{
		users:         make(map[string]*userEntry),
		maxUsers:      maxUsers,
		maxIPsPerUser: maxIPsPerUser,
	}
}

func sanitizeUA(ua string) string {
	ua = strings.TrimSpace(ua)
	if ua == "" {
		return "anonymous"
	}
	var b strings.Builder
	b.Grow(len(ua))
	runes := 0
	for _, r := range ua {
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
		runes++
		if runes >= 64 {
			break
		}
	}
	out := strings.TrimSpace(b.String())
	if out == "" {
		return "anonymous"
	}
	return out
}

func extractClientIP(r *http.Request, trustProxy bool) string {
	if trustProxy {
		if cf := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); cf != "" {
			if ip := net.ParseIP(cf); ip != nil {
				return ip.String()
			}
		}
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			first, _, _ := strings.Cut(xff, ",")
			if ip := net.ParseIP(strings.TrimSpace(first)); ip != nil {
				return ip.String()
			}
		}
		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
			if ip := net.ParseIP(xri); ip != nil {
				return ip.String()
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "unknown"
}

func maskIP(raw string) string {
	ip := net.ParseIP(raw)
	if ip == nil {
		return raw
	}
	if v4 := ip.To4(); v4 != nil {
		parts := strings.Split(v4.String(), ".")
		if len(parts) == 4 {
			return parts[0] + "." + parts[1] + ".*.*"
		}
	}
	parts := strings.Split(ip.String(), ":")
	if len(parts) >= 2 {
		return parts[0] + ":" + parts[1] + ":*:*"
	}
	return raw
}

func (s *statsStore) recordHit(ua, clientIP string) {
	s.total.Add(1)

	s.mu.RLock()
	entry, ok := s.users[ua]
	s.mu.RUnlock()

	if !ok {
		s.mu.Lock()
		entry, ok = s.users[ua]
		if !ok {
			if len(s.users) >= s.maxUsers {
				s.mu.Unlock()
				return
			}
			entry = &userEntry{
				ips: make(map[string]*atomic.Uint64),
			}
			s.users[ua] = entry
		}
		s.mu.Unlock()
	}

	entry.count.Add(1)

	entry.mu.RLock()
	ipCounter, ok := entry.ips[clientIP]
	entry.mu.RUnlock()

	if !ok {
		entry.mu.Lock()
		ipCounter, ok = entry.ips[clientIP]
		if !ok {
			if len(entry.ips) < s.maxIPsPerUser {
				ipCounter = &atomic.Uint64{}
				entry.ips[clientIP] = ipCounter
			}
		}
		entry.mu.Unlock()
	}

	if ipCounter != nil {
		ipCounter.Add(1)
	}
}

func (s *statsStore) tickRPS() {
	s.mu.Lock()
	defer s.mu.Unlock()

	bufLen := len(s.totalSamples)
	nextIdx := (s.sampleIdx + 1) % bufLen
	if s.sampleCount < rpsWindowSeconds {
		s.sampleCount++
	}
	oldestIdx := (nextIdx - s.sampleCount + bufLen) % bufLen
	window := float64(s.sampleCount)

	totalNow := s.total.Load()
	s.totalSamples[nextIdx] = totalNow
	if totalNow >= s.totalSamples[oldestIdx] && window > 0 {
		s.totalRPS = float64(totalNow-s.totalSamples[oldestIdx]) / window
	} else {
		s.totalRPS = 0
	}

	for _, entry := range s.users {
		now := entry.count.Load()
		entry.samples[nextIdx] = now
		if now >= entry.samples[oldestIdx] && window > 0 {
			entry.rps = float64(now-entry.samples[oldestIdx]) / window
		} else {
			entry.rps = 0
		}
	}

	s.sampleIdx = nextIdx
}

func (s *statsStore) snapshotStats() statsResponse {
	s.mu.RLock()
	totalUsers := len(s.users)
	totalRPS := s.totalRPS
	entries := make([]struct {
		name  string
		entry *userEntry
		count uint64
		rps   float64
	}, 0, totalUsers)
	for name, entry := range s.users {
		entries = append(entries, struct {
			name  string
			entry *userEntry
			count uint64
			rps   float64
		}{
			name:  name,
			entry: entry,
			count: entry.count.Load(),
			rps:   entry.rps,
		})
	}
	s.mu.RUnlock()

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].count != entries[j].count {
			return entries[i].count > entries[j].count
		}
		if entries[i].rps != entries[j].rps {
			return entries[i].rps > entries[j].rps
		}
		return entries[i].name < entries[j].name
	})

	if len(entries) > topLimit {
		entries = entries[:topLimit]
	}

	users := make([]userSummary, 0, len(entries))
	for _, item := range entries {
		item.entry.mu.RLock()
		ipCount := len(item.entry.ips)
		maskedCounts := make(map[string]uint64, ipCount)
		for rawIP, cnt := range item.entry.ips {
			maskedCounts[maskIP(rawIP)] += cnt.Load()
		}
		item.entry.mu.RUnlock()

		topIPs := make([]ipSummary, 0, len(maskedCounts))
		for masked, cnt := range maskedCounts {
			topIPs = append(topIPs, ipSummary{IP: masked, Count: cnt})
		}
		sort.Slice(topIPs, func(i, j int) bool {
			if topIPs[i].Count != topIPs[j].Count {
				return topIPs[i].Count > topIPs[j].Count
			}
			return topIPs[i].IP < topIPs[j].IP
		})
		if len(topIPs) > topIPLimit {
			topIPs = topIPs[:topIPLimit]
		}

		users = append(users, userSummary{
			Name:    item.name,
			Count:   item.count,
			IPCount: ipCount,
			RPS:     item.rps,
			TopIPs:  topIPs,
		})
	}

	return statsResponse{
		Total:      s.total.Load(),
		TotalRPS:   totalRPS,
		TotalUsers: totalUsers,
		Users:      users,
	}
}

func (s *statsStore) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total.Store(0)
	s.users = make(map[string]*userEntry)
	s.totalSamples = [rpsWindowSeconds + 1]uint64{}
	s.totalRPS = 0
	s.sampleIdx = 0
	s.sampleCount = 0
}

func (s *statsStore) saveToFile(path string) error {
	if path == "" {
		return nil
	}
	s.mu.RLock()
	snap := storeSnapshot{
		Total: s.total.Load(),
		Users: make(map[string]userSnapshot, len(s.users)),
	}
	for name, entry := range s.users {
		entry.mu.RLock()
		ips := make(map[string]uint64, len(entry.ips))
		for ip, cnt := range entry.ips {
			ips[ip] = cnt.Load()
		}
		entry.mu.RUnlock()
		snap.Users[name] = userSnapshot{
			Count: entry.count.Load(),
			IPs:   ips,
		}
	}
	s.mu.RUnlock()

	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (s *statsStore) loadFromFile(path string) error {
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var snap storeSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.total.Store(snap.Total)
	s.users = make(map[string]*userEntry, len(snap.Users))
	for name, u := range snap.Users {
		entry := &userEntry{
			ips: make(map[string]*atomic.Uint64, len(u.IPs)),
		}
		entry.count.Store(u.Count)
		for ip, cnt := range u.IPs {
			c := &atomic.Uint64{}
			c.Store(cnt)
			entry.ips[ip] = c
		}
		s.users[name] = entry
	}
	return nil
}

func newHandler(store *statsStore, trustProxy bool, adminToken string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rank", "/leaderboard":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(indexHTML)
			return

		case "/api/stats":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			_ = json.NewEncoder(w).Encode(store.snapshotStats())
			return

		case "/api/reset":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if adminToken == "" {
				http.Error(w, "reset disabled", http.StatusForbidden)
				return
			}
			token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if token == "" {
				token = r.URL.Query().Get("token")
			}
			if token != adminToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			store.reset()
			w.WriteHeader(http.StatusNoContent)
			return

		case "/favicon.ico":
			w.WriteHeader(http.StatusNoContent)
			return

		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}

		ua := sanitizeUA(r.UserAgent())
		ip := extractClientIP(r, trustProxy)
		store.recordHit(ua, ip)
		w.WriteHeader(http.StatusNoContent)
	})
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dataFile := flag.String("data", "stats.json", "snapshot file path (empty to disable)")
	trustProxy := flag.Bool("trust-proxy", false, "trust CF-Connecting-IP / X-Forwarded-For / X-Real-IP headers")
	adminToken := flag.String("admin-token", "", "bearer token required for POST /api/reset")
	maxUsers := flag.Int("max-users", 10000, "max distinct User-Agents tracked in memory")
	maxIPs := flag.Int("max-ips", 5000, "max distinct IPs tracked per User-Agent")
	flag.Parse()

	store := newStatsStore(*maxUsers, *maxIPs)
	if err := store.loadFromFile(*dataFile); err != nil {
		log.Printf("warning: failed to load snapshot %s: %v", *dataFile, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		rpsTicker := time.NewTicker(1 * time.Second)
		saveTicker := time.NewTicker(10 * time.Second)
		defer rpsTicker.Stop()
		defer saveTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-rpsTicker.C:
				store.tickRPS()
			case <-saveTicker.C:
				if err := store.saveToFile(*dataFile); err != nil {
					log.Printf("warning: failed to save snapshot: %v", err)
				}
			}
		}
	}()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newHandler(store, *trustProxy, *adminToken),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf("listening on %s (leaderboard: http://%s/rank | hit target: http://%s/)", *addr, *addr, *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	if err := store.saveToFile(*dataFile); err != nil {
		log.Printf("warning: failed to save final snapshot: %v", err)
	}
}

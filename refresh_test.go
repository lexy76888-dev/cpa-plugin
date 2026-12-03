package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v7/sdk/pluginapi"
)

type fakeHostClient struct {
	authList []pluginapi.HostAuthFileEntry
	authJSON map[string]json.RawMessage
	httpBody []byte
	saved    map[string]json.RawMessage
	listErr  error

	expectedAuthByAccount map[string]string
	responseByAccount     map[string]pluginapi.HTTPResponse
	responseByURL         map[string]pluginapi.HTTPResponse
	httpStatus            int
	doStarted             chan struct{}
	releaseDo             chan struct{}
	listStarted           chan struct{}
	releaseList           chan struct{}
	startedByURL          chan string
	releaseByURL          map[string]chan struct{}
	saveStarted           chan struct{}
	releaseSave           chan struct{}

	mu           sync.Mutex
	listCalls    int
	getCalls     int
	logCalls     int
	httpCalls    int
	activeHTTP   int
	maxActive    int
	headerErrors []string
	urls         []string
}

func (f *fakeHostClient) ListAuths() ([]pluginapi.HostAuthFileEntry, error) {
	f.mu.Lock()
	f.listCalls++
	f.mu.Unlock()
	if f.listStarted != nil {
		select {
		case f.listStarted <- struct{}{}:
		default:
		}
	}
	if f.releaseList != nil {
		<-f.releaseList
	}
	return f.authList, f.listErr
}

func (f *fakeHostClient) GetAuth(authIndex string) (pluginapi.HostAuthGetResponse, error) {
	f.mu.Lock()
	f.getCalls++
	f.mu.Unlock()
	name := authIndex + ".json"
	for _, auth := range f.authList {
		if auth.AuthIndex == authIndex && auth.Name != "" {
			name = auth.Name
			break
		}
	}
	return pluginapi.HostAuthGetResponse{AuthIndex: authIndex, Name: name, JSON: f.authJSON[authIndex]}, nil
}

func (f *fakeHostClient) SaveAuth(name string, raw json.RawMessage) error {
	if f.saveStarted != nil {
		select {
		case f.saveStarted <- struct{}{}:
		default:
		}
	}
	if f.releaseSave != nil {
		<-f.releaseSave
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saved == nil {
		f.saved = make(map[string]json.RawMessage)
	}
	f.saved[name] = append(json.RawMessage(nil), raw...)
	return nil
}

func (f *fakeHostClient) Do(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
	f.mu.Lock()
	f.httpCalls++
	f.activeHTTP++
	f.urls = append(f.urls, req.URL)
	if f.activeHTTP > f.maxActive {
		f.maxActive = f.activeHTTP
	}
	f.mu.Unlock()
	if f.startedByURL != nil {
		select {
		case f.startedByURL <- req.URL:
		default:
		}
	}
	specificRelease := f.releaseByURL[req.URL]
	blocks := specificRelease == nil && f.releaseDo != nil && req.URL != resetCreditsEndpoint && req.URL != codexTokenEndpoint
	if f.doStarted != nil && blocks {
		select {
		case f.doStarted <- struct{}{}:
		default:
		}
	}
	if blocks {
		<-f.releaseDo
	}
	if specificRelease != nil {
		<-specificRelease
	}
	defer func() {
		f.mu.Lock()
		f.activeHTTP--
		f.mu.Unlock()
	}()

	if req.URL == codexTokenEndpoint {
		if req.Method != http.MethodPost {
			f.recordHeaderError("token refresh method = " + req.Method)
		}
		if req.Headers.Get("Content-Type") != "application/x-www-form-urlencoded" {
			f.recordHeaderError("token refresh Content-Type = " + req.Headers.Get("Content-Type"))
		}
		if !strings.Contains(string(req.Body), "grant_type=refresh_token") {
			f.recordHeaderError("token refresh body missing grant_type")
		}
		if resp, ok := f.responseByURL[req.URL]; ok {
			return resp, nil
		}
		return pluginapi.HTTPResponse{StatusCode: http.StatusOK, Headers: http.Header{}, Body: []byte(`{"access_token":"fresh-access","refresh_token":"fresh-refresh","expires_in":3600}`)}, nil
	}

	accountID := req.Headers.Get("Chatgpt-Account-Id")
	if accountID == "" {
		f.recordHeaderError("missing Chatgpt-Account-Id header")
	} else if accountID == "acct-1" && f.expectedAuthByAccount == nil && req.Headers.Get("Authorization") != "Bearer access-1" {
		f.recordHeaderError("Authorization header = " + req.Headers.Get("Authorization"))
	}
	if expected := f.expectedAuthByAccount[accountID]; expected != "" && req.Headers.Get("Authorization") != expected {
		f.recordHeaderError("Authorization header = " + req.Headers.Get("Authorization") + ", want " + expected)
	}
	if req.Headers.Get("Content-Type") != "application/json" {
		f.recordHeaderError("Content-Type header = " + req.Headers.Get("Content-Type"))
	}
	if req.Headers.Get("User-Agent") != quotaUserAgent {
		f.recordHeaderError("User-Agent header = " + req.Headers.Get("User-Agent"))
	}

	if resp, ok := f.responseByAccount[accountID]; ok {
		return resp, nil
	}
	if resp, ok := f.responseByURL[req.URL]; ok {
		return resp, nil
	}
	status := f.httpStatus
	if status == 0 {
		status = http.StatusOK
	}
	return pluginapi.HTTPResponse{StatusCode: status, Headers: http.Header{}, Body: f.httpBody}, nil
}

func (f *fakeHostClient) Log(level, message string, fields map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logCalls++
}

func (f *fakeHostClient) recordHeaderError(message string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headerErrors = append(f.headerErrors, message)
}

func (f *fakeHostClient) assertNoHeaderErrors(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.headerErrors) > 0 {
		t.Fatalf("host request header errors: %v", f.headerErrors)
	}
}

func (f *fakeHostClient) maxActiveHTTP() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxActive
}

func (f *fakeHostClient) httpCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.httpCalls
}

func (f *fakeHostClient) listCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCalls
}

func (f *fakeHostClient) getCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCalls
}

func (f *fakeHostClient) logCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.logCalls
}

func (f *fakeHostClient) requestedURLs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.urls...)
}

func (f *fakeHostClient) activeHTTPCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.activeHTTP
}

func newAdmittedQuotaRefresherForTest(host *fakeHostClient, store *PluginState, now func() time.Time) *QuotaRefresher {
	authIDs := make(map[string]struct{})
	priority := 0
	hasPriority := false
	for _, auth := range host.authList {
		if auth.ID == "" || !strings.EqualFold(auth.Provider, "codex") {
			continue
		}
		authIDs[auth.ID] = struct{}{}
		if !hasPriority || auth.Priority > priority {
			priority = auth.Priority
			hasPriority = true
		}
	}
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: priority, AuthIDs: authIDs})
	return NewQuotaRefresher(host, store, now)
}

func waitForStartedURL(t *testing.T, started <-chan string, want string) {
	t.Helper()
	for {
		select {
		case got := <-started:
			if got == want {
				return
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for URL %s", want)
		}
	}
}

func replaceAdmissionAsync(store *PluginState, admission CPAAdmissionState) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		store.ReplaceCPAAdmission(admission)
		close(done)
	}()
	return done
}

func accountByAuthID(t *testing.T, snapshot StateSnapshot, authID string) AccountState {
	t.Helper()
	for _, account := range snapshot.Accounts {
		if account.AuthID == authID {
			return account
		}
	}
	t.Fatalf("missing account with auth ID %q in %#v", authID, snapshot.Accounts)
	return AccountState{}
}

func TestRefreshDueOnceSkipsFreshAccountsAndRefreshesOnlyDueAccounts(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	staleToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-stale"})
	freshToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-fresh"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "stale", AuthIndex: "idx-stale", Provider: "codex"},
			{ID: "fresh", AuthIndex: "idx-fresh", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{
			"idx-stale": json.RawMessage(`{"access_token":"access-stale","id_token":"` + staleToken + `"}`),
			"idx-fresh": json.RawMessage(`{"access_token":"access-fresh","id_token":"` + freshToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.RecordCodexActivity(now)
	store.UpsertQuota(AccountState{
		AuthID:        "stale",
		AuthIndex:     "idx-stale",
		Provider:      "codex",
		LastSuccessAt: now.Add(-6 * time.Hour),
	})
	store.UpsertQuota(AccountState{
		AuthID:        "fresh",
		AuthIndex:     "idx-fresh",
		Provider:      "codex",
		LastSuccessAt: now.Add(-10 * time.Minute),
	})

	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("RefreshDueOnce returned error: %v", err)
	}

	host.assertNoHeaderErrors(t)
	if got := host.httpCallCount(); got != 2 {
		t.Fatalf("HTTP calls = %d, want 2 quota/reset calls for stale account only", got)
	}
	stale := accountByAuthID(t, store.Snapshot(now), "stale")
	if stale.LastSuccessAt.IsZero() {
		t.Fatal("stale account LastSuccessAt is zero, want refreshed")
	}
	fresh := accountByAuthID(t, store.Snapshot(now), "fresh")
	if !fresh.LastSuccessAt.Equal(now.Add(-10 * time.Minute)) {
		t.Fatalf("fresh LastSuccessAt = %s, want unchanged", fresh.LastSuccessAt)
	}
}

func TestRefreshDueOnceSkipsAllFreshKnownAccounts(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	store := NewPluginState(DefaultConfig())
	store.RecordCodexActivity(now)
	store.UpsertQuota(AccountState{
		AuthID:        "fresh",
		AuthIndex:     "idx-fresh",
		Provider:      "codex",
		LastSuccessAt: now.Add(-10 * time.Minute),
	})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "fresh", AuthIndex: "idx-fresh", Provider: "codex"}},
	}

	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("RefreshDueOnce returned error: %v", err)
	}

	if got := host.listCallCount(); got != 0 {
		t.Fatalf("ListAuths calls = %d, want 0 when known accounts are fresh", got)
	}
	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("HTTP calls = %d, want 0 when known accounts are fresh", got)
	}
}

func TestRefreshDueOnceRefreshesAccountPastQuotaRefreshInterval(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	cfg := DefaultConfig()
	cfg.QuotaRefreshInterval = 30 * time.Minute
	cfg.StaleAfter = 5 * time.Hour
	store := NewPluginState(cfg)
	store.RecordCodexActivity(now)
	store.UpsertQuota(AccountState{
		AuthID:        "auth-1",
		AuthIndex:     "idx-1",
		Provider:      "codex",
		LastSuccessAt: now.Add(-31 * time.Minute),
	})

	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("RefreshDueOnce returned error: %v", err)
	}

	host.assertNoHeaderErrors(t)
	if got := host.httpCallCount(); got != 2 {
		t.Fatalf("HTTP calls = %d, want quota/reset calls for interval-due account", got)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if !account.LastSuccessAt.Equal(now) {
		t.Fatalf("LastSuccessAt = %s, want refreshed at %s", account.LastSuccessAt, now)
	}
}

func TestRefreshDueOnceDoesNotRepeatSuccessfulRefreshForObservedPastReset(t *testing.T) {
	resetAt := time.Date(2026, 7, 10, 11, 50, 0, 0, time.UTC)
	currentNow := resetAt.Add(10 * time.Minute)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_at":%q}}}`, resetAt.Format(time.RFC3339))),
	}
	cfg := DefaultConfig()
	cfg.QuotaRefreshInterval = 30 * time.Minute
	store := NewPluginState(cfg)
	store.RecordCodexActivity(currentNow)
	store.UpsertQuota(AccountState{
		AuthID:        "auth-1",
		AuthIndex:     "idx-1",
		Provider:      "codex",
		Quota:         ParsedQuota{FiveHour: &QuotaWindow{Kind: WindowFiveHour, ResetAt: resetAt}},
		LastSuccessAt: resetAt,
	})

	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return currentNow })
	account := accountByAuthID(t, store.Snapshot(currentNow), "auth-1")
	if due, reason := accountRefreshDue(account, cfg, currentNow); !due || reason != "five_hour_reset_due" {
		t.Fatalf("pre-refresh due=%t reason=%q, want true five_hour_reset_due", due, reason)
	}
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("first RefreshDueOnce returned error: %v", err)
	}
	firstCalls := host.httpCallCount()
	if firstCalls == 0 {
		t.Fatal("first RefreshDueOnce made no HTTP calls")
	}

	currentNow = currentNow.Add(2 * time.Second)
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("second RefreshDueOnce returned error: %v", err)
	}
	if got := host.httpCallCount(); got != firstCalls {
		t.Fatalf("HTTP calls after second refresh = %d, want unchanged %d", got, firstCalls)
	}
}

func TestRefreshDueOnceDiscoversAuthsWhenStateIsEmpty(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.RecordCodexActivity(now)

	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("RefreshDueOnce returned error: %v", err)
	}

	host.assertNoHeaderErrors(t)
	if got := host.httpCallCount(); got != 2 {
		t.Fatalf("HTTP calls = %d, want quota/reset discovery calls", got)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.LastSuccessAt.IsZero() {
		t.Fatal("discovered account LastSuccessAt is zero")
	}
}

func TestRefreshDueCandidatesOnceUsesActivePriorityCandidates(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	highToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-high"})
	lowToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-low"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "high", AuthIndex: "idx-high", Provider: "codex"},
			{ID: "low", AuthIndex: "idx-low", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{
			"idx-high": json.RawMessage(`{"access_token":"access-high","id_token":"` + highToken + `"}`),
			"idx-low":  json.RawMessage(`{"access_token":"access-low","id_token":"` + lowToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.RecordCodexActivity(now)
	store.UpsertQuota(AccountState{AuthID: "high", AuthIndex: "idx-high", Provider: "codex", LastSuccessAt: now.Add(-6 * time.Hour), Priority: 10})
	store.UpsertQuota(AccountState{AuthID: "low", AuthIndex: "idx-low", Provider: "codex", LastSuccessAt: now.Add(-6 * time.Hour), Priority: 1})
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	req := pluginapi.SchedulerPickRequest{Provider: "codex", Candidates: []pluginapi.SchedulerAuthCandidate{
		{ID: "high", Provider: "codex", Priority: 10},
		{ID: "low", Provider: "codex", Priority: 1},
	}}
	if err := refresher.RefreshDueCandidatesOnce(req); err != nil {
		t.Fatalf("RefreshDueCandidatesOnce returned error: %v", err)
	}

	high := accountByAuthID(t, store.Snapshot(now), "high")
	if high.LastSuccessAt.IsZero() || !high.LastSuccessAt.Equal(now) {
		t.Fatalf("high LastSuccessAt = %s, want refreshed now", high.LastSuccessAt)
	}
	for _, account := range store.Snapshot(now).Accounts {
		if account.AuthID == "low" {
			t.Fatalf("low-priority account remained in state: %#v", account)
		}
	}
}

func TestRefreshDueCandidatesOnceSkipsFreshKnownCandidates(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	store := NewPluginState(DefaultConfig())
	store.RecordCodexActivity(now)
	store.UpsertQuota(AccountState{AuthID: "high", AuthIndex: "idx-high", Provider: "codex", LastSuccessAt: now.Add(-10 * time.Minute), Priority: 10})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "high", AuthIndex: "idx-high", Provider: "codex"}},
	}
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	req := pluginapi.SchedulerPickRequest{Provider: "codex", Candidates: []pluginapi.SchedulerAuthCandidate{
		{ID: "high", Provider: "codex", Priority: 10},
	}}
	if err := refresher.RefreshDueCandidatesOnce(req); err != nil {
		t.Fatalf("RefreshDueCandidatesOnce returned error: %v", err)
	}

	if got := host.listCallCount(); got != 0 {
		t.Fatalf("ListAuths calls = %d, want 0 when candidate is already fresh", got)
	}
	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("HTTP calls = %d, want 0 when candidate is already fresh", got)
	}
}

func TestRefreshDueOnceDoesNothingOutsideActiveWindow(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	store := NewPluginState(DefaultConfig())
	store.UpsertQuota(AccountState{
		AuthID:        "stale",
		AuthIndex:     "idx-stale",
		Provider:      "codex",
		LastSuccessAt: now.Add(-6 * time.Hour),
	})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "stale", AuthIndex: "idx-stale", Provider: "codex"}},
	}

	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("RefreshDueOnce returned error: %v", err)
	}
	if got := host.listCallCount(); got != 0 {
		t.Fatalf("ListAuths calls = %d, want 0 outside active window", got)
	}
}

func TestRefreshOnceRecordsCodexAuthScanCount(t *testing.T) {
	now := time.Date(2026, 6, 29, 9, 0, 0, 0, time.UTC)
	store := NewPluginState(DefaultConfig())
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "openai-1", AuthIndex: "idx-openai", Provider: "openai"},
		},
	}
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	snapshot := store.Snapshot(now)
	if snapshot.CodexAuthCount != 0 || !snapshot.LastAuthScanAt.Equal(now) {
		t.Fatalf("auth scan = count %d at %s, want 0 at %s", snapshot.CodexAuthCount, snapshot.LastAuthScanAt, now)
	}
}

func TestRefreshOnceDoesNothingBeforeAdmission(t *testing.T) {
	host := &fakeHostClient{authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", Provider: "codex"}}}
	refresher := NewQuotaRefresher(host, NewPluginState(DefaultConfig()), time.Now)
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatal(err)
	}
	if host.listCallCount() != 0 {
		t.Fatalf("ListAuths calls = %d", host.listCallCount())
	}
}

func TestRefreshOnceFiltersMixedTierAndCountsOnlyAdmitted(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	highToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-high"})
	lowToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-low"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "high", AuthIndex: "idx-high", Provider: "codex"},
			{ID: "low", AuthIndex: "idx-low", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{
			"idx-high": json.RawMessage(`{"access_token":"access-high","id_token":"` + highToken + `"}`),
			"idx-low":  json.RawMessage(`{"access_token":"access-low","id_token":"` + lowToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 9, AuthIDs: map[string]struct{}{"high": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatal(err)
	}
	if got := host.httpCallCount(); got != 2 {
		t.Fatalf("HTTP calls = %d, want quota/reset calls for admitted high only", got)
	}
	snapshot := store.Snapshot(now)
	if snapshot.CodexAuthCount != 1 {
		t.Fatalf("CodexAuthCount = %d, want 1", snapshot.CodexAuthCount)
	}
	if len(snapshot.Accounts) != 1 || snapshot.Accounts[0].AuthID != "high" || snapshot.Accounts[0].Priority != 9 {
		t.Fatalf("accounts = %#v, want admitted high at CPA priority 9", snapshot.Accounts)
	}
}

func TestFilterAdmittedAuthsMixedTier(t *testing.T) {
	auths := []pluginapi.HostAuthFileEntry{
		{ID: "high", AuthIndex: "idx-high", Provider: "codex"},
		{ID: "low", AuthIndex: "idx-low", Provider: "codex"},
	}
	admission := CPAAdmissionState{Observed: true, Priority: 9, AuthIDs: map[string]struct{}{"high": {}}}
	filtered := filterAdmittedAuths(auths, admission)
	if len(filtered) != 1 || filtered[0].ID != "high" {
		t.Fatalf("filtered = %#v, want only admitted high", filtered)
	}
}

func TestRefreshOnceDoesNotCrossAdmissionGenerationDuringList(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	bToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-b"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "a", AuthIndex: "idx-a", Provider: "codex"},
			{ID: "b", AuthIndex: "idx-b", Provider: "codex"},
		},
		authJSON:    map[string]json.RawMessage{"idx-b": json.RawMessage(`{"access_token":"access-b","id_token":"` + bToken + `"}`)},
		httpBody:    []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		listStarted: make(chan struct{}, 1),
		releaseList: make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	done := make(chan error, 1)
	go func() { done <- refresher.RefreshOnce() }()
	select {
	case <-host.listStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for stale ListAuths call")
	}
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	close(host.releaseList)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("HTTP calls = %d, want 0 after admission generation changed", got)
	}
	snapshot := store.Snapshot(now)
	if !snapshot.LastAuthScanAt.IsZero() {
		t.Fatalf("LastAuthScanAt = %s, want no stale scan mutation", snapshot.LastAuthScanAt)
	}
}

func TestRefreshDueOnceDoesNotCrossAdmissionGenerationDuringList(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	bToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-b"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "a", AuthIndex: "idx-a", Provider: "codex"},
			{ID: "b", AuthIndex: "idx-b", Provider: "codex"},
		},
		authJSON:    map[string]json.RawMessage{"idx-b": json.RawMessage(`{"access_token":"access-b","id_token":"` + bToken + `"}`)},
		httpBody:    []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		listStarted: make(chan struct{}, 1),
		releaseList: make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	store.RecordCodexActivity(now)
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	done := make(chan error, 1)
	go func() { done <- refresher.RefreshDueOnce() }()
	select {
	case <-host.listStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active refresh ListAuths call")
	}
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	close(host.releaseList)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("HTTP calls = %d, want 0 after admission generation changed", got)
	}
}

func TestAdmissionChangeDuringListFailureDoesNotLogStaleRefresh(t *testing.T) {
	host := &fakeHostClient{
		listErr:     errors.New("list failed"),
		listStarted: make(chan struct{}, 1),
		releaseList: make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, time.Now)
	released := false
	t.Cleanup(func() {
		if !released {
			close(host.releaseList)
		}
	})

	refresher.RefreshSoon()
	select {
	case <-host.listStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for stale ListAuths call")
	}
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	close(host.releaseList)
	released = true
	refresher.wg.Wait()

	if got := host.logCallCount(); got != 0 {
		t.Fatalf("host log calls = %d, want no stale refresh log", got)
	}
}

func TestRefreshDueOnceFiltersMixedTier(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	highToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-high"})
	lowToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-low"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "high", AuthIndex: "idx-high", Provider: "codex"},
			{ID: "low", AuthIndex: "idx-low", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{
			"idx-high": json.RawMessage(`{"access_token":"access-high","id_token":"` + highToken + `"}`),
			"idx-low":  json.RawMessage(`{"access_token":"access-low","id_token":"` + lowToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.RecordCodexActivity(now)
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 7, AuthIDs: map[string]struct{}{"high": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })

	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatal(err)
	}
	if got := host.httpCallCount(); got != 2 {
		t.Fatalf("HTTP calls = %d, want quota/reset calls for admitted high only", got)
	}
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 1 || snapshot.Accounts[0].AuthID != "high" || snapshot.Accounts[0].Priority != 7 {
		t.Fatalf("accounts = %#v, want only high at CPA priority 7", snapshot.Accounts)
	}
}

func TestRefreshAuthDirectlyRejectsExcludedAuth(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	lowToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-low"})
	auth := pluginapi.HostAuthFileEntry{ID: "low", AuthIndex: "idx-low", Provider: "codex"}
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{auth},
		authJSON: map[string]json.RawMessage{"idx-low": json.RawMessage(`{"access_token":"access-low","id_token":"` + lowToken + `"}`)},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 9, AuthIDs: map[string]struct{}{"high": {}}})
	NewQuotaRefresher(host, store, func() time.Time { return now }).refreshAuth(auth)

	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("HTTP calls = %d, want 0 for direct excluded refresh", got)
	}
	if accounts := store.Snapshot(now).Accounts; len(accounts) != 0 {
		t.Fatalf("accounts = %#v, want no excluded account", accounts)
	}
}

func TestRefreshAuthDiscardsInFlightSuccessAfterPriorityGenerationChange(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	token := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	host := &fakeHostClient{
		authList:  []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Provider: "codex", Priority: 1}},
		authJSON:  map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"access-a","id_token":"` + token + `"}`)},
		httpBody:  []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		doStarted: make(chan struct{}, 1),
		releaseDo: make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	done := make(chan error, 1)
	go func() { done <- refresher.RefreshOnce() }()
	<-host.doStarted
	replaceDone := replaceAdmissionAsync(store, CPAAdmissionState{Observed: true, Priority: 9, AuthIDs: map[string]struct{}{"a": {}}})
	<-replaceDone
	close(host.releaseDo)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if accounts := store.Snapshot(now).Accounts; len(accounts) != 0 {
		t.Fatalf("stale generation committed accounts: %#v", accounts)
	}
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatal(err)
	}
	account := accountByAuthID(t, store.Snapshot(now), "a")
	if account.Priority != 9 {
		t.Fatalf("Priority = %d, want current CPA priority 9", account.Priority)
	}
}

func TestRefreshAuthDiscardsInFlightFailureAfterExclusion(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	token := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	host := &fakeHostClient{
		authList:   []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Provider: "codex"}},
		authJSON:   map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"access-a","id_token":"` + token + `"}`)},
		httpStatus: http.StatusForbidden,
		httpBody:   []byte(`{"error":"forbidden"}`),
		doStarted:  make(chan struct{}, 1),
		releaseDo:  make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	done := make(chan error, 1)
	go func() { done <- refresher.RefreshOnce() }()
	<-host.doStarted
	replaceDone := replaceAdmissionAsync(store, CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	<-replaceDone
	close(host.releaseDo)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 0 {
		t.Fatalf("stale failure reinserted account: %#v", snapshot.Accounts)
	}
	for _, entry := range snapshot.Logs {
		if entry.Event == "quota.refresh_failed" {
			t.Fatalf("stale failure log committed: %#v", entry)
		}
	}
}

func TestAdmissionChangeAfterQuotaPreventsResetCreditsRequest(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	token := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	quotaRelease := make(chan struct{})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"access-a","id_token":"` + token + `"}`)},
		responseByURL: map[string]pluginapi.HTTPResponse{
			chatGPTQuotaEndpoint: {StatusCode: http.StatusOK, Body: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600}}}`)},
			resetCreditsEndpoint: {StatusCode: http.StatusOK, Body: []byte(`{"available_count":0}`)},
		},
		startedByURL: make(chan string, 4),
		releaseByURL: map[string]chan struct{}{chatGPTQuotaEndpoint: quotaRelease},
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- refresher.RefreshOnce() }()
	waitForStartedURL(t, host.startedByURL, chatGPTQuotaEndpoint)
	replaceDone := replaceAdmissionAsync(store, CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	<-replaceDone
	close(quotaRelease)
	if err := <-refreshDone; err != nil {
		t.Fatal(err)
	}
	if urls := strings.Join(host.requestedURLs(), "\n"); strings.Contains(urls, resetCreditsEndpoint) {
		t.Fatalf("stale refresh started reset credits request:\n%s", urls)
	}
}

func TestAdmissionChangeAfterResetCreditsPreventsProbeRequest(t *testing.T) {
	resetAt := time.Date(2026, 6, 30, 10, 0, 0, 0, time.UTC)
	now := resetAt.Add(10 * time.Minute)
	seconds := int64(fiveHourSeconds)
	token := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	resetRelease := make(chan struct{})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"access-a","id_token":"` + token + `"}`)},
		responseByURL: map[string]pluginapi.HTTPResponse{
			chatGPTQuotaEndpoint:    {StatusCode: http.StatusOK, Body: []byte(`{"rate_limit":{"primary_window":{"used_percent":1,"limit_window_seconds":18000,"reset_after_seconds":18000}}}`)},
			resetCreditsEndpoint:    {StatusCode: http.StatusOK, Body: []byte(`{"available_count":0}`)},
			codexResetProbeEndpoint: {StatusCode: http.StatusOK, Body: []byte(`{"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`)},
		},
		startedByURL: make(chan string, 8),
		releaseByURL: map[string]chan struct{}{resetCreditsEndpoint: resetRelease},
	}
	cfg := DefaultConfig()
	cfg.EnableResetProbe = true
	store := NewPluginState(cfg)
	store.UpsertQuota(AccountState{
		AuthID: "a", AuthIndex: "idx-a", Provider: "codex", LastSuccessAt: resetAt.Add(-time.Hour),
		Quota:       ParsedQuota{FiveHour: &QuotaWindow{Kind: WindowFiveHour, LimitWindowSeconds: &seconds, ResetAt: resetAt}},
		ResetProbes: map[WindowKind]ResetProbeState{WindowFiveHour: {WindowKind: WindowFiveHour, WindowSeconds: fiveHourSeconds, ResetAt: resetAt, NextCheckAt: now, Status: ResetProbeStatusPending}},
	})
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- refresher.RefreshOnce() }()
	waitForStartedURL(t, host.startedByURL, resetCreditsEndpoint)
	replaceDone := replaceAdmissionAsync(store, CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	<-replaceDone
	close(resetRelease)
	if err := <-refreshDone; err != nil {
		t.Fatal(err)
	}
	if urls := strings.Join(host.requestedURLs(), "\n"); strings.Contains(urls, codexResetProbeEndpoint) {
		t.Fatalf("stale refresh started reset probe request:\n%s", urls)
	}
}

func TestAdmissionChangeDuringTokenRefreshPreventsSaveAuth(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	tokenRelease := make(chan struct{})
	host := &fakeHostClient{
		authList:      []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Name: "a.json", Provider: "codex"}},
		authJSON:      map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"old","refresh_token":"refresh","id_token":"` + idToken + `","account_id":"acct-a","expired":"` + now.Add(-time.Hour).Format(time.RFC3339) + `"}`)},
		responseByURL: map[string]pluginapi.HTTPResponse{codexTokenEndpoint: {StatusCode: http.StatusOK, Body: []byte(`{"access_token":"new","refresh_token":"new-refresh","id_token":"` + idToken + `","expires_in":3600}`)}},
		startedByURL:  make(chan string, 4),
		releaseByURL:  map[string]chan struct{}{codexTokenEndpoint: tokenRelease},
		saveStarted:   make(chan struct{}, 1),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- refresher.RefreshOnce() }()
	waitForStartedURL(t, host.startedByURL, codexTokenEndpoint)
	replaceDone := replaceAdmissionAsync(store, CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	<-replaceDone
	close(tokenRelease)
	if err := <-refreshDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-host.saveStarted:
		t.Fatal("SaveAuth started after token refresh lost admission")
	default:
	}
	if len(host.saved) != 0 {
		t.Fatalf("saved auths = %#v, want none", host.saved)
	}
}

func TestSaveAuthInProgressDoesNotBlockAdmissionReplacement(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	host := &fakeHostClient{
		authList:      []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Name: "a.json", Provider: "codex"}},
		authJSON:      map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"old","refresh_token":"refresh","id_token":"` + idToken + `","account_id":"acct-a","expired":"` + now.Add(-time.Hour).Format(time.RFC3339) + `"}`)},
		responseByURL: map[string]pluginapi.HTTPResponse{codexTokenEndpoint: {StatusCode: http.StatusOK, Body: []byte(`{"access_token":"new","refresh_token":"new-refresh","id_token":"` + idToken + `","expires_in":3600}`)}},
		saveStarted:   make(chan struct{}, 1),
		releaseSave:   make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- refresher.RefreshOnce() }()
	<-host.saveStarted
	replaceDone := replaceAdmissionAsync(store, CPAAdmissionState{Observed: true, Priority: 2, AuthIDs: map[string]struct{}{"b": {}}})
	select {
	case <-replaceDone:
	case <-time.After(time.Second):
		close(host.releaseSave)
		<-refreshDone
		t.Fatal("admission replacement blocked behind SaveAuth")
	}
	close(host.releaseSave)
	if err := <-refreshDone; err != nil {
		t.Fatal(err)
	}
	<-replaceDone
}

func TestRefreshOneRejectsOutsideAdmission(t *testing.T) {
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"high": {}}})
	err := NewQuotaRefresher(&fakeHostClient{}, store, time.Now).RefreshOneAuthID("low")
	if err == nil || !strings.Contains(err.Error(), "outside the active CPA priority tier") {
		t.Fatalf("error = %v", err)
	}
}

func TestStartDoesNotPollAllAccountsWhileIdle(t *testing.T) {
	cfg := DefaultConfig()
	cfg.QuotaRefreshInterval = 20 * time.Millisecond
	store := NewPluginState(cfg)
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"}},
	}
	refresher := NewQuotaRefresher(host, store, time.Now)

	refresher.Start()
	defer refresher.Stop()
	time.Sleep(80 * time.Millisecond)

	if got := host.listCallCount(); got != 0 {
		t.Fatalf("ListAuths calls = %d, want 0 while idle", got)
	}
}

func TestStartWakesAtRetryDueBeforeRefreshInterval(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.QuotaRefreshInterval = time.Hour
	cfg.RefreshRetryDelays = []time.Duration{20 * time.Millisecond}
	store := NewPluginState(cfg)
	store.RecordCodexActivity(now)
	store.RecordRefreshFailure("auth-1", "idx-1", RefreshFailureTransient, "temporary failure", now)

	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	refresher := newAdmittedQuotaRefresherForTest(host, store, time.Now)

	refresher.Start()
	defer refresher.Stop()

	if !waitUntil(500*time.Millisecond, func() bool { return host.listCallCount() > 0 }) {
		t.Fatalf("ListAuths calls = %d, want retry wake before quota_refresh_interval", host.listCallCount())
	}
}

func TestStartRecomputesDelayAfterAsyncRefreshSchedulesRetry(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.QuotaRefreshInterval = time.Hour
	cfg.RefreshRetryDelays = []time.Duration{20 * time.Millisecond}
	store := NewPluginState(cfg)
	store.RecordCodexActivity(now)

	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpStatus: http.StatusForbidden,
		httpBody:   []byte(`{"error":"temporary"}`),
	}
	refresher := newAdmittedQuotaRefresherForTest(host, store, time.Now)
	refresher.Start()
	defer refresher.Stop()

	time.Sleep(30 * time.Millisecond)
	if got := host.listCallCount(); got != 0 {
		t.Fatalf("ListAuths calls = %d, want loop sleeping on quota_refresh_interval before async refresh", got)
	}

	req := pluginapi.SchedulerPickRequest{
		Candidates: []pluginapi.SchedulerAuthCandidate{{ID: "auth-1", Provider: "codex", Priority: 10}},
	}
	admission, ok := HighestPriorityCodexAdmission(req)
	if !ok {
		t.Fatal("candidate admission missing")
	}
	version := store.ReplaceCPAAdmission(admission)
	refresher.RefreshDueCandidatesSoon(req, version)
	if !waitUntil(700*time.Millisecond, func() bool { return host.listCallCount() >= 2 }) {
		t.Fatalf("ListAuths calls = %d, want async refresh to wake loop for scheduled retry", host.listCallCount())
	}
}

func TestStartDormantDoesNotRefreshOrBusyLoop(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.QuotaRefreshInterval = time.Hour
	store := NewPluginState(cfg)
	store.RecordCodexActivity(now)
	account := weeklyAccount("auth-1", 5, now.Add(24*time.Hour), false)
	account.LastSuccessAt = now.Add(-6 * time.Hour)
	store.UpsertQuota(account)

	host := &fakeHostClient{}
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 5, AuthIDs: map[string]struct{}{"auth-1": {}}})
	refresher := NewQuotaRefresher(host, store, time.Now)
	refresher.Start()
	defer refresher.Stop()

	time.Sleep(150 * time.Millisecond)
	if got := host.listCallCount(); got != 0 {
		t.Fatalf("ListAuths calls = %d, want dormant normal refresh to remain stopped", got)
	}
}

func TestRefreshDueSuccessCompletesCircuitProbeWithoutRequeue(t *testing.T) {
	now := time.Date(2026, 6, 29, 9, 0, 0, 0, time.UTC)
	cfg := DefaultConfig()
	cfg.CircuitHalfOpenSuccessThreshold = 2
	store := NewPluginState(cfg)
	store.RecordCodexActivity(now)
	account := weeklyAccount("auth-1", 5, now.Add(24*time.Hour), false)
	account.AuthIndex = "idx-1"
	account.Circuit = CircuitBreakerState{
		State:        CircuitStateOpen,
		FailureCount: 1,
		NextProbeAt:  now.Add(-time.Minute),
	}
	store.UpsertQuota(account)

	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshDueOnce(); err != nil {
		t.Fatalf("RefreshDueOnce returned error: %v", err)
	}
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 1 {
		t.Fatalf("accounts = %#v, want one account", snapshot.Accounts)
	}
	updated := snapshot.Accounts[0]
	if updated.Circuit.State != CircuitStateHalfOpen || !updated.Circuit.NextProbeAt.IsZero() {
		t.Fatalf("circuit = %#v, want half-open with cleared probe time", updated.Circuit)
	}
	if due, reason := accountRefreshDue(updated, cfg, now); due || reason == "circuit_probe_due" {
		t.Fatalf("accountRefreshDue = %t, %q; want no repeated circuit probe", due, reason)
	}
}

func TestRefreshOnceLoadsCodexAuthAndQuota(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex", Email: "a@example.com", Priority: 7,
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	host.assertNoHeaderErrors(t)
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 1 {
		t.Fatalf("accounts = %d, want 1", len(snapshot.Accounts))
	}
	if snapshot.Accounts[0].ChatGPTAccountID != "acct-1" {
		t.Fatalf("account = %#v", snapshot.Accounts[0])
	}
	if snapshot.Accounts[0].LastError != "" {
		t.Fatalf("LastError = %q, want empty", snapshot.Accounts[0].LastError)
	}
	if snapshot.Accounts[0].LastSuccessAt.IsZero() {
		t.Fatalf("LastSuccessAt is zero, want successful refresh")
	}
	if snapshot.Accounts[0].Quota.FiveHour == nil {
		t.Fatalf("FiveHour quota is nil, want parsed quota")
	}
}

func TestRefreshOnceRefreshesExpiredAccessTokenAndSavesAuth(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	oldIDToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	newIDToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	quotaURL := "https://chatgpt.com/backend-api/wham/usage"
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Name: "codex-auth-1.json", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"old-access","refresh_token":"old-refresh","id_token":"` + oldIDToken + `","account_id":"acct-1","expired":"` + now.Add(-time.Hour).Format(time.RFC3339) + `"}`),
		},
		expectedAuthByAccount: map[string]string{
			"acct-1": "Bearer new-access",
		},
		responseByURL: map[string]pluginapi.HTTPResponse{
			codexTokenEndpoint: {
				StatusCode: http.StatusOK,
				Body:       []byte(`{"access_token":"new-access","refresh_token":"new-refresh","id_token":"` + newIDToken + `","expires_in":3600}`),
			},
			quotaURL: {
				StatusCode: http.StatusOK,
				Body:       []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
			},
			resetCreditsEndpoint: {
				StatusCode: http.StatusOK,
				Body:       []byte(`{"available_count":0,"credits":[]}`),
			},
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	host.assertNoHeaderErrors(t)
	saved := host.saved["codex-auth-1.json"]
	if len(saved) == 0 {
		t.Fatalf("saved auth is empty, want refreshed credential saved")
	}
	if !strings.Contains(string(saved), "new-access") || !strings.Contains(string(saved), "new-refresh") || strings.Contains(string(saved), "old-access") {
		t.Fatalf("saved auth JSON = %s, want new tokens without old access token", saved)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.LastError != "" || account.LastSuccessAt.IsZero() {
		t.Fatalf("account refresh state = %#v, want success", account)
	}
}

func TestRefreshTokenFailure401MarksAuthFailure(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	oldIDToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"old-access","refresh_token":"old-refresh","id_token":"` + oldIDToken + `","account_id":"acct-1","expired":"` + now.Add(-time.Hour).Format(time.RFC3339) + `"}`),
		},
		responseByURL: map[string]pluginapi.HTTPResponse{
			codexTokenEndpoint: {StatusCode: http.StatusUnauthorized, Body: []byte(`{"error":"invalid_grant"}`)},
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if !account.Refresh.AuthFailure {
		t.Fatalf("AuthFailure = false, want true: %#v", account.Refresh)
	}
	if !account.Refresh.NextRetryAt.IsZero() {
		t.Fatalf("NextRetryAt = %s, want zero", account.Refresh.NextRetryAt)
	}
}

func TestRefreshTokenFailure400InvalidGrantMarksAuthFailure(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	oldIDToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"old-access","refresh_token":"old-refresh","id_token":"` + oldIDToken + `","account_id":"acct-1","expired":"` + now.Add(-time.Hour).Format(time.RFC3339) + `"}`),
		},
		responseByURL: map[string]pluginapi.HTTPResponse{
			codexTokenEndpoint: {StatusCode: http.StatusBadRequest, Body: []byte(`{"error":"invalid_grant"}`)},
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if !account.Refresh.AuthFailure {
		t.Fatalf("AuthFailure = false, want true: %#v", account.Refresh)
	}
	if !account.Refresh.NextRetryAt.IsZero() {
		t.Fatalf("NextRetryAt = %s, want zero", account.Refresh.NextRetryAt)
	}
}

func TestRefreshTokenFailure403SchedulesRetry(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	oldIDToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"old-access","refresh_token":"old-refresh","id_token":"` + oldIDToken + `","account_id":"acct-1","expired":"` + now.Add(-time.Hour).Format(time.RFC3339) + `"}`),
		},
		responseByURL: map[string]pluginapi.HTTPResponse{
			codexTokenEndpoint: {StatusCode: http.StatusForbidden, Body: []byte(`{"error":"forbidden"}`)},
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.Refresh.AuthFailure {
		t.Fatalf("AuthFailure = true, want false: %#v", account.Refresh)
	}
	if !account.Refresh.NextRetryAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("NextRetryAt = %s, want %s", account.Refresh.NextRetryAt, now.Add(time.Minute))
	}
}

func TestRefreshOnceLoadsResetCreditsFromDedicatedEndpoint(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	quotaURL := "https://chatgpt.com/backend-api/wham/usage"
	resetURL := "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits"
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		responseByURL: map[string]pluginapi.HTTPResponse{
			quotaURL: {
				StatusCode: http.StatusOK,
				Body:       []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
			},
			resetURL: {
				StatusCode: http.StatusOK,
				Body:       []byte(`{"available_count":2,"total_earned_count":3,"credits":[{"id":"credit-1","status":"available","granted_at":"2026-06-01T00:00:00Z","expires_at":"2026-07-01T00:00:00Z"}]}`),
			},
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	urls := strings.Join(host.requestedURLs(), ",")
	if !strings.Contains(urls, quotaURL) || !strings.Contains(urls, resetURL) {
		t.Fatalf("requested URLs = %s", urls)
	}
	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.Quota.ResetCreditsAvailableCount == nil || *account.Quota.ResetCreditsAvailableCount != 2 {
		t.Fatalf("available reset credits = %#v", account.Quota.ResetCreditsAvailableCount)
	}
	if account.Quota.ResetCreditsTotalEarnedCount == nil || *account.Quota.ResetCreditsTotalEarnedCount != 3 {
		t.Fatalf("total reset credits = %#v", account.Quota.ResetCreditsTotalEarnedCount)
	}
	if len(account.Quota.ResetCredits) != 1 || account.Quota.ResetCredits[0].ID != "credit-1" {
		t.Fatalf("reset credits = %#v", account.Quota.ResetCredits)
	}
}

func TestRefreshOneAuthIDOnlyRefreshesRequestedAccount(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken1 := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	idToken2 := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-2"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "auth-1", AuthIndex: "idx-1", Provider: "codex"},
			{ID: "auth-2", AuthIndex: "idx-2", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken1 + `"}`),
			"idx-2": json.RawMessage(`{"access_token":"access-2","id_token":"` + idToken2 + `"}`),
		},
		expectedAuthByAccount: map[string]string{
			"acct-2": "Bearer access-2",
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 0, AuthIDs: map[string]struct{}{"auth-2": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })

	if err := refresher.RefreshOneAuthID("auth-2"); err != nil {
		t.Fatalf("RefreshOneAuthID returned error: %v", err)
	}

	host.assertNoHeaderErrors(t)
	if calls := host.httpCallCount(); calls != 2 {
		t.Fatalf("http calls = %d, want 2", calls)
	}
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 1 || snapshot.Accounts[0].AuthID != "auth-2" {
		t.Fatalf("accounts = %#v, want only auth-2", snapshot.Accounts)
	}
}

func TestRefreshOnceSkipsIneligibleAuthEntries(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "disabled", AuthIndex: "idx-disabled", Provider: "codex", Disabled: true},
			{ID: "unavailable", AuthIndex: "idx-unavailable", Provider: "codex", Unavailable: true},
			{ID: "other", AuthIndex: "idx-other", Provider: "openai"},
			{ID: "missing-index", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	if got := host.httpCalls; got != 0 {
		t.Fatalf("http calls = %d, want 0", got)
	}
}

func TestRefreshOnceRecordsRedactedErrorWithoutTokenLeak(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"secret-access-1","id_token":"bad-token"}`),
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 1 {
		t.Fatalf("accounts = %d, want 1", len(snapshot.Accounts))
	}
	if snapshot.Accounts[0].LastError == "" {
		t.Fatalf("LastError empty, want redacted error")
	}
	if strings.Contains(snapshot.Accounts[0].LastError, "secret-access-1") {
		t.Fatalf("LastError leaked token: %q", snapshot.Accounts[0].LastError)
	}
}

func TestRefreshOnceMissingAccessTokenRecordsErrorWithoutQuotaSuccess(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1", "nonce": "token-ish-claim"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.LastError == "" {
		t.Fatalf("LastError empty, want missing access_token error")
	}
	if strings.Contains(account.LastError, idToken) || strings.Contains(account.LastError, "token-ish-claim") {
		t.Fatalf("LastError leaked token-ish content: %q", account.LastError)
	}
	if !account.LastSuccessAt.IsZero() {
		t.Fatalf("LastSuccessAt = %v, want zero", account.LastSuccessAt)
	}
	if account.Quota.FiveHour != nil {
		t.Fatalf("FiveHour quota = %#v, want nil", account.Quota.FiveHour)
	}
	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("http calls = %d, want 0", got)
	}
}

func TestRefreshOnceMissingChatGPTAccountIDRecordsErrorWithoutQuotaSuccess(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"sub": "user-1", "nonce": "token-ish-claim"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"secret-access-missing-account","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.LastError != "" {
		t.Fatalf("unresolved identity was treated as refresh failure: %q", account.LastError)
	}
	if !account.LastSuccessAt.IsZero() {
		t.Fatalf("LastSuccessAt = %v, want zero", account.LastSuccessAt)
	}
	if account.Quota.FiveHour != nil {
		t.Fatalf("FiveHour quota = %#v, want nil", account.Quota.FiveHour)
	}
	if got := host.httpCallCount(); got != 0 {
		t.Fatalf("http calls = %d, want 0", got)
	}
}

func TestRefreshOnceHTTPNon2xxRecordsRedactedErrorWithoutQuotaSuccess(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpStatus: http.StatusUnauthorized,
		httpBody:   []byte(`upstream rejected access-1`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	host.assertNoHeaderErrors(t)

	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.LastError == "" {
		t.Fatalf("LastError empty, want HTTP status error")
	}
	if strings.Contains(account.LastError, "access-1") {
		t.Fatalf("LastError leaked token: %q", account.LastError)
	}
	if !account.LastSuccessAt.IsZero() {
		t.Fatalf("LastSuccessAt = %v, want zero", account.LastSuccessAt)
	}
	if account.Quota.FiveHour != nil {
		t.Fatalf("FiveHour quota = %#v, want nil", account.Quota.FiveHour)
	}
}

func TestRefreshFailure401MarksAuthFailureWithoutRetry(t *testing.T) {
	now := time.Date(2026, 6, 27, 10, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpStatus: http.StatusUnauthorized,
		httpBody:   []byte(`{"error":"expired"}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.Refresh.LastFailureKind != RefreshFailureAuth {
		t.Fatalf("LastFailureKind = %q, want auth", account.Refresh.LastFailureKind)
	}
	if !account.Refresh.AuthFailure {
		t.Fatal("AuthFailure = false, want true")
	}
	if !account.Refresh.NextRetryAt.IsZero() {
		t.Fatalf("NextRetryAt = %s, want zero", account.Refresh.NextRetryAt)
	}
}

func TestRefreshFailure403SchedulesTransientRetry(t *testing.T) {
	now := time.Date(2026, 6, 27, 10, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpStatus: http.StatusForbidden,
		httpBody:   []byte(`{"error":"forbidden"}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.Refresh.LastFailureKind != RefreshFailureTransient {
		t.Fatalf("LastFailureKind = %q, want transient", account.Refresh.LastFailureKind)
	}
	if account.Refresh.AuthFailure {
		t.Fatal("AuthFailure = true, want false")
	}
	if !account.Refresh.NextRetryAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("NextRetryAt = %s, want %s", account.Refresh.NextRetryAt, now.Add(time.Minute))
	}
}

func TestRefreshOnceFailurePreservesPriorSuccessfulQuota(t *testing.T) {
	firstNow := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	secondNow := firstNow.Add(2 * time.Minute)
	currentNow := firstNow
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody: []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return currentNow })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("first RefreshOnce returned error: %v", err)
	}
	before := accountByAuthID(t, store.Snapshot(firstNow), "auth-1")
	if before.Quota.FiveHour == nil || before.LastSuccessAt.IsZero() || before.Family != AccountFamilyWeekly {
		t.Fatalf("initial refresh did not populate quota: %#v", before)
	}

	currentNow = secondNow
	host.httpStatus = http.StatusUnauthorized
	host.httpBody = []byte(`{"Authorization":"Bearer leaked-token","Cookie":"session=leaked-cookie","access_token" : "leaked-access"}`)
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("second RefreshOnce returned error: %v", err)
	}

	after := accountByAuthID(t, store.Snapshot(secondNow), "auth-1")
	if after.LastError == "" {
		t.Fatalf("LastError empty, want failed refresh metadata")
	}
	for _, leaked := range []string{"leaked-token", "leaked-cookie", "leaked-access"} {
		if strings.Contains(after.LastError, leaked) {
			t.Fatalf("LastError leaked %q: %q", leaked, after.LastError)
		}
	}
	if after.LastSuccessAt != before.LastSuccessAt {
		t.Fatalf("LastSuccessAt = %v, want preserved %v", after.LastSuccessAt, before.LastSuccessAt)
	}
	if after.Family != before.Family {
		t.Fatalf("Family = %q, want preserved %q", after.Family, before.Family)
	}
	if after.Quota.FiveHour == nil || before.Quota.FiveHour == nil || *after.Quota.FiveHour.UsedPercent != *before.Quota.FiveHour.UsedPercent {
		t.Fatalf("quota not preserved after failure: before=%#v after=%#v", before.Quota.FiveHour, after.Quota.FiveHour)
	}
}

func TestRefreshOnceNon2xxStoresBoundedSanitizedSummary(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	longBody := strings.Repeat("x", 400)
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpStatus: http.StatusForbidden,
		httpBody: []byte(`{
			"Authorization": "Bearer json-secret",
			"Cookie": "session=json-cookie",
			"ACCESS_TOKEN" : "json-access",
			"id_token": "json-id-token",
			"raw": "Authorization: Bearer raw-secret Cookie: session=raw-cookie access_token = raw-access Cookie: session=secret-session; csrf=secret-csrf",
			"detail": "` + longBody + `"
		}`),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}

	account := accountByAuthID(t, store.Snapshot(now), "auth-1")
	if account.LastError == "" {
		t.Fatal("LastError empty, want non-2xx summary")
	}
	for _, leaked := range []string{"json-secret", "json-cookie", "json-access", "json-id-token", "raw-secret", "raw-cookie", "raw-access", "secret-session", "secret-csrf"} {
		if strings.Contains(account.LastError, leaked) {
			t.Fatalf("LastError leaked %q: %q", leaked, account.LastError)
		}
	}
	if strings.Contains(account.LastError, longBody) {
		t.Fatalf("LastError contains raw long body: %q", account.LastError)
	}
	if len(account.LastError) > 360 {
		t.Fatalf("LastError length = %d, want bounded summary: %q", len(account.LastError), account.LastError)
	}
}

func TestRedactSecretsRedactsFullRawCookieHeader(t *testing.T) {
	redacted := redactSecrets("Cookie: session=secret-session; csrf=secret-csrf")
	for _, leaked := range []string{"secret-session", "secret-csrf"} {
		if strings.Contains(redacted, leaked) {
			t.Fatalf("redactSecrets leaked %q: %q", leaked, redacted)
		}
	}
}

func TestRefreshOnceContinuesAfterOneAccountFails(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken2 := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-2"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "auth-fail", AuthIndex: "idx-fail", Provider: "codex"},
			{ID: "auth-ok", AuthIndex: "idx-ok", Provider: "codex"},
		},
		authJSON: map[string]json.RawMessage{
			"idx-fail": json.RawMessage(`{"access_token":"secret-access-fail","id_token":"bad-token"}`),
			"idx-ok":   json.RawMessage(`{"access_token":"access-2","id_token":"` + idToken2 + `"}`),
		},
		expectedAuthByAccount: map[string]string{
			"acct-2": "Bearer access-2",
		},
		responseByAccount: map[string]pluginapi.HTTPResponse{
			"acct-2": {
				StatusCode: http.StatusOK,
				Headers:    http.Header{},
				Body:       []byte(`{"rate_limit":{"primary_window":{"used_percent":30,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":40,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
			},
		},
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })
	if err := refresher.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce returned error: %v", err)
	}
	host.assertNoHeaderErrors(t)

	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 2 {
		t.Fatalf("accounts = %d, want 2", len(snapshot.Accounts))
	}
	failed := accountByAuthID(t, snapshot, "auth-fail")
	if failed.LastError == "" {
		t.Fatalf("failed account LastError empty")
	}
	if strings.Contains(failed.LastError, "secret-access-fail") {
		t.Fatalf("failed account LastError leaked token: %q", failed.LastError)
	}
	success := accountByAuthID(t, snapshot, "auth-ok")
	if success.LastError != "" {
		t.Fatalf("success account LastError = %q, want empty", success.LastError)
	}
	if success.LastSuccessAt.IsZero() || success.Quota.FiveHour == nil {
		t.Fatalf("success account was not refreshed: %#v", success)
	}
}

func TestRefreshOnceHonorsMaxRefreshConcurrency(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	auths := []pluginapi.HostAuthFileEntry{}
	authJSON := map[string]json.RawMessage{}
	expected := map[string]string{}
	responses := map[string]pluginapi.HTTPResponse{}
	for i := 1; i <= 5; i++ {
		authID := fmt.Sprintf("auth-%d", i)
		authIndex := fmt.Sprintf("idx-%d", i)
		accountID := fmt.Sprintf("acct-%d", i)
		accessToken := fmt.Sprintf("access-%d", i)
		idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": accountID})
		auths = append(auths, pluginapi.HostAuthFileEntry{
			ID: authID, AuthIndex: authIndex, Provider: "codex",
		})
		authJSON[authIndex] = json.RawMessage(`{"access_token":"` + accessToken + `","id_token":"` + idToken + `"}`)
		expected[accountID] = "Bearer " + accessToken
		responses[accountID] = pluginapi.HTTPResponse{
			StatusCode: http.StatusOK,
			Headers:    http.Header{},
			Body:       []byte(`{"rate_limit":{"primary_window":{"used_percent":30,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":40,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		}
	}
	host := &fakeHostClient{
		authList:              auths,
		authJSON:              authJSON,
		expectedAuthByAccount: expected,
		responseByAccount:     responses,
		doStarted:             make(chan struct{}, len(auths)),
		releaseDo:             make(chan struct{}),
	}
	cfg := DefaultConfig()
	cfg.MaxRefreshConcurrency = 2
	store := NewPluginState(cfg)
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	done := make(chan error, 1)
	go func() {
		done <- refresher.RefreshOnce()
	}()

	for i := 0; i < cfg.MaxRefreshConcurrency; i++ {
		select {
		case <-host.doStarted:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for HTTP call %d to start", i+1)
		}
	}
	if got := host.activeHTTPCount(); got != cfg.MaxRefreshConcurrency {
		t.Fatalf("active HTTP = %d, want %d concurrent calls", got, cfg.MaxRefreshConcurrency)
	}
	select {
	case <-host.doStarted:
		t.Fatalf("third HTTP call started before a concurrency slot was released")
	case <-time.After(50 * time.Millisecond):
	}

	for i := 0; i < len(auths); i++ {
		host.releaseDo <- struct{}{}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RefreshOnce returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for RefreshOnce to finish")
	}

	if got := host.maxActiveHTTP(); got != cfg.MaxRefreshConcurrency {
		t.Fatalf("max active HTTP = %d, want %d", got, cfg.MaxRefreshConcurrency)
	}
	if got := host.httpCallCount(); got != len(auths)*2 {
		t.Fatalf("http calls = %d, want %d", got, len(auths)*2)
	}
	host.assertNoHeaderErrors(t)
}

func TestRefreshSoonDoesNotOverlapRefreshes(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody:   []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		doStarted:  make(chan struct{}, 1),
		releaseDo:  make(chan struct{}),
		httpStatus: http.StatusOK,
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	refresher.RefreshSoon()
	select {
	case <-host.doStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first refresh to start")
	}
	for i := 0; i < 10; i++ {
		refresher.RefreshSoon()
	}
	if !waitUntil(time.Second, func() bool { return host.httpCallCount() == 1 }) {
		t.Fatalf("http calls = %d, want 1 while refresh is active", host.httpCallCount())
	}
	host.releaseDo <- struct{}{}
	if !waitUntil(time.Second, func() bool { return host.activeHTTPCount() == 0 }) {
		t.Fatalf("active HTTP = %d, want 0 after releasing request", host.activeHTTPCount())
	}
	if host.maxActiveHTTP() != 1 {
		t.Fatalf("max active HTTP = %d, want 1", host.maxActiveHTTP())
	}
	host.assertNoHeaderErrors(t)
}

func TestRefreshDueCandidatesSoonKeepsNewestAdmissionWhenOlderCallbackArrivesLast(t *testing.T) {
	now := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	bToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-b"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{ID: "b", AuthIndex: "idx-b", Provider: "codex"}},
		authJSON: map[string]json.RawMessage{
			"idx-b": json.RawMessage(`{"access_token":"access-b","id_token":"` + bToken + `"}`),
		},
		httpBody:    []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		listStarted: make(chan struct{}, 1),
		releaseList: make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	requestA := pluginapi.SchedulerPickRequest{Provider: "codex", Candidates: []pluginapi.SchedulerAuthCandidate{{ID: "a", Provider: "codex", Priority: 1}}}
	requestB := pluginapi.SchedulerPickRequest{Provider: "codex", Candidates: []pluginapi.SchedulerAuthCandidate{{ID: "b", Provider: "codex", Priority: 2}}}
	admissionA, _ := HighestPriorityCodexAdmission(requestA)
	admissionB, _ := HighestPriorityCodexAdmission(requestB)
	versionA := store.ReplaceCPAAdmission(admissionA)
	store.RecordCodexActivity(now)
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })
	released := false
	t.Cleanup(func() {
		if !released {
			close(host.releaseList)
		}
	})

	refresher.RefreshSoon()
	select {
	case <-host.listStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active refresh ListAuths call")
	}
	versionB := store.ReplaceCPAAdmission(admissionB)
	refresher.RefreshDueCandidatesSoon(requestB, versionB)
	refresher.RefreshDueCandidatesSoon(requestA, versionA)
	close(host.releaseList)
	released = true
	refresher.wg.Wait()

	if got := host.listCallCount(); got != 2 {
		t.Fatalf("ListAuths calls = %d, want newest admission callback retained", got)
	}
	snapshot := store.Snapshot(now)
	if len(snapshot.Accounts) != 1 || snapshot.Accounts[0].AuthID != "b" {
		t.Fatalf("accounts = %#v, want newest admission B refreshed", snapshot.Accounts)
	}
}

func TestRefreshOneSoonDoesNotOverlapRefreshes(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody:   []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		doStarted:  make(chan struct{}, 1),
		releaseDo:  make(chan struct{}),
		httpStatus: http.StatusOK,
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 0, AuthIDs: map[string]struct{}{"auth-1": {}}})
	refresher := NewQuotaRefresher(host, store, func() time.Time { return now })

	refresher.RefreshOneSoon("auth-1")
	select {
	case <-host.doStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first refresh to start")
	}
	released := false
	defer func() {
		if !released {
			close(host.releaseDo)
		}
	}()
	for i := 0; i < 10; i++ {
		refresher.RefreshOneSoon("auth-1")
	}
	time.Sleep(50 * time.Millisecond)
	if got := host.httpCallCount(); got != 1 {
		t.Fatalf("http calls = %d, want 1 while refresh is active", got)
	}
	if got := host.maxActiveHTTP(); got != 1 {
		t.Fatalf("max active HTTP = %d, want 1 while refresh is active", got)
	}
	close(host.releaseDo)
	released = true
	if !waitUntil(time.Second, func() bool { return host.activeHTTPCount() == 0 }) {
		t.Fatalf("active HTTP = %d, want 0 after releasing request", host.activeHTTPCount())
	}
	host.assertNoHeaderErrors(t)
}

func TestStopWaitsForActiveRefreshSoon(t *testing.T) {
	now := time.Date(2026, 6, 21, 9, 0, 0, 0, time.UTC)
	idToken := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-1"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{{
			ID: "auth-1", AuthIndex: "idx-1", Provider: "codex",
		}},
		authJSON: map[string]json.RawMessage{
			"idx-1": json.RawMessage(`{"access_token":"access-1","id_token":"` + idToken + `"}`),
		},
		httpBody:  []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		doStarted: make(chan struct{}, 1),
		releaseDo: make(chan struct{}),
	}
	store := NewPluginState(DefaultConfig())
	refresher := newAdmittedQuotaRefresherForTest(host, store, func() time.Time { return now })

	refresher.RefreshSoon()
	select {
	case <-host.doStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for refresh to start")
	}

	stopped := make(chan struct{})
	go func() {
		refresher.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("Stop returned while refresh was still blocked")
	case <-time.After(50 * time.Millisecond):
	}
	host.releaseDo <- struct{}{}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after refresh completed")
	}
	host.assertNoHeaderErrors(t)
}

func waitUntil(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return condition()
}

func newProductionRefreshTestRuntime(t *testing.T, now time.Time, host *sequenceProbeHost, enableProbe bool) *QuotaRefresher {
	t.Helper()
	cfg := DefaultConfig()
	cfg.EnableResetProbe = enableProbe
	state := NewPluginState(cfg)
	state.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 9, AuthIDs: map[string]struct{}{"a": {}}})
	roster := HostRosterSnapshot{
		Capability:        CapabilityA,
		Confirmed:         true,
		BackgroundAllowed: true,
		Health:            RosterHealthy,
		Entries:           []RosterEntry{{ID: "a", AuthIndex: "idx", Provider: "codex", Priority: intPtr(9)}},
	}
	adapter := &rosterCredentialHost{host: host, roster: roster}
	r, err := NewProductionQuotaRefresher(host, state, adapter, roster, filepath.Join(t.TempDir(), "state.json"), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	adapter.bindings = r.bindings
	r.coordinator.opts.PropagationWait = func(context.Context, time.Duration) error { return nil }
	if _, _, err := r.BootstrapBinding(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	return r
}

func TestLegacyRefreshClearsTemporaryExhaustedOnShiftedHealthyWindow(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-10 * time.Minute),
		QuotaReadStartedAt: now.Add(-10 * time.Minute),
		QuotaObservedAt:    now.Add(-10 * time.Minute),
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-time.Minute),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})
	publishSchedulerState(r.state, map[string]struct{}{"a": {}}, now)

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}

	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 {
		t.Fatalf("accounts len = %d, want 1", len(accounts))
	}
	if accounts[0].TemporaryExhausted || !accounts[0].TemporaryResetAt.IsZero() {
		t.Fatalf("TemporaryExhausted=%v TemporaryResetAt=%v, want cleared", accounts[0].TemporaryExhausted, accounts[0].TemporaryResetAt)
	}

	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	recovery, ok := persisted.QuotaRecoveries["a"]
	if !ok {
		t.Fatalf("QuotaRecoveries missing key \"a\": %#v", persisted.QuotaRecoveries)
	}
	if recovery.Observation.Source != "probe" {
		t.Fatalf("recovery source = %q, want \"probe\"", recovery.Observation.Source)
	}

	pub := publishedSchedulerSnapshot.Load()
	if pub == nil || len(pub.Accounts) != 1 || pub.Accounts[0].TemporaryUnavailable {
		t.Fatalf("published snapshot = %#v, want TemporaryUnavailable=false", pub)
	}
}

func TestLegacyRefreshPreservesTemporaryExhaustedOnConcurrentFailure(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.gateDoURL = DefaultConfig().QuotaEndpoint
	host.doStarted = make(chan struct{})
	host.releaseDo = make(chan struct{})
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-10 * time.Minute),
		QuotaReadStartedAt: now.Add(-10 * time.Minute),
		QuotaObservedAt:    now.Add(-10 * time.Minute),
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	done := make(chan error, 1)
	go func() { done <- r.RefreshOnce() }()

	select {
	case <-host.doStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for quota request to start")
	}
	// 在读取开始后注入同刻/更新的配额失败，模拟在途并发失败。
	r.state.MarkAccountTemporaryExhausted("a", oldReset, "usage_limit_reached", now)
	close(host.releaseDo)

	if err := <-done; err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || !accounts[0].TemporaryExhausted {
		t.Fatalf("accounts = %#v, want TemporaryExhausted=true preserved", accounts)
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.QuotaRecoveries) != 0 {
		t.Fatalf("QuotaRecoveries = %#v, want empty on concurrent failure", persisted.QuotaRecoveries)
	}
}

func TestLegacyRefreshPreservesTemporaryExhaustedWhenWindowUnshifted(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":95,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, oldReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-10 * time.Minute),
		QuotaReadStartedAt: now.Add(-10 * time.Minute),
		QuotaObservedAt:    now.Add(-10 * time.Minute),
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-time.Minute),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || !accounts[0].TemporaryExhausted || !accounts[0].TemporaryResetAt.Equal(oldReset) {
		t.Fatalf("accounts = %#v, want TemporaryExhausted preserved on unshifted window", accounts)
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.QuotaRecoveries) != 0 {
		t.Fatalf("QuotaRecoveries = %#v, want empty when window unshifted", persisted.QuotaRecoveries)
	}
}

func TestLegacyRefreshClearsExpiredTemporaryExhaustedOnHealthyQuota(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	expiredReset := now.Add(-10 * time.Minute)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-2 * time.Hour),
		QuotaReadStartedAt: now.Add(-2 * time.Hour),
		QuotaObservedAt:    now.Add(-2 * time.Hour),
		TemporaryExhausted: true,
		TemporaryResetAt:   expiredReset,
		QuotaFailureAt:     now.Add(-time.Hour),
	})

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || accounts[0].TemporaryExhausted || !accounts[0].TemporaryResetAt.IsZero() {
		t.Fatalf("accounts = %#v, want expired TemporaryExhausted cleared", accounts)
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	recovery, ok := persisted.QuotaRecoveries["a"]
	if !ok || recovery.Observation.Source != "probe" {
		t.Fatalf("QuotaRecoveries = %#v, want queued probe recovery", persisted.QuotaRecoveries)
	}
}

func TestRefreshManualBehavior(t *testing.T) {
	t.Run("keeps dormant, zero write side effects, and clears in-memory temporary exhausted", func(t *testing.T) {
		now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
		oldReset := now.Add(2 * time.Hour)
		newFiveReset := now.Add(5 * time.Hour)
		weeklyReset := now.Add(6 * 24 * time.Hour)
		host := newProbeFixtureHost()
		host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
		r := newProductionRefreshTestRuntime(t, now, host, true)
		r.state.UpsertQuota(AccountState{
			AuthID:             "a",
			AuthIndex:          "idx",
			Provider:           "codex",
			LastSuccessAt:      now.Add(-10 * time.Minute),
			QuotaReadStartedAt: now.Add(-10 * time.Minute),
			QuotaObservedAt:    now.Add(-10 * time.Minute),
			TemporaryExhausted: true,
			TemporaryResetAt:   oldReset,
			QuotaFailureAt:     now.Add(-time.Minute),
			FailureFiveResetAt: oldReset,
			Quota: ParsedQuota{
				FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
				LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
			},
		})
		if mode := r.refreshController.Mode(now); mode != RefreshModeDormant {
			t.Fatalf("initial mode = %q, want Dormant", mode)
		}

		if err := r.RefreshManual(context.Background()); err != nil {
			t.Fatalf("RefreshManual() error = %v", err)
		}
		if mode := r.refreshController.Mode(now); mode != RefreshModeDormant {
			t.Fatalf("mode after RefreshManual = %q, want Dormant", mode)
		}
		if hasPendingProbeWindows(r.probeController.Snapshot()) {
			t.Fatal("RefreshManual armed pending probe window, want zero probe side effects")
		}
		persisted, err := r.runtimeStore.PersistentSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if len(persisted.QuotaRecoveries) != 0 {
			t.Fatalf("QuotaRecoveries = %#v, want empty on read-only snapshot refresh", persisted.QuotaRecoveries)
		}
		accounts := r.state.Snapshot(now).Accounts
		if len(accounts) != 1 || accounts[0].TemporaryExhausted || !accounts[0].TemporaryResetAt.IsZero() {
			t.Fatalf("accounts = %#v, want in-memory TemporaryExhausted cleared", accounts)
		}
		host.mu.Lock()
		requests := append([]pluginapi.HTTPRequest(nil), host.requests...)
		host.mu.Unlock()
		for _, req := range requests {
			if req.URL == codexResetProbeEndpoint {
				t.Fatalf("RefreshManual sent probe POST %q, want skipped", req.URL)
			}
		}
	})

	t.Run("coalesces concurrent calls", func(t *testing.T) {
		now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
		newFiveReset := now.Add(5 * time.Hour)
		weeklyReset := now.Add(6 * 24 * time.Hour)
		host := newProbeFixtureHost()
		host.gateDoURL = DefaultConfig().QuotaEndpoint
		host.doStarted = make(chan struct{})
		host.releaseDo = make(chan struct{})
		host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
		r := newProductionRefreshTestRuntime(t, now, host, false)

		err1 := make(chan error, 1)
		err2 := make(chan error, 1)
		go func() { err1 <- r.RefreshManual(context.Background()) }()
		select {
		case <-host.doStarted:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for first RefreshManual")
		}
		go func() { err2 <- r.RefreshManual(context.Background()) }()
		time.Sleep(30 * time.Millisecond)

		close(host.releaseDo)
		if e1 := <-err1; e1 != nil {
			t.Fatalf("first RefreshManual error = %v", e1)
		}
		if e2 := <-err2; e2 != nil {
			t.Fatalf("second RefreshManual error = %v", e2)
		}

		host.mu.Lock()
		quotaCalls := 0
		for _, url := range host.urls {
			if url == DefaultConfig().QuotaEndpoint {
				quotaCalls++
			}
		}
		host.mu.Unlock()
		if quotaCalls != 1 {
			t.Fatalf("quota calls = %d, want 1 coalesced full refresh", quotaCalls)
		}
	})

	t.Run("returns promptly on context cancel", func(t *testing.T) {
		now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
		newFiveReset := now.Add(5 * time.Hour)
		weeklyReset := now.Add(6 * 24 * time.Hour)
		host := newProbeFixtureHost()
		host.gateDoURL = DefaultConfig().QuotaEndpoint
		host.doStarted = make(chan struct{})
		host.releaseDo = make(chan struct{})
		released := false
		t.Cleanup(func() {
			if !released {
				close(host.releaseDo)
			}
		})
		host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
		r := newProductionRefreshTestRuntime(t, now, host, false)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- r.RefreshManual(ctx) }()

		select {
		case <-host.doStarted:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for RefreshManual HTTP call")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("RefreshManual error = %v, want context.Canceled", err)
			}
		case <-time.After(200 * time.Millisecond):
			t.Fatal("RefreshManual blocked after context cancellation")
		}
		close(host.releaseDo)
		released = true
	})
}

type saveCountingProbeHost struct {
	*sequenceProbeHost
	saveMu    sync.Mutex
	saveCalls int
}

func (h *saveCountingProbeHost) SaveAuth(name string, raw json.RawMessage) error {
	h.saveMu.Lock()
	h.saveCalls++
	h.saveMu.Unlock()
	return h.sequenceProbeHost.SaveAuth(name, raw)
}

func (h *saveCountingProbeHost) saveCount() int {
	h.saveMu.Lock()
	defer h.saveMu.Unlock()
	return h.saveCalls
}

func TestRefreshManualSkipsExpiredAccessTokenRefresh(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	expiredAt := now.Add(-time.Hour).Format(time.RFC3339)
	baseHost := newProbeFixtureHost()
	baseHost.auth.JSON = json.RawMessage(fmt.Sprintf(`{"access_token":"old-access","refresh_token":"refresh","account_id":"acct","expired":%q}`, expiredAt))
	host := &saveCountingProbeHost{sequenceProbeHost: baseHost}

	cfg := DefaultConfig()
	state := NewPluginState(cfg)
	state.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 9, AuthIDs: map[string]struct{}{"a": {}}})
	roster := HostRosterSnapshot{
		Capability:        CapabilityA,
		Confirmed:         true,
		BackgroundAllowed: true,
		Health:            RosterHealthy,
		Entries:           []RosterEntry{{ID: "a", AuthIndex: "idx", Provider: "codex", Priority: intPtr(9)}},
	}
	adapter := &rosterCredentialHost{host: host, roster: roster}
	r, err := NewProductionQuotaRefresher(host, state, adapter, roster, filepath.Join(t.TempDir(), "state.json"), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	adapter.bindings = r.bindings
	r.coordinator.opts.PropagationWait = func(context.Context, time.Duration) error { return nil }
	if _, _, err := r.BootstrapBinding(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)

	prevSuccess := now.Add(-10 * time.Minute)
	used := 25.0
	r.state.UpsertQuota(AccountState{
		AuthID:          "a",
		AuthIndex:       "idx",
		Provider:        "codex",
		LastSuccessAt:   prevSuccess,
		QuotaObservedAt: prevSuccess,
		Quota: ParsedQuota{
			FiveHour: &QuotaWindow{Kind: WindowFiveHour, UsedPercent: &used, ResetAt: now.Add(4 * time.Hour)},
		},
	})

	if err := r.RefreshManual(context.Background()); err != nil {
		t.Fatalf("RefreshManual() error = %v", err)
	}
	if host.saveCount() != 0 {
		t.Fatalf("SaveAuth calls = %d, want 0", host.saveCount())
	}
	baseHost.mu.Lock()
	urls := append([]string(nil), baseHost.urls...)
	baseHost.mu.Unlock()
	for _, u := range urls {
		if u == codexTokenEndpoint {
			t.Fatalf("unexpected OAuth token refresh POST to %q", u)
		}
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || !accounts[0].LastSuccessAt.Equal(prevSuccess) || accounts[0].LastError != "" {
		t.Fatalf("accounts = %#v, want existing healthy observation preserved", accounts)
	}
}

func TestLegacyRefreshRejectsMismatchedCredentialFingerprint(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	prevSuccess := now.Add(-10 * time.Minute)
	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      prevSuccess,
		QuotaReadStartedAt: prevSuccess,
		QuotaObservedAt:    prevSuccess,
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-time.Minute),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	// 外部替换了宿主凭据（新账号/新 refresh_token），与已绑定指纹不一致。
	host.mu.Lock()
	host.auth.JSON = json.RawMessage(`{"access_token":"other-access","refresh_token":"other-refresh","account_id":"other-acct"}`)
	host.mu.Unlock()

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || !accounts[0].TemporaryExhausted || !accounts[0].LastSuccessAt.Equal(prevSuccess) {
		t.Fatalf("accounts = %#v, want TemporaryExhausted kept and state unpolluted", accounts)
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.QuotaRecoveries) != 0 {
		t.Fatalf("QuotaRecoveries = %#v, want empty on mismatched fingerprint", persisted.QuotaRecoveries)
	}
}

func TestLegacyRefreshPreservesQuotaObservationWhenRecoveryQueueFull(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	// 预填 128 条待恢复项，触发 recovery_queue_full。
	if _, err := r.runtimeStore.Update(func(s *PersistentState) error {
		s.QuotaRecoveries = make(map[string]quotaRecovery, 128)
		for i := 0; i < 128; i++ {
			id := fmt.Sprintf("other-%d", i)
			s.QuotaRecoveries[id] = quotaRecovery{
				Observation: quotaObservation{Binding: RuntimeBinding{AuthID: id}, ObservedAt: now},
				NextAt:      now,
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-10 * time.Minute),
		QuotaReadStartedAt: now.Add(-10 * time.Minute),
		QuotaObservedAt:    now.Add(-10 * time.Minute),
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-time.Minute),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 {
		t.Fatalf("accounts len = %d, want 1", len(accounts))
	}
	if !accounts[0].LastSuccessAt.Equal(now) || accounts[0].Quota.FiveHour == nil || !accounts[0].Quota.FiveHour.ResetAt.Equal(newFiveReset) {
		t.Fatalf("quota observation lost: %#v", accounts[0])
	}
	if !accounts[0].TemporaryExhausted {
		t.Fatalf("TemporaryExhausted = false, want preserved when recovery queue fails")
	}
	foundLog := false
	for _, entry := range r.state.Snapshot(now).Logs {
		if entry.Event == "quota.recovery_pending" && entry.Level == "warn" {
			foundLog = true
			break
		}
	}
	if !foundLog {
		t.Fatalf("expected warn log quota.recovery_pending, logs=%#v", r.state.Snapshot(now).Logs)
	}
}

func TestQuotaRecoveryRefetchesQuotaWhenResetProbeDisabled(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	host := newProbeFixtureHost()
	host.quota = [][]byte{[]byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	var recoveredMu sync.Mutex
	recoveredCalled := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/usage-service/quota-cooldowns":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []cooldownRecord{{
					AuthFileName: "a.json",
					AuthIndex:    "idx",
					Provider:     "codex",
					Owner:        "cpamp_usage_429",
					Reason:       "codex_usage_limit_reached",
					DisabledAt:   now.Add(-30 * time.Minute).UnixMilli(),
					UpdatedAt:    now.Add(-30 * time.Minute).UnixMilli(),
				}},
			})
		case "/usage-service/quota-cooldowns/recover-verified":
			recoveredMu.Lock()
			recoveredCalled = true
			recoveredMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"recovered": true})
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(srv.Close)

	cfgPath := filepath.Join(filepath.Dir(r.runtimeStore.path), "cpamp-recovery.json")
	cfgBytes, err := json.Marshal(recoveryConfig{URL: srv.URL, Key: "test-key"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	b, ok := r.bindings.Lookup("a")
	if !ok {
		t.Fatal("binding missing")
	}
	job := quotaRecovery{
		Observation: quotaObservation{
			Binding:    b,
			StartedAt:  now.Add(-5 * time.Minute),
			ObservedAt: now.Add(-5 * time.Minute),
			Verified:   true,
			Source:     "probe",
		},
		Attempts: 1,
	}
	intent := Intent{
		AuthID:      "a",
		Instance:    b.Instance,
		Generation:  TierGeneration(b.Generation),
		Class:       OperationQuotaRecovery,
		Source:      SourceManualRefresh,
		Token:       b.ExecutionToken(1),
		Login:       b.Login,
		Fingerprint: b.Fingerprint,
		Payload:     job,
	}
	res := r.coordinator.Submit(intent).Await(context.Background())
	if res.Err != nil {
		t.Fatalf("runQuotaRecovery error = %v", res.Err)
	}
	if ok, _ := res.Value.(bool); !ok {
		t.Fatalf("runQuotaRecovery result.Value = %#v, want true", res.Value)
	}

	recoveredMu.Lock()
	called := recoveredCalled
	recoveredMu.Unlock()
	if !called {
		t.Fatal("expected recover-verified HTTP call")
	}
	host.mu.Lock()
	urls := append([]string(nil), host.urls...)
	host.mu.Unlock()
	fetchedQuota := false
	for _, u := range urls {
		if u == DefaultConfig().QuotaEndpoint {
			fetchedQuota = true
			break
		}
	}
	if !fetchedQuota {
		t.Fatalf("expected runQuotaRecovery to refetch quota with EnableResetProbe=false, urls=%v", urls)
	}
}

func TestRefreshManualPropagatesListAuthsErrorToInitiatorAndWaiters(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	host := &fakeHostClient{
		listStarted: make(chan struct{}, 1),
		releaseList: make(chan struct{}),
		listErr:     errors.New("host list failed"),
	}
	store := NewPluginState(DefaultConfig())
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"auth-1": {}}})
	r := NewQuotaRefresher(host, store, func() time.Time { return now })
	var releaseOnce sync.Once
	t.Cleanup(r.Stop)
	t.Cleanup(func() { releaseOnce.Do(func() { close(host.releaseList) }) })

	err1 := make(chan error, 1)
	err2 := make(chan error, 1)
	go func() { err1 <- r.RefreshManual(context.Background()) }()
	select {
	case <-host.listStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ListAuths")
	}
	go func() { err2 <- r.RefreshManual(context.Background()) }()
	time.Sleep(30 * time.Millisecond)

	releaseOnce.Do(func() { close(host.releaseList) })
	e1 := <-err1
	e2 := <-err2
	if e1 == nil || !strings.Contains(e1.Error(), "host list failed") {
		t.Fatalf("initiator error = %v, want host list failed", e1)
	}
	if e2 == nil || !strings.Contains(e2.Error(), "host list failed") {
		t.Fatalf("waiter error = %v, want host list failed", e2)
	}
}

func TestRefreshManualStopsDispatchingRemainingAccountsOnCancel(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	tokA := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
	tokB := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-b"})
	host := &fakeHostClient{
		authList: []pluginapi.HostAuthFileEntry{
			{ID: "a", AuthIndex: "idx-a", Provider: "codex", Priority: 1},
			{ID: "b", AuthIndex: "idx-b", Provider: "codex", Priority: 1},
		},
		authJSON: map[string]json.RawMessage{
			"idx-a": json.RawMessage(`{"access_token":"access-a","id_token":"` + tokA + `"}`),
			"idx-b": json.RawMessage(`{"access_token":"access-b","id_token":"` + tokB + `"}`),
		},
		expectedAuthByAccount: map[string]string{
			"acct-a": "Bearer access-a",
			"acct-b": "Bearer access-b",
		},
		httpBody:  []byte(`{"rate_limit":{"primary_window":{"used_percent":10,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
		doStarted: make(chan struct{}, 1),
		releaseDo: make(chan struct{}),
	}
	cfg := DefaultConfig()
	cfg.MaxRefreshConcurrency = 1
	store := NewPluginState(cfg)
	store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}, "b": {}}})
	r := NewQuotaRefresher(host, store, func() time.Time { return now })
	var releaseOnce sync.Once
	t.Cleanup(r.Stop)
	t.Cleanup(func() { releaseOnce.Do(func() { close(host.releaseDo) }) })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.RefreshManual(ctx) }()

	select {
	case <-host.doStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first account HTTP call")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RefreshManual error = %v, want context.Canceled", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("RefreshManual blocked after cancel")
	}

	releaseOnce.Do(func() { close(host.releaseDo) })
	r.wg.Wait()
	if calls := host.httpCallCount(); calls != 1 {
		t.Fatalf("http calls = %d, want 1 (remaining account must not be dispatched)", calls)
	}
}

func TestRefreshManualPendingCooldownRecoveryQueuedBySubsequentRefresh(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	quotaBody := []byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))

	host := newProbeFixtureHost()
	host.quota = [][]byte{quotaBody, quotaBody}
	r := newProductionRefreshTestRuntime(t, now, host, false)
	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-10 * time.Minute),
		QuotaReadStartedAt: now.Add(-10 * time.Minute),
		QuotaObservedAt:    now.Add(-10 * time.Minute),
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-time.Minute),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	if err := r.RefreshManual(context.Background()); err != nil {
		t.Fatalf("RefreshManual() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || accounts[0].TemporaryExhausted || !accounts[0].PendingCooldownRecovery {
		t.Fatalf("after RefreshManual accounts = %#v, want TemporaryExhausted=false and PendingCooldownRecovery=true", accounts)
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.QuotaRecoveries) != 0 {
		t.Fatalf("QuotaRecoveries after RefreshManual = %#v, want empty", persisted.QuotaRecoveries)
	}

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts = r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || accounts[0].PendingCooldownRecovery {
		t.Fatalf("after RefreshOnce accounts = %#v, want PendingCooldownRecovery=false", accounts)
	}
	persisted, err = r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok := persisted.QuotaRecoveries["a"]; !ok || rec.Observation.Source != "probe" {
		t.Fatalf("QuotaRecoveries after RefreshOnce = %#v, want queued probe recovery", persisted.QuotaRecoveries)
	}
}

func TestLegacyRefreshRegistersAccountWithoutChatGPTAccountIDWhenFingerprintMatches(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	host := newProbeFixtureHost()
	host.auth.JSON = json.RawMessage(`{"access_token":"access","refresh_token":"refresh"}`)
	r := newProductionRefreshTestRuntime(t, now, host, false)

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 {
		t.Fatalf("accounts len = %d, want 1", len(accounts))
	}
	if accounts[0].AuthID != "a" || accounts[0].ChatGPTAccountID != "" || accounts[0].LastError != "" {
		t.Fatalf("account = %#v, want registered without error", accounts[0])
	}
}

func TestLegacyRefreshAllowsOwnedTokenRotationBeforeRosterSync(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	quotaBody := []byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))

	host := newProbeFixtureHost()
	host.auth.JSON = json.RawMessage(fmt.Sprintf(`{"access_token":"access-1","refresh_token":"refresh-1","account_id":"acct","expired":%q}`, now.Add(-time.Hour).Format(time.RFC3339)))
	host.quota = [][]byte{
		[]byte(`{"access_token":"fresh-access","refresh_token":"fresh-refresh","expires_in":3600}`),
		quotaBody,
		quotaBody,
	}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	// 第一轮：触发自有 OAuth token 轮换（refresh-1 -> fresh-refresh），但尚未执行名册同步，binding.Fingerprint 仍为旧指纹。
	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("first RefreshOnce() error = %v", err)
	}

	// 宿主持有轮换后的新凭据，且账号处于临时耗尽状态。
	host.mu.Lock()
	host.auth.JSON = json.RawMessage(fmt.Sprintf(`{"access_token":"fresh-access","refresh_token":"fresh-refresh","account_id":"acct","expired":%q}`, now.Add(time.Hour).Format(time.RFC3339)))
	host.mu.Unlock()
	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-time.Minute),
		QuotaReadStartedAt: now.Add(-time.Minute),
		QuotaObservedAt:    now.Add(-time.Minute),
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-30 * time.Second),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	// 第二轮：未同步名册前仍应放行自有轮换凭据并恢复临时耗尽。
	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("second RefreshOnce() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || accounts[0].TemporaryExhausted || accounts[0].LastError != "" {
		t.Fatalf("after owned rotation accounts = %#v, want TemporaryExhausted cleared", accounts)
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := persisted.QuotaRecoveries["a"]; !ok {
		t.Fatalf("QuotaRecoveries = %#v, want queued recovery after owned rotation", persisted.QuotaRecoveries)
	}
}

func TestRefreshManualDoesNotSwallowConcurrentManagementRefreshes(t *testing.T) {
	t.Run("queues RefreshSoon behind in-flight RefreshManual", func(t *testing.T) {
		now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
		tok := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
		host := &fakeHostClient{
			authList:  []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Provider: "codex", Priority: 1}},
			authJSON:  map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"access-1","id_token":"` + tok + `"}`)},
			httpBody:  []byte(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
			doStarted: make(chan struct{}, 2),
			releaseDo: make(chan struct{}),
		}
		store := NewPluginState(DefaultConfig())
		store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
		r := NewQuotaRefresher(host, store, func() time.Time { return now })
		var releaseOnce sync.Once
		t.Cleanup(r.Stop)
		t.Cleanup(func() { releaseOnce.Do(func() { close(host.releaseDo) }) })

		manualDone := make(chan error, 1)
		go func() { manualDone <- r.RefreshManual(context.Background()) }()
		select {
		case <-host.doStarted:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for RefreshManual")
		}

		// 在只读 RefreshManual 在途期间发起 RefreshSoon。
		r.RefreshSoon()
		releaseOnce.Do(func() { close(host.releaseDo) })

		if err := <-manualDone; err != nil {
			t.Fatalf("RefreshManual() error = %v", err)
		}
		r.wg.Wait()
		quotaCalls := 0
		for _, u := range host.requestedURLs() {
			if u == DefaultConfig().QuotaEndpoint {
				quotaCalls++
			}
		}
		if quotaCalls != 2 {
			t.Fatalf("quota calls = %d, want 2 (RefreshManual + queued RefreshSoon)", quotaCalls)
		}
	})

	t.Run("queues RefreshOneSoon behind in-flight RefreshManual", func(t *testing.T) {
		now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
		tok := makeUnsignedJWT(t, map[string]any{"chatgpt_account_id": "acct-a"})
		host := &fakeHostClient{
			authList:  []pluginapi.HostAuthFileEntry{{ID: "a", AuthIndex: "idx-a", Provider: "codex", Priority: 1}},
			authJSON:  map[string]json.RawMessage{"idx-a": json.RawMessage(`{"access_token":"access-1","id_token":"` + tok + `"}`)},
			httpBody:  []byte(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_after_seconds":3600},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_after_seconds":86400}}}`),
			doStarted: make(chan struct{}, 2),
			releaseDo: make(chan struct{}),
		}
		store := NewPluginState(DefaultConfig())
		store.ReplaceCPAAdmission(CPAAdmissionState{Observed: true, Priority: 1, AuthIDs: map[string]struct{}{"a": {}}})
		r := NewQuotaRefresher(host, store, func() time.Time { return now })
		var releaseOnce sync.Once
		t.Cleanup(r.Stop)
		t.Cleanup(func() { releaseOnce.Do(func() { close(host.releaseDo) }) })

		manualDone := make(chan error, 1)
		go func() { manualDone <- r.RefreshManual(context.Background()) }()
		select {
		case <-host.doStarted:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for RefreshManual")
		}

		// 在只读 RefreshManual 在途期间发起 RefreshOneSoon（含重复请求去重）。
		r.RefreshOneSoon("a")
		r.RefreshOneSoon("a")
		releaseOnce.Do(func() { close(host.releaseDo) })

		if err := <-manualDone; err != nil {
			t.Fatalf("RefreshManual() error = %v", err)
		}
		r.wg.Wait()
		quotaCalls := 0
		for _, u := range host.requestedURLs() {
			if u == DefaultConfig().QuotaEndpoint {
				quotaCalls++
			}
		}
		if quotaCalls != 2 {
			t.Fatalf("quota calls = %d, want 2 (RefreshManual + deduplicated RefreshOneSoon)", quotaCalls)
		}
	})
}

func TestRefreshManualNoOpOnExpiredTokenDoesNotReplayStaleOverlay(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	host := newProbeFixtureHost()
	host.auth.JSON = json.RawMessage(fmt.Sprintf(`{"access_token":"old-access","refresh_token":"refresh","account_id":"acct","expired":%q}`, now.Add(-time.Hour).Format(time.RFC3339)))
	r := newProductionRefreshTestRuntime(t, now, host, false)
	host.mu.Lock()
	host.getStarted = make(chan struct{})
	host.releaseGet = make(chan struct{})
	host.mu.Unlock()
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(host.releaseGet) }) })

	r.state.UpsertQuota(AccountState{
		AuthID:        "a",
		AuthIndex:     "idx",
		Provider:      "codex",
		LastSuccessAt: now.Add(-10 * time.Minute),
	})

	done := make(chan error, 1)
	go func() { done <- r.RefreshManual(context.Background()) }()

	select {
	case <-host.getStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for GetAuth")
	}

	// 并发写入新的 LastError 与 TemporaryExhausted，验证只读无操作不会用旧 overlay 覆盖新状态。
	r.state.MarkAccountTemporaryExhausted("a", now.Add(2*time.Hour), "concurrent_429", now)
	releaseOnce.Do(func() { close(host.releaseGet) })

	if err := <-done; err != nil {
		t.Fatalf("RefreshManual() error = %v", err)
	}
	accounts := r.state.Snapshot(now).Accounts
	if len(accounts) != 1 || accounts[0].LastError != "concurrent_429" || !accounts[0].TemporaryExhausted {
		t.Fatalf("accounts = %#v, want concurrent LastError and TemporaryExhausted preserved", accounts)
	}
}

func TestQuotaRecoverySucceedsWhenRecoverProbeAuthClearsAuthBlockedInSameApply(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	oldReset := now.Add(2 * time.Hour)
	newFiveReset := now.Add(5 * time.Hour)
	weeklyReset := now.Add(6 * 24 * time.Hour)
	quotaBody := []byte(fmt.Sprintf(`{"rate_limit":{"primary_window":{"used_percent":5,"limit_window_seconds":18000,"reset_at":%q},"secondary_window":{"used_percent":10,"limit_window_seconds":604800,"reset_at":%q}}}`, newFiveReset.Format(time.RFC3339), weeklyReset.Format(time.RFC3339)))

	host := newProbeFixtureHost()
	host.quota = [][]byte{quotaBody}
	r := newProductionRefreshTestRuntime(t, now, host, false)

	var recoveredMu sync.Mutex
	recoveredCalled := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/usage-service/quota-cooldowns":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []cooldownRecord{{
					AuthFileName: "a.json",
					AuthIndex:    "idx",
					Provider:     "codex",
					Owner:        "cpamp_usage_429",
					Reason:       "codex_usage_limit_reached",
					DisabledAt:   now.Add(-30 * time.Minute).UnixMilli(),
					UpdatedAt:    now.Add(-30 * time.Minute).UnixMilli(),
				}},
			})
		case "/usage-service/quota-cooldowns/recover-verified":
			recoveredMu.Lock()
			recoveredCalled = true
			recoveredMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"recovered": true})
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(srv.Close)

	cfgPath := filepath.Join(filepath.Dir(r.runtimeStore.path), "cpamp-recovery.json")
	cfgBytes, err := json.Marshal(recoveryConfig{URL: srv.URL, Key: "test-key"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := r.bindings.MarkAuthBlocked("a"); err != nil {
		t.Fatal(err)
	}
	r.state.UpsertQuota(AccountState{
		AuthID:             "a",
		AuthIndex:          "idx",
		Provider:           "codex",
		LastSuccessAt:      now.Add(-10 * time.Minute),
		QuotaReadStartedAt: now.Add(-10 * time.Minute),
		QuotaObservedAt:    now.Add(-10 * time.Minute),
		TemporaryExhausted: true,
		TemporaryResetAt:   oldReset,
		QuotaFailureAt:     now.Add(-time.Minute),
		FailureFiveResetAt: oldReset,
		Quota: ParsedQuota{
			FiveHour:   &QuotaWindow{Kind: WindowFiveHour, ResetAt: oldReset},
			LongWindow: &QuotaWindow{Kind: WindowWeekly, ResetAt: weeklyReset},
		},
	})

	if err := r.RefreshOnce(); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}
	b, ok := r.bindings.Lookup("a")
	if !ok || b.AuthBlocked {
		t.Fatalf("binding after RefreshOnce = %#v (ok=%v), want AuthBlocked cleared", b, ok)
	}

	r.recoverQuotaSoon()
	r.wg.Wait()

	recoveredMu.Lock()
	called := recoveredCalled
	recoveredMu.Unlock()
	if !called {
		t.Fatal("expected recoverQuotaSoon to submit and confirm recovery after AuthBlocked cleared")
	}
	persisted, err := r.runtimeStore.PersistentSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.QuotaRecoveries) != 0 {
		t.Fatalf("QuotaRecoveries after recovery = %#v, want empty", persisted.QuotaRecoveries)
	}
}

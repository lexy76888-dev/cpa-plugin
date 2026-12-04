package status

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type envelope struct {
	ServedAtMS int64    `json:"served_at_ms"`
	Snapshot   snapshot `json:"snapshot"`
}

func newTestCPAMPServer(t *testing.T, clock *fakeClock, onAuthFiles func()) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v0/management/auth-files":
			if onAuthFiles != nil {
				onAuthFiles()
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":                 "auth-1",
						"auth_index":         "idx-1",
						"name":               "codex-a.json",
						"provider":           "codex",
						"email":              "user@example.com",
						"disabled":           false,
						"unavailable":        false,
						"status":             "active",
						"chatgpt_account_id": "ws-1",
						"cooldowns":          []any{},
					},
				},
				"has_more": false,
			})
		case "/v0/management/auth-files/models":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{{"id": "gpt-5"}},
			})
		case "/usage-service/quota-cooldowns":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/v0/management/monitoring/analytics":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events":   map[string]any{"items": []any{}, "has_more": false},
				"coverage": map[string]any{"raw_complete": true},
			})
		case "/v0/management/model-prices":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"prices": map[string]any{
					"gpt-5": map[string]any{"prompt": 1.0, "completion": 2.0},
				},
			})
		case "/v0/management/quota-snapshots/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"generated_at_ms": clock.Now().UnixMilli(),
				"items":           []any{},
			})
		default:
			http.NotFound(w, r)
		}
	}))
}

func newTestEngine(t *testing.T, serverURL string, clock *fakeClock, stored func() map[string]StoredQuota, refresh func(context.Context) error) (*engine, string) {
	t.Helper()
	token := "test-read-token-123456"
	hash := sha256.Sum256([]byte("test-client-key"))
	cfg := config{
		ManagerURL:      serverURL,
		ClientKeySHA256: hex.EncodeToString(hash[:]),
	}
	e := newEngine(cfg, "test-manager-key", []byte(token))
	e.now = clock.Now
	e.storedQuota = stored
	e.refreshQuota = refresh
	t.Cleanup(e.close)
	return e, token
}

func doSnapshotRequest(t *testing.T, e *engine, token string, query url.Values) (int, envelope) {
	t.Helper()
	resp := e.handle(managementRequest{
		Method:  http.MethodGet,
		Path:    resourcePath,
		Headers: http.Header{"Authorization": {"Bearer " + token}},
		Query:   query,
	})
	var env envelope
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(resp.Body, &env); err != nil {
			t.Fatalf("unmarshal response failed: %v", err)
		}
	}
	return resp.StatusCode, env
}

func makeStoredQuota(observedAtMS int64, used float64, endMS int64) map[string]StoredQuota {
	return map[string]StoredQuota{
		"idx-1": {
			AuthID:       "auth-1",
			Workspace:    "ws-1",
			Member:       "user@example.com",
			Plan:         "plus",
			ObservedAtMS: observedAtMS,
			Windows: []StoredWindow{
				{Kind: "five-hour", Used: used, Seconds: 18000, EndMS: endMS},
			},
		},
	}
}

func TestCachedReadNeverCallsRefreshQuota(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	srv := newTestCPAMPServer(t, clock, nil)
	defer srv.Close()

	var refreshCalls atomic.Int32
	stored := func() map[string]StoredQuota {
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, 40, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		refreshCalls.Add(1)
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	code, env := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}})
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if !env.Snapshot.Complete || len(env.Snapshot.Accounts.Data) != 1 {
		t.Fatalf("unexpected snapshot: %+v", env.Snapshot)
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 60 {
		t.Fatalf("expected remaining 60, got %v", got)
	}

	// 推进超过 60 秒以绕过 e.last 缓存并触发一次 collect(false)，仍不得调用 refreshQuota。
	clock.Advance(61 * time.Second)
	code, _ = doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}})
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if refreshCalls.Load() != 0 {
		t.Fatalf("expected 0 refreshQuota calls for cached reads, got %d", refreshCalls.Load())
	}
}

func TestManualRefreshUpdatesQuotaBeforeReadingStored(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	srv := newTestCPAMPServer(t, clock, nil)
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var events []string
	var refreshCalls atomic.Int32

	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, "stored")
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		refreshCalls.Add(1)
		clock.Advance(50 * time.Millisecond)
		mu.Lock()
		events = append(events, "refresh")
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	// 先预热 60 秒缓存。
	code, env := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}})
	if code != http.StatusOK || env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent != 50 {
		t.Fatalf("unexpected initial cached snapshot: code=%d env=%+v", code, env)
	}

	// 立即发起手动刷新，应绕过 60 秒缓存，先调 refreshQuota 再读 storedQuota，同一响应返回 100%。
	code, env = doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected 1 refresh call, got %d", refreshCalls.Load())
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected remaining 100 after manual refresh, got %v", got)
	}
	if !(0 < env.Snapshot.StartedAtMS && env.Snapshot.StartedAtMS <= env.Snapshot.GeneratedAtMS && env.Snapshot.GeneratedAtMS <= env.ServedAtMS) {
		t.Fatalf("invalid timestamp order: started=%d generated=%d served=%d", env.Snapshot.StartedAtMS, env.Snapshot.GeneratedAtMS, env.ServedAtMS)
	}

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if len(gotEvents) != 3 || gotEvents[0] != "stored" || gotEvents[1] != "refresh" || gotEvents[2] != "stored" {
		t.Fatalf("unexpected call order: %v", gotEvents)
	}
}

func TestManualRefreshThrottledWithinMinGapAndAllowedAfter(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	srv := newTestCPAMPServer(t, clock, nil)
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshCalls atomic.Int32

	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		refreshCalls.Add(1)
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	// 首次 refresh=1 触发上游刷新。
	code, env := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK || refreshCalls.Load() != 1 {
		t.Fatalf("expected 200 and 1 call, got code=%d calls=%d", code, refreshCalls.Load())
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected remaining 100, got %v", got)
	}

	// 推进 29 秒仍在 30 秒节流窗口内，模拟本地观测变更以确认仍执行了重读且返回 200。
	clock.Advance(29 * time.Second)
	mu.Lock()
	usedPercent = 20
	mu.Unlock()
	code, env = doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK {
		t.Fatalf("expected 200 (not 429) within throttle window, got %d", code)
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected refresh calls to stay 1 within 30s, got %d", refreshCalls.Load())
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 80 {
		t.Fatalf("expected remaining 80 from re-read, got %v", got)
	}

	// 再推进 1 秒达到 30 秒边界，应允许再次触发上游刷新。
	clock.Advance(1 * time.Second)
	code, env = doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK || refreshCalls.Load() != 2 {
		t.Fatalf("expected 200 and 2 calls after 30s, got code=%d calls=%d", code, refreshCalls.Load())
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected remaining 100, got %v", got)
	}
}

func TestManualRefreshConcurrentSingleFlight(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	srv := newTestCPAMPServer(t, clock, nil)
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshCalls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		if refreshCalls.Add(1) == 1 {
			close(started)
			<-release
		}
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	type result struct {
		code int
		env  envelope
	}
	resCh := make(chan result, 2)
	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		resCh <- result{c, v}
	}()
	<-started
	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		resCh <- result{c, v}
	}()
	// 让第二个请求进入 e.running 等待队列后再放行。
	time.Sleep(20 * time.Millisecond)
	close(release)

	for i := 0; i < 2; i++ {
		res := <-resCh
		if res.code != http.StatusOK {
			t.Fatalf("expected 200, got %d", res.code)
		}
		if got := res.env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
			t.Fatalf("expected remaining 100, got %v", got)
		}
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected single-flight to invoke refreshQuota once, got %d", refreshCalls.Load())
	}
}

func TestManualRefreshWaitsForNonRefreshInFlightAndRetriesOnce(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	var authCalls atomic.Int32
	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})

	srv := newTestCPAMPServer(t, clock, func() {
		if authCalls.Add(1) == 1 {
			close(inFlightStarted)
			<-releaseInFlight
		}
	})
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshCalls atomic.Int32

	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		refreshCalls.Add(1)
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	type result struct {
		code int
		env  envelope
	}
	cachedCh := make(chan result, 1)
	refreshCh := make(chan result, 1)

	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}})
		cachedCh <- result{c, v}
	}()
	<-inFlightStarted

	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		refreshCh <- result{c, v}
	}()
	// 让 refresh=1 请求进入 <-running.done 等待后放行第一轮非刷新采集。
	time.Sleep(20 * time.Millisecond)
	close(releaseInFlight)

	cachedRes := <-cachedCh
	refreshRes := <-refreshCh
	if cachedRes.code != http.StatusOK || refreshRes.code != http.StatusOK {
		t.Fatalf("expected 200 for both requests, got cached=%d refresh=%d", cachedRes.code, refreshRes.code)
	}
	if got := cachedRes.env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 50 {
		t.Fatalf("expected cached request remaining 50, got %v", got)
	}
	if got := refreshRes.env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected refresh request remaining 100 after retry, got %v", got)
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected 1 refresh call, got %d", refreshCalls.Load())
	}
}

func TestManualRefreshTimeoutAndCloseCancellation(t *testing.T) {
	t.Run("timeout_returns_snapshot_without_blocking", func(t *testing.T) {
		clock := newFakeClock(time.Unix(1764720000, 0))
		srv := newTestCPAMPServer(t, clock, nil)
		defer srv.Close()

		var refreshCalls atomic.Int32
		stored := func() map[string]StoredQuota {
			nowMS := clock.Now().UnixMilli()
			return makeStoredQuota(nowMS, 30, nowMS+3600_000)
		}
		refresh := func(ctx context.Context) error {
			refreshCalls.Add(1)
			<-ctx.Done()
			return ctx.Err()
		}
		e, token := newTestEngine(t, srv.URL, clock, stored, refresh)
		e.manualRefreshWait = 30 * time.Millisecond

		start := time.Now()
		code, env := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		if time.Since(start) > time.Second {
			t.Fatalf("manual refresh took too long on timeout: %v", time.Since(start))
		}
		if code != http.StatusOK || !env.Snapshot.Complete {
			t.Fatalf("expected complete 200 snapshot on refresh timeout, got code=%d snapshot=%+v", code, env.Snapshot)
		}
		// DeadlineExceeded 不应回滚节流时间戳，紧接的二次刷新不重复触发。
		code, _ = doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		if code != http.StatusOK {
			t.Fatalf("expected 200, got %d", code)
		}
		if refreshCalls.Load() != 1 {
			t.Fatalf("expected refreshCalls=1 (no rollback on DeadlineExceeded), got %d", refreshCalls.Load())
		}
	})

	t.Run("close_cancels_refresh_context_immediately", func(t *testing.T) {
		clock := newFakeClock(time.Unix(1764720000, 0))
		srv := newTestCPAMPServer(t, clock, nil)
		defer srv.Close()

		started := make(chan struct{})
		ctxErrCh := make(chan error, 1)
		stored := func() map[string]StoredQuota {
			nowMS := clock.Now().UnixMilli()
			return makeStoredQuota(nowMS, 30, nowMS+3600_000)
		}
		refresh := func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			ctxErrCh <- ctx.Err()
			return ctx.Err()
		}
		e, token := newTestEngine(t, srv.URL, clock, stored, refresh)
		e.manualRefreshWait = 5 * time.Second

		done := make(chan int, 1)
		go func() {
			code, _ := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
			done <- code
		}()
		<-started

		closeStart := time.Now()
		e.close()
		if time.Since(closeStart) > time.Second {
			t.Fatalf("e.close() took too long: %v", time.Since(closeStart))
		}
		if err := <-ctxErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on e.close(), got %v", err)
		}
		if code := <-done; code != http.StatusOK {
			t.Fatalf("expected clean finish, got %d", code)
		}
	})
}

func TestManualRefreshErrorRollsBackThrottleTimestamp(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	srv := newTestCPAMPServer(t, clock, nil)
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshCalls atomic.Int32

	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		n := refreshCalls.Add(1)
		if n == 1 {
			return errors.New("capability_not_ready")
		}
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	// 首次返回非超时/非取消错误，应回滚 lastManualRefreshAt。
	code, env := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK || env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent != 50 {
		t.Fatalf("unexpected first response: code=%d env=%+v", code, env)
	}

	// 不推进时钟立即重试，应能再次触发 refreshQuota 并拿到 100%。
	code, env = doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK {
		t.Fatalf("expected 200 on immediate retry, got %d", code)
	}
	if refreshCalls.Load() != 2 {
		t.Fatalf("expected 2 refresh calls after rollback, got %d", refreshCalls.Load())
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected remaining 100 on retry, got %v", got)
	}
}

func TestServiceReconfigureWiresRefreshQuota(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	srv := newTestCPAMPServer(t, clock, nil)
	defer srv.Close()

	dir := t.TempDir()
	keyPath := filepath.Join(dir, "manager.key")
	tokenPath := filepath.Join(dir, "read.token")
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(keyPath, []byte("test-manager-key\n"), 0600); err != nil {
		t.Fatal(err)
	}
	token := "test-read-token-abcdef"
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("test-client-key"))
	cfgRaw, err := json.Marshal(config{
		ManagerURL:      srv.URL,
		ManagerKeyFile:  keyPath,
		ReadTokenFile:   tokenPath,
		ClientKeySHA256: hex.EncodeToString(hash[:]),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgRaw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPA_QUOTA_CONFIG", cfgPath)

	var used atomic.Int64
	used.Store(45)
	var refreshCalls atomic.Int32

	svc := &Service{}
	svc.Reconfigure(
		func() map[string]StoredQuota {
			nowMS := time.Now().UnixMilli()
			return makeStoredQuota(nowMS, float64(used.Load()), nowMS+3600_000)
		},
		func(context.Context) error {
			refreshCalls.Add(1)
			used.Store(0)
			return nil
		},
	)
	defer svc.Close()

	reqBytes, err := json.Marshal(managementRequest{
		Method:  http.MethodGet,
		Path:    resourcePath,
		Headers: http.Header{"Authorization": {"Bearer " + token}},
		Query:   url.Values{"cached": {"1"}, "refresh": {"1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, ok := svc.Handle(reqBytes).(managementResponse)
	if !ok || resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected Service.Handle response: ok=%v resp=%+v", ok, resp)
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected 1 refresh call via Service.Reconfigure, got %d", refreshCalls.Load())
	}
	var env envelope
	if err := json.Unmarshal(resp.Body, &env); err != nil {
		t.Fatal(err)
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected remaining 100, got %v", got)
	}
}

func TestManualRefreshThrottledConcurrentCoalescesCPAMP(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	var authCalls, coolingCalls, recentCalls, priceCalls atomic.Int32
	var gateActive atomic.Bool
	var gateOnce sync.Once
	secondStarted := make(chan struct{})
	secondRelease := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v0/management/auth-files":
			authCalls.Add(1)
			if gateActive.Load() {
				gateOnce.Do(func() {
					close(secondStarted)
				})
				<-secondRelease
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":                 "auth-1",
						"auth_index":         "idx-1",
						"name":               "codex-a.json",
						"provider":           "codex",
						"email":              "user@example.com",
						"disabled":           false,
						"unavailable":        false,
						"status":             "active",
						"chatgpt_account_id": "ws-1",
						"cooldowns":          []any{},
					},
				},
				"has_more": false,
			})
		case "/v0/management/auth-files/models":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{{"id": "gpt-5"}},
			})
		case "/usage-service/quota-cooldowns":
			coolingCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/v0/management/monitoring/analytics":
			recentCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events":   map[string]any{"items": []any{}, "has_more": false},
				"coverage": map[string]any{"raw_complete": true},
			})
		case "/v0/management/model-prices":
			priceCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"prices": map[string]any{
					"gpt-5": map[string]any{"prompt": 1.0, "completion": 2.0},
				},
			})
		case "/v0/management/quota-snapshots/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"generated_at_ms": clock.Now().UnixMilli(),
				"items":           []any{},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshCalls atomic.Int32
	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		refreshCalls.Add(1)
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	// 第 1 次手动刷新触发上游刷新并进入 30s 节流窗口。
	code, _ := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	if code != http.StatusOK || refreshCalls.Load() != 1 {
		t.Fatalf("expected initial refresh 200 and 1 call, got code=%d calls=%d", code, refreshCalls.Load())
	}

	// 在 30s 节流窗口内清零接口计数和价格缓存，并发发起 2 个 refresh=1 请求。
	clock.Advance(10 * time.Second)
	authCalls.Store(0)
	coolingCalls.Store(0)
	recentCalls.Store(0)
	priceCalls.Store(0)
	e.cacheMu.Lock()
	e.priceCache = section[map[string]map[string]any]{}
	e.cacheMu.Unlock()
	mu.Lock()
	usedPercent = 15
	mu.Unlock()
	gateActive.Store(true)

	type result struct {
		code int
		env  envelope
	}
	resCh := make(chan result, 2)
	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		resCh <- result{c, v}
	}()
	<-secondStarted
	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
		resCh <- result{c, v}
	}()
	time.Sleep(20 * time.Millisecond)
	close(secondRelease)

	for i := 0; i < 2; i++ {
		res := <-resCh
		if res.code != http.StatusOK {
			t.Fatalf("expected 200, got %d", res.code)
		}
		if got := res.env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 85 {
			t.Fatalf("expected remaining 85, got %v", got)
		}
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected no extra refreshQuota in throttle window, got %d", refreshCalls.Load())
	}
	// 一次采集内部会执行 2 次 auth-files（初查+身份复核），其余各 1 次；若未合并则会翻倍。
	if authCalls.Load() != 2 || coolingCalls.Load() != 1 || recentCalls.Load() != 1 || priceCalls.Load() != 1 {
		t.Fatalf("expected single CPAMP collection (auth=2, cooling=1, recent=1, prices=1), got auth=%d cooling=%d recent=%d prices=%d",
			authCalls.Load(), coolingCalls.Load(), recentCalls.Load(), priceCalls.Load())
	}
}

func TestManualRefreshRunsConcurrentlyWithCPAMPAndJoinsBeforeStoredQuota(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	accountsEntered := make(chan struct{})
	refreshEntered := make(chan struct{})
	var authCount atomic.Int32
	var concErrMu sync.Mutex
	var concErr error

	srv := newTestCPAMPServer(t, clock, func() {
		if authCount.Add(1) == 1 {
			close(accountsEntered)
			select {
			case <-refreshEntered:
			case <-time.After(2 * time.Second):
				concErrMu.Lock()
				concErr = errors.New("accounts waited too long for concurrent refreshQuota")
				concErrMu.Unlock()
			}
		}
	})
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshFinished atomic.Bool

	stored := func() map[string]StoredQuota {
		if !refreshFinished.Load() {
			concErrMu.Lock()
			if concErr == nil {
				concErr = errors.New("storedQuota ran before refreshQuota finished")
			}
			concErrMu.Unlock()
		}
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		close(refreshEntered)
		select {
		case <-accountsEntered:
		case <-time.After(2 * time.Second):
			return errors.New("refreshQuota waited too long for concurrent accounts")
		}
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		refreshFinished.Store(true)
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	code, env := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
	concErrMu.Lock()
	gotConcErr := concErr
	concErrMu.Unlock()
	if gotConcErr != nil {
		t.Fatal(gotConcErr)
	}
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if !refreshFinished.Load() {
		t.Fatal("expected refreshQuota to have finished")
	}
	if got := env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
		t.Fatalf("expected remaining 100, got %v", got)
	}
}

func TestManualRefreshMultipleWaitersShareNewRefreshResult(t *testing.T) {
	clock := newFakeClock(time.Unix(1764720000, 0))
	var authCalls atomic.Int32
	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})

	srv := newTestCPAMPServer(t, clock, func() {
		if authCalls.Add(1) == 1 {
			close(inFlightStarted)
			<-releaseInFlight
		}
	})
	defer srv.Close()

	var mu sync.Mutex
	usedPercent := 50.0
	var refreshCalls atomic.Int32

	stored := func() map[string]StoredQuota {
		mu.Lock()
		defer mu.Unlock()
		nowMS := clock.Now().UnixMilli()
		return makeStoredQuota(nowMS, usedPercent, nowMS+3600_000)
	}
	refresh := func(context.Context) error {
		refreshCalls.Add(1)
		mu.Lock()
		usedPercent = 0
		mu.Unlock()
		return nil
	}
	e, token := newTestEngine(t, srv.URL, clock, stored, refresh)

	type result struct {
		code int
		env  envelope
	}
	cachedCh := make(chan result, 1)
	refreshCh := make(chan result, 2)

	// 先启动一个阻塞在 CPAMP 的普通采集。
	go func() {
		c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}})
		cachedCh <- result{c, v}
	}()
	<-inFlightStarted

	// 两个 refresh=1 并发等待同一个普通在途采集完成。
	for i := 0; i < 2; i++ {
		go func() {
			c, v := doSnapshotRequest(t, e, token, url.Values{"cached": {"1"}, "refresh": {"1"}})
			refreshCh <- result{c, v}
		}()
	}
	time.Sleep(30 * time.Millisecond)
	close(releaseInFlight)

	cachedRes := <-cachedCh
	if cachedRes.code != http.StatusOK {
		t.Fatalf("expected 200 for cached request, got %d", cachedRes.code)
	}
	if got := cachedRes.env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 50 {
		t.Fatalf("expected cached request remaining 50, got %v", got)
	}

	for i := 0; i < 2; i++ {
		res := <-refreshCh
		if res.code != http.StatusOK {
			t.Fatalf("expected 200 for refresh waiter %d, got %d", i, res.code)
		}
		if got := res.env.Snapshot.Accounts.Data[0].Quota.Data.Windows[0].RemainingPercent; got != 100 {
			t.Fatalf("expected refresh waiter %d to receive 100, got %v", i, got)
		}
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 refreshQuota call, got %d", refreshCalls.Load())
	}
}

/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// overrideStatsFlushDelay replaces statsFlushDelay for the duration of a test.
// It must be called before the flush goroutine starts and restored only after
// that goroutine has exited.
func overrideStatsFlushDelay(t *testing.T, fn func(time.Duration) time.Duration) {
	t.Helper()
	old := statsFlushDelay
	statsFlushDelay = fn
	t.Cleanup(func() { statsFlushDelay = old })
}

func setTestTombstone(t *testing.T, km *kvMeta, sid uint64, ts int64) {
	t.Helper()
	if raw, err := km.get(km.statsAckTombstoneKey(sid)); err == nil && len(raw) > 0 {
		if oldTs, ok := parseTombstoneTime(raw); ok {
			if err := km.deleteKeys(km.statsTombstoneExpiryKey(oldTs, sid)); err != nil {
				t.Fatalf("delete old tombstone expiry %d: %s", sid, err)
			}
		}
	}
	if err := km.setValue(km.statsTombstoneExpiryKey(ts, sid), []byte{1}); err != nil {
		t.Fatalf("set tombstone expiry %d: %s", sid, err)
	}
	if err := km.setValue(km.statsAckTombstoneKey(sid), km.packInt64(ts)); err != nil {
		t.Fatalf("set tombstone %d: %s", sid, err)
	}
}

func newStatsFlushTestMeta(t *testing.T, conf *Config) (*baseMeta, *kvMeta) {
	t.Helper()
	_ = os.Remove(settingPath)
	m, err := newKVMeta("memkv", "jfs-stats-flush-test", conf)
	if err != nil {
		t.Fatalf("create meta: %s", err)
	}
	km := m.(*kvMeta)
	if err := m.Reset(); err != nil {
		t.Fatalf("reset meta: %s", err)
	}
	if err := m.Init(&Format{Name: "test", DirStats: true}, true); err != nil {
		t.Fatalf("init format: %s", err)
	}
	t.Cleanup(func() { _ = os.Remove(settingPath) })
	return km.baseMeta, km
}

func TestDefaultStatsFlushPeriodIsOneSecond(t *testing.T) {
	conf := DefaultConf()
	if conf.StatsFlushPeriod != time.Second {
		t.Fatalf("default StatsFlushPeriod = %s, want 1s", conf.StatsFlushPeriod)
	}
}

func TestDefaultStatsFlushBounds(t *testing.T) {
	if statsFlushShutdownBudget != 20*time.Second {
		t.Fatalf("statsFlushShutdownBudget = %s, want 20s", statsFlushShutdownBudget)
	}
	if statsFlushShutdownBudget >= 30*time.Second {
		t.Fatalf("statsFlushShutdownBudget = %s must stay below the 30s force-exit", statsFlushShutdownBudget)
	}
	if statsFlushTimeout != 10*time.Second || statsFlushRetries != 10 {
		t.Fatalf("stats flush bound = %s/%d, want 10s/10", statsFlushTimeout, statsFlushRetries)
	}
	if statsAckCleanupPassTimeout != 8*time.Second || statsAckCleanupLeaseTTL != 10*time.Second {
		t.Fatalf("cleanup bounds = %s/%s, want 8s/10s", statsAckCleanupPassTimeout, statsAckCleanupLeaseTTL)
	}
}

func TestSelfCheckStatsFlushPeriod(t *testing.T) {
	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{"zero", 0, time.Second},
		{"negative", -time.Second, time.Second},
		{"too small", 50 * time.Millisecond, time.Second},
		{"default", time.Second, time.Second},
		{"ten seconds", 10 * time.Second, 10 * time.Second},
		{"max", 30 * time.Second, 30 * time.Second},
		{"over one minute stays set", 2 * time.Minute, 2 * time.Minute},
		{"over one day clamps", 25 * time.Hour, 24 * time.Hour},
		{"overflow clamps", time.Duration(1 << 62), 24 * time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Config{StatsFlushPeriod: tc.in}
			c.SelfCheck()
			if c.StatsFlushPeriod != tc.want {
				t.Fatalf("SelfCheck(%s) = %s, want %s", tc.in, c.StatsFlushPeriod, tc.want)
			}
		})
	}
}

func TestStatsFlushFirstFlushTimeAndInterval(t *testing.T) {
	const period = 2 * time.Second
	conf := DefaultConf()
	conf.StatsFlushPeriod = period
	base, km := newStatsFlushTestMeta(t, conf)

	delay := 300 * time.Millisecond
	overrideStatsFlushDelay(t, func(time.Duration) time.Duration { return delay })

	var mu sync.Mutex
	var times []time.Time
	km.en = &recordingEngine{engine: km, calls: &times, mu: &mu}

	ctx := Background()
	base.sessWG.Add(1)
	start := time.Now()
	go base.flushStats(ctx)

	deadline := time.Now().Add(period + 1500*time.Millisecond)
	for {
		mu.Lock()
		n := len(times)
		mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx.Cancel()
	base.sessWG.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(times) < 2 {
		t.Fatalf("got %d flushes, want at least 2", len(times))
	}
	first := times[0].Sub(start)
	if first < delay-50*time.Millisecond || first > delay+period/2 {
		t.Fatalf("first flush at %s, want close to %s", first, delay)
	}
	// The ticker is created after the first flush returns, so the gap is
	// period plus the duration of the first flush; it must not be 2*period.
	gap := times[1].Sub(times[0])
	if gap < period || gap > period+2*time.Second {
		t.Fatalf("gap between first and second flush = %s, want >= %s and <= %s", gap, period, period+2*time.Second)
	}
}

func TestStatsFlushWaitIsCancelable(t *testing.T) {
	conf := DefaultConf()
	conf.StatsFlushPeriod = 30 * time.Second
	base, _ := newStatsFlushTestMeta(t, conf)

	overrideStatsFlushDelay(t, func(time.Duration) time.Duration { return 10 * time.Second })

	ctx := Background()
	base.sessWG.Add(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		base.flushStats(ctx)
	}()

	// Let the goroutine enter the wait on the randomized phase.
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	ctx.Cancel()
	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("flushStats returned %s after cancel, want immediate", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("flushStats did not return within 500ms after cancel")
	}
}

func TestStatsFlushDefaultPeriodUsesPhase(t *testing.T) {
	conf := DefaultConf()
	conf.StatsFlushPeriod = time.Second
	base, km := newStatsFlushTestMeta(t, conf)

	var called atomic.Int32
	const phase = 250 * time.Millisecond
	overrideStatsFlushDelay(t, func(time.Duration) time.Duration {
		called.Add(1)
		return phase
	})

	var mu sync.Mutex
	var times []time.Time
	km.en = &recordingEngine{engine: km, calls: &times, mu: &mu}

	ctx := Background()
	base.sessWG.Add(1)
	start := time.Now()
	go base.flushStats(ctx)

	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(times)
		mu.Unlock()
		if n >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	ctx.Cancel()
	base.sessWG.Wait()

	mu.Lock()
	defer mu.Unlock()
	if called.Load() == 0 {
		t.Fatal("statsFlushDelay was not called for the default 1s period")
	}
	if len(times) == 0 {
		t.Fatal("no flush with default 1s period")
	}
	if d := times[0].Sub(start); d < 150*time.Millisecond || d > 900*time.Millisecond {
		t.Fatalf("first flush at %s, want phase near %s", d, phase)
	}
}

func TestStatsFlushDefaultDelayRange(t *testing.T) {
	for _, period := range []time.Duration{time.Second, 2 * time.Second} {
		seen := make(map[time.Duration]bool)
		for i := 0; i < 20; i++ {
			d := statsFlushDelay(period)
			if d < 0 || d >= period {
				t.Fatalf("statsFlushDelay(%s) = %s, want [0, %s)", period, d, period)
			}
			seen[d] = true
		}
		if len(seen) < 2 {
			t.Fatalf("statsFlushDelay(%s) returned a constant delay", period)
		}
	}
}

func TestStatsFlushPeriodControlsCounterUpdate(t *testing.T) {
	removeSetting := func() { _ = os.Remove(settingPath) }

	t.Run("short period updates counter", func(t *testing.T) {
		removeSetting()
		conf := DefaultConf()
		conf.StatsFlushPeriod = time.Second
		base, km := newStatsFlushTestMeta(t, conf)
		overrideStatsFlushDelay(t, func(time.Duration) time.Duration { return 0 })

		km.updateStats(1024, 1)
		ctx := Background()
		base.sessWG.Add(1)
		go base.flushStats(ctx)

		deadline := time.Now().Add(1500 * time.Millisecond)
		for {
			if v, err := km.getCounter(usedSpace); err == nil && v >= 1024 {
				break
			}
			if time.Now().After(deadline) {
				ctx.Cancel()
				base.sessWG.Wait()
				t.Fatalf("counter not updated within 1.5s for 1s period")
			}
			time.Sleep(20 * time.Millisecond)
		}
		ctx.Cancel()
		base.sessWG.Wait()
	})

	t.Run("long period does not update early", func(t *testing.T) {
		removeSetting()
		conf := DefaultConf()
		conf.StatsFlushPeriod = 10 * time.Second
		base, km := newStatsFlushTestMeta(t, conf)
		overrideStatsFlushDelay(t, func(time.Duration) time.Duration { return 5 * time.Second })

		km.updateStats(2048, 1)
		ctx := Background()
		base.sessWG.Add(1)
		go base.flushStats(ctx)

		time.Sleep(200 * time.Millisecond)
		if v, err := km.getCounter(usedSpace); err != nil || v != 0 {
			ctx.Cancel()
			base.sessWG.Wait()
			t.Fatalf("counter changed before phase reached: v=%d err=%v", v, err)
		}
		ctx.Cancel()
		base.sessWG.Wait()
	})
}

func TestStatsFlushBoundedRetries(t *testing.T) {
	oldTimeout := statsFlushTimeout
	oldRetries := statsFlushRetries
	statsFlushTimeout = 300 * time.Millisecond
	statsFlushRetries = 2
	t.Cleanup(func() {
		statsFlushTimeout = oldTimeout
		statsFlushRetries = oldRetries
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)

	flaky := &failingClient{tkvClient: km.client, memClient: km.client, errs: 1000}
	km.client = flaky

	start := time.Now()
	km.doFlushStats()
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("doFlushStats took %s with bounded retries, want < 2s", elapsed)
	}
	if got := flaky.calls.Load(); got == 0 || got > 4 {
		t.Fatalf("flaky client saw %d txn calls, want limited retries", got)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 4096 {
		t.Fatalf("newSpace = %d after failed flush, want 4096 preserved", v)
	}
}

func TestStatsFlushTimeout(t *testing.T) {
	oldTimeout := statsFlushTimeout
	oldRetries := statsFlushRetries
	statsFlushTimeout = 200 * time.Millisecond
	statsFlushRetries = 10
	t.Cleanup(func() {
		statsFlushTimeout = oldTimeout
		statsFlushRetries = oldRetries
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(2048, 0)

	slow := &failingClient{tkvClient: km.client, memClient: km.client, errs: 1, block: 10 * time.Second}
	km.client = slow

	start := time.Now()
	km.doFlushStats()
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("doFlushStats took %s, want timeout near 200ms", elapsed)
	}
	if got := slow.calls.Load(); got != 1 {
		t.Fatalf("slow client saw %d txn calls, want 1 before timeout", got)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 2048 {
		t.Fatalf("newSpace = %d after timeout, want 2048 preserved", v)
	}
}

type recordingEngine struct {
	engine
	calls *[]time.Time
	mu    *sync.Mutex
}

func (r *recordingEngine) doFlushStats() {
	r.mu.Lock()
	*r.calls = append(*r.calls, time.Now())
	r.mu.Unlock()
}

type failingClient struct {
	tkvClient
	memClient tkvClient
	errs      int64
	block     time.Duration
	calls     atomic.Int64
}

func (f *failingClient) shouldRetry(err error) bool { return true }

func (f *failingClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	f.calls.Add(1)
	if f.block > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(f.block):
		}
	}
	if f.errs > 0 {
		return errors.New("write conflict: injected")
	}
	return f.memClient.txn(ctx, fn, retry)
}

func (f *failingClient) close() error { return nil }

type uncertainClient struct {
	tkvClient
	memClient tkvClient
	uncertain atomic.Bool
	calls     atomic.Int64
}

func (u *uncertainClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	u.calls.Add(1)
	err := u.memClient.txn(ctx, fn, retry)
	if err == nil && u.uncertain.CompareAndSwap(false, true) {
		// Simulate a commit whose response was lost after it was applied.
		return errors.New("execution result undetermined")
	}
	return err
}

func TestStatsFlushIdempotentAfterAmbiguousCommit(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)

	client := &uncertainClient{tkvClient: km.client, memClient: km.client}
	km.client = client

	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after ambiguous commit = %d, err %v, want 4096", v, err)
	}
	if km.statsSpacePending != 4096 || km.statsSpaceToken == 0 {
		t.Fatalf("pending=%d token=%d, want retained pending 4096 and token",
			km.statsSpacePending, km.statsSpaceToken)
	}

	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after retry = %d, err %v, want 4096 (no double count)", v, err)
	}
	if km.statsSpacePending != 0 || km.statsSpaceToken != 0 {
		t.Fatalf("pending=%d token=%d after retry, want cleared", km.statsSpacePending, km.statsSpaceToken)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 0 {
		t.Fatalf("newSpace = %d after retry, want 0", v)
	}
	if got := client.calls.Load(); got != 2 {
		t.Fatalf("txn calls = %d, want 2", got)
	}
}

func TestStatsFlushAckKeysCleanedOnSessionClose(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sid      uint64
		readOnly bool
	}{
		{"recorded session", 42, false},
		{"unrecorded session", 0, false},
		{"read-only session", 0, true},
		{"read-only session with sid", 42, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf := DefaultConf()
			_, km := newStatsFlushTestMeta(t, conf)
			km.sid = tc.sid
			ackSid := km.statsAckSid()
			if ackSid == 0 {
				t.Fatal("statsAckSid must not be zero")
			}
			spaceAck := km.statsAckKey(ackSid, usedSpace)
			inodesAck := km.statsAckKey(ackSid, totalInodes)
			if err := km.setValue(spaceAck, packCounter(1)); err != nil {
				t.Fatalf("set space ack: %s", err)
			}
			if err := km.setValue(inodesAck, packCounter(2)); err != nil {
				t.Fatalf("set inodes ack: %s", err)
			}
			km.conf.ReadOnly = tc.readOnly

			if err := km.CloseSession(); err != nil {
				t.Fatalf("close session: %s", err)
			}
			for _, key := range [][]byte{spaceAck, inodesAck} {
				v, err := km.get(key)
				if tc.readOnly {
					if err != nil || v == nil {
						t.Fatalf("read-only ack key %q after CloseSession = %v, err %v, want preserved", key, v, err)
					}
				} else if err != nil || v != nil {
					t.Fatalf("ack key %q after CloseSession = %v, err %v, want deleted", key, v, err)
				}
			}
		})
	}
}

func TestStatsFlushStaleCleanupKeepsAckKeys(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(77)
	spaceAck := km.statsAckKey(sid, usedSpace)
	if err := km.setValue(spaceAck, packCounter(1)); err != nil {
		t.Fatalf("set space ack: %s", err)
	}

	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale session: %s", err)
	}
	if v, err := km.get(spaceAck); err != nil || v == nil {
		t.Fatalf("ack key after stale cleanup = %v, err %v, want preserved for grace period", v, err)
	}
	if v, err := km.get(km.statsAckTombstoneKey(sid)); err != nil || v == nil {
		t.Fatalf("stale ack tombstone = %v, err %v, want recorded", v, err)
	}
}

func TestStatsFlushStaleAckReclaimedAfterGrace(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(78)
	spaceAck := km.statsAckKey(sid, usedSpace)
	tomb := km.statsAckTombstoneKey(sid)
	if err := km.setValue(spaceAck, packCounter(1)); err != nil {
		t.Fatalf("set space ack: %s", err)
	}
	setTestTombstone(t, km, sid, time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())

	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}
	if v, err := km.get(spaceAck); err != nil || v != nil {
		t.Fatalf("ack key after grace cleanup = %v, err %v, want deleted", v, err)
	}
	raw, err := km.get(tomb)
	if err != nil {
		t.Fatalf("get reclaim marker: %s", err)
	}
	_, mask, spaceToken, _, ok := parseStatsReclaim(raw)
	if !ok || mask != 1 || spaceToken != 1 {
		t.Fatalf("tombstone after reclaim = %v (ok=%v mask=%d spaceToken=%d), want mask 1 and token 1", raw, ok, mask, spaceToken)
	}
	// The reclaim marker itself is removed after another grace period.
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup reclaim marker: %s", err)
	}
	if v, err := km.get(tomb); err != nil || v != nil {
		t.Fatalf("reclaim marker after second grace = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushNewSessionClearsTombstone(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 93
	tomb := km.statsAckTombstoneKey(km.sid)
	setTestTombstone(t, km, km.sid, time.Now().Unix())
	if err := km.doNewSession([]byte("{}"), true); err != nil {
		t.Fatalf("new session update: %s", err)
	}
	if v, err := km.get(tomb); err != nil || v != nil {
		t.Fatalf("tombstone after doNewSession(update) = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushRefreshClearsStaleTombstone(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 91
	tomb := km.statsAckTombstoneKey(km.sid)
	setTestTombstone(t, km, km.sid, time.Now().Unix())
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh session: %s", err)
	}
	if v, err := km.get(tomb); err != nil || v != nil {
		t.Fatalf("tombstone after session revival = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushCloseDrainsAfterPendingSuccess(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)

	client := &uncertainClient{tkvClient: km.client, memClient: km.client}
	km.client = client
	km.doFlushStats() // committed but response lost: pending 4096 stays
	km.updateStats(8192, 0)

	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %s", err)
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 12288 {
		t.Fatalf("counter after CloseSession = %d, err %v, want 12288", v, err)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 0 {
		t.Fatalf("newSpace after CloseSession = %d, want 0", v)
	}
}

func TestStatsFlushAckReclaimedDoesNotDoubleCount(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	// Exercise XFL reclaim for the original owner. A replacement uses XFM.
	km.sid = 55
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	client := &uncertainClient{tkvClient: km.client, memClient: km.client}
	km.client = client
	km.doFlushStats() // committed but response lost
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter before stale cleanup = %d, err %v, want 4096", v, err)
	}

	// Another client cleans the stale session and reclaims its ack key after grace.
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale session: %s", err)
	}
	setTestTombstone(t, km, km.sid, time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}

	// The original process tries to retry while the session is still missing:
	// session check rejects it without incrementing.
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter while session missing = %d, err %v, want 4096", v, err)
	}

	// The original process revives: drop the uncertain pending token.
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh revived session: %s", err)
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after revival retry = %d, err %v, want 4096 (no double count)", v, err)
	}
	km.updateStats(1024, 0)
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 5120 {
		t.Fatalf("counter after new delta = %d, err %v, want 5120", v, err)
	}
}

func TestStatsFlushReclaimMarkerTokenMismatchKeepsPending(t *testing.T) {
	oldRetries := statsFlushRetries
	statsFlushRetries = 1
	t.Cleanup(func() { statsFlushRetries = oldRetries })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 910
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	km.doFlushStats() // applied, leaves ack with token T1
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after first flush = %d, err %v", v, err)
	}
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.updateStats(2048, 0)
	km.doFlushStats() // never applied: pending 2048 with token T2
	km.client = mem
	if km.statsSpacePending != 2048 || atomic.LoadInt64(&km.newSpace) != 2048 {
		t.Fatalf("setup pending=%d newSpace=%d", km.statsSpacePending, km.newSpace)
	}
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh: %s", err)
	}
	if km.statsSpacePending != 2048 || atomic.LoadInt64(&km.newSpace) != 2048 {
		t.Fatalf("pending=%d newSpace=%d after revival, want unapplied token T2 kept",
			km.statsSpacePending, atomic.LoadInt64(&km.newSpace))
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 6144 {
		t.Fatalf("counter after retry = %d, err %v, want 6144", v, err)
	}
}

type ambiguousTxnClient struct {
	tkvClient
	memClient tkvClient
	n         atomic.Int64
	failAt    atomic.Int64
}

func (a *ambiguousTxnClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	n := a.n.Add(1)
	err := a.memClient.txn(ctx, f, retry)
	if err == nil && n == a.failAt.Load() {
		return errors.New("execution result undetermined")
	}
	return err
}

func TestStatsFlushAmbiguousReviveCommitStillResolvesPending(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 911
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &uncertainClient{tkvClient: mem, memClient: mem}
	km.doFlushStats() // applied, response lost
	km.client = mem
	if km.statsSpacePending != 4096 {
		t.Fatalf("setup pending=%d", km.statsSpacePending)
	}
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	amb := &ambiguousTxnClient{tkvClient: mem, memClient: mem}
	amb.failAt.Store(2) // second txn (revival) commits then reports an error
	km.client = amb
	if err := km.doRefreshSession(); err == nil {
		t.Fatal("doRefreshSession = nil, want ambiguous commit error")
	}
	if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("pending=%d newSpace=%d after ambiguous revive, want resolved from marker",
			km.statsSpacePending, atomic.LoadInt64(&km.newSpace))
	}
	km.client = mem
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh after ambiguous commit: %s", err)
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after ambiguous revive = %d, err %v, want 4096 (no double count)", v, err)
	}
}

func TestStatsFlushCloseWaitsForReviveThenCleans(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 912
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	km.lockRevive()
	done := make(chan error, 1)
	go func() { done <- km.CloseSession() }()
	wait := time.Now().Add(2 * time.Second)
	for {
		if v, err := km.getCounter(usedSpace); err == nil && v == 4096 {
			break
		}
		if time.Now().After(wait) {
			km.unlockRevive()
			t.Fatal("CloseSession did not flush pending stats while waiting for revive")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if v, err := km.get(km.sessionKey(km.sid)); err != nil || v == nil {
		km.unlockRevive()
		t.Fatalf("session key removed before revive lock released: %v, err %v", v, err)
	}
	km.unlockRevive()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("CloseSession: %s", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CloseSession did not finish after revive lock released")
	}
	if v, err := km.get(km.sessionKey(km.sid)); err != nil || v != nil {
		t.Fatalf("session key after CloseSession = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushCleanupCursorPersistsAcrossLeaders(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	// XFL keys sort by name then big-endian sid; put the orphan after the
	// first pass window (128 keys).
	for i := 0; i < 140; i++ {
		sid := uint64(2000 + i)
		if err := km.setValue(km.sessionKey(sid), km.packInt64(time.Now().Add(time.Hour).Unix())); err != nil {
			t.Fatalf("set session %d: %s", sid, err)
		}
		if err := km.setValue(km.statsAckKey(sid, usedSpace), packCounter(1)); err != nil {
			t.Fatalf("set ack %d: %s", sid, err)
		}
	}
	const orphan = uint64(5000)
	if err := km.setValue(km.statsAckKey(orphan, usedSpace), packCounter(1)); err != nil {
		t.Fatalf("set orphan ack: %s", err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("first cleanup: %s", err)
	}
	if v, err := km.get(km.statsAckTombstoneKey(orphan)); err != nil || v != nil {
		t.Fatalf("orphan tombstone after first pass = %v, err %v, want absent", v, err)
	}
	if v, err := km.get(km.statsCursorKey("XFL")); err != nil || len(v) == 0 {
		t.Fatalf("persisted XFL cursor = %v, err %v, want present", v, err)
	}

	// A different mount (new kvMeta over the same backend) takes over cleanup.
	km2 := &kvMeta{baseMeta: newBaseMeta("", conf), client: km.client, statsLocalSid: km.statsLocalSid}
	km2.en = km2
	if err := km2.cleanupStatsAck(); err != nil {
		t.Fatalf("second cleanup: %s", err)
	}
	if v, err := km2.get(km2.statsAckTombstoneKey(orphan)); err != nil || v == nil {
		t.Fatalf("orphan tombstone after second leader = %v, err %v, want created", v, err)
	}
}

func TestStatsFlushCleanupCursorRetriesFailedBatch(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	const total = 40
	var sids []uint64
	for i := 0; i < total; i++ {
		sid := uint64(300 + i)
		sids = append(sids, sid)
		if err := km.setValue(km.statsAckKey(sid, usedSpace), packCounter(1)); err != nil {
			t.Fatalf("set ack: %s", err)
		}
		setTestTombstone(t, km, sid, old)
	}
	mem := km.client
	fail := &failTxnClient{tkvClient: mem, memClient: mem}
	fail.failAt.Store(2) // first scan ok, first write txn fails
	km.client = fail
	if err := km.cleanupStatsAck(); err == nil {
		t.Fatal("cleanupStatsAck = nil, want injected write error")
	}
	km.client = mem
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("retry cleanup: %s", err)
	}
	for _, sid := range sids {
		if v, err := km.get(km.statsAckKey(sid, usedSpace)); err != nil || v != nil {
			t.Fatalf("ack %d after retry = %v, err %v, want deleted", sid, v, err)
		}
		raw, err := km.get(km.statsAckTombstoneKey(sid))
		if _, mask, _, _, ok := parseStatsReclaim(raw); err != nil || !ok || mask&1 == 0 {
			t.Fatalf("tombstone %d after retry = %v, err %v, want reclaim marker", sid, raw, err)
		}
	}
}

type blockingFlushEngine struct {
	engine
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (e *blockingFlushEngine) doFlushStats() {
	e.once.Do(func() { close(e.started) })
	<-e.release
}

func newFakeFlushBase(eng engine) *baseMeta {
	b := &baseMeta{
		conf:        &Config{},
		fsStatsLock: make(chan struct{}, 1),
		reviveMu:    make(chan struct{}, 1),
	}
	b.setFormat(&Format{})
	b.en = eng
	return b
}

func TestStatsFlushFallbackDeadline(t *testing.T) {
	eng := &blockingFlushEngine{started: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	start := time.Now()
	err := b.flushStatsBefore(time.Now().Add(100 * time.Millisecond))
	elapsed := time.Since(start)
	close(eng.release)
	if err == nil {
		t.Fatal("flushStatsBefore = nil, want deadline error for blocking fallback engine")
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("flushStatsBefore took %s, want bounded by 100ms deadline", elapsed)
	}
}

func TestStatsFlushContextCancelBoundsBackgroundFallback(t *testing.T) {
	eng := &blockingFlushEngine{started: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	ctx := NewContext(0, 0, []uint32{0})
	done := make(chan struct{})
	go func() {
		b.doFlushStatsCtx(ctx)
		close(done)
	}()
	select {
	case <-eng.started:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("fallback flush did not start")
	}
	ctx.Cancel()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		close(eng.release)
		t.Fatal("doFlushStatsCtx did not return after cancel")
	}
	if b.tryLockStats() {
		b.unlockStats()
		t.Fatal("fsStatsLock released while detached fallback flush is still running")
	}
	close(eng.release)
	wait := time.Now().Add(time.Second)
	for !b.tryLockStats() {
		if time.Now().After(wait) {
			t.Fatal("fsStatsLock not released after fallback flush finished")
		}
		time.Sleep(time.Millisecond)
	}
	b.unlockStats()
}

type overlapFlushEngine struct {
	engine
	mu        sync.Mutex
	calls     int
	active    int
	maxActive int
	started   chan struct{}
	release   chan struct{}
	once      sync.Once
}

func (e *overlapFlushEngine) doFlushStats() {
	e.mu.Lock()
	e.calls++
	e.active++
	if e.active > e.maxActive {
		e.maxActive = e.active
	}
	e.mu.Unlock()
	e.once.Do(func() { close(e.started) })
	<-e.release
	e.mu.Lock()
	e.active--
	e.mu.Unlock()
}

func TestStatsFlushFallbackDoesNotOverlapAfterCancel(t *testing.T) {
	eng := &overlapFlushEngine{started: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	ctx := NewContext(0, 0, []uint32{0})
	bgDone := make(chan struct{})
	go func() {
		b.doFlushStatsCtx(ctx)
		close(bgDone)
	}()
	select {
	case <-eng.started:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("background fallback flush did not start")
	}
	ctx.Cancel()
	select {
	case <-bgDone:
	case <-time.After(500 * time.Millisecond):
		close(eng.release)
		t.Fatal("background fallback flush did not return after cancel")
	}
	err := b.flushStatsBefore(time.Now().Add(120 * time.Millisecond))
	if err == nil {
		close(eng.release)
		t.Fatal("flushStatsBefore = nil, want deadline while first flush still running")
	}
	eng.mu.Lock()
	calls, maxActive := eng.calls, eng.maxActive
	eng.mu.Unlock()
	if calls != 1 || maxActive != 1 {
		close(eng.release)
		t.Fatalf("fallback doFlushStats calls=%d maxActive=%d, want serialized", calls, maxActive)
	}
	close(eng.release)
}

func TestStatsFlushCloseSessionBudgetWithFallbackEngine(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })
	eng := &blockingFlushEngine{started: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- b.CloseSession() }()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		close(eng.release)
		if err != nil {
			t.Fatalf("CloseSession = %v", err)
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
		}
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("CloseSession blocked past budget for non-KV fallback engine")
	}
}

func TestStatsFlushRecordedSessionIdempotentAfterAmbiguousCommit(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 42
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	client := &uncertainClient{tkvClient: mem, memClient: mem}
	km.client = client
	km.doFlushStats()
	km.client = mem
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after ambiguous commit = %d, err %v, want 4096", v, err)
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after retry = %d, err %v, want 4096 (no double count)", v, err)
	}
	if km.statsSpacePending != 0 || km.statsSpaceToken != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("pending=%d token=%d newSpace=%d after retry, want cleared",
			km.statsSpacePending, km.statsSpaceToken, km.newSpace)
	}
}

func TestStatsFlushCleanStaleSessionsReclaimsAck(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(931)
	if err := km.setValue(km.statsAckKey(sid, usedSpace), packCounter(1)); err != nil {
		t.Fatalf("set ack: %s", err)
	}
	setTestTombstone(t, km, sid, time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())
	km.CleanStaleSessions(Background())
	if v, err := km.get(km.statsAckKey(sid, usedSpace)); err != nil || v != nil {
		t.Fatalf("ack after CleanStaleSessions = %v, err %v, want deleted", v, err)
	}
	raw, err := km.get(km.statsAckTombstoneKey(sid))
	if _, mask, _, _, ok := parseStatsReclaim(raw); err != nil || !ok || mask&1 == 0 {
		t.Fatalf("tombstone after CleanStaleSessions = %v, err %v, want reclaim marker", raw, err)
	}
}

func TestStatsFlushCloseAfterStaleCleanAppliesPending(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(913)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale session: %s", err)
	}
	km.updateStats(4096, 2)
	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %s", err)
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("usedSpace after CloseSession = %d, err %v, want 4096", v, err)
	}
	if v, err := km.getCounter(totalInodes); err != nil || v != 2 {
		t.Fatalf("totalInodes after CloseSession = %d, err %v, want 2", v, err)
	}
	if atomic.LoadInt64(&km.newSpace) != 0 || atomic.LoadInt64(&km.newInodes) != 0 {
		t.Fatalf("pending newSpace=%d newInodes=%d, want 0", km.newSpace, km.newInodes)
	}
}

func TestStatsFlushRefreshAckTokenMismatchKeepsPending(t *testing.T) {
	oldRetries := statsFlushRetries
	statsFlushRetries = 1
	t.Cleanup(func() { statsFlushRetries = oldRetries })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 914
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	km.doFlushStats()
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.updateStats(2048, 0)
	km.doFlushStats()
	km.client = mem
	if km.statsSpacePending != 2048 {
		t.Fatalf("setup pending=%d, want 2048", km.statsSpacePending)
	}
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	if ack, err := km.get(km.statsAckKey(km.sid, usedSpace)); err != nil || len(ack) == 0 {
		t.Fatalf("fresh tombstone should keep old ack: %v, err %v", ack, err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh: %s", err)
	}
	if km.statsSpacePending != 2048 || atomic.LoadInt64(&km.newSpace) != 2048 {
		t.Fatalf("pending=%d newSpace=%d after revival, want unapplied pending kept",
			km.statsSpacePending, km.newSpace)
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 6144 {
		t.Fatalf("counter after retry = %d, err %v, want 6144", v, err)
	}
}

func TestStatsFlushRefreshSkipsWhenUmountingOrStatsBusy(t *testing.T) {
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 50 * time.Millisecond
	t.Cleanup(func() { statsFlushTimeout = oldTimeout })
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 915
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	km.umounting.Store(true)
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh while umounting: %s", err)
	}
	if v, err := km.get(km.sessionKey(km.sid)); err != nil || v != nil {
		t.Fatalf("session revived while umounting: %v, err %v", v, err)
	}
	km.umounting.Store(false)

	km.lockStats()
	done := make(chan error, 1)
	go func() { done <- km.doRefreshSession() }()
	select {
	case err := <-done:
		km.unlockStats()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("refresh while stats busy = %v, want deadline exceeded", err)
		}
	case <-time.After(300 * time.Millisecond):
		km.unlockStats()
		t.Fatal("doRefreshSession blocked on fsStatsLock")
	}
	if v, err := km.get(km.sessionKey(km.sid)); err != nil || v != nil {
		t.Fatalf("session revived while stats lock busy: %v, err %v", v, err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh after stats lock released: %s", err)
	}
	if v, err := km.get(km.sessionKey(km.sid)); err != nil || v == nil {
		t.Fatalf("session not revived: %v, err %v", v, err)
	}
}

func TestStatsFlushCloseBoundedWhileReviveLocked(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 920
	if err := km.setValue(km.sessionKey(km.sid), km.packInt64(time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatalf("set session: %s", err)
	}
	km.lockRevive()
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- km.CloseSession() }()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		km.unlockRevive()
		if err != nil {
			t.Fatalf("CloseSession = %v", err)
		}
		if elapsed > 700*time.Millisecond {
			t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
		}
		if v, gerr := km.get(km.sessionKey(km.sid)); gerr != nil || v == nil {
			t.Fatalf("session cleaned without revive lock: %v, err %v", v, gerr)
		}
	case <-time.After(700 * time.Millisecond):
		km.unlockRevive()
		t.Fatal("CloseSession blocked on reviveMu past budget")
	}
}

func TestStatsFlushBackgroundWaitRespectsCancelWhenLockHeld(t *testing.T) {
	eng := &blockingFlushEngine{started: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	ctx := NewContext(0, 0, []uint32{0})
	firstDone := make(chan struct{})
	go func() {
		b.doFlushStatsCtx(ctx) // acquires lock, then detached engine holds it
		close(firstDone)
	}()
	select {
	case <-eng.started:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("first fallback flush did not start")
	}
	// Cancel the first caller; the lock stays with the running engine.
	ctx.Cancel()
	select {
	case <-firstDone:
	case <-time.After(500 * time.Millisecond):
		close(eng.release)
		t.Fatal("first doFlushStatsCtx did not return after cancel")
	}
	secondDone := make(chan struct{})
	go func() {
		b.doFlushStatsCtx(ctx)
		close(secondDone)
	}()
	select {
	case <-secondDone:
	case <-time.After(500 * time.Millisecond):
		close(eng.release)
		t.Fatal("second doFlushStatsCtx blocked on fsStatsLock despite canceled ctx")
	}
	close(eng.release)
}

type refreshTestEngine struct {
	engine
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (e *refreshTestEngine) doRefreshSession() error {
	e.calls.Add(1)
	if e.entered != nil {
		e.once.Do(func() { close(e.entered) })
	}
	if e.release != nil {
		<-e.release
	}
	return nil
}

func (e *refreshTestEngine) getCounter(name string) (int64, error) { return 0, nil }
func (e *refreshTestEngine) doLoad() ([]byte, error)               { return []byte("{}"), nil }
func (e *refreshTestEngine) doCleanStaleSession(sid uint64) error  { return nil }

func newRefreshTestBase(eng engine, heartbeat time.Duration) *baseMeta {
	b := newBaseMeta("", &Config{Heartbeat: heartbeat, NoBGJob: true})
	b.sid = 1
	b.setFormat(&Format{})
	b.en = eng
	return b
}

func TestRefreshHoldsReviveMu(t *testing.T) {
	eng := &refreshTestEngine{entered: make(chan struct{}), release: make(chan struct{})}
	b := newRefreshTestBase(eng, 10*time.Millisecond)
	ctx := NewContext(0, 0, []uint32{0})
	done := make(chan struct{})
	go func() {
		b.refresh(ctx)
		close(done)
	}()
	select {
	case <-eng.entered:
	case <-time.After(time.Second):
		close(eng.release)
		ctx.Cancel()
		t.Fatal("refresh did not call doRefreshSession")
	}
	select {
	case b.reviveMu <- struct{}{}:
		<-b.reviveMu
		close(eng.release)
		ctx.Cancel()
		t.Fatal("refresh did not hold reviveMu during doRefreshSession")
	default:
	}
	close(eng.release)
	ctx.Cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("refresh did not exit after cancel")
	}
}

func TestRefreshRechecksUmountingAfterReviveLock(t *testing.T) {
	eng := &refreshTestEngine{}
	b := newRefreshTestBase(eng, 40*time.Millisecond)
	b.lockRevive()
	ctx := NewContext(0, 0, []uint32{0})
	done := make(chan struct{})
	go func() {
		b.refresh(ctx)
		close(done)
	}()
	// Wait until refresh passed the initial umounting check and blocks on reviveMu.
	time.Sleep(120 * time.Millisecond)
	b.umounting.Store(true)
	b.unlockRevive()
	select {
	case <-done:
	case <-time.After(time.Second):
		ctx.Cancel()
		t.Fatal("refresh did not exit after umounting set")
	}
	ctx.Cancel()
	if eng.calls.Load() != 0 {
		t.Fatalf("doRefreshSession called %d times after umounting was set", eng.calls.Load())
	}
}

func TestStatsFlushCleanupDrainsExpiredUnderChurn(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const churn = 600
	oldNow := statsNow
	now := time.Now()
	statsNow = func() time.Time { return now }
	t.Cleanup(func() { statsNow = oldNow })
	countTombstones := func() int {
		vals, err := km.scanValues(Background(), km.fmtKey("XFC"), -1, nil)
		if err != nil {
			t.Fatalf("scan XFC: %s", err)
		}
		return len(vals)
	}
	for cycle := 0; cycle < 3; cycle++ {
		base := uint64(cycle * churn)
		expired := now.Add(-statsAckStaleGrace - time.Hour).Unix()
		for i := 0; i < churn; i++ {
			setTestTombstone(t, km, 10000+base+uint64(i), expired)
		}
		if err := km.cleanupStatsAck(); err != nil {
			t.Fatalf("cycle %d cleanup: %s", cycle, err)
		}
		if got := countTombstones(); got > churn {
			t.Fatalf("cycle %d tombstone/marker count = %d, want <= %d (expired must drain)", cycle, got, churn)
		}
		now = now.Add(statsAckStaleGrace + time.Hour)
	}
}

func TestStatsFlushMarkerTokenMismatchWithoutRevive(t *testing.T) {
	oldRetries := statsFlushRetries
	statsFlushRetries = 1
	t.Cleanup(func() { statsFlushRetries = oldRetries })
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 917
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	km.doFlushStats() // ack token T1
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.updateStats(2048, 0)
	km.doFlushStats() // pending T2 never applied
	km.client = mem
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	// No revival: retry flush directly while session is still missing. The
	// reclaim marker holds T1, not the pending T2, so T2 must be applied.
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 6144 {
		t.Fatalf("counter after direct retry = %d, err %v, want 6144", v, err)
	}
	if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("pending=%d newSpace=%d after retry, want cleared", km.statsSpacePending, km.newSpace)
	}
}

func TestStatsFlushXFEIndexLifecycle(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(918)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	// doCleanStaleSession writes the tombstone and its XFE expiry index.
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	tomb := km.statsAckTombstoneKey(sid)
	raw, err := km.get(tomb)
	ts, ok := parseTombstoneTime(raw)
	if err != nil || !ok {
		t.Fatalf("tombstone = %v, err %v", raw, err)
	}
	xfe := km.statsTombstoneExpiryKey(ts, sid)
	if v, err := km.get(xfe); err != nil || v == nil {
		t.Fatalf("XFE index after doCleanStaleSession = %v, err %v, want present", v, err)
	}
	// Revival removes both the tombstone and its expiry index.
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh: %s", err)
	}
	for _, key := range [][]byte{tomb, xfe} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("key %q after revival = %v, err %v, want deleted", key, v, err)
		}
	}
	// doNewSession clears a tombstone and its index.
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale 2: %s", err)
	}
	raw, _ = km.get(tomb)
	ts, _ = parseTombstoneTime(raw)
	xfe = km.statsTombstoneExpiryKey(ts, sid)
	if err := km.doNewSession([]byte("{}"), true); err != nil {
		t.Fatalf("new session update: %s", err)
	}
	for _, key := range [][]byte{tomb, xfe} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("key %q after doNewSession = %v, err %v, want deleted", key, v, err)
		}
	}
	// deleteStatsAck removes the tombstone and its index.
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale 3: %s", err)
	}
	raw, _ = km.get(tomb)
	ts, _ = parseTombstoneTime(raw)
	xfe = km.statsTombstoneExpiryKey(ts, sid)
	if err := km.deleteStatsAck(time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("delete stats ack: %s", err)
	}
	for _, key := range [][]byte{tomb, xfe} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("key %q after deleteStatsAck = %v, err %v, want deleted", key, v, err)
		}
	}
	// A stale index entry with an older ts is dropped by cleanup while the
	// newer tombstone/index remain.
	const sid2 = uint64(919)
	now := time.Now()
	oldTs := now.Add(-statsAckStaleGrace - 2*time.Hour).Unix()
	newTs := now.Add(-time.Hour).Unix()
	if err := km.setValue(km.statsTombstoneExpiryKey(oldTs, sid2), []byte{1}); err != nil {
		t.Fatalf("set old XFE: %s", err)
	}
	if err := km.setValue(km.statsTombstoneExpiryKey(newTs, sid2), []byte{1}); err != nil {
		t.Fatalf("set new XFE: %s", err)
	}
	if err := km.setValue(km.statsAckTombstoneKey(sid2), km.packInt64(newTs)); err != nil {
		t.Fatalf("set new tombstone: %s", err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stale index: %s", err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(oldTs, sid2)); err != nil || v != nil {
		t.Fatalf("stale XFE index = %v, err %v, want deleted", v, err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(newTs, sid2)); err != nil || v == nil {
		t.Fatalf("new XFE index = %v, err %v, want kept", v, err)
	}
	// doCleanStaleSession replaces an existing tombstone and its index.
	if err := km.doCleanStaleSession(sid2); err != nil {
		t.Fatalf("clean stale overwrite: %s", err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(newTs, sid2)); err != nil || v != nil {
		t.Fatalf("old XFE after overwrite = %v, err %v, want deleted", v, err)
	}
	raw, _ = km.get(km.statsAckTombstoneKey(sid2))
	ts, ok = parseTombstoneTime(raw)
	if !ok {
		t.Fatalf("overwritten tombstone = %v", raw)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(ts, sid2)); err != nil || v == nil {
		t.Fatalf("new XFE after overwrite = %v, err %v, want present", v, err)
	}
}

type blockingCloseEngine struct {
	engine
	dirStat bool
	clean   bool
	release chan struct{}
	started chan struct{}
	once    sync.Once
}

func (e *blockingCloseEngine) doFlushStats()                    {}
func (e *blockingCloseEngine) getCounter(string) (int64, error) { return 0, nil }
func (e *blockingCloseEngine) doUpdateDirStat(Context, map[Ino]dirStat) error {
	e.once.Do(func() { close(e.started) })
	if e.release != nil {
		<-e.release
	}
	return nil
}
func (e *blockingCloseEngine) doCleanStaleSession(uint64) error {
	e.once.Do(func() { close(e.started) })
	if e.release != nil {
		<-e.release
	}
	return nil
}

func TestStatsFlushCloseBoundedDirStatAndCleanup(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	t.Run("dir stat", func(t *testing.T) {
		eng := &blockingCloseEngine{release: make(chan struct{}), started: make(chan struct{})}
		b := newFakeFlushBase(eng)
		b.setFormat(&Format{DirStats: true})
		b.dirStats = map[Ino]dirStat{1: {}}
		done := make(chan error, 1)
		start := time.Now()
		go func() { done <- b.CloseSession() }()
		select {
		case err := <-done:
			elapsed := time.Since(start)
			close(eng.release)
			if err != nil {
				t.Fatalf("CloseSession = %v", err)
			}
			if elapsed > 700*time.Millisecond {
				t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
			}
		case <-time.After(700 * time.Millisecond):
			close(eng.release)
			t.Fatal("CloseSession blocked in doUpdateDirStat past budget")
		}
	})
	t.Run("stale session cleanup", func(t *testing.T) {
		eng := &blockingCloseEngine{release: make(chan struct{}), started: make(chan struct{})}
		b := newFakeFlushBase(eng)
		b.sid = 1
		done := make(chan error, 1)
		start := time.Now()
		go func() { done <- b.CloseSession() }()
		select {
		case err := <-done:
			elapsed := time.Since(start)
			close(eng.release)
			if err != nil {
				t.Fatalf("CloseSession = %v", err)
			}
			if elapsed > 700*time.Millisecond {
				t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
			}
		case <-time.After(700 * time.Millisecond):
			close(eng.release)
			t.Fatal("CloseSession blocked in doCleanStaleSession past budget")
		}
	})
}

type blockingBackgroundFlushEngine struct {
	engine
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (e *blockingBackgroundFlushEngine) doFlushStats()                    {}
func (e *blockingBackgroundFlushEngine) getCounter(string) (int64, error) { return 0, nil }
func (e *blockingBackgroundFlushEngine) doUpdateDirStat(Context, map[Ino]dirStat) error {
	e.once.Do(func() { close(e.started) })
	<-e.release
	return nil
}
func (e *blockingBackgroundFlushEngine) doFlushQuotas(Context, []*iQuota) error { return nil }
func (e *blockingBackgroundFlushEngine) doCleanStaleSession(uint64) error       { return nil }

func TestStatsFlushCloseBoundedWhenBackgroundFlushStuck(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	eng := &blockingBackgroundFlushEngine{started: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	b.conf.DirStatFlushPeriod = 10 * time.Millisecond
	b.setFormat(&Format{DirStats: true})
	b.dirStats = map[Ino]dirStat{1: {}}

	ctx := Background()
	b.sessCtx = ctx
	b.sessWG.Add(1)
	bgDone := make(chan struct{})
	go func() {
		defer close(bgDone)
		b.flushDirStat(ctx)
	}()
	defer func() {
		close(eng.release)
		<-bgDone
	}()
	select {
	case <-eng.started:
	case <-time.After(time.Second):
		t.Fatal("background dir stat flush did not start")
	}

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- b.CloseSession() }()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("CloseSession = %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
		}
	case <-time.After(700 * time.Millisecond):
		t.Fatal("CloseSession blocked in sessWG.Wait past shutdown budget")
	}
}

type idleCloseEngine struct{ engine }

func (e *idleCloseEngine) doFlushStats()                                  {}
func (e *idleCloseEngine) getCounter(string) (int64, error)               { return 0, nil }
func (e *idleCloseEngine) doUpdateDirStat(Context, map[Ino]dirStat) error { return nil }
func (e *idleCloseEngine) doFlushQuotas(Context, []*iQuota) error         { return nil }
func (e *idleCloseEngine) doCleanStaleSession(uint64) error               { return nil }
func (e *idleCloseEngine) doDeleteSlice(uint64, uint32) error             { return nil }

func TestStatsFlushCloseBoundedWhenDeleteSliceWorkerStuck(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	b := newFakeFlushBase(&idleCloseEngine{})
	b.msgCallbacks = &msgCallbacks{callbacks: make(map[uint32]MsgCallback)}
	b.conf.MaxDeletes = 1
	b.sessCtx = Background()
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	b.OnMsg(DeleteSlice, func(args ...interface{}) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	})
	b.startDeleteSliceTasks()
	t.Cleanup(func() {
		close(release)
		b.dSliceWG.Wait()
	})
	b.deleteSlice(1, 1)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("delete slice worker did not start")
	}

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- b.CloseSession() }()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("CloseSession = %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
		}
	case <-time.After(700 * time.Millisecond):
		t.Fatal("CloseSession blocked in dSliceWG.Wait past shutdown budget")
	}
}

func TestStatsFlushCleanupAckBatch(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	for i := 0; i < 43; i++ {
		sid := uint64(100 + i)
		if err := km.setValue(km.statsAckKey(sid, usedSpace), packCounter(1)); err != nil {
			t.Fatalf("set ack %d: %s", sid, err)
		}
		setTestTombstone(t, km, sid, old)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}
	for i := 0; i < 43; i++ {
		sid := uint64(100 + i)
		if v, err := km.get(km.statsAckKey(sid, usedSpace)); err != nil || v != nil {
			t.Fatalf("ack %d after batch cleanup = %v, err %v", sid, v, err)
		}
		raw, err := km.get(km.statsAckTombstoneKey(sid))
		if _, mask, _, _, ok := parseStatsReclaim(raw); err != nil || !ok || mask&1 == 0 {
			t.Fatalf("tombstone %d after batch cleanup = %v, err %v, want reclaim marker", sid, raw, err)
		}
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup reclaimed batch: %s", err)
	}
	for i := 0; i < 43; i++ {
		sid := uint64(100 + i)
		if v, err := km.get(km.statsAckTombstoneKey(sid)); err != nil || v != nil {
			t.Fatalf("reclaim marker %d after second grace = %v, err %v, want deleted", sid, v, err)
		}
	}
}

func TestStatsFlushCloseDeadlineSharedWithBackground(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	oldTimeout := statsFlushTimeout
	statsFlushShutdownBudget = 150 * time.Millisecond
	statsFlushTimeout = 300 * time.Millisecond
	t.Cleanup(func() {
		statsFlushShutdownBudget = oldBudget
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)
	slow := &failingClient{tkvClient: km.client, memClient: km.client, errs: 1, block: 10 * time.Second}
	km.client = slow

	done := make(chan struct{})
	go func() {
		km.baseMeta.doFlushStats()
		close(done)
	}()
	wait := time.Now().Add(time.Second)
	for slow.calls.Load() == 0 && time.Now().Before(wait) {
		time.Sleep(time.Millisecond)
	}
	if slow.calls.Load() == 0 {
		t.Fatal("background flush did not start")
	}

	start := time.Now()
	err := km.CloseSession()
	elapsed := time.Since(start)
	<-done
	if err != nil {
		t.Fatalf("CloseSession = %v, want nil (stats flush errors are best-effort)", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("CloseSession took %s with shared shutdown budget 150ms, want < 400ms", elapsed)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 4096 {
		t.Fatalf("newSpace = %d after deadline, want 4096 preserved", v)
	}
	waitStatsLockFree(t, km)
}

func waitStatsLockFree(t *testing.T, km *kvMeta) {
	t.Helper()
	wait := time.Now().Add(2 * time.Second)
	for !km.tryLockStats() {
		if time.Now().After(wait) {
			t.Fatal("fsStatsLock not released after CloseSession")
		}
		time.Sleep(time.Millisecond)
	}
	km.unlockStats()
}

func TestStatsFlushCloseStopsBackgroundFlushAtBudget(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	oldTimeout := statsFlushTimeout
	statsFlushShutdownBudget = 150 * time.Millisecond
	statsFlushTimeout = 5 * time.Second
	t.Cleanup(func() {
		statsFlushShutdownBudget = oldBudget
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	base, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)
	slow := &failingClient{tkvClient: km.client, memClient: km.client, errs: 1, block: 10 * time.Second}
	km.client = slow

	ctx := NewContext(0, 0, []uint32{0})
	base.sessCtx = ctx
	base.sessWG.Add(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		base.flushStats(ctx)
	}()

	wait := time.Now().Add(3 * time.Second)
	for slow.calls.Load() == 0 && time.Now().Before(wait) {
		time.Sleep(5 * time.Millisecond)
	}
	if slow.calls.Load() == 0 {
		ctx.Cancel()
		<-done
		t.Fatal("background flush did not start")
	}

	start := time.Now()
	err := km.CloseSession()
	elapsed := time.Since(start)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("background flush was not canceled by CloseSession")
	}
	if err != nil {
		t.Fatalf("CloseSession = %v, want nil", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("CloseSession took %s, want bounded by 150ms shutdown budget", elapsed)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 4096 {
		t.Fatalf("newSpace = %d, want 4096 preserved", v)
	}
	waitStatsLockFree(t, km)
}

type reentrantFlushEngine struct {
	engine
	baseMeta *baseMeta
	flushed  atomic.Bool
}

func (e *reentrantFlushEngine) doFlushStats() { e.flushed.Store(true) }

// Mirrors the promoted baseMeta method that non-KV engines expose; the
// dispatcher must not select it (doing so would re-enter fsStatsLock).
func (e *reentrantFlushEngine) doFlushStatsCtx(ctx Context) {
	e.baseMeta.doFlushStatsCtx(ctx)
}

func TestDoFlushStatsDoesNotReenterBaseMeta(t *testing.T) {
	b := &baseMeta{
		conf:        &Config{},
		fsStatsLock: make(chan struct{}, 1),
	}
	e := &reentrantFlushEngine{baseMeta: b}
	b.en = e
	done := make(chan struct{})
	go func() {
		b.doFlushStats()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("doFlushStats deadlocked via promoted baseMeta.doFlushStatsCtx")
	}
	if !e.flushed.Load() {
		t.Fatal("engine doFlushStats was not called")
	}
}

func TestStatsFlushRefreshOldClientCleanupKeepsPending(t *testing.T) {
	oldRetries := statsFlushRetries
	statsFlushRetries = 1
	t.Cleanup(func() { statsFlushRetries = oldRetries })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5151)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.doFlushStats() // never applied
	km.client = mem
	if km.statsSpacePending != 4096 || atomic.LoadInt64(&km.newSpace) != 4096 {
		t.Fatalf("setup pending=%d newSpace=%d", km.statsSpacePending, km.newSpace)
	}
	// Simulate an old-version cleaner: delete session keys without XFC.
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.delete(km.sessionKey(sid))
		tx.delete(km.legacySessionKey(sid))
		tx.delete(km.sessionInfoKey(sid))
		return nil
	}); err != nil {
		t.Fatalf("old-version cleanup: %s", err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh: %s", err)
	}
	if km.statsSpacePending != 4096 || atomic.LoadInt64(&km.newSpace) != 4096 {
		t.Fatalf("after old cleanup revival pending=%d newSpace=%d, want 4096 kept",
			km.statsSpacePending, km.newSpace)
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after revival = %d, err %v, want 4096", v, err)
	}
}

func TestStatsFlushRefreshNeverAppliedAfterReclaimKeepsPending(t *testing.T) {
	oldRetries := statsFlushRetries
	statsFlushRetries = 1
	t.Cleanup(func() { statsFlushRetries = oldRetries })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 5152
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.doFlushStats() // never applied: ack absent
	km.client = mem
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh: %s", err)
	}
	if km.statsSpacePending != 4096 || atomic.LoadInt64(&km.newSpace) != 4096 {
		t.Fatalf("after reclaimed unapplied pending=%d newSpace=%d, want 4096 kept",
			km.statsSpacePending, km.newSpace)
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after revival = %d, err %v, want 4096", v, err)
	}
}

func TestStatsFlushCleanupFreshTombstoneNegativeControl(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(88)
	ack := km.statsAckKey(sid, usedSpace)
	tomb := km.statsAckTombstoneKey(sid)
	if err := km.setValue(ack, packCounter(7)); err != nil {
		t.Fatalf("set ack: %s", err)
	}
	setTestTombstone(t, km, sid, time.Now().Unix())
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	if v, err := km.get(ack); err != nil || v == nil {
		t.Fatalf("fresh ack after cleanup = %v, err %v, want kept", v, err)
	}
	if v, err := km.get(tomb); err != nil || v == nil {
		t.Fatalf("fresh tombstone after cleanup = %v, err %v, want kept", v, err)
	}
}

func TestStatsFlushCleanupExpiredTombstoneLiveSessionKeepsAck(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(89)
	ack := km.statsAckKey(sid, usedSpace)
	tomb := km.statsAckTombstoneKey(sid)
	if err := km.setValue(ack, packCounter(7)); err != nil {
		t.Fatalf("set ack: %s", err)
	}
	if err := km.setValue(km.sessionKey(sid), km.packInt64(time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatalf("set session: %s", err)
	}
	setTestTombstone(t, km, sid, time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	if v, err := km.get(ack); err != nil || v == nil {
		t.Fatalf("live session ack after cleanup = %v, err %v, want kept", v, err)
	}
	if v, err := km.get(tomb); err != nil || v != nil {
		t.Fatalf("stale tombstone with live session = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushXFLOrphanAfterOldClientCleanup(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(77)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 2)
	km.doFlushStats()
	spaceAck := km.statsAckKey(sid, usedSpace)
	inodesAck := km.statsAckKey(sid, totalInodes)
	for _, key := range [][]byte{spaceAck, inodesAck} {
		if v, err := km.get(key); err != nil || v == nil {
			t.Fatalf("ack %q before cleanup = %v, err %v", key, v, err)
		}
	}
	// Old-version stale cleanup removes the session row but writes no tombstone.
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.delete(km.sessionKey(sid))
		tx.delete(km.legacySessionKey(sid))
		tx.delete(km.sessionInfoKey(sid))
		return nil
	}); err != nil {
		t.Fatalf("old cleanup: %s", err)
	}
	tomb := km.statsAckTombstoneKey(sid)
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup orphan: %s", err)
	}
	raw, err := km.get(tomb)
	if err != nil || len(raw) != 8 {
		t.Fatalf("orphan tombstone = %v, err %v, want created", raw, err)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup orphan tombstone: %s", err)
	}
	for _, key := range [][]byte{spaceAck, inodesAck} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("orphan ack %q after grace = %v, err %v, want deleted", key, v, err)
		}
	}
}

type countingScanClient struct {
	tkvClient
	memClient tkvClient
	visited   atomic.Int64
	requested atomic.Int64
	getCalls  atomic.Int64
	getsCalls atomic.Int64
}

type countingScanTxn struct {
	kvtxn
	client *countingScanClient
}

func (t *countingScanTxn) scanLimited(begin, end []byte, keysOnly bool, limit int, handler func(k, v []byte) bool) int {
	t.client.requested.Add(int64(limit))
	return t.kvtxn.scanLimited(begin, end, keysOnly, limit, func(k, v []byte) bool {
		t.client.visited.Add(1)
		return handler(k, v)
	})
}

func (t *countingScanTxn) get(key []byte) []byte {
	t.client.getCalls.Add(1)
	return t.kvtxn.get(key)
}

func (t *countingScanTxn) gets(keys ...[]byte) [][]byte {
	t.client.getsCalls.Add(1)
	return t.kvtxn.gets(keys...)
}

func (c *countingScanClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	return c.memClient.txn(ctx, func(tx *kvTxn) error {
		return f(&kvTxn{kvtxn: &countingScanTxn{kvtxn: tx.kvtxn, client: c}, retry: tx.retry})
	}, retry)
}

func TestStatsFlushCleanupScanIsBounded(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const total = 4200
	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	if err := km.txn(Background(), func(tx *kvTxn) error {
		for i := 0; i < total; i++ {
			sid := uint64(10000 + i)
			tx.set(km.statsTombstoneExpiryKey(old, sid), []byte{1})
			tx.set(km.statsAckTombstoneKey(sid), km.packInt64(old))
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tombstones: %s", err)
	}
	counter := &countingScanClient{tkvClient: km.client, memClient: km.client}
	km.client = counter
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup: %s", err)
	}
	visited := counter.visited.Load()
	if visited < statsAckExpiredVisitBudget-10 || visited > statsAckExpiredVisitBudget {
		t.Fatalf("cleanup visited %d expired keys, want about budget %d", visited, statsAckExpiredVisitBudget)
	}
	if req := counter.requested.Load(); req > statsAckExpiredVisitBudget+3*statsAckCleanupFetch {
		t.Fatalf("cleanup requested %d keys from backend, want bounded by %d", req,
			statsAckExpiredVisitBudget+3*statsAckCleanupFetch)
	}
	if gets := counter.getsCalls.Load(); gets == 0 || gets > 400 {
		t.Fatalf("cleanup batch gets = %d, want batched (<=400)", gets)
	}
	if g := counter.getCalls.Load(); g > 10 {
		t.Fatalf("cleanup per-key gets = %d, want batched", g)
	}
}

func TestStatsFlushCloseBoundedWhileStatsLockHeld(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	oldTimeout := statsFlushTimeout
	statsFlushShutdownBudget = 150 * time.Millisecond
	statsFlushTimeout = 5 * time.Second
	t.Cleanup(func() {
		statsFlushShutdownBudget = oldBudget
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)
	km.lockStats()
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- km.CloseSession() }()
	var err error
	select {
	case err = <-done:
	case <-time.After(2 * time.Second):
		km.unlockStats()
		t.Fatal("CloseSession blocked on fsStatsLock past budget")
	}
	elapsed := time.Since(start)
	km.unlockStats()
	if err != nil {
		t.Fatalf("CloseSession = %v, want nil", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("CloseSession took %s with 150ms budget, want bounded", elapsed)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 4096 {
		t.Fatalf("newSpace = %d, want 4096 preserved", v)
	}
}

type blockOnceClient struct {
	tkvClient
	memClient tkvClient
	entered   chan struct{}
	once      int32
}

func (b *blockOnceClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	method, _ := ctx.Value(txMethodKey{}).(string)
	if method == "incrStatsCounter:"+usedSpace && atomic.CompareAndSwapInt32(&b.once, 0, 1) {
		close(b.entered)
		<-ctx.Done()
		return ctx.Err()
	}
	return b.memClient.txn(ctx, f, retry)
}

func TestStatsFlushCloseCancelsBackgroundAndFlushesPending(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	oldTimeout := statsFlushTimeout
	statsFlushShutdownBudget = 300 * time.Millisecond
	statsFlushTimeout = 5 * time.Second
	t.Cleanup(func() {
		statsFlushShutdownBudget = oldBudget
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	base, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)
	client := &blockOnceClient{tkvClient: km.client, memClient: km.client, entered: make(chan struct{})}
	km.client = client
	ctx := NewContext(0, 0, []uint32{0})
	base.sessCtx = ctx
	base.sessWG.Add(1)
	go base.flushStats(ctx)
	select {
	case <-client.entered:
	case <-time.After(3 * time.Second):
		ctx.Cancel()
		t.Fatal("background flush did not start")
	}
	start := time.Now()
	err := km.CloseSession()
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("CloseSession = %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("CloseSession took %s, want bounded", elapsed)
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after close = %d, err %v, want 4096 flushed", v, err)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 0 {
		t.Fatalf("newSpace = %d, want 0", v)
	}
}

func TestStatsFlushCloseSelfLeavesTombstoneForAckGC(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 42
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 2)
	km.doFlushStats()

	spaceAck := km.statsAckKey(42, usedSpace)
	inodesAck := km.statsAckKey(42, totalInodes)
	for _, key := range [][]byte{spaceAck, inodesAck} {
		if v, err := km.get(key); err != nil || v == nil {
			t.Fatalf("ack key %q before close = %v, err %v, want present", key, v, err)
		}
	}

	// Self-close writes the tombstone and its expiry index.
	if err := km.doCleanStaleSession(42); err != nil {
		t.Fatalf("clean stale session: %s", err)
	}
	tomb := km.statsAckTombstoneKey(42)
	tombRaw, err := km.get(tomb)
	if err != nil || len(tombRaw) == 0 {
		t.Fatalf("self-close tombstone = %v, err %v, want present for ack GC", tombRaw, err)
	}
	ts, ok := parseTombstoneTime(tombRaw)
	if !ok {
		t.Fatalf("self-close tombstone value = %v, want timestamp", tombRaw)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(ts, 42)); err != nil || v == nil {
		t.Fatalf("self-close expiry index = %v, err %v, want present", v, err)
	}
	// deleteStatsAck with an expired budget leaves the tombstone for GC.
	if err := km.deleteStatsAck(time.Now().Add(-time.Second)); err == nil {
		t.Fatal("deleteStatsAck with expired deadline = nil, want deadline error")
	}
	for _, key := range [][]byte{spaceAck, inodesAck} {
		if v, err := km.get(key); err != nil || v == nil {
			t.Fatalf("ack key %q after failed delete = %v, err %v, want present", key, v, err)
		}
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}
	for _, key := range [][]byte{spaceAck, inodesAck} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("key %q after grace cleanup = %v, err %v, want deleted", key, v, err)
		}
	}
	raw, err := km.get(tomb)
	if _, mask, _, _, ok := parseStatsReclaim(raw); err != nil || !ok || mask != 3 {
		t.Fatalf("self-close tombstone after reclaim = %v, err %v, want reclaim marker with mask 3", raw, err)
	}
	statsNow = func() time.Time { return time.Now().Add(2 * (statsAckStaleGrace + time.Hour)) }
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup reclaim marker: %s", err)
	}
	if v, err := km.get(tomb); err != nil || v != nil {
		t.Fatalf("reclaim marker after second grace = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushLocalAckReclaimedAfterGrace(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 0
	km.updateStats(4096, 0)
	km.doFlushStats()

	ack := km.statsAckKey(km.statsAckSid(), usedSpace)
	raw, err := km.get(ack)
	if err != nil || raw == nil {
		t.Fatalf("local ack key %q = %v, err %v, want present", ack, raw, err)
	}
	token, _, reclaimed, ok := parseLocalStatsAck(raw)
	if !ok || reclaimed || token == 0 {
		t.Fatalf("local ack value = %v (ok=%v reclaimed=%v token=%d), want active 16-byte token", raw, ok, reclaimed, token)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup fresh local ack: %s", err)
	}
	if v, err := km.get(ack); err != nil || v == nil {
		t.Fatalf("fresh local ack after cleanup = %v, err %v, want kept", v, err)
	}

	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("reclaim expired local ack: %s", err)
	}
	raw, err = km.get(ack)
	if err != nil || raw == nil {
		t.Fatalf("reclaimed local ack = %v, err %v, want retained marker", raw, err)
	}
	tok2, _, reclaimed2, ok2 := parseLocalStatsAck(raw)
	if !ok2 || !reclaimed2 || tok2 != token {
		t.Fatalf("reclaimed local ack value = %v (ok=%v reclaimed=%v token=%d), want reclaimed token %d", raw, ok2, reclaimed2, tok2, token)
	}
	statsNow = func() time.Time { return time.Now().Add(2 * (statsAckStaleGrace + time.Hour)) }
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup reclaimed local ack: %s", err)
	}
	if v, err := km.get(ack); err != nil || v != nil {
		t.Fatalf("reclaimed local ack after second grace = %v, err %v, want deleted", v, err)
	}
}

func TestStatsFlushLocalAckReclaimKeepsIdempotency(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 0
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &uncertainClient{tkvClient: mem, memClient: mem}
	km.doFlushStats() // applied, response lost: pending + token remain
	km.client = mem
	if km.statsSpacePending != 4096 || km.statsSpaceToken == 0 {
		t.Fatalf("setup pending=%d token=%d, want pending token", km.statsSpacePending, km.statsSpaceToken)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	t.Cleanup(func() { statsNow = oldNow })
	km.cleanupStatsAck() // active -> reclaimed marker, token retained
	km.doFlushStats()    // retry with same token must not apply twice
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after retry = %d, err %v, want 4096 (no double count)", v, err)
	}
	if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("pending=%d newSpace=%d after retry, want cleared", km.statsSpacePending, km.newSpace)
	}
}

type failTxnClient struct {
	tkvClient
	memClient tkvClient
	n         atomic.Int64
	failAt    atomic.Int64
}

func (f *failTxnClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	if f.failAt.Load() > 0 && f.n.Add(1) == f.failAt.Load() {
		return errors.New("injected failure")
	}
	return f.memClient.txn(ctx, fn, retry)
}

func (f *failTxnClient) shouldRetry(err error) bool { return f.memClient.shouldRetry(err) }

func (f *failTxnClient) close() error { return nil }

func TestStatsFlushRefreshKeepsUnappliedPending(t *testing.T) {
	t.Run("never applied with tombstone", func(t *testing.T) {
		conf := DefaultConf()
		_, km := newStatsFlushTestMeta(t, conf)
		km.sid = 55
		if err := km.doNewSession([]byte("{}"), false); err != nil {
			t.Fatalf("new session: %s", err)
		}
		km.updateStats(4096, 0)
		mem := km.client
		km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
		km.doFlushStats()
		if km.statsSpacePending != 4096 || atomic.LoadInt64(&km.newSpace) != 4096 {
			t.Fatalf("setup pending=%d newSpace=%d, want 4096/4096", km.statsSpacePending, km.newSpace)
		}
		km.client = mem
		if err := km.doCleanStaleSession(55); err != nil {
			t.Fatalf("clean stale session: %s", err)
		}
		if err := km.doRefreshSession(); err != nil {
			t.Fatalf("refresh session: %s", err)
		}
		if km.statsSpacePending != 4096 || atomic.LoadInt64(&km.newSpace) != 4096 {
			t.Fatalf("after revival pending=%d newSpace=%d, want unapplied delta kept",
				km.statsSpacePending, atomic.LoadInt64(&km.newSpace))
		}
		km.doFlushStats()
		if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
			t.Fatalf("counter after revival retry = %d, err %v, want 4096", v, err)
		}
	})

	t.Run("revive txn failure keeps pending", func(t *testing.T) {
		conf := DefaultConf()
		_, km := newStatsFlushTestMeta(t, conf)
		km.sid = 56
		if err := km.doNewSession([]byte("{}"), false); err != nil {
			t.Fatalf("new session: %s", err)
		}
		km.updateStats(2048, 0)
		mem := km.client
		km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
		km.doFlushStats()
		km.client = mem
		if err := km.doCleanStaleSession(56); err != nil {
			t.Fatalf("clean stale session: %s", err)
		}
		fail := &failTxnClient{tkvClient: mem, memClient: mem}
		fail.failAt.Store(2) // first txn sees missing session, second (revive) fails
		km.client = fail
		if err := km.doRefreshSession(); err == nil {
			t.Fatal("doRefreshSession = nil, want injected revive failure")
		}
		km.client = mem
		if km.statsSpacePending != 2048 || atomic.LoadInt64(&km.newSpace) != 2048 {
			t.Fatalf("after failed revive pending=%d newSpace=%d, want 2048 kept",
				km.statsSpacePending, atomic.LoadInt64(&km.newSpace))
		}
		if err := km.doRefreshSession(); err != nil {
			t.Fatalf("refresh session: %s", err)
		}
		km.doFlushStats()
		if v, err := km.getCounter(usedSpace); err != nil || v != 2048 {
			t.Fatalf("counter after retry = %d, err %v, want 2048", v, err)
		}
	})

	t.Run("applied pending is dropped after revival", func(t *testing.T) {
		conf := DefaultConf()
		_, km := newStatsFlushTestMeta(t, conf)
		km.sid = 57
		if err := km.doNewSession([]byte("{}"), false); err != nil {
			t.Fatalf("new session: %s", err)
		}
		km.updateStats(4096, 0)
		mem := km.client
		client := &uncertainClient{tkvClient: mem, memClient: mem}
		km.client = client
		km.doFlushStats() // committed but response lost
		km.client = mem
		if err := km.doCleanStaleSession(57); err != nil {
			t.Fatalf("clean stale session: %s", err)
		}
		if err := km.doRefreshSession(); err != nil {
			t.Fatalf("refresh session: %s", err)
		}
		if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
			t.Fatalf("after applied revival pending=%d newSpace=%d, want dropped",
				km.statsSpacePending, atomic.LoadInt64(&km.newSpace))
		}
		km.doFlushStats()
		if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
			t.Fatalf("counter after applied revival = %d, err %v, want 4096 (no double count)", v, err)
		}
	})
}

type failIncrStatsClient struct {
	tkvClient
	fail atomic.Bool
}

func (f *failIncrStatsClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	if name, _ := ctx.Value(txMethodKey{}).(string); strings.HasPrefix(name, "incrStatsCounter:") && f.fail.Load() {
		return errors.New("injected stats flush failure")
	}
	return f.tkvClient.txn(ctx, fn, retry)
}

func TestStatsFlushCloseKeepsAckWhilePending(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	base := km.client
	uncertain := &uncertainClient{tkvClient: base, memClient: base}
	km.client = uncertain
	km.updateStats(4096, 0)
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("after ambiguous commit: counter=%d err=%v want 4096", v, err)
	}
	if km.statsSpacePending != 4096 || km.statsSpaceToken == 0 {
		t.Fatalf("pending=%d token=%d, want retained", km.statsSpacePending, km.statsSpaceToken)
	}
	ackKey := km.statsAckKey(km.statsAckSid(), usedSpace)
	if v, err := km.get(ackKey); err != nil || len(v) == 0 {
		t.Fatalf("ack key before close = %v err=%v, want present", v, err)
	}

	fail := &failIncrStatsClient{tkvClient: base}
	fail.fail.Store(true)
	km.client = fail
	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if km.statsSpacePending != 4096 {
		t.Fatalf("pending after close = %d, want 4096", km.statsSpacePending)
	}
	if v, err := km.get(ackKey); err != nil || len(v) == 0 {
		t.Fatalf("ack key after failed close flush = %v err=%v, want preserved", v, err)
	}

	fail.fail.Store(false)
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after recovery flush = %d err=%v, want 4096 (no double count)", v, err)
	}
}

func TestStatsFlushCloseSessionWaitGroupReusableAfterTimeout(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 20 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	b := newFakeFlushBase(&idleCloseEngine{})
	b.sessCtx = Background()
	b.sessWG.Add(1)
	if err := b.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	// The stuck worker finishes and a new session reuses the same meta.
	b.sessWG.Done()
	b.sessWG.Add(3)
	// Give an abandoned Wait a chance to observe the reuse (it panics on
	// sync.WaitGroup).
	time.Sleep(20 * time.Millisecond)
	b.sessWG.Done()
	b.sessWG.Done()
	b.sessWG.Done()
	b.sessWG.Wait()
}

type cleanupConflictClient struct {
	tkvClient
	calls atomic.Int64
}

func (c *cleanupConflictClient) shouldRetry(error) bool { return true }

func (c *cleanupConflictClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	if c.calls.Add(1) == 1 {
		return c.tkvClient.txn(ctx, fn, retry)
	}
	return errors.New("write conflict: injected")
}

func TestStatsFlushCleanupTransactionsBounded(t *testing.T) {
	oldRetries := statsFlushRetries
	oldTimeout := statsFlushTimeout
	statsFlushRetries = 2
	statsFlushTimeout = 2 * time.Second
	t.Cleanup(func() {
		statsFlushRetries = oldRetries
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	for i := 0; i < 12; i++ {
		sid := uint64(600 + i)
		if err := km.setValue(km.statsAckKey(sid, usedSpace), packCounter(1)); err != nil {
			t.Fatalf("set ack %d: %s", sid, err)
		}
		setTestTombstone(t, km, sid, old)
	}
	client := &cleanupConflictClient{tkvClient: km.client}
	km.client = client

	done := make(chan error, 1)
	go func() { done <- km.cleanupStatsAck() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cleanupStatsAck = nil, want injected write conflict")
		}
	case <-time.After(time.Second):
		t.Fatal("cleanupStatsAck did not return within timeout; cleanup retries unbounded")
	}
	if got, want := client.calls.Load(), int64(2*statsFlushRetries+1); got > want {
		t.Fatalf("cleanup txn calls = %d, want <= %d (lease acquire + bounded cursor/scan + bounded release retries)", got, want)
	}
}

type blockingTxnClient struct {
	tkvClient
	started  chan struct{}
	release  chan struct{}
	returned chan struct{}
	once     sync.Once
	doneOnce sync.Once
}

func (c *blockingTxnClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.once.Do(func() { close(c.started) })
	<-c.release
	c.doneOnce.Do(func() { close(c.returned) })
	return errors.New("blocked txn released")
}

func TestStatsFlushCleanupCursorLoadBounded(t *testing.T) {
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 50 * time.Millisecond
	t.Cleanup(func() { statsFlushTimeout = oldTimeout })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	client := &blockingTxnClient{
		tkvClient: km.client,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		returned:  make(chan struct{}),
	}
	km.client = client
	done := make(chan error, 1)
	go func() {
		done <- km.cleanupStatsAckLocal(Background(), time.Now().Add(-time.Hour).Unix(), time.Now().Unix())
	}()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("cleanup cursor txn did not start")
	}
	start := time.Now()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		close(client.release)
		<-client.returned
		if err == nil {
			t.Fatal("cleanupStatsAckLocal = nil, want timeout error")
		}
		if elapsed > 300*time.Millisecond {
			t.Fatalf("cleanup cursor load took %s with 50ms timeout", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		close(client.release)
		<-client.returned
		<-done
		t.Fatal("cleanup cursor load blocked past cleanup timeout")
	}
}

func TestStatsFlushCloseFlushesCleanupDeltas(t *testing.T) {
	conf := DefaultConf()
	conf.Sid = 444
	_, km := newStatsFlushTestMeta(t, conf)
	if err := km.NewSession(true); err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	const ino Ino = 54321
	attr := &Attr{Typ: TypeFile, Mode: 0644, Length: 8192, Nlink: 1}
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.inodeKey(ino), km.marshal(attr))
		tx.set(km.sustainedKey(km.sid, ino), []byte{1})
		return nil
	}); err != nil {
		t.Fatalf("seed sustained: %v", err)
	}
	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 0 {
		t.Fatalf("newSpace after CloseSession = %d, want 0 (cleanup delta flushed)", v)
	}
	if v := atomic.LoadInt64(&km.newInodes); v != 0 {
		t.Fatalf("newInodes after CloseSession = %d, want 0 (cleanup delta flushed)", v)
	}
	sp, err := km.getCounter(usedSpace)
	if err != nil {
		t.Fatalf("get usedSpace: %v", err)
	}
	in, err := km.getCounter(totalInodes)
	if err != nil {
		t.Fatalf("get totalInodes: %v", err)
	}
	if sp != -8192 || in != -1 {
		t.Fatalf("counters after CloseSession = %d/%d, want -8192/-1", sp, in)
	}
}

type ignoreCtxFlushClient struct {
	tkvClient
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *ignoreCtxFlushClient) shouldRetry(error) bool { return false }

func (c *ignoreCtxFlushClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.once.Do(func() { close(c.started) })
	<-c.release
	return errors.New("injected ignored-ctx backend error")
}

func TestStatsFlushCloseBoundedWhenBackendIgnoresContext(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	oldTimeout := statsFlushTimeout
	statsFlushShutdownBudget = 100 * time.Millisecond
	statsFlushTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		statsFlushShutdownBudget = oldBudget
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 0)
	client := &ignoreCtxFlushClient{
		tkvClient: km.client,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	km.client = client
	done := make(chan error, 1)
	go func() { done <- km.CloseSession() }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("flush did not start")
	}
	start := time.Now()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		close(client.release)
		wait := time.Now().Add(time.Second)
		for !km.tryLockStats() {
			if time.Now().After(wait) {
				t.Fatal("fsStatsLock not released after backend returned")
			}
			time.Sleep(time.Millisecond)
		}
		km.unlockStats()
		if err != nil {
			t.Fatalf("CloseSession = %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("CloseSession took %s with 100ms budget", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		close(client.release)
		<-done
		t.Fatal("CloseSession blocked on ctx-ignoring backend past shutdown budget")
	}
}

func TestStatsFlushCloseBoundedWhenDeleteAckIgnoresContext(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	oldTimeout := statsFlushTimeout
	statsFlushShutdownBudget = 150 * time.Millisecond
	statsFlushTimeout = 150 * time.Millisecond
	t.Cleanup(func() {
		statsFlushShutdownBudget = oldBudget
		statsFlushTimeout = oldTimeout
	})

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	client := &blockingTxnClient{
		tkvClient: km.client,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		returned:  make(chan struct{}),
	}
	km.client = client
	done := make(chan error, 1)
	go func() { done <- km.CloseSession() }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("deleteStatsAck txn did not start")
	}
	start := time.Now()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		close(client.release)
		<-client.returned
		if err != nil {
			t.Fatalf("CloseSession = %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("CloseSession took %s with 150ms budget", elapsed)
		}
	case <-time.After(600 * time.Millisecond):
		close(client.release)
		<-client.returned
		<-done
		t.Fatal("CloseSession blocked in deleteStatsAck past shutdown budget")
	}
}

func TestStatsFlushEmptyXFEKeysDoNotStarveCleanup(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const victim = uint64(777)
	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	if err := km.txn(Background(), func(tx *kvTxn) error {
		for i := 0; i < statsAckExpiredVisitBudget; i++ {
			tx.set(km.statsTombstoneExpiryKey(1, uint64(1000+i)), []byte{})
		}
		tx.set(km.statsTombstoneExpiryKey(old, victim), []byte{1})
		tx.set(km.statsAckTombstoneKey(victim), km.packInt64(old))
		tx.set(km.statsAckKey(victim, usedSpace), packCounter(7))
		return nil
	}); err != nil {
		t.Fatalf("seed: %s", err)
	}
	for pass := 0; pass < 2; pass++ {
		if err := km.cleanupStatsAck(); err != nil {
			t.Fatalf("cleanup pass %d: %s", pass, err)
		}
	}
	if v, err := km.get(km.statsAckKey(victim, usedSpace)); err != nil || v != nil {
		t.Fatalf("victim ack after cleanup = %v err=%v, want deleted", v, err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(1, 1000)); err != nil || v != nil {
		t.Fatalf("empty XFE key after cleanup = %v err=%v, want deleted", v, err)
	}
}

func TestStatsFlushCleanupLeaseSingleFlight(t *testing.T) {
	conf := DefaultConf()
	_, km1 := newStatsFlushTestMeta(t, conf)
	km2 := &kvMeta{baseMeta: newBaseMeta("", conf), client: km1.client, statsLocalSid: km1.statsLocalSid}
	km2.en = km2
	now := time.Now()
	tok, ok, err := km1.acquireCleanupLease(Background(), now)
	if err != nil || !ok {
		t.Fatalf("first acquire = ok:%v err:%v, want acquired", ok, err)
	}
	tok2, ok2, err2 := km2.acquireCleanupLease(Background(), now)
	if err2 != nil {
		t.Fatalf("second acquire: %v", err2)
	}
	if ok2 {
		t.Fatalf("second acquire succeeded while lease held (token %d)", tok2)
	}
	km1.releaseCleanupLease(tok)
	tok3, ok3, err3 := km2.acquireCleanupLease(Background(), now)
	if err3 != nil || !ok3 {
		t.Fatalf("acquire after release = ok:%v err:%v, want acquired", ok3, err3)
	}
	km2.releaseCleanupLease(tok3)
}

func TestStatsFlushCleanupTimeoutKeepsBusyAndDoesNotLeakMore(t *testing.T) {
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 50 * time.Millisecond
	t.Cleanup(func() { statsFlushTimeout = oldTimeout })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	client := &blockingTxnClient{
		tkvClient: km.client,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		returned:  make(chan struct{}),
	}
	km.client = client
	start := time.Now()
	err := km.cleanupStatsAck()
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("cleanupStatsAck = nil, want timeout error")
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("cleanupStatsAck took %s with 50ms timeout", elapsed)
	}
	// The abandoned transaction keeps the per-process busy flag so a second
	// cleanup does not start another blocked transaction.
	secondStart := time.Now()
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("second cleanupStatsAck: %v", err)
	}
	if d := time.Since(secondStart); d > 50*time.Millisecond {
		t.Fatalf("second cleanupStatsAck took %s, want immediate skip", d)
	}
	close(client.release)
	<-client.returned
	wait := time.Now().Add(time.Second)
	for km.statsAckCleanupBusy.Load() {
		if time.Now().After(wait) {
			t.Fatal("statsAckCleanupBusy not cleared after abandoned task finished")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStatsFlushCloseReuseAfterTimeoutNoSessCtxRace(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 20 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	b := newFakeFlushBase(&idleCloseEngine{})
	b.msgCallbacks = &msgCallbacks{callbacks: make(map[uint32]MsgCallback)}
	b.conf.MaxDeletes = 1
	b.setSessCtx(NewContext(0, 0, []uint32{0}))
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	b.OnMsg(DeleteSlice, func(args ...interface{}) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	})
	b.startDeleteSliceTasks()
	b.deleteSlice(1, 1)
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("delete slice worker did not start")
	}
	if err := b.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	// Simulate NewSession reusing the same meta while the old worker is stuck.
	setterDone := make(chan struct{})
	go func() {
		b.setSessCtx(Background())
		close(setterDone)
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	<-setterDone
	b.dSliceWG.Wait()
}

type leaseRetryClient struct {
	tkvClient
	key   []byte
	calls atomic.Int32
}

func (c *leaseRetryClient) shouldRetry(error) bool { return true }

func (c *leaseRetryClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	if c.calls.Add(1) == 1 {
		// First attempt writes a lease, then loses it to another mount's
		// active lease and returns a retryable conflict.
		if err := c.tkvClient.txn(ctx, f, retry); err != nil {
			return err
		}
		val := make([]byte, 16)
		binary.BigEndian.PutUint64(val[:8], uint64(statsNow().Add(5*time.Second).Unix()))
		binary.BigEndian.PutUint64(val[8:], 999)
		if err := c.tkvClient.txn(ctx, func(tx *kvTxn) error {
			tx.set(c.key, val)
			return nil
		}, 0); err != nil {
			return err
		}
		return errors.New("write conflict: injected")
	}
	return c.tkvClient.txn(ctx, f, retry)
}

func TestStatsFlushCleanupLeaseRetryDoesNotFakeAcquire(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	client := &leaseRetryClient{tkvClient: km.client, key: km.statsCursorKey("cleanupLease")}
	km.client = client
	if _, ok, err := km.acquireCleanupLease(Background(), time.Now()); err != nil || ok {
		t.Fatalf("acquireCleanupLease after conflict = ok:%v err:%v, want not acquired", ok, err)
	}
	if client.calls.Load() < 2 {
		t.Fatalf("txn calls = %d, want retry after conflict", client.calls.Load())
	}
}

func TestStatsFlushHighBitRecordedSidUsesRecordedNamespace(t *testing.T) {
	oldNow := statsNow
	now := time.Now()
	statsNow = func() time.Time { return now }
	t.Cleanup(func() { statsNow = oldNow })

	conf := DefaultConf()
	conf.Sid = (uint64(1) << 63) | 42
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = conf.Sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	ackKey := km.statsAckKey(km.sid, usedSpace)
	if !bytes.HasPrefix(ackKey, km.fmtKey("XFL")) {
		t.Fatalf("high-bit recorded sid ack key = %q, want XFL recorded namespace", ackKey)
	}
	km.updateStats(4096, 0)
	base := km.client
	unc := &uncertainClient{tkvClient: base, memClient: base}
	km.client = unc
	km.doFlushStats()
	if km.statsSpacePending != 4096 {
		t.Fatalf("pending after ambiguous commit = %d, want 4096", km.statsSpacePending)
	}
	km.client = base
	statsNow = func() time.Time { return now.Add(25 * time.Hour) }
	for pass := 0; pass < 2; pass++ {
		if err := km.cleanupStatsAck(); err != nil {
			t.Fatalf("cleanup pass %d: %s", pass, err)
		}
		statsNow = func() time.Time { return now.Add(49 * time.Hour) }
	}
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after idempotent retry = %d err=%v, want 4096", v, err)
	}
}

type blockTxnClient struct {
	tkvClient
	started  chan struct{}
	release  chan struct{}
	returned chan struct{}
	once     sync.Once
	doneOnce sync.Once
}

func (c *blockTxnClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.once.Do(func() { close(c.started) })
	<-c.release
	c.doneOnce.Do(func() { close(c.returned) })
	return c.tkvClient.txn(ctx, f, retry)
}

func TestStatsFlushStaleCleanupSkipsRecreatedSession(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	base := km.client
	client := &blockTxnClient{
		tkvClient: base,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		returned:  make(chan struct{}),
	}
	km.client = client
	const sid = uint64(42)
	done := make(chan error, 1)
	go func() { done <- km.doCleanStaleSession(sid) }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("stale cleanup final txn did not start")
	}
	expire := time.Now().Add(time.Hour).Unix()
	if err := base.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(sid), km.packInt64(expire))
		tx.set(km.sessionInfoKey(sid), []byte("{}"))
		return nil
	}, 0); err != nil {
		close(client.release)
		t.Fatalf("create session: %s", err)
	}
	close(client.release)
	if err := <-done; err != nil {
		t.Fatalf("doCleanStaleSession: %s", err)
	}
	if err := base.txn(Background(), func(tx *kvTxn) error {
		if got := tx.get(km.sessionKey(sid)); len(got) == 0 {
			return errors.New("session row deleted")
		}
		return nil
	}, 0); err != nil {
		t.Fatalf("session row after cleanup: %s", err)
	}
	if err := base.txn(Background(), func(tx *kvTxn) error {
		if len(tx.get(km.statsAckTombstoneKey(sid))) > 0 {
			return errors.New("tombstone written for recreated session")
		}
		return nil
	}, 0); err != nil {
		t.Fatalf("tombstone after cleanup: %s", err)
	}
}

func TestRefreshDoesNotBlockForeverOnStuckReviveLock(t *testing.T) {
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 50 * time.Millisecond
	t.Cleanup(func() { statsFlushTimeout = oldTimeout })

	eng := &refreshTestEngine{}
	b := newRefreshTestBase(eng, 10*time.Millisecond)
	b.lockRevive()
	ctx := NewContext(0, 0, []uint32{0})
	done := make(chan struct{})
	go func() {
		b.refresh(ctx)
		close(done)
	}()
	time.Sleep(200 * time.Millisecond)
	if eng.calls.Load() != 0 {
		t.Fatal("doRefreshSession called while revive lock held")
	}
	ctx.Cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		b.unlockRevive()
		t.Fatal("refresh blocked on revive lock despite canceled ctx")
	}
	b.unlockRevive()
}

func TestStatsFlushCleanupLeaseIgnoresCorruptFarFuture(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	key := km.statsCursorKey("cleanupLease")
	bad := make([]byte, 16)
	binary.BigEndian.PutUint64(bad[:8], 1<<62)
	binary.BigEndian.PutUint64(bad[8:], 1)
	if err := km.setValue(key, bad); err != nil {
		t.Fatalf("seed lease: %s", err)
	}
	tok, ok, err := km.acquireCleanupLease(Background(), time.Now())
	if err != nil || !ok {
		t.Fatalf("acquire over corrupt lease = ok:%v err:%v, want acquired", ok, err)
	}
	km.releaseCleanupLease(tok)
}

func TestStatsFlushRecordFalseWithConfSidUsesLocalNamespace(t *testing.T) {
	conf := DefaultConf()
	conf.Sid = 42
	conf.StatsFlushPeriod = time.Hour
	conf.Heartbeat = 10 * time.Millisecond
	conf.NoBGJob = true
	_, km := newStatsFlushTestMeta(t, conf)
	recordedAck := km.statsAckKey(42, usedSpace)
	expire := time.Now().Add(time.Hour).Unix()
	seedSess := km.packInt64(expire)
	if err := km.setValue(recordedAck, packCounter(999)); err != nil {
		t.Fatalf("seed recorded ack: %s", err)
	}
	if err := km.setValue(km.sessionKey(42), seedSess); err != nil {
		t.Fatalf("seed recorded session: %s", err)
	}
	if err := km.NewSession(false); err != nil {
		t.Fatalf("NewSession: %s", err)
	}
	// Give refresh a chance to run; localStatsSession must skip doRefreshSession.
	time.Sleep(120 * time.Millisecond)
	if v, err := km.get(km.sessionKey(42)); err != nil || !bytes.Equal(v, seedSess) {
		t.Fatalf("recorded session row changed by local refresh = %v err=%v", v, err)
	}
	if got := km.statsAckSid(); got != km.statsLocalSid {
		t.Fatalf("statsAckSid = %d, want local sid %d", got, km.statsLocalSid)
	}
	localAck := km.statsAckKey(km.statsAckSid(), usedSpace)
	if !bytes.HasPrefix(localAck, km.fmtKey("XFM")) {
		t.Fatalf("record=false ack key = %q, want XFM", localAck)
	}
	km.updateStats(4096, 0)
	km.doFlushStats()
	if v, err := km.get(localAck); err != nil || len(v) == 0 {
		t.Fatalf("local ack after flush = %v err=%v, want present", v, err)
	}
	if v, err := km.get(recordedAck); err != nil || parseStatsAckToken(v) != 999 {
		t.Fatalf("recorded ack after local flush = %v err=%v, want unchanged 999", v, err)
	}
	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if v, err := km.get(km.sessionKey(42)); err != nil || !bytes.Equal(v, seedSess) {
		t.Fatalf("recorded session row after CloseSession = %v err=%v, want preserved", v, err)
	}
	if v, err := km.get(recordedAck); err != nil || parseStatsAckToken(v) != 999 {
		t.Fatalf("recorded ack after CloseSession = %v err=%v, want preserved", v, err)
	}
	if v, err := km.get(km.statsAckTombstoneKey(42)); err != nil || len(v) != 0 {
		t.Fatalf("tombstone for recorded sid after local CloseSession = %v err=%v, want absent", v, err)
	}
}

func TestStatsFlushDeleteAckSkipsReusedSessionOrRow(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(77)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	ack := km.statsAckKey(sid, usedSpace)
	if err := km.setValue(ack, packCounter(123)); err != nil {
		t.Fatalf("seed ack: %s", err)
	}
	// Session row exists: deleteStatsAck must not remove a live session's ack.
	if err := km.deleteStatsAck(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("deleteStatsAck: %v", err)
	}
	if v, err := km.get(ack); err != nil || len(v) == 0 {
		t.Fatalf("ack after delete with live session = %v err=%v, want kept", v, err)
	}
	// A newer session epoch also keeps the ack even when the session row is
	// absent; current epoch then deletes it.
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.delete(km.sessionKey(sid))
		return nil
	}); err != nil {
		t.Fatalf("delete session row: %v", err)
	}
	epoch := km.sessionEpoch.Load()
	km.sessionEpoch.Add(1)
	if err := km.deleteStatsAckEpoch(time.Now().Add(time.Second), epoch); err != nil {
		t.Fatalf("deleteStatsAckEpoch: %v", err)
	}
	if v, err := km.get(ack); err != nil || len(v) == 0 {
		t.Fatalf("ack after delete with stale epoch = %v err=%v, want kept", v, err)
	}
	if err := km.deleteStatsAckEpoch(time.Now().Add(time.Second), km.sessionEpoch.Load()); err != nil {
		t.Fatalf("deleteStatsAckEpoch current: %v", err)
	}
	if v, err := km.get(ack); err != nil || len(v) != 0 {
		t.Fatalf("ack after delete with current epoch = %v err=%v, want deleted", v, err)
	}
}

type blockingCleanupEngine struct {
	engine
	entered chan struct{}
	release chan struct{}
	done    chan struct{}
}

func (e *blockingCleanupEngine) doFlushStats()                                  {}
func (e *blockingCleanupEngine) getCounter(string) (int64, error)               { return 0, nil }
func (e *blockingCleanupEngine) doUpdateDirStat(Context, map[Ino]dirStat) error { return nil }
func (e *blockingCleanupEngine) doFlushQuotas(Context, []*iQuota) error         { return nil }
func (e *blockingCleanupEngine) doDeleteSlice(uint64, uint32) error             { return nil }
func (e *blockingCleanupEngine) doCleanStaleSession(uint64) error {
	close(e.entered)
	<-e.release
	close(e.done)
	return nil
}

func TestStatsFlushCloseTimeoutReleasesReviveMu(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 50 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	eng := &blockingCleanupEngine{entered: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
	b := newFakeFlushBase(eng)
	b.sid = 1
	if err := b.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	select {
	case <-eng.entered:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("cleanup did not start")
	}
	if !b.lockReviveBefore(time.Now().Add(10 * time.Millisecond)) {
		close(eng.release)
		t.Fatal("reviveMu still held after CloseSession returned")
	}
	b.unlockRevive()
	close(eng.release)
	select {
	case <-eng.done:
	case <-time.After(time.Second):
		t.Fatal("stale cleanup goroutine did not finish")
	}
	// The abandoned goroutine must not unlock reviveMu a second time.
	if !b.lockReviveBefore(time.Now().Add(10 * time.Millisecond)) {
		t.Fatal("reviveMu not free after abandoned cleanup finished")
	}
	b.unlockRevive()
}

type blockingQuotaEngine struct {
	engine
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (e *blockingQuotaEngine) doFlushStats()                                  {}
func (e *blockingQuotaEngine) getCounter(string) (int64, error)               { return 0, nil }
func (e *blockingQuotaEngine) doUpdateDirStat(Context, map[Ino]dirStat) error { return nil }
func (e *blockingQuotaEngine) doCleanStaleSession(uint64) error               { return nil }
func (e *blockingQuotaEngine) doDeleteSlice(uint64, uint32) error             { return nil }
func (e *blockingQuotaEngine) doFlushQuotas(Context, []*iQuota) error {
	if e.calls.Add(1) == 1 {
		close(e.entered)
	}
	<-e.release
	return errors.New("blocked quota flush")
}

func TestStatsFlushCloseDoesNotLeakQuotaFlushWaiter(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 80 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	eng := &blockingQuotaEngine{entered: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	b.setFormat(&Format{DirStats: true})
	b.dirQuotas = map[uint64]*Quota{1: {newSpace: 1}}
	bgDone := make(chan struct{})
	go func() {
		b.doFlushQuotas()
		close(bgDone)
	}()
	select {
	case <-eng.entered:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("background quota flush did not start")
	}
	start := time.Now()
	if err := b.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("CloseSession took %s, want bounded", elapsed)
	}
	close(eng.release)
	<-bgDone
	time.Sleep(50 * time.Millisecond)
	if got := eng.calls.Load(); got != 1 {
		t.Fatalf("quota flush calls = %d, want 1 (abandoned CloseSession step must not run after release)", got)
	}
}

func TestStatsFlushStaleCleanupAbandonedDoesNotDeleteReusedState(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	base := km.client
	const sid = uint64(1)
	km.sid = sid
	km.localStatsSession.Store(false)
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	client := &blockTxnClient{
		tkvClient: base,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		returned:  make(chan struct{}),
	}
	km.client = client
	done := make(chan error, 1)
	go func() { done <- km.doCleanStaleSession(sid) }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("stale cleanup did not start")
	}
	const ino Ino = 12345
	expire := time.Now().Add(time.Hour).Unix()
	if err := base.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(sid), km.packInt64(expire))
		tx.set(km.sessionInfoKey(sid), []byte("{}"))
		tx.set(km.inodeKey(ino), km.marshal(&Attr{Length: 4096}))
		tx.set(km.sustainedKey(sid, ino), []byte{1})
		return nil
	}, 0); err != nil {
		close(client.release)
		t.Fatalf("reuse state: %s", err)
	}
	close(client.release)
	if err := <-done; err != nil {
		t.Fatalf("doCleanStaleSession: %s", err)
	}
	if err := base.txn(Background(), func(tx *kvTxn) error {
		if v := tx.get(km.sessionKey(sid)); len(v) == 0 {
			return errors.New("reused session row deleted")
		}
		if v := tx.get(km.inodeKey(ino)); len(v) == 0 {
			return errors.New("reused inode deleted")
		}
		if v := tx.get(km.sustainedKey(sid, ino)); len(v) == 0 {
			return errors.New("reused sustained key deleted")
		}
		if v := tx.get(km.statsAckTombstoneKey(sid)); len(v) > 0 {
			return errors.New("tombstone written for reused session")
		}
		return nil
	}, 0); err != nil {
		t.Fatalf("state after abandoned cleanup: %s", err)
	}
}

type reviveOnTxnClient struct {
	tkvClient
	km       *kvMeta
	sid      uint64
	mu       sync.Mutex
	calls    int
	revived  bool
	reviveAt int
}

func (c *reviveOnTxnClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.mu.Lock()
	c.calls++
	n := c.calls
	do := !c.revived && n == c.reviveAt
	if do {
		c.revived = true
	}
	c.mu.Unlock()
	if do {
		expire := time.Now().Add(time.Hour).Unix()
		if werr := c.tkvClient.txn(context.Background(), func(tx *kvTxn) error {
			tx.set(c.km.sessionKey(c.sid), c.km.packInt64(expire))
			tx.set(c.km.sessionInfoKey(c.sid), []byte("{}"))
			return nil
		}, 0); werr != nil {
			panic(werr)
		}
	}
	return c.tkvClient.txn(ctx, f, retry)
}

func TestStatsFlushStaleCleanupGuardsSustainedInodeInsideTxn(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(42)
	const ino Ino = 4242
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("seed session: %s", err)
	}
	attr := &Attr{Typ: TypeFile, Mode: 0644, Length: 4096, Nlink: 1}
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.inodeKey(ino), km.marshal(attr))
		tx.set(km.sustainedKey(sid, ino), []byte{1})
		return nil
	}); err != nil {
		t.Fatalf("seed inode: %s", err)
	}
	client := &reviveOnTxnClient{tkvClient: km.client, km: km, sid: sid, reviveAt: 4}
	km.client = client
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("doCleanStaleSession: %s", err)
	}
	if !client.revived {
		t.Fatal("session revive hook did not fire")
	}
	if v, err := km.get(km.inodeKey(ino)); err != nil || len(v) == 0 {
		t.Fatalf("inode of revived session was deleted: inode=%v err=%v", v, err)
	}
	if v, err := km.get(km.sustainedKey(sid, ino)); err != nil || len(v) == 0 {
		t.Fatalf("sustained key of revived session was deleted: key=%v err=%v", v, err)
	}
	if v, err := km.get(km.statsAckTombstoneKey(sid)); err != nil || len(v) != 0 {
		t.Fatalf("tombstone written for revived session: tomb=%v err=%v", v, err)
	}
}

// tikvWriteConflictTxn emulates TiKV snapshot isolation: reads do not conflict
// at commit, but a key written by the transaction conflicts if it changed
// after the transaction read it.
type tikvWriteConflictTxn struct {
	*memTxn
	readVer map[string]int
	wrote   map[string]bool
	onGet   func([]byte)
}

func (t *tikvWriteConflictTxn) get(key []byte) []byte {
	k := string(key)
	v := t.memTxn.get(key)
	if _, ok := t.readVer[k]; !ok {
		t.readVer[k] = t.memTxn.observed[k]
	}
	delete(t.memTxn.observed, k)
	if t.onGet != nil {
		t.onGet(key)
	}
	return v
}

func (t *tikvWriteConflictTxn) gets(keys ...[]byte) [][]byte {
	vals := make([][]byte, len(keys))
	for i, k := range keys {
		vals[i] = t.get(k)
	}
	return vals
}

func (t *tikvWriteConflictTxn) set(key, value []byte) {
	t.wrote[string(key)] = true
	t.memTxn.set(key, value)
}

func (t *tikvWriteConflictTxn) delete(key []byte) {
	t.wrote[string(key)] = true
	t.memTxn.delete(key)
}

type tikvWriteConflictClient struct {
	tkvClient
	onGet func([]byte)
}

func (c *tikvWriteConflictClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	mem, ok := c.tkvClient.(*memKV)
	if !ok {
		return c.tkvClient.txn(ctx, f, retry)
	}
	tx := &memTxn{store: mem, observed: make(map[string]int), buffer: make(map[string][]byte)}
	wt := &tikvWriteConflictTxn{memTxn: tx, readVer: make(map[string]int), wrote: make(map[string]bool), onGet: c.onGet}
	if err := f(&kvTxn{wt, retry}); err != nil {
		return err
	}
	if len(tx.buffer) == 0 {
		return nil
	}
	mem.Lock()
	defer mem.Unlock()
	for k := range tx.buffer {
		rv, ok := wt.readVer[k]
		if !ok {
			continue
		}
		it := mem.get(k)
		if it == nil && rv != 0 || it != nil && it.ver > rv {
			return errors.New("write conflict: simulated TiKV")
		}
	}
	for k, v := range tx.buffer {
		mem.set(k, v)
	}
	return nil
}

func TestStatsFlushStaleCleanupGuardsSustainedInodeOnTiKVWriteConflict(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(12)
	const ino Ino = 6666
	oldExpire := time.Now().Add(-time.Hour).Unix()
	newExpire := time.Now().Add(time.Hour).Unix()
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(sid), km.packInt64(oldExpire))
		tx.set(km.sessionInfoKey(sid), []byte("info"))
		tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 4096, Nlink: 1}))
		tx.set(km.sustainedKey(sid, ino), []byte{1})
		return nil
	}, 0); err != nil {
		t.Fatalf("seed: %s", err)
	}
	base := km.client
	client := &tikvWriteConflictClient{tkvClient: base}
	var once sync.Once
	client.onGet = func(key []byte) {
		if !bytes.Equal(key, km.sessionKey(sid)) {
			return
		}
		once.Do(func() {
			if err := base.txn(Background(), func(tx *kvTxn) error {
				tx.set(km.sessionKey(sid), km.packInt64(newExpire))
				return nil
			}, 0); err != nil {
				t.Fatalf("inject refresh: %s", err)
			}
		})
	}
	km.client = client
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("doCleanStaleSession: %s", err)
	}
	km.client = base
	if v, err := km.get(km.sessionKey(sid)); err != nil || len(v) == 0 {
		t.Fatalf("refreshed session row deleted: row=%v err=%v", v, err)
	}
	if v, err := km.get(km.inodeKey(ino)); err != nil || len(v) == 0 {
		t.Fatalf("inode of refreshed session was deleted: inode=%v err=%v", v, err)
	}
	if v, err := km.get(km.sustainedKey(sid, ino)); err != nil || len(v) == 0 {
		t.Fatalf("sustained key of refreshed session was deleted: key=%v err=%v", v, err)
	}
}

type failOnceStatsFlushClient struct {
	tkvClient
	fail atomic.Bool
}

func (c *failOnceStatsFlushClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	if name, _ := ctx.Value(txMethodKey{}).(string); strings.HasPrefix(name, "incrStatsCounter:") && c.fail.CompareAndSwap(true, false) {
		return errors.New("injected first close flush failure")
	}
	return c.tkvClient.txn(ctx, fn, retry)
}

func TestStatsFlushStaleCleanupPreservesReclaimMarker(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	// Exercise XFL reclaim for the original owner. A replacement uses XFM.
	km.sid = 55
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &uncertainClient{tkvClient: mem, memClient: mem}
	km.doFlushStats()
	km.client = mem
	if km.statsSpacePending != 4096 || km.statsSpaceToken == 0 {
		t.Fatalf("setup pending=%d token=%d", km.statsSpacePending, km.statsSpaceToken)
	}
	if err := km.doCleanStaleSession(km.sid); err != nil {
		t.Fatalf("stale cleanup: %s", err)
	}
	oldNow := statsNow
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	if err := km.cleanupStatsAck(); err != nil {
		statsNow = oldNow
		t.Fatalf("cleanupStatsAck: %s", err)
	}
	statsNow = oldNow
	marker, err := km.get(km.statsAckTombstoneKey(km.sid))
	if err != nil {
		t.Fatalf("get tombstone: %s", err)
	}
	if _, _, _, _, ok := parseStatsReclaim(marker); !ok {
		t.Fatalf("tombstone is not a reclaim marker before close: %x", marker)
	}
	fail := &failOnceStatsFlushClient{tkvClient: mem}
	fail.fail.Store(true)
	km.client = fail
	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	km.client = mem
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after CloseSession = %d err=%v, want 4096 (no double count)", v, err)
	}
}

func TestStatsFlushCloseTimeoutDoesNotBlockLoadQuotas(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 80 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	eng := &blockingQuotaEngine{entered: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	b.setFormat(&Format{DirStats: true})
	b.dirQuotas = map[uint64]*Quota{1: {newSpace: 1}}
	done := make(chan error, 1)
	go func() { done <- b.CloseSession() }()
	select {
	case <-eng.entered:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("quota flush did not start")
	}
	select {
	case err := <-done:
		if err != nil {
			close(eng.release)
			t.Fatalf("CloseSession: %v", err)
		}
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("CloseSession did not return within budget")
	}
	loadDone := make(chan struct{})
	go func() {
		b.loadQuotas()
		close(loadDone)
	}()
	select {
	case <-loadDone:
	case <-time.After(500 * time.Millisecond):
		close(eng.release)
		t.Fatal("loadQuotas blocked on abandoned quota flush")
	}
	close(eng.release)
	// Wait for the abandoned quota flush to release the lock.
	deadline := time.Now().Add(time.Second)
	for !b.quotasFlushLock.TryLock() {
		if time.Now().After(deadline) {
			t.Fatal("abandoned quota flush did not release lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
	b.quotasFlushLock.Unlock()
}

func TestStatsFlushNewSessionPreservesReclaimMarker(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 42
	km.localStatsSession.Store(false)
	const token int64 = 77
	if err := km.setValue(km.counterKey(usedSpace), packCounter(105)); err != nil {
		t.Fatal(err)
	}
	ts := time.Now().Add(-48 * time.Hour).Unix()
	if err := km.setValue(km.statsAckTombstoneKey(42), packStatsReclaim(ts, 1, token, 0)); err != nil {
		t.Fatal(err)
	}
	if err := km.setValue(km.statsTombstoneExpiryKey(ts, 42), []byte{1}); err != nil {
		t.Fatal(err)
	}
	km.statsSpacePending = 5
	km.statsSpaceToken = token
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatal(err)
	}
	marker, err := km.get(km.statsAckTombstoneKey(42))
	if err != nil {
		t.Fatal(err)
	}
	_, mask, spaceToken, _, ok := parseStatsReclaim(marker)
	if !ok || mask != 1 || spaceToken != token {
		t.Fatalf("reclaim marker after doNewSession = %x ok=%v mask=%d token=%d", marker, ok, mask, spaceToken)
	}
	newTs, ok := parseTombstoneTime(marker)
	if !ok || newTs <= ts {
		t.Fatalf("reclaim marker timestamp was not refreshed: old=%d new=%d", ts, newTs)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(ts, 42)); err != nil || len(v) != 0 {
		t.Fatalf("old XFE index after doNewSession = %v err=%v, want deleted", v, err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(newTs, 42)); err != nil || len(v) == 0 {
		t.Fatalf("new XFE index after doNewSession = %v err=%v, want present", v, err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatal(err)
	}
	if _, err := km.flushStatsCounter(Background(), time.Time{}, usedSpace, &km.newSpace, &km.usedSpace, &km.statsSpacePending, &km.statsSpaceToken); err != nil {
		t.Fatal(err)
	}
	v, err := km.get(km.counterKey(usedSpace))
	if err != nil {
		t.Fatal(err)
	}
	if got := parseCounter(v); got != 105 {
		t.Fatalf("reclaimed token was applied twice after doNewSession dropped marker: got %d want 105", got)
	}
}

func TestStatsFlushExpiredReclaimMarkerRenewedWhileLive(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(43)
	oldTs := time.Now().Add(-48 * time.Hour).Unix()
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(sid), km.packInt64(time.Now().Add(time.Hour).Unix()))
		tx.set(km.sessionInfoKey(sid), []byte("info"))
		tx.set(km.statsAckTombstoneKey(sid), packStatsReclaim(oldTs, 3, 77, 88))
		tx.set(km.statsTombstoneExpiryKey(oldTs, sid), []byte{1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatal(err)
	}
	marker, err := km.get(km.statsAckTombstoneKey(sid))
	if err != nil {
		t.Fatal(err)
	}
	_, mask, spaceToken, inodesToken, ok := parseStatsReclaim(marker)
	if !ok || mask != 3 || spaceToken != 77 || inodesToken != 88 {
		t.Fatalf("live reclaim marker after cleanup = %x ok=%v mask=%d tokens=%d/%d", marker, ok, mask, spaceToken, inodesToken)
	}
	newTs, ok := parseTombstoneTime(marker)
	if !ok || newTs <= oldTs {
		t.Fatalf("live reclaim marker expiry was not renewed: old=%d new=%d", oldTs, newTs)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(oldTs, sid)); err != nil || len(v) != 0 {
		t.Fatalf("old XFE index after cleanup = %v err=%v, want deleted", v, err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(newTs, sid)); err != nil || len(v) == 0 {
		t.Fatalf("new XFE index after cleanup = %v err=%v, want present", v, err)
	}
}

type countingSimpleClient struct {
	tkvClient
	simple atomic.Int32
}

func (c *countingSimpleClient) simpleTxn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.simple.Add(1)
	return c.tkvClient.simpleTxn(ctx, f, retry)
}

func TestStatsFlushStaleCleanupSustainedReadsBounded(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(21)
	const n = 20
	oldExpire := time.Now().Add(-time.Hour).Unix()
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(sid), km.packInt64(oldExpire))
		tx.set(km.sessionInfoKey(sid), []byte("info"))
		for i := 0; i < n; i++ {
			ino := Ino(7000 + i)
			// Length 0 avoids spawning async file-data deletions (which read
			// km.client concurrently) while still exercising sustained cleanup.
			tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1}))
			tx.set(km.sustainedKey(sid, ino), []byte{1})
		}
		return nil
	}, 0); err != nil {
		t.Fatalf("seed: %s", err)
	}
	client := &countingSimpleClient{tkvClient: km.client}
	km.client = client
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("doCleanStaleSession: %s", err)
	}
	if got := client.simple.Load(); got > 2 {
		t.Fatalf("stale cleanup simpleTxn reads = %d for %d sustained inodes, want <=2", got, n)
	}
	for i := 0; i < n; i++ {
		ino := Ino(7000 + i)
		if v, err := km.get(km.inodeKey(ino)); err != nil || len(v) != 0 {
			t.Fatalf("inode %d not deleted: v=%v err=%v", ino, v, err)
		}
		if v, err := km.get(km.sustainedKey(sid, ino)); err != nil || len(v) != 0 {
			t.Fatalf("sustained key %d not deleted: v=%v err=%v", ino, v, err)
		}
	}
}

func TestStatsFlushCloseKeepsSustainedSliceCleanup(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 200 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	conf := DefaultConf()
	conf.Sid = 79
	conf.MaxDeletes = 1
	conf.NoBGJob = true
	_, km := newStatsFlushTestMeta(t, conf)
	km.msgCallbacks = &msgCallbacks{callbacks: make(map[uint32]MsgCallback)}
	first := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	km.OnMsg(DeleteSlice, func(...interface{}) error {
		once.Do(func() { close(first) })
		<-release
		return nil
	})
	if err := km.NewSession(true); err != nil {
		t.Fatalf("NewSession: %s", err)
	}
	// Occupy the single worker and fill its buffered queue.
	km.deleteSlice(1, 1)
	select {
	case <-first:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("worker did not start")
	}
	for len(km.dslices) < cap(km.dslices) {
		km.dslices <- Slice{Id: 2, Size: 1}
	}

	const ino Ino = 424244
	const sliceID uint64 = 1234569
	const sliceSize uint32 = 4096
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 4096, Nlink: 1}))
		tx.set(km.sustainedKey(km.sid, ino), []byte{1})
		tx.set(km.chunkKey(ino, 0), marshalSlice(0, sliceID, sliceSize, 0, sliceSize))
		return nil
	}); err != nil {
		t.Fatalf("seed: %s", err)
	}
	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %s", err)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if v, _ := km.get(km.sliceKey(sliceID, sliceSize)); len(v) == 0 {
			break
		}
		if time.Now().After(deadline) {
			v, _ := km.get(km.sliceKey(sliceID, sliceSize))
			t.Fatalf("slice key survived CloseSession: refs=%d raw=%x", parseCounter(v), v)
		}
		time.Sleep(5 * time.Millisecond)
	}
	km.dSliceWG.WaitBefore(time.Now().Add(5*time.Second), "test drain")
}

type quotaCtxProbeEngine struct {
	engine
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	calls    int
	applied  int64
	canceled bool
}

func (e *quotaCtxProbeEngine) doFlushStats()                                  {}
func (e *quotaCtxProbeEngine) getCounter(string) (int64, error)               { return 0, nil }
func (e *quotaCtxProbeEngine) doUpdateDirStat(Context, map[Ino]dirStat) error { return nil }
func (e *quotaCtxProbeEngine) doCleanStaleSession(uint64) error               { return nil }
func (e *quotaCtxProbeEngine) doDeleteSlice(uint64, uint32) error             { return nil }
func (e *quotaCtxProbeEngine) doFlushQuotas(ctx Context, quotas []*iQuota) error {
	e.mu.Lock()
	e.calls++
	n := e.calls
	for _, q := range quotas {
		e.applied += q.quota.newSpace
	}
	e.mu.Unlock()
	if n == 1 {
		e.once.Do(func() { close(e.entered) })
		select {
		case <-ctx.Done():
			e.mu.Lock()
			e.canceled = true
			e.mu.Unlock()
			return ctx.Err()
		case <-e.release:
			return nil
		}
	}
	return nil
}

func TestStatsFlushCloseDrainsQueuedDeleteSlices(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 500 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	eng := &quotaCtxProbeEngine{entered: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	b.msgCallbacks = &msgCallbacks{callbacks: make(map[uint32]MsgCallback)}
	b.setFormat(&Format{DirStats: true})
	b.dirQuotas = map[uint64]*Quota{1: {newSpace: 1, MaxSpace: -1, MaxInodes: -1}}
	b.conf.MaxDeletes = 1
	b.setSessCtx(NewContext(0, 0, []uint32{0}))
	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	var once sync.Once
	var processed atomic.Int32
	b.OnMsg(DeleteSlice, func(...interface{}) error {
		once.Do(func() {
			close(firstStarted)
			<-firstRelease
		})
		processed.Add(1)
		return nil
	})
	b.startDeleteSliceTasks()
	const total = 20
	for i := 1; i <= total; i++ {
		b.deleteSlice(uint64(i), 4096)
	}
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		close(firstRelease)
		close(eng.release)
		t.Fatal("worker did not start")
	}
	done := make(chan error, 1)
	go func() { done <- b.CloseSession() }()
	select {
	case <-eng.entered:
	case <-time.After(time.Second):
		close(firstRelease)
		close(eng.release)
		t.Fatal("CloseSession flush did not start")
	}
	// CloseSession has canceled sessCtx before flushing. Unblock the worker;
	// it must still drain the dequeued slices before exiting.
	close(firstRelease)
	close(eng.release)
	if err := <-done; err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if got := processed.Load(); got != total {
		t.Fatalf("queued slices processed = %d, want %d", got, total)
	}
}

func TestStatsFlushCloseQuotaFlushNotCanceled(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 500 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	eng := &quotaCtxProbeEngine{entered: make(chan struct{}), release: make(chan struct{})}
	b := newFakeFlushBase(eng)
	b.setFormat(&Format{DirStats: true})
	b.dirQuotas = map[uint64]*Quota{1: {newSpace: 10, MaxSpace: -1, MaxInodes: -1}}
	ctx := NewContext(0, 0, []uint32{0})
	b.setSessCtx(ctx)
	bgDone := make(chan struct{})
	go func() {
		b.doFlushQuotasCtx(ctx)
		close(bgDone)
	}()
	select {
	case <-eng.entered:
	case <-time.After(time.Second):
		close(eng.release)
		t.Fatal("background quota flush did not start")
	}
	done := make(chan error, 1)
	go func() { done <- b.CloseSession() }()
	deadline := time.Now().Add(time.Second)
	for !ctx.Canceled() {
		if time.Now().After(deadline) {
			close(eng.release)
			t.Fatal("CloseSession did not cancel session ctx")
		}
		time.Sleep(time.Millisecond)
	}
	close(eng.release)
	if err := <-done; err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	<-bgDone
	eng.mu.Lock()
	applied, canceled, calls := eng.applied, eng.canceled, eng.calls
	eng.mu.Unlock()
	if canceled {
		t.Fatal("quota flush engine observed session cancellation")
	}
	if applied != 10 || calls != 1 {
		t.Fatalf("quota flush applied=%d calls=%d, want 10/1", applied, calls)
	}
}

func TestStatsFlushZeroDeadlineDrainsPending(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 2)
	if err := km.flushStatsUntil(time.Time{}); err != nil {
		t.Fatalf("flushStatsUntil(zero) = %v, want nil", err)
	}
	if km.statsSpacePending != 0 || km.statsInodesPending != 0 {
		t.Fatalf("pending after zero-deadline flush = %d/%d, want 0/0", km.statsSpacePending, km.statsInodesPending)
	}
	sp, err := km.getCounter(usedSpace)
	if err != nil || sp != 4096 {
		t.Fatalf("usedSpace = %d err=%v, want 4096", sp, err)
	}
	in, err := km.getCounter(totalInodes)
	if err != nil || in != 2 {
		t.Fatalf("totalInodes = %d err=%v, want 2", in, err)
	}
}

func TestStatsFlushTombstoneCleanupPreservesUnknownFormats(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	oldTs := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	const sid = uint64(4242)
	// Unknown tombstone value format with a valid expiry index entry.
	tomb := km.statsAckTombstoneKey(sid)
	xfe := km.statsTombstoneExpiryKey(oldTs, sid)
	if err := km.setValue(tomb, []byte("future-v9"[:9])); err != nil {
		t.Fatal(err)
	}
	if err := km.setValue(xfe, []byte{1}); err != nil {
		t.Fatal(err)
	}
	// Unknown-length XFE key inside the expiry range.
	unknownXFE := append(append([]byte{}, km.fmtKey("XFE", uint64(oldTs), uint64(sid+1))...), []byte("v2")...)
	if err := km.setValue(unknownXFE, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanupStatsAck: %v", err)
	}
	for _, key := range [][]byte{tomb, xfe, unknownXFE} {
		if v, err := km.get(key); err != nil || v == nil {
			t.Fatalf("unknown-format entry %x after cleanup = %v err=%v, want preserved", key, v, err)
		}
	}
}

func TestStatsFlushTombstoneCleanupSkipsLocalSidNamespace(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const localSid = uint64(777)
	km.statsLocalSid = localSid
	oldTs := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	ack := km.statsAckKey(localSid, usedSpace)
	if err := km.setValue(ack, packLocalStatsAck(77, time.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	if err := km.setValue(km.statsAckTombstoneKey(localSid), km.packInt64(oldTs)); err != nil {
		t.Fatal(err)
	}
	if err := km.setValue(km.statsTombstoneExpiryKey(oldTs, localSid), []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanupStatsAck: %v", err)
	}
	if v, err := km.get(ack); err != nil || v == nil {
		t.Fatalf("local XFM ack after tombstone cleanup = %v err=%v, want preserved", v, err)
	}
}

type blockingSpaceClient struct {
	tkvClient
	block atomic.Bool
}

func (c *blockingSpaceClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	if c.block.Load() {
		if name, _ := ctx.Value(txMethodKey{}).(string); strings.HasPrefix(name, "incrStatsCounter:usedSpace") {
			<-ctx.Done()
			return ctx.Err()
		}
	}
	return c.tkvClient.txn(ctx, f, retry)
}

func TestStatsFlushSlowSpaceDoesNotStarveInodes(t *testing.T) {
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushTimeout = oldTimeout })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 2)
	client := &blockingSpaceClient{tkvClient: km.client}
	client.block.Store(true)
	km.client = client
	km.doFlushStats()

	if km.statsInodesPending != 0 || atomic.LoadInt64(&km.newInodes) != 0 {
		t.Fatalf("inodes pending/new = %d/%d, want 0/0 while usedSpace was slow", km.statsInodesPending, atomic.LoadInt64(&km.newInodes))
	}
	if in, err := km.getCounter(totalInodes); err != nil || in != 2 {
		t.Fatalf("totalInodes = %d err=%v, want 2", in, err)
	}
	if km.statsSpacePending != 4096 {
		t.Fatalf("space pending = %d, want 4096 retained for retry", km.statsSpacePending)
	}
}

type slowSpaceClient struct {
	tkvClient
	delay time.Duration
}

func (c *slowSpaceClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	if name, _ := ctx.Value(txMethodKey{}).(string); strings.HasPrefix(name, "incrStatsCounter:usedSpace") {
		timer := time.NewTimer(c.delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	return c.tkvClient.txn(ctx, f, retry)
}

func TestStatsFlushSlowSpaceWithinTimeoutSucceeds(t *testing.T) {
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 150 * time.Millisecond
	t.Cleanup(func() { statsFlushTimeout = oldTimeout })

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.updateStats(4096, 2)
	km.client = &slowSpaceClient{tkvClient: km.client, delay: 100 * time.Millisecond}
	km.doFlushStats()

	if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("space pending/new = %d/%d, want 0/0 after %s flush within %s timeout",
			km.statsSpacePending, atomic.LoadInt64(&km.newSpace), 100*time.Millisecond, statsFlushTimeout)
	}
	if km.statsInodesPending != 0 || atomic.LoadInt64(&km.newInodes) != 0 {
		t.Fatalf("inodes pending/new = %d/%d, want 0/0", km.statsInodesPending, atomic.LoadInt64(&km.newInodes))
	}
	if sp, err := km.getCounter(usedSpace); err != nil || sp != 4096 {
		t.Fatalf("usedSpace = %d err=%v, want 4096", sp, err)
	}
	if in, err := km.getCounter(totalInodes); err != nil || in != 2 {
		t.Fatalf("totalInodes = %d err=%v, want 2", in, err)
	}
}

func TestStatsFlushUnknownTombstonePreservedOnAckDeleteAndRefresh(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(42)
	km.sid = sid
	km.localStatsSession.Store(false)
	unknown := []byte("future-v9")
	tomb := km.statsAckTombstoneKey(sid)
	ts := time.Now().Add(time.Hour).Unix()
	xfe := km.statsTombstoneExpiryKey(ts, sid)
	if err := km.setValue(tomb, unknown); err != nil {
		t.Fatal(err)
	}
	if err := km.setValue(xfe, []byte{1}); err != nil {
		t.Fatal(err)
	}
	ackSpace := km.statsAckKey(sid, usedSpace)
	ackInodes := km.statsAckKey(sid, totalInodes)
	if err := km.setValue(ackSpace, packCounter(1)); err != nil {
		t.Fatal(err)
	}
	if err := km.setValue(ackInodes, packCounter(2)); err != nil {
		t.Fatal(err)
	}
	if err := km.deleteStatsAckEpoch(time.Now().Add(time.Second), km.sessionEpoch.Load()); err != nil {
		t.Fatalf("deleteStatsAckEpoch: %s", err)
	}
	for _, key := range [][]byte{tomb, xfe, ackSpace, ackInodes} {
		if v, err := km.get(key); err != nil || v == nil {
			t.Fatalf("unknown-format tombstone state key %x after ack delete = %v err=%v, want preserved", key, v, err)
		}
	}
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatal(err)
	}
	if v, err := km.get(tomb); err != nil || !bytes.Equal(v, unknown) {
		t.Fatalf("unknown tombstone after doNewSession = %v err=%v, want %v", v, err, unknown)
	}
	if err := km.deleteKeys(km.sessionKey(sid)); err != nil {
		t.Fatal(err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("doRefreshSession: %s", err)
	}
	if v, err := km.get(km.sessionKey(sid)); err != nil || len(v) == 0 {
		t.Fatalf("session not revived: %v err=%v", v, err)
	}
	if v, err := km.get(tomb); err != nil || !bytes.Equal(v, unknown) {
		t.Fatalf("unknown tombstone after doRefreshSession = %v err=%v, want %v", v, err, unknown)
	}
}

func TestStatsFlushUnknownSessionValueTreatedLive(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(43)
	oldTs := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	ackSpace := km.statsAckKey(sid, usedSpace)
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(sid), []byte("future-session-16"))
		tx.set(km.statsAckKey(sid, usedSpace), packCounter(1))
		tx.set(km.statsAckTombstoneKey(sid), km.packInt64(oldTs))
		tx.set(km.statsTombstoneExpiryKey(oldTs, sid), []byte{1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanupStatsAck: %s", err)
	}
	if v, err := km.get(ackSpace); err != nil || v == nil {
		t.Fatalf("ack key under unknown-format live session = %v err=%v, want preserved", v, err)
	}
}

type t115BlockFirstSimpleClient struct {
	tkvClient
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (c *t115BlockFirstSimpleClient) simpleTxn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.once.Do(func() {
		close(c.started)
		<-c.release
	})
	return c.tkvClient.simpleTxn(ctx, f, retry)
}

func TestStatsFlushAbandonedCleanupSkipsReusedSession(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 100 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	conf := DefaultConf()
	conf.NoBGJob = true
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(7)
	km.sid = sid
	km.localStatsSession.Store(false)
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatal(err)
	}
	base := km.client
	client := &t115BlockFirstSimpleClient{tkvClient: base, started: make(chan struct{}), release: make(chan struct{})}
	km.client = client
	done := make(chan error, 1)
	go func() { done <- km.CloseSession() }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("cleanup did not start")
	}
	if err := <-done; err != nil {
		close(client.release)
		t.Fatalf("CloseSession: %v", err)
	}
	// Reuse the same sid on the reused Meta and create new session state.
	if err := km.NewSession(true); err != nil {
		close(client.release)
		t.Fatalf("new session: %v", err)
	}
	const ino Ino = 8888
	if err := base.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1}))
		tx.set(km.sustainedKey(sid, ino), []byte{1})
		return nil
	}, 0); err != nil {
		close(client.release)
		t.Fatalf("seed reused state: %s", err)
	}
	close(client.release)
	// Give the abandoned cleanup time to observe the new epoch and abort.
	deadline := time.Now().Add(300 * time.Millisecond)
	for {
		err := base.simpleTxn(Background(), func(tx *kvTxn) error {
			if tx.get(km.sessionKey(sid)) == nil {
				return errors.New("session deleted")
			}
			if tx.get(km.sustainedKey(sid, ino)) == nil {
				return errors.New("sustained key deleted")
			}
			return nil
		}, 0)
		if err != nil {
			t.Fatalf("abandoned cleanup modified reused session: %v", err)
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	km.client = base
	_ = km.CloseSession()
}

func TestStatsFlushAbandonedCleanupSkipsRemoteReusedSession(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = 80 * time.Millisecond
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

	conf := DefaultConf()
	conf.NoBGJob = true
	b, km := newStatsFlushTestMeta(t, conf)
	base := km.client
	b.sid = 9
	km.sid = 9
	km.localStatsSession.Store(false)
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatal(err)
	}
	client := &t115BlockFirstSimpleClient{tkvClient: base, started: make(chan struct{}), release: make(chan struct{})}
	km.client = client
	done := make(chan error, 1)
	go func() { done <- b.CloseSession() }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		close(client.release)
		t.Fatal("cleanup did not start")
	}
	// Another mount reuses the same sid while the timeout self-clean is blocked.
	const ino Ino = 9999
	if err := base.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.sessionKey(9), km.packInt64(time.Now().Add(time.Hour).Unix()))
		tx.set(km.sessionInfoKey(9), []byte("{}"))
		tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1}))
		tx.set(km.sustainedKey(9, ino), []byte{1})
		return nil
	}, 0); err != nil {
		close(client.release)
		t.Fatalf("reuse session: %s", err)
	}
	if err := <-done; err != nil {
		close(client.release)
		t.Fatalf("CloseSession: %v", err)
	}
	close(client.release)
	deadline := time.Now().Add(300 * time.Millisecond)
	for {
		if v, err := t115TxGet(t, base, km.sessionKey(9)); err != nil || len(v) == 0 {
			t.Fatalf("reused session row deleted: %v err=%v", v, err)
		}
		if v, err := t115TxGet(t, base, km.sustainedKey(9, ino)); err != nil || len(v) == 0 {
			t.Fatalf("reused sustained key deleted: %v err=%v", v, err)
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type t115InjectReuseClient struct {
	tkvClient
	base   tkvClient
	km     *kvMeta
	sid    uint64
	reused atomic.Bool
}

func (c *t115InjectReuseClient) simpleTxn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	if c.reused.CompareAndSwap(false, true) {
		err := c.base.simpleTxn(ctx, func(tx *kvTxn) error {
			tx.set(c.km.sessionKey(c.sid), c.km.packInt64(time.Now().Add(time.Hour).Unix()))
			tx.set(c.km.sessionInfoKey(c.sid), []byte(`{"reused":true}`))
			tx.set(c.km.inodeKey(7777), c.km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1}))
			tx.set(c.km.sustainedKey(c.sid, 7777), []byte{1})
			return nil
		}, 0)
		if err != nil {
			return err
		}
	}
	return c.tkvClient.simpleTxn(ctx, f, retry)
}

func TestStatsFlushSelfCloseSkipsPreSnapshotRemoteReuse(t *testing.T) {
	conf := DefaultConf()
	conf.NoBGJob = true
	b, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(55)
	b.sid = sid
	km.sid = sid
	km.localStatsSession.Store(false)
	if err := km.doNewSession([]byte(`{"local":true}`), false); err != nil {
		t.Fatal(err)
	}
	base := km.client
	km.client = &t115InjectReuseClient{tkvClient: base, base: base, km: km, sid: sid}
	if err := b.CloseSession(); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if v, err := t115TxGet(t, base, km.sessionKey(sid)); err != nil || len(v) == 0 {
		t.Fatalf("pre-snapshot reused session row deleted: %v err=%v", v, err)
	}
	if v, err := t115TxGet(t, base, km.sessionInfoKey(sid)); err != nil || !bytes.Equal(v, []byte(`{"reused":true}`)) {
		t.Fatalf("pre-snapshot reused session info = %q err=%v, want preserved", v, err)
	}
	if v, err := t115TxGet(t, base, km.sustainedKey(sid, 7777)); err != nil || len(v) == 0 {
		t.Fatalf("pre-snapshot reused sustained key deleted: %v err=%v", v, err)
	}
}

func TestStatsFlushCleanupEpochAndAbandonedGuards(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(66)
	seed := func(t *testing.T) {
		t.Helper()
		if err := km.txn(Background(), func(tx *kvTxn) error {
			tx.set(km.sessionKey(sid), km.packInt64(time.Now().Add(-time.Hour).Unix()))
			tx.set(km.sessionInfoKey(sid), []byte(`{"stale":true}`))
			tx.set(km.sustainedKey(sid, 7778), []byte{1})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	checkPreserved := func(t *testing.T) {
		t.Helper()
		for _, key := range [][]byte{km.sessionKey(sid), km.sessionInfoKey(sid), km.sustainedKey(sid, 7778)} {
			if v, err := km.get(key); err != nil || len(v) == 0 {
				t.Fatalf("cleanup with invalid epoch/abandoned state deleted key %x: %v err=%v", key, v, err)
			}
		}
	}
	t.Run("epoch", func(t *testing.T) {
		seed(t)
		staleEpoch := km.sessionEpoch.Load()
		km.sessionEpoch.Add(1)
		if err := km.doCleanStaleSessionEpoch(sid, staleEpoch); err != nil {
			t.Fatal(err)
		}
		checkPreserved(t)
	})
	t.Run("abandoned", func(t *testing.T) {
		seed(t)
		var abandoned atomic.Bool
		abandoned.Store(true)
		if err := km.doCleanStaleSessionAbandon(sid, km.sessionEpoch.Load(), &abandoned); err != nil {
			t.Fatal(err)
		}
		checkPreserved(t)
	})
}

func TestStatsFlushSelfCloseRejectsPartialOrForeignMetadata(t *testing.T) {
	t.Run("partial info", func(t *testing.T) {
		conf := DefaultConf()
		conf.NoBGJob = true
		b, km := newStatsFlushTestMeta(t, conf)
		const sid = uint64(91)
		b.sid, km.sid = sid, sid
		km.localStatsSession.Store(false)
		if err := km.doNewSession([]byte(`{"local":true}`), false); err != nil {
			t.Fatal(err)
		}
		const ino Ino = 7777
		if err := km.txn(Background(), func(tx *kvTxn) error {
			tx.set(km.sessionKey(sid), km.packInt64(km.expireTime()))
			tx.delete(km.sessionInfoKey(sid))
			tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1}))
			tx.set(km.sustainedKey(sid, ino), []byte{1})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := b.CloseSession(); err != nil {
			t.Fatal(err)
		}
		if v, err := km.get(km.sessionKey(sid)); err != nil || len(v) == 0 {
			t.Fatalf("partial-info self-clean deleted session row: %v err=%v", v, err)
		}
		if v, err := km.get(km.sustainedKey(sid, ino)); err != nil || len(v) == 0 {
			t.Fatalf("partial-info self-clean deleted sustained key: %v err=%v", v, err)
		}
	})
	t.Run("mismatched info", func(t *testing.T) {
		conf := DefaultConf()
		conf.NoBGJob = true
		b, km := newStatsFlushTestMeta(t, conf)
		const sid = uint64(92)
		b.sid, km.sid = sid, sid
		km.localStatsSession.Store(false)
		if err := km.doNewSession([]byte(`{"local":true}`), false); err != nil {
			t.Fatal(err)
		}
		if err := km.txn(Background(), func(tx *kvTxn) error {
			tx.set(km.sessionKey(sid), km.packInt64(km.expireTime()))
			tx.set(km.sessionInfoKey(sid), []byte(`{"remote":true}`))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := b.CloseSession(); err != nil {
			t.Fatal(err)
		}
		if v, err := km.get(km.sessionKey(sid)); err != nil || len(v) == 0 {
			t.Fatalf("mismatched-info self-clean deleted session row: %v err=%v", v, err)
		}
		if v, err := km.get(km.sessionInfoKey(sid)); err != nil || string(v) != `{"remote":true}` {
			t.Fatalf("mismatched-info self-clean changed session info: %q err=%v", v, err)
		}
	})
	t.Run("refreshed expiry", func(t *testing.T) {
		conf := DefaultConf()
		conf.NoBGJob = true
		b, km := newStatsFlushTestMeta(t, conf)
		const sid = uint64(95)
		b.sid, km.sid = sid, sid
		km.localStatsSession.Store(false)
		if err := km.doNewSession([]byte(`{"local":true}`), false); err != nil {
			t.Fatal(err)
		}
		const ino Ino = 7779
		if err := km.txn(Background(), func(tx *kvTxn) error {
			tx.set(km.sessionKey(sid), km.packInt64(time.Now().Add(time.Hour).Unix()))
			tx.set(km.inodeKey(ino), km.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1}))
			tx.set(km.sustainedKey(sid, ino), []byte{1})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := b.CloseSession(); err != nil {
			t.Fatal(err)
		}
		if v, err := km.get(km.sessionKey(sid)); err != nil || len(v) == 0 {
			t.Fatalf("refreshed-expiry self-clean deleted session row: %v err=%v", v, err)
		}
		if v, err := km.get(km.sessionInfoKey(sid)); err != nil || len(v) == 0 {
			t.Fatalf("refreshed-expiry self-clean deleted session info: %v err=%v", v, err)
		}
		if v, err := km.get(km.sustainedKey(sid, ino)); err != nil || len(v) == 0 {
			t.Fatalf("refreshed-expiry self-clean deleted sustained key: %v err=%v", v, err)
		}
	})
}

func t115TxGet(t *testing.T, c tkvClient, key []byte) ([]byte, error) {
	t.Helper()
	var v []byte
	err := c.simpleTxn(Background(), func(tx *kvTxn) error {
		v = tx.get(key)
		return nil
	}, 0)
	return v, err
}

func TestStatsFlushSelfCloseMissingSessionRowCleansOrphanLocks(t *testing.T) {
	conf := DefaultConf()
	conf.NoBGJob = true
	b, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(99)
	b.sid, km.sid = sid, sid
	km.localStatsSession.Store(false)
	if err := km.doNewSession([]byte(`{"local":true}`), false); err != nil {
		t.Fatal(err)
	}
	const flockIno Ino = 128
	const plockIno Ino = 129
	flKey := km.flockKey(flockIno)
	plKey := km.plockKey(plockIno)
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.delete(km.sessionKey(sid))
		tx.delete(km.sessionInfoKey(sid))
		tx.set(flKey, marshalFlock(map[lockOwner]byte{{sid, 1}: 1}))
		tx.set(plKey, marshalPlock(map[lockOwner][]byte{{sid, 2}: []byte("0")}))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.CloseSession(); err != nil {
		t.Fatal(err)
	}
	for _, key := range [][]byte{flKey, plKey} {
		if v, err := km.get(key); err != nil || len(v) != 0 {
			t.Fatalf("missing-row self-clean left lock key %s: %v err=%v", key, v, err)
		}
	}
}

func TestStatsFlushCleanupLegacyFreshSessionPreserved(t *testing.T) {
	conf := DefaultConf()
	conf.NoBGJob = true
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(196)
	const ino Ino = 132
	flKey := km.flockKey(ino)
	if err := km.txn(Background(), func(tx *kvTxn) error {
		tx.set(km.legacySessionKey(sid), km.packInt64(time.Now().Add(-time.Minute).Unix()))
		tx.set(flKey, marshalFlock(map[lockOwner]byte{{sid, 1}: 1}))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := km.doCleanStaleSessionEpoch(sid, km.sessionEpoch.Load()); err != nil {
		t.Fatal(err)
	}
	if v, err := km.get(flKey); err != nil || len(v) == 0 {
		t.Fatalf("fresh legacy session lost flock: %v err=%v", v, err)
	}
	if v, err := km.get(km.legacySessionKey(sid)); err != nil || len(v) == 0 {
		t.Fatalf("fresh legacy session key removed: %v err=%v", v, err)
	}
}

func TestStatsFlushExpiredPendingAfterReclaimNotReapplied(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5153)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &uncertainClient{tkvClient: mem, memClient: mem}
	km.doFlushStats() // applied, response lost
	km.client = mem
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("counter after ambiguous commit = %d err=%v", v, err)
	}
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	oldNow := statsNow
	t.Cleanup(func() { statsNow = oldNow })
	statsNow = func() time.Time { return time.Now().Add(statsAckStaleGrace + time.Hour) }
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("reclaim ack: %s", err)
	}
	statsNow = func() time.Time { return time.Now().Add(2*(statsAckStaleGrace+time.Hour) + time.Minute) }
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("expire reclaim marker: %s", err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh session: %s", err)
	}
	var calibrated []string
	oldHook := statsCalibrationHook
	statsCalibrationHook = func(name string, err error) { calibrated = append(calibrated, name) }
	t.Cleanup(func() { statsCalibrationHook = oldHook })
	if _, err := km.flushStatsCounter(Background(), time.Time{}, usedSpace, &km.newSpace, &km.usedSpace, &km.statsSpacePending, &km.statsSpaceToken); !errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("expired ambiguous pending error = %v, want %v", err, errStatsFlushUncertain)
	}
	if len(calibrated) != 1 || calibrated[0] != usedSpace {
		t.Fatalf("calibration triggers = %v, want [%s]", calibrated, usedSpace)
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("expired ambiguous pending re-applied: counter=%d err=%v want 4096", v, err)
	}
	if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("pending=%d newSpace=%d after expired report, want 0", km.statsSpacePending, km.newSpace)
	}
	statsNow = oldNow
	km.updateStats(1024, 0)
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 5120 {
		t.Fatalf("counter with fresh token = %d err=%v want 5120", v, err)
	}
}

func TestStatsFlushExpiredTokenKeepsDedupEvidence(t *testing.T) {
	run := func(t *testing.T, local bool) {
		oldNow := statsNow
		t.Cleanup(func() { statsNow = oldNow })
		t0 := time.Now()
		statsNow = func() time.Time { return t0 }

		conf := DefaultConf()
		_, km := newStatsFlushTestMeta(t, conf)
		const sid = uint64(5401)
		if local {
			km.sid = 0
		} else {
			km.sid = sid
			if err := km.doNewSession([]byte("{}"), false); err != nil {
				t.Fatalf("new session: %s", err)
			}
		}
		km.updateStats(4096, 0)
		mem := km.client
		km.client = &uncertainClient{tkvClient: mem, memClient: mem}
		km.doFlushStats() // applied, response lost
		km.client = mem
		if km.statsSpacePending != 4096 || km.statsSpaceToken == 0 {
			t.Fatalf("setup pending=%d token=%d, want pending token", km.statsSpacePending, km.statsSpaceToken)
		}
		if !local {
			if err := km.doCleanStaleSession(sid); err != nil {
				t.Fatalf("clean stale: %s", err)
			}
		}

		// First grace: active ack becomes a reclaim record.
		statsNow = func() time.Time { return t0.Add(statsAckStaleGrace + 5*time.Minute) }
		if err := km.cleanupStatsAck(); err != nil {
			t.Fatalf("reclaim: %s", err)
		}
		// 48h10m: the old two-grace GC would drop the record before the 49h
		// token expiry; it must stay while the token is still replayable.
		statsNow = func() time.Time { return t0.Add(2*statsAckStaleGrace + 10*time.Minute) }
		if err := km.cleanupStatsAck(); err != nil {
			t.Fatalf("cleanup at 48h10m: %s", err)
		}
		if local {
			raw, err := km.get(km.statsAckKey(km.statsAckSid(), usedSpace))
			if err != nil || len(raw) == 0 {
				t.Fatalf("local reclaim record at 48h10m = %v err=%v, want retained", raw, err)
			}
		} else {
			raw, err := km.get(km.statsAckTombstoneKey(sid))
			if err != nil || len(raw) == 0 {
				t.Fatalf("recorded reclaim marker at 48h10m = %v err=%v, want retained", raw, err)
			}
		}

		// 48h30m: still before the 49h token expiry, retry must dedup.
		statsNow = func() time.Time { return t0.Add(2*statsAckStaleGrace + 30*time.Minute) }
		km.doFlushStats()
		if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
			t.Fatalf("counter after delayed retry = %d err=%v, want 4096 (no double count)", v, err)
		}
		if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
			t.Fatalf("pending=%d newSpace=%d after delayed retry, want 0", km.statsSpacePending, km.newSpace)
		}
	}
	t.Run("local", func(t *testing.T) { run(t, true) })
	t.Run("recorded", func(t *testing.T) { run(t, false) })
}

func TestStatsFlushUncommittedPendingExpiresAndRetriesOnce(t *testing.T) {
	oldNow := statsNow
	t.Cleanup(func() { statsNow = oldNow })
	t0 := time.Now()
	statsNow = func() time.Time { return t0 }

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5402)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 1)
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.doFlushStats() // fails before the transaction callback runs
	km.client = mem
	if km.statsSpacePending != 4096 || km.statsInodesPending != 1 {
		t.Fatalf("setup pending=%d/%d, want 4096/1", km.statsSpacePending, km.statsInodesPending)
	}
	if km.statsSpaceMaybeCommitted || km.statsInodesMaybeCommitted {
		t.Fatalf("definitely uncommitted pending marked maybe-committed")
	}

	statsNow = func() time.Time { return t0.Add(2*statsAckStaleGrace + 2*time.Hour) }
	var calibrated int
	oldHook := statsCalibrationHook
	statsCalibrationHook = func(string, error) { calibrated++ }
	t.Cleanup(func() { statsCalibrationHook = oldHook })
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("usedSpace after expired uncommitted retry = %d err=%v, want 4096", v, err)
	}
	if v, err := km.getCounter(totalInodes); err != nil || v != 1 {
		t.Fatalf("totalInodes after expired uncommitted retry = %d err=%v, want 1", v, err)
	}
	if km.statsSpacePending != 0 || km.statsInodesPending != 0 || atomic.LoadInt64(&km.newSpace) != 0 || atomic.LoadInt64(&km.newInodes) != 0 {
		t.Fatalf("pending/new after retry = %d/%d/%d/%d, want 0", km.statsSpacePending, km.statsInodesPending, km.newSpace, km.newInodes)
	}
	if calibrated != 0 {
		t.Fatalf("calibration triggered %d times for definitely uncommitted retry", calibrated)
	}
}

func TestStatsFlushReviveRetriesUncommittedPendingOnce(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5154)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	if err := km.doCleanStaleSession(sid); err != nil {
		t.Fatalf("clean stale: %s", err)
	}
	km.updateStats(4096, 1)
	if _, err := km.flushStatsCounter(Background(), time.Time{}, usedSpace, &km.newSpace, &km.usedSpace, &km.statsSpacePending, &km.statsSpaceToken); err != nil {
		t.Fatalf("flush space while session missing: %s", err)
	}
	if err := km.doRefreshSession(); err != nil {
		t.Fatalf("refresh session: %s", err)
	}
	km.updateStats(0, 0)
	if _, err := km.flushStatsCounter(Background(), time.Time{}, totalInodes, &km.newInodes, &km.usedInodes, &km.statsInodesPending, &km.statsInodesToken); err != nil {
		t.Fatalf("flush inodes after revive: %s", err)
	}
	if sp, err := km.getCounter(usedSpace); err != nil || sp != 4096 {
		t.Fatalf("usedSpace=%d err=%v want 4096", sp, err)
	}
	if in, err := km.getCounter(totalInodes); err != nil || in != 1 {
		t.Fatalf("totalInodes=%d err=%v want 1", in, err)
	}
	km.doFlushStats()
	if sp, err := km.getCounter(usedSpace); err != nil || sp != 4096 {
		t.Fatalf("usedSpace after second flush=%d err=%v want 4096 once", sp, err)
	}
	if in, err := km.getCounter(totalInodes); err != nil || in != 1 {
		t.Fatalf("totalInodes after second flush=%d err=%v want 1 once", in, err)
	}
}

// commitConflictClient runs the transaction callback against a throwaway copy
// of the store and then fails commit with an explicit write conflict, matching
// a backend that rejects the commit before applying any buffered write.
type commitConflictClient struct {
	tkvClient
	mem   *memKV
	calls atomic.Int64
}

func (c *commitConflictClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	c.calls.Add(1)
	scratch := &memKV{items: c.mem.items.Clone(), temp: &kvItem{}}
	if err := scratch.txn(ctx, f, retry); err != nil {
		return err
	}
	return errors.New("write conflict: injected commit conflict")
}

func TestStatsFlushExplicitCommitConflictDoesNotMarkMaybeCommitted(t *testing.T) {
	oldNow := statsNow
	oldRetries := statsFlushRetries
	statsNow = time.Now
	t.Cleanup(func() {
		statsNow = oldNow
		statsFlushRetries = oldRetries
	})
	statsFlushRetries = 2
	t0 := time.Now().Truncate(time.Second)
	statsNow = func() time.Time { return t0 }

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5411)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 1)
	mem, ok := km.client.(*memKV)
	if !ok {
		t.Fatalf("memkv client type = %T", km.client)
	}
	conflict := &commitConflictClient{tkvClient: mem, mem: mem}
	km.client = conflict
	km.doFlushStats()
	km.client = mem
	if km.statsSpacePending != 4096 || km.statsInodesPending != 1 {
		t.Fatalf("pending after explicit conflicts = %d/%d, want 4096/1", km.statsSpacePending, km.statsInodesPending)
	}
	if km.statsSpaceMaybeCommitted || km.statsInodesMaybeCommitted {
		t.Fatalf("explicit commit conflict marked maybeCommitted")
	}
	if conflict.calls.Load() < 2 {
		t.Fatalf("commit conflict attempts = %d, want retries", conflict.calls.Load())
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 0 {
		t.Fatalf("usedSpace after conflicts = %d err=%v, want 0", v, err)
	}

	// Past the token expiry window the definitely uncommitted delta must be
	// retried once with a fresh token instead of being reported as uncertain.
	statsNow = func() time.Time { return t0.Add(2*statsAckStaleGrace + 2*time.Hour) }
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("usedSpace after expired conflict retry = %d err=%v, want 4096 once", v, err)
	}
	if v, err := km.getCounter(totalInodes); err != nil || v != 1 {
		t.Fatalf("totalInodes after expired conflict retry = %d err=%v, want 1 once", v, err)
	}
	if km.statsSpacePending != 0 || km.statsInodesPending != 0 || atomic.LoadInt64(&km.newSpace) != 0 || atomic.LoadInt64(&km.newInodes) != 0 {
		t.Fatalf("pending/new after retry = %d/%d/%d/%d, want 0", km.statsSpacePending, km.statsInodesPending, km.newSpace, km.newInodes)
	}
}

func TestStatsFlushTokenUsesStatsClockOnRotation(t *testing.T) {
	oldNow := statsNow
	t.Cleanup(func() { statsNow = oldNow })
	t0 := time.Now().Truncate(time.Second)
	statsNow = func() time.Time { return t0 }

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5412)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	km.client = &failingClient{tkvClient: mem, memClient: mem, errs: 1000}
	km.doFlushStats()
	km.client = mem
	if km.statsSpacePending != 4096 {
		t.Fatalf("setup pending = %d, want 4096", km.statsSpacePending)
	}
	oldToken := km.statsSpaceToken
	if got, want := statsTokenTime(oldToken), t0.Unix()&((1<<34)-1); got != want {
		t.Fatalf("initial token timestamp = %d, want %d", got, want)
	}

	t1 := t0.Add(2*statsAckStaleGrace + 2*time.Hour)
	statsNow = func() time.Time { return t1 }
	unc := &uncertainClient{tkvClient: mem, memClient: mem}
	km.client = unc
	km.doFlushStats()
	km.client = mem
	if km.statsSpacePending != 4096 {
		t.Fatalf("pending after ambiguous rotated commit = %d, want 4096", km.statsSpacePending)
	}
	newToken := km.statsSpaceToken
	if newToken == oldToken {
		t.Fatalf("token was not rotated after expiry")
	}
	if got, want := statsTokenTime(newToken), t1.Unix()&((1<<34)-1); got != want {
		t.Fatalf("rotated token timestamp = %d, want %d", got, want)
	}
	if statsTokenExpired(newToken, statsNow()) {
		t.Fatalf("fresh rotated token is already expired under statsNow")
	}
	if !km.statsSpaceMaybeCommitted {
		t.Fatalf("ambiguous rotated commit did not mark maybeCommitted")
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("usedSpace after ambiguous rotated commit = %d err=%v, want 4096", v, err)
	}

	// Retrying the fresh token dedups against its ack and clears pending.
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("usedSpace after rotated retry = %d err=%v, want 4096 once", v, err)
	}
	if km.statsSpacePending != 0 || km.statsSpaceToken != 0 || km.statsSpaceMaybeCommitted {
		t.Fatalf("pending/token/maybeCommitted after retry = %d/%d/%v, want 0/0/false", km.statsSpacePending, km.statsSpaceToken, km.statsSpaceMaybeCommitted)
	}
	km.updateStats(1024, 0)
	km.doFlushStats()
	if v, err := km.getCounter(usedSpace); err != nil || v != 5120 {
		t.Fatalf("usedSpace after new delta = %d err=%v, want 5120", v, err)
	}
}

func TestStatsFlushUntilReportsUncertainError(t *testing.T) {
	oldNow := statsNow
	t.Cleanup(func() { statsNow = oldNow })
	t0 := time.Now().Truncate(time.Second)
	statsNow = func() time.Time { return t0 }

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5413)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	unc := &uncertainClient{tkvClient: mem, memClient: mem}
	km.client = unc
	km.doFlushStats() // committed but response lost; marks maybeCommitted
	km.client = mem
	if km.statsSpacePending != 4096 || !km.statsSpaceMaybeCommitted {
		t.Fatalf("setup pending/maybeCommitted = %d/%v, want 4096/true", km.statsSpacePending, km.statsSpaceMaybeCommitted)
	}
	if err := km.deleteKeys(km.statsAckKey(sid, usedSpace)); err != nil {
		t.Fatalf("delete ack: %s", err)
	}
	statsNow = func() time.Time { return t0.Add(2*statsAckStaleGrace + 2*time.Hour) }
	var calibrated int
	oldHook := statsCalibrationHook
	statsCalibrationHook = func(string, error) { calibrated++ }
	t.Cleanup(func() { statsCalibrationHook = oldHook })

	err := km.flushStatsUntil(time.Now().Add(2 * time.Second))
	if !errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("flushStatsUntil with one uncertain delta = %v, want %v", err, errStatsFlushUncertain)
	}
	if calibrated != 1 {
		t.Fatalf("calibration triggers = %d, want 1", calibrated)
	}
	if km.statsSpacePending != 0 || atomic.LoadInt64(&km.newSpace) != 0 {
		t.Fatalf("pending/newSpace after uncertain drain = %d/%d, want 0/0", km.statsSpacePending, km.newSpace)
	}
	if v, err := km.getCounter(usedSpace); err != nil || v != 4096 {
		t.Fatalf("usedSpace after uncertain drain = %d err=%v, want 4096 (not reapplied)", v, err)
	}
}

func TestStatsFlushUncertainPersistsCalibrationRecord(t *testing.T) {
	oldNow := statsNow
	t.Cleanup(func() { statsNow = oldNow })
	t0 := time.Now().Truncate(time.Second)
	statsNow = func() time.Time { return t0 }

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	const sid = uint64(5420)
	km.sid = sid
	if err := km.doNewSession([]byte("{}"), false); err != nil {
		t.Fatalf("new session: %s", err)
	}
	km.updateStats(4096, 0)
	mem := km.client
	unc := &uncertainClient{tkvClient: mem, memClient: mem}
	km.client = unc
	km.doFlushStats()
	km.client = mem
	token := km.statsSpaceToken
	if km.statsSpacePending != 4096 || token == 0 {
		t.Fatalf("setup pending/token = %d/%d, want 4096/nonzero", km.statsSpacePending, token)
	}
	if err := km.deleteKeys(km.statsAckKey(sid, usedSpace)); err != nil {
		t.Fatalf("delete ack: %s", err)
	}
	t1 := t0.Add(2*statsAckStaleGrace + 2*time.Hour)
	statsNow = func() time.Time { return t1 }
	if err := km.flushStatsUntil(time.Now().Add(2 * time.Second)); !errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("flushStatsUntil = %v, want %v", err, errStatsFlushUncertain)
	}
	calKey := km.statsCalibrationKey(sid, usedSpace, token)
	raw, err := km.get(calKey)
	if err != nil || len(raw) == 0 {
		t.Fatalf("durable calibration record %x = %v err=%v, want present", calKey, raw, err)
	}
	delta, recToken, ts, ok := parseStatsCalibration(raw)
	if !ok || delta != 4096 || recToken != token || ts != t1.Unix() {
		t.Fatalf("calibration record delta/token/ts = %d/%d/%d ok=%v, want 4096/%d/%d", delta, recToken, ts, ok, token, t1.Unix())
	}
	if got := testutil.ToFloat64(km.statsRecalibrationPendingG); got != 1 {
		t.Fatalf("pending recalibration gauge after record = %v, want 1", got)
	}

	// Simulate a fresh process: a new kvMeta on the same store discovers the
	// pending record through the regular cleanup pass and exposes the gauge.
	restarted := &kvMeta{baseMeta: newBaseMeta("memkv", conf), client: mem, statsLocalSid: km.statsLocalSid}
	restarted.en = restarted
	if err := restarted.cleanupStatsAckCtx(Background()); err != nil {
		t.Fatalf("restarted cleanup: %s", err)
	}
	if got := testutil.ToFloat64(restarted.statsRecalibrationPendingG); got != 1 {
		t.Fatalf("restarted pending recalibration gauge = %v, want 1", got)
	}
	if v, err := restarted.get(restarted.statsCalibrationKey(sid, usedSpace, token)); err != nil || len(v) == 0 {
		t.Fatalf("calibration record after restarted cleanup = %v err=%v, want preserved", v, err)
	}
}

func TestStatsFlushTombstoneCleanupCursorSkipsUnknownPrefix(t *testing.T) {
	oldNow := statsNow
	t.Cleanup(func() { statsNow = oldNow })
	now := time.Now().Truncate(time.Second)
	statsNow = func() time.Time { return now }

	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	oldTs := now.Add(-statsAckStaleGrace - time.Hour).Unix()
	unknownKey := func(i int) []byte {
		k := km.fmtKey("XFE", uint64(oldTs-1), uint64(900000+i))
		return append(k, []byte("v2")...)
	}
	for i := 0; i < statsAckExpiredVisitBudget; i++ {
		if err := km.setValue(unknownKey(i), []byte{1}); err != nil {
			t.Fatalf("set unknown XFE %d: %s", i, err)
		}
	}
	const sid = uint64(900001)
	setTestTombstone(t, km, sid, oldTs)

	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("first cleanup: %s", err)
	}
	// Pass one is spent entirely on the unknown entries; the normal tombstone
	// after them remains and the wrap cursor must be persisted.
	if v, err := km.get(km.statsAckTombstoneKey(sid)); err != nil || len(v) == 0 {
		t.Fatalf("tombstone after first pass = %v err=%v, want still present", v, err)
	}
	cur, err := km.loadStatsCursor(Background(), "XFE", km.fmtKey("XFE"))
	if err != nil || len(cur) == 0 {
		t.Fatalf("persisted XFE cursor after first pass = %x err=%v, want nonempty", cur, err)
	}

	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("second cleanup: %s", err)
	}
	if v, err := km.get(km.statsAckTombstoneKey(sid)); err != nil || v != nil {
		t.Fatalf("tombstone after second pass = %v err=%v, want deleted", v, err)
	}
	if v, err := km.get(km.statsTombstoneExpiryKey(oldTs, sid)); err != nil || v != nil {
		t.Fatalf("tombstone expiry after second pass = %v err=%v, want deleted", v, err)
	}
	if cur, err := km.loadStatsCursor(Background(), "XFE", km.fmtKey("XFE")); err != nil || len(cur) != 0 {
		t.Fatalf("XFE cursor after wrap = %x err=%v, want cleared", cur, err)
	}
	vals, err := km.scanValues(Background(), km.fmtKey("XFE"), -1, nil)
	if err != nil {
		t.Fatalf("scan unknown XFE: %s", err)
	}
	if len(vals) != statsAckExpiredVisitBudget {
		t.Fatalf("preserved unknown XFE count = %d, want %d", len(vals), statsAckExpiredVisitBudget)
	}
	for _, i := range []int{0, statsAckExpiredVisitBudget - 1} {
		if v, err := km.get(unknownKey(i)); err != nil || len(v) == 0 {
			t.Fatalf("unknown XFE %d after cleanup = %v err=%v, want preserved", i, v, err)
		}
	}
}

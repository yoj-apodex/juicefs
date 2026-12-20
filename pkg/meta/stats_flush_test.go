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
	"context"
	"encoding/binary"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

func TestStatsFlushDefaultPeriodDoesNotWaitForPhase(t *testing.T) {
	conf := DefaultConf()
	conf.StatsFlushPeriod = time.Second
	base, km := newStatsFlushTestMeta(t, conf)

	overrideStatsFlushDelay(t, func(time.Duration) time.Duration {
		panic("statsFlushDelay must not be called for the default 1s period")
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
		time.Sleep(10 * time.Millisecond)
	}
	ctx.Cancel()
	base.sessWG.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(times) == 0 {
		t.Fatalf("no flush with default 1s period")
	}
	if d := times[0].Sub(start); d < 900*time.Millisecond || d > 1500*time.Millisecond {
		t.Fatalf("first flush at %s, want about 1s", d)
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
			km.conf.ReadOnly = tc.readOnly
			ackSid := km.statsAckSid()
			if ackSid == 0 {
				t.Fatal("statsAckSid must not be zero")
			}
			spaceAck := km.statsAckKey(ackSid, usedSpace)
			inodesAck := km.statsAckKey(ackSid, totalInodes)
			if !tc.readOnly {
				if err := km.setValue(spaceAck, packCounter(1)); err != nil {
					t.Fatalf("set space ack: %s", err)
				}
				if err := km.setValue(inodesAck, packCounter(2)); err != nil {
					t.Fatalf("set inodes ack: %s", err)
				}
			}

			if err := km.CloseSession(); err != nil {
				t.Fatalf("close session: %s", err)
			}
			if tc.readOnly {
				return
			}
			for _, key := range [][]byte{spaceAck, inodesAck} {
				if v, err := km.get(key); err != nil || v != nil {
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
	if err := km.setValue(tomb, km.packInt64(time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())); err != nil {
		t.Fatalf("set tombstone: %s", err)
	}

	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}
	for _, key := range [][]byte{spaceAck, tomb} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("key %q after grace cleanup = %v, err %v, want deleted", key, v, err)
		}
	}
}

func TestStatsFlushNewSessionClearsTombstone(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 93
	tomb := km.statsAckTombstoneKey(km.sid)
	if err := km.setValue(tomb, km.packInt64(time.Now().Unix())); err != nil {
		t.Fatalf("set tombstone: %s", err)
	}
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
	if err := km.setValue(tomb, km.packInt64(time.Now().Unix())); err != nil {
		t.Fatalf("set tombstone: %s", err)
	}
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
	km.sid = 55
	if err := km.doNewSession([]byte("{}"), true); err != nil {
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
	tomb := km.statsAckTombstoneKey(km.sid)
	if err := km.setValue(tomb, km.packInt64(time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())); err != nil {
		t.Fatalf("age tombstone: %s", err)
	}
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

func TestStatsFlushCleanupAckBatch(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	for i := 0; i < 43; i++ {
		sid := uint64(100 + i)
		if err := km.setValue(km.statsAckKey(sid, usedSpace), packCounter(1)); err != nil {
			t.Fatalf("set ack %d: %s", sid, err)
		}
		if err := km.setValue(km.statsAckTombstoneKey(sid), km.packInt64(old)); err != nil {
			t.Fatalf("set tombstone %d: %s", sid, err)
		}
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}
	for i := 0; i < 43; i++ {
		sid := uint64(100 + i)
		if v, err := km.get(km.statsAckKey(sid, usedSpace)); err != nil || v != nil {
			t.Fatalf("ack %d after batch cleanup = %v, err %v", sid, v, err)
		}
		if v, err := km.get(km.statsAckTombstoneKey(sid)); err != nil || v != nil {
			t.Fatalf("tombstone %d after batch cleanup = %v, err %v", sid, v, err)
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
	if elapsed > 500*time.Millisecond {
		t.Fatalf("CloseSession took %s with shared shutdown budget 150ms, want < 500ms", elapsed)
	}
	if v := atomic.LoadInt64(&km.newSpace); v != 4096 {
		t.Fatalf("newSpace = %d after deadline, want 4096 preserved", v)
	}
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
}

func TestStatsFlushCloseSelfLeavesTombstoneForAckGC(t *testing.T) {
	oldBudget := statsFlushShutdownBudget
	statsFlushShutdownBudget = -time.Second
	t.Cleanup(func() { statsFlushShutdownBudget = oldBudget })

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

	if err := km.CloseSession(); err != nil {
		t.Fatalf("CloseSession = %v, want nil", err)
	}
	tomb := km.statsAckTombstoneKey(42)
	if v, err := km.get(tomb); err != nil || v == nil {
		t.Fatalf("self-close tombstone = %v, err %v, want present for ack GC", v, err)
	}
	if err := km.setValue(tomb, km.packInt64(time.Now().Add(-statsAckStaleGrace-time.Hour).Unix())); err != nil {
		t.Fatalf("age tombstone: %s", err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup stats ack: %s", err)
	}
	for _, key := range [][]byte{spaceAck, inodesAck, tomb} {
		if v, err := km.get(key); err != nil || v != nil {
			t.Fatalf("key %q after grace cleanup = %v, err %v, want deleted", key, v, err)
		}
	}
}

func testLocalStatsAckValue(token, ts int64) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[:8], uint64(token))
	binary.BigEndian.PutUint64(b[8:], uint64(ts))
	return b
}

func TestStatsFlushLocalAckReclaimedAfterGrace(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	km.sid = 0
	km.updateStats(4096, 0)
	km.doFlushStats()

	ack := km.statsAckKey(km.statsAckSid(), usedSpace)
	if v, err := km.get(ack); err != nil || v == nil {
		t.Fatalf("local ack key %q = %v, err %v, want present", ack, v, err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup fresh local ack: %s", err)
	}
	if v, err := km.get(ack); err != nil || v == nil {
		t.Fatalf("fresh local ack after cleanup = %v, err %v, want kept", v, err)
	}

	old := time.Now().Add(-statsAckStaleGrace - time.Hour).Unix()
	if err := km.setValue(ack, testLocalStatsAckValue(1, old)); err != nil {
		t.Fatalf("age local ack: %s", err)
	}
	if err := km.cleanupStatsAck(); err != nil {
		t.Fatalf("cleanup expired local ack: %s", err)
	}
	if v, err := km.get(ack); err != nil || v != nil {
		t.Fatalf("expired local ack after cleanup = %v, err %v, want deleted", v, err)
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

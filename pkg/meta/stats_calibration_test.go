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
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type failCalibrationClient struct {
	tkvClient
	fail     bool
	deadline time.Time
}

func (c *failCalibrationClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	return c.tkvClient.txn(ctx, func(tx *kvTxn) error {
		if err := fn(tx); err != nil {
			return err
		}
		for k := range tx.kvtxn.(*memTxn).buffer {
			if len(k) >= 3 && k[:3] == "XFD" && c.fail {
				c.deadline, _ = ctx.Deadline()
				return errors.New("XFD unavailable")
			}
		}
		return nil
	}, retry)
}

func expiredStatsToken(t *testing.T) int64 {
	t.Helper()
	old := statsNow
	defer func() { statsNow = old }()
	statsNow = func() time.Time { return time.Now().Add(-2*statsAckStaleGrace - 2*time.Hour) }
	return newStatsFlushToken()
}

func TestStatsFlushCalibrationWriteFailure(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	token := expiredStatsToken(t)
	m.updateStats(4096, 0)
	m.statsSpacePending, m.statsSpaceToken, m.statsSpaceMaybeCommitted = 4096, token, true
	client := &failCalibrationClient{tkvClient: m.client, fail: true}
	m.client = client
	if err := m.flushStatsUntil(time.Time{}); err == nil || errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("expected retryable XFD error, got %v", err)
	}
	if m.statsSpacePending != 4096 || m.statsSpaceToken != token || !m.statsSpaceMaybeCommitted || m.newSpace != 4096 {
		t.Fatal("failed XFD write discarded pending state")
	}
	deadline := time.Now().Add(30 * time.Millisecond)
	if err := m.flushStatsUntil(deadline); err == nil || errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("expected bounded XFD failure, got %v", err)
	}
	if client.deadline.IsZero() || client.deadline.After(deadline.Add(time.Millisecond)) {
		t.Fatalf("XFD write ignored shutdown deadline: %s > %s", client.deadline, deadline)
	}
	client.fail = false
	if err := m.flushStatsUntil(time.Now().Add(time.Second)); !errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("recovery returned %v", err)
	}
	if m.statsSpacePending != 0 || m.newSpace != 0 {
		t.Fatal("pending delta was not drained")
	}
	if got, err := m.getCounter(usedSpace); err != nil || got != 0 {
		t.Fatalf("replayed delta: %d, %v", got, err)
	}
	keys, err := m.scanKeys(Background(), []byte("XFD"))
	if err != nil || len(keys) != 1 || string(keys[0]) != string(m.statsCalibrationKey(m.statsAckSid(), usedSpace, token)) {
		t.Fatalf("unexpected XFD keys: %x, %v", keys, err)
	}
}

type cancelConflictClient struct {
	*commitConflictClient
	cancel func()
}

func (c *cancelConflictClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	err := c.commitConflictClient.txn(ctx, fn, retry)
	c.cancel()
	return err
}

func TestStatsFlushCanceledAfterConflict(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	mem := m.client.(*memKV)
	ctx := NewContext(0, 0, []uint32{0})
	defer ctx.Cancel()
	client := &cancelConflictClient{&commitConflictClient{mem: mem, tkvClient: mem}, ctx.Cancel}
	m.client = client
	m.updateStats(4096, 0)
	m.flushStatsCtx(ctx)
	if client.calls.Load() != 1 || m.statsSpaceMaybeCommitted {
		t.Fatal("canceled retry treated as ambiguous commit")
	}
	m.client = mem
	old := statsNow
	defer func() { statsNow = old }()
	statsNow = func() time.Time { return time.Now().Add(2*statsAckStaleGrace + 2*time.Hour) }
	m.doFlushStats()
	if got, err := m.getCounter(usedSpace); err != nil || got != 4096 {
		t.Fatalf("expected safe retry, got %d, %v", got, err)
	}
}

func TestStatsFlushMixedErrors(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	m.updateStats(4096, 1)
	m.statsInodesPending, m.statsInodesToken, m.statsInodesMaybeCommitted = 1, expiredStatsToken(t), true
	client := &failOnceStatsFlushClient{tkvClient: m.client}
	client.fail.Store(true)
	m.client = client
	if err := m.flushStatsUntil(time.Now().Add(time.Second)); !errors.Is(err, errStatsFlushUncertain) {
		t.Fatalf("inode uncertainty hidden by retryable space failure: %v", err)
	}
	if got, err := m.getCounter(usedSpace); err != nil || got != 4096 {
		t.Fatalf("space retry: %d, %v", got, err)
	}
}

func TestStatsFlushCalibrationPages(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	const total = 257
	if err := m.txn(Background(), func(tx *kvTxn) error {
		for i := int64(1); i <= total; i++ {
			tx.set(m.statsCalibrationKey(1, usedSpace, i), packStatsCalibration(1, i, 1))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	counter := &countingScanClient{tkvClient: m.client, memClient: m.client}
	m.client = counter
	if err := m.refreshStatsCalibrationPending(Background()); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.statsRecalibrationScanG); got <= 0 {
		t.Fatal("successful scan missing timestamp")
	}
	if got := testutil.ToFloat64(m.statsRecalibrationPendingG); got != total {
		t.Fatalf("gauge = %v, want %d", got, total)
	}
	if got := counter.visited.Load(); got != total || counter.requested.Load() != 3*statsAckCleanupFetch {
		t.Fatalf("visited %d requested %d, expected three bounded pages", got, counter.requested.Load())
	}
}

func TestStatsFlushCalibrationRepair(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	if st := m.Mknod(Background(), RootInode, "sample", TypeFile, 0644, 0, 0, "", new(Ino), new(Attr)); st != 0 {
		t.Fatal(st)
	}
	first := m.statsCalibrationKey(1, usedSpace, 1)
	later := m.statsCalibrationKey(1, totalInodes, 2)
	if err := m.setValue(first, packStatsCalibration(4096, 1, 1)); err != nil {
		t.Fatal(err)
	}
	var insertErr error
	opt := &CheckOpt{Repair: true, Recursive: true, SyncDirStat: true, Slices: map[Ino][]Slice{}, ShowProgress: func(int) {
		insertErr = m.setValue(later, packStatsCalibration(1, 2, 2))
	}}
	if err := m.Check(Background(), "/", opt); err != nil {
		t.Fatal(err)
	}
	if insertErr != nil {
		t.Fatal(insertErr)
	}
	restarted := &kvMeta{baseMeta: newBaseMeta("memkv", DefaultConf()), client: m.client}
	restarted.en = restarted
	if err := restarted.refreshStatsCalibrationPending(Background()); err != nil {
		t.Fatal(err)
	}
	if v, err := restarted.get(first); err != nil || len(v) != 0 {
		t.Fatalf("verified record remains: %x %v", v, err)
	}
	if v, err := restarted.get(later); err != nil || len(v) == 0 {
		t.Fatalf("new record missing: %v", err)
	}
	if got := testutil.ToFloat64(restarted.statsRecalibrationPendingG); got != 1 {
		t.Fatalf("restarted gauge = %v", got)
	}
}

func TestStatsFlushCalibrationRepairPreservesChangedRecords(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	if st := m.Mknod(Background(), RootInode, "sample", TypeFile, 0644, 0, 0, "", new(Ino), new(Attr)); st != 0 {
		t.Fatal(st)
	}
	key := m.statsCalibrationKey(2, usedSpace, 1)
	if err := m.setValue(key, packStatsCalibration(4096, 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := m.setValue([]byte("XFDunknown"), packStatsCalibration(1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	var updateErr error
	opt := &CheckOpt{Repair: true, Recursive: true, SyncDirStat: true, Slices: map[Ino][]Slice{}, ShowProgress: func(int) {
		updateErr = m.setValue(key, packStatsCalibration(8192, 1, 2))
	}}
	if err := m.Check(Background(), "/", opt); err != nil {
		t.Fatal(err)
	}
	if updateErr != nil {
		t.Fatal(updateErr)
	}
	if got := testutil.ToFloat64(m.statsRecalibrationPendingG); got != 2 {
		t.Fatalf("changed or unknown record removed, gauge=%v", got)
	}
}

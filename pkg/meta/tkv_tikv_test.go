//go:build !notikv
// +build !notikv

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
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

func TestIsCounterTxn(t *testing.T) {
	plain := Background()
	if isCounterTxn(plain) {
		t.Fatal("plain context must not be treated as counter txn")
	}
	for _, name := range []string{
		"incrStatsCounter:usedSpace",
		"incrStatsCounter:totalInodes",
	} {
		ctx := plain.WithValue(txMethodKey{}, name)
		if !isCounterTxn(ctx) {
			t.Fatalf("%s must be treated as counter txn", name)
		}
	}
	for _, name := range []string{
		"incrCounter:usedSpace",
		"incrCounter:totalInodes",
		"incrCounter:nextSession",
		"incrCounter:nextInode",
		"doUpdateDirStat",
		"setIfSmall:lastCleanupSessions",
		"incrCounter",
	} {
		ctx := plain.WithValue(txMethodKey{}, name)
		if isCounterTxn(ctx) {
			t.Fatalf("%s must not be treated as counter txn", name)
		}
	}
}

func TestTikvBeginUsesCallerContext(t *testing.T) {
	oldNew, oldTS, oldBegin := tikvNewBackoffer, tikvGetTimestamp, tikvBeginTxn
	t.Cleanup(func() {
		tikvNewBackoffer, tikvGetTimestamp, tikvBeginTxn = oldNew, oldTS, oldBegin
	})
	ctx := NewContext(0, 0, []uint32{0})
	ctx.Cancel()
	var gotCtx context.Context
	var gotOpts transaction.TxnOptions
	tikvNewBackoffer = func(c context.Context, maxSleep int) *tikv.Backoffer {
		gotCtx = c
		return tikv.NewBackoffer(c, maxSleep)
	}
	tikvGetTimestamp = func(*tikv.KVStore, *tikv.Backoffer, string) (uint64, error) { return 42, nil }
	tikvBeginTxn = func(_ *tikv.KVStore, opts ...tikv.TxnOption) (*tikv.KVTxn, error) {
		for _, opt := range opts {
			opt(&gotOpts)
		}
		return &tikv.KVTxn{}, nil
	}
	if _, err := (&tikvClient{}).begin(ctx); err != nil {
		t.Fatalf("begin: %s", err)
	}
	if gotCtx != ctx {
		t.Fatalf("backoffer context = %v, want caller context", gotCtx)
	}
	if gotOpts.StartTS == nil || *gotOpts.StartTS != 42 {
		t.Fatalf("begin StartTS option = %v, want 42", gotOpts.StartTS)
	}

	// A transaction with an explicit start TS must not do a TSO lookup.
	called := false
	tikvGetTimestamp = func(*tikv.KVStore, *tikv.Backoffer, string) (uint64, error) {
		called = true
		return 0, nil
	}
	sessionCtx := Background().WithValue(txSessionKey{}, uint64(7))
	if _, err := (&tikvClient{}).begin(sessionCtx); err != nil {
		t.Fatalf("begin with session ts: %s", err)
	}
	if called {
		t.Fatal("begin fetched TSO despite explicit session start TS")
	}
}

func TestTikvTxnGetUsesTxContext(t *testing.T) {
	oldGet, oldBatch := tikvTxnGet, tikvTxnBatchGet
	t.Cleanup(func() { tikvTxnGet, tikvTxnBatchGet = oldGet, oldBatch })
	ctx := NewContext(0, 0, []uint32{0})
	ctx.Cancel()
	var gotCtx context.Context
	tikvTxnGet = func(_ *tikv.KVTxn, c context.Context, _ []byte) ([]byte, error) {
		gotCtx = c
		return nil, nil
	}
	tikvTxnBatchGet = func(_ *tikv.KVTxn, c context.Context, keys [][]byte) (map[string][]byte, error) {
		gotCtx = c
		return map[string][]byte{}, nil
	}
	tx := &tikvTxn{ctx: ctx}
	tx.get([]byte("k"))
	if gotCtx != ctx {
		t.Fatalf("get context = %v, want tx.ctx", gotCtx)
	}
	gotCtx = nil
	tx.gets([]byte("k"))
	if gotCtx != ctx {
		t.Fatalf("gets context = %v, want tx.ctx", gotCtx)
	}
}

type fakeCommitTx struct {
	onePC, async bool
}

func (f *fakeCommitTx) SetEnable1PC(v bool)         { f.onePC = v }
func (f *fakeCommitTx) SetEnableAsyncCommit(v bool) { f.async = v }

func TestConfigureTxnCommit(t *testing.T) {
	tx := &fakeCommitTx{}
	statsCtx := Background().WithValue(txMethodKey{}, "incrStatsCounter:usedSpace")
	configureTxnCommit(tx, statsCtx)
	if tx.onePC || tx.async {
		t.Fatalf("stats counter txn enables 1PC=%v async=%v, want plain 2PC", tx.onePC, tx.async)
	}
	normalCtx := Background().WithValue(txMethodKey{}, "incrCounter:nextInode")
	configureTxnCommit(tx, normalCtx)
	if !tx.onePC || !tx.async {
		t.Fatalf("regular txn enables 1PC=%v async=%v, want both enabled", tx.onePC, tx.async)
	}
	pre := &fakeCommitTx{onePC: true, async: true}
	configureTxnCommit(pre, statsCtx)
	if pre.onePC || pre.async {
		t.Fatalf("stats counter txn left preconfigured 1PC=%v async=%v, want both disabled", pre.onePC, pre.async)
	}
}

func readTxnBool(tx *tikv.KVTxn, name string) bool {
	f := reflect.ValueOf(tx).Elem().FieldByName(name)
	return *(*bool)(unsafe.Pointer(f.UnsafeAddr()))
}

func TestTikvClientTxnUsesCallerContextAndCommitMode(t *testing.T) {
	oldNew, oldTS, oldBegin := tikvNewBackoffer, tikvGetTimestamp, tikvBeginTxn
	oldRO, oldCommit := tikvTxnIsReadOnly, tikvCommitTxn
	oldGet, oldBatch := tikvTxnGet, tikvTxnBatchGet
	t.Cleanup(func() {
		tikvNewBackoffer, tikvGetTimestamp, tikvBeginTxn = oldNew, oldTS, oldBegin
		tikvTxnIsReadOnly, tikvCommitTxn = oldRO, oldCommit
		tikvTxnGet, tikvTxnBatchGet = oldGet, oldBatch
	})
	var beginCtx, commitCtx, getCtx, batchCtx context.Context
	var lastOpts transaction.TxnOptions
	var lastTx *tikv.KVTxn
	beginCalls := 0
	tsCalls := 0
	tikvNewBackoffer = func(c context.Context, maxSleep int) *tikv.Backoffer {
		beginCtx = c
		return tikv.NewBackoffer(c, maxSleep)
	}
	tikvGetTimestamp = func(*tikv.KVStore, *tikv.Backoffer, string) (uint64, error) {
		tsCalls++
		return 42, nil
	}
	tikvBeginTxn = func(_ *tikv.KVStore, opts ...tikv.TxnOption) (*tikv.KVTxn, error) {
		beginCalls++
		lastOpts = transaction.TxnOptions{}
		for _, opt := range opts {
			opt(&lastOpts)
		}
		lastTx = &tikv.KVTxn{}
		return lastTx, nil
	}
	tikvTxnIsReadOnly = func(*tikv.KVTxn) bool { return false }
	tikvCommitTxn = func(_ *tikv.KVTxn, ctx context.Context) error {
		commitCtx = ctx
		return nil
	}
	tikvTxnGet = func(_ *tikv.KVTxn, ctx context.Context, _ []byte) ([]byte, error) {
		getCtx = ctx
		return []byte("v"), nil
	}
	tikvTxnBatchGet = func(_ *tikv.KVTxn, ctx context.Context, keys [][]byte) (map[string][]byte, error) {
		batchCtx = ctx
		return map[string][]byte{}, nil
	}
	body := func(tx *kvTxn) error {
		tx.get([]byte("k"))
		tx.gets([]byte("k"))
		return nil
	}

	statsCtx := Background().WithValue(txMethodKey{}, "incrStatsCounter:usedSpace")
	if err := (&tikvClient{}).txn(statsCtx, body, 0); err != nil {
		t.Fatalf("txn: %s", err)
	}
	if beginCalls != 1 || beginCtx != statsCtx || commitCtx != statsCtx || getCtx != statsCtx || batchCtx != statsCtx {
		t.Fatalf("stats txn ctx mismatch beginCalls=%d begin=%v commit=%v get=%v batchGet=%v",
			beginCalls, beginCtx, commitCtx, getCtx, batchCtx)
	}
	if lastOpts.StartTS == nil || *lastOpts.StartTS != 42 {
		t.Fatalf("stats txn StartTS = %v, want 42 from begin(ctx)", lastOpts.StartTS)
	}
	if readTxnBool(lastTx, "enable1PC") || readTxnBool(lastTx, "enableAsyncCommit") {
		t.Fatal("stats counter txn must use plain 2PC")
	}

	getCtx, batchCtx = nil, nil
	normalCtx := Background().WithValue(txMethodKey{}, "incrCounter:nextInode")
	if err := (&tikvClient{}).txn(normalCtx, body, 0); err != nil {
		t.Fatalf("txn: %s", err)
	}
	if beginCalls != 2 || beginCtx != normalCtx || commitCtx != normalCtx || getCtx != normalCtx || batchCtx != normalCtx {
		t.Fatalf("normal txn ctx mismatch beginCalls=%d begin=%v commit=%v get=%v batchGet=%v",
			beginCalls, beginCtx, commitCtx, getCtx, batchCtx)
	}
	if !readTxnBool(lastTx, "enable1PC") || !readTxnBool(lastTx, "enableAsyncCommit") {
		t.Fatal("normal txn must keep 1PC and async commit enabled")
	}

	// A session start TS is passed through to Begin without a TSO lookup.
	getCtx, batchCtx = nil, nil
	tsCalls = 0
	sessionCtx := Background().WithValue(txSessionKey{}, uint64(7))
	if err := (&tikvClient{}).txn(sessionCtx, body, 0); err != nil {
		t.Fatalf("session txn: %s", err)
	}
	if tsCalls != 0 {
		t.Fatalf("session txn fetched TSO %d times, want 0", tsCalls)
	}
	if lastOpts.StartTS == nil || *lastOpts.StartTS != 7 {
		t.Fatalf("session txn StartTS = %v, want 7", lastOpts.StartTS)
	}
	if getCtx != sessionCtx || batchCtx != sessionCtx {
		t.Fatalf("session txn get=%v batchGet=%v, want caller ctx", getCtx, batchCtx)
	}
}

type fakeKvIter struct {
	keys [][]byte
	i    int
}

func (it *fakeKvIter) Valid() bool   { return it.i < len(it.keys) }
func (it *fakeKvIter) Key() []byte   { return it.keys[it.i] }
func (it *fakeKvIter) Value() []byte { return []byte("v") }
func (it *fakeKvIter) Next() error   { it.i++; return nil }
func (it *fakeKvIter) Close()        {}

func TestTikvScanLimitedBehavior(t *testing.T) {
	oldIter := tikvIterWithBatch
	t.Cleanup(func() { tikvIterWithBatch = oldIter })
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	var gotBatch int
	var it *fakeKvIter
	tikvIterWithBatch = func(_ *tikvTxn, begin, end []byte, keysOnly bool, batch int) kvIterator {
		gotBatch = batch
		it = &fakeKvIter{keys: keys}
		return it
	}
	tx := &tikvTxn{}
	calls := 0
	visited := tx.scanLimited([]byte("a"), []byte("z"), false, 2, func(k, v []byte) bool {
		calls++
		return true
	})
	if visited != 2 || calls != 2 {
		t.Fatalf("scanLimited(limit=2) visited=%d calls=%d, want 2/2", visited, calls)
	}
	if gotBatch != 2 {
		t.Fatalf("scanLimited(limit=2) batch = %d, want 2", gotBatch)
	}

	calls = 0
	visited = tx.scanLimited([]byte("a"), []byte("z"), false, 0, func(k, v []byte) bool {
		calls++
		return true
	})
	if visited != 3 || calls != 3 || gotBatch != tikvDefaultScanBatch {
		t.Fatalf("scanLimited(limit=0) visited=%d calls=%d batch=%d, want 3/3/%d",
			visited, calls, gotBatch, tikvDefaultScanBatch)
	}

	calls = 0
	visited = tx.scanLimited([]byte("a"), []byte("z"), false, 1, func(k, v []byte) bool {
		calls++
		return true
	})
	if visited != 1 || calls != 1 || gotBatch != 2 {
		t.Fatalf("scanLimited(limit=1) visited=%d calls=%d batch=%d, want 1/1/2",
			visited, calls, gotBatch)
	}
}

func TestTikvScanBatchSize(t *testing.T) {
	if got := tikvScanBatchSize(16); got != 16 {
		t.Fatalf("tikvScanBatchSize(16) = %d, want 16", got)
	}
	if got := tikvScanBatchSize(0); got != tikvDefaultScanBatch {
		t.Fatalf("tikvScanBatchSize(0) = %d, want %d", got, tikvDefaultScanBatch)
	}
	if got := tikvScanBatchSize(1); got != 2 {
		t.Fatalf("tikvScanBatchSize(1) = %d, want 2 (client-go minimum)", got)
	}
	if got := tikvScanBatchSize(1 << 20); got != tikvDefaultScanBatch {
		t.Fatalf("tikvScanBatchSize(1<<20) = %d, want %d", got, tikvDefaultScanBatch)
	}
}

type captureMethodClient struct {
	tkvClient
	memClient tkvClient
	method    string
}

func (c *captureMethodClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	if m, ok := ctx.Value(txMethodKey{}).(string); ok {
		c.method = m
	}
	return c.memClient.txn(ctx, f, retry)
}

func TestStatsCounterTxnMethodTagged(t *testing.T) {
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	capture := &captureMethodClient{tkvClient: km.client, memClient: km.client}
	km.client = capture
	token := int64(42)
	if _, err := km.incrStatsCounter(Background(), usedSpace, 1, &token, nil); err != nil {
		t.Fatalf("incrStatsCounter: %s", err)
	}
	if !strings.HasPrefix(capture.method, "incrStatsCounter:") {
		t.Fatalf("incrStatsCounter method = %q, want incrStatsCounter: prefix", capture.method)
	}
	tagged := Background().WithValue(txMethodKey{}, capture.method)
	if !isCounterTxn(tagged) {
		t.Fatalf("incrStatsCounter method %q is not recognized by isCounterTxn", capture.method)
	}
}

type limitErrIter struct {
	keys      [][]byte
	i         int
	nextCalls int
}

func (it *limitErrIter) Valid() bool   { return it.i < len(it.keys) }
func (it *limitErrIter) Key() []byte   { return it.keys[it.i] }
func (it *limitErrIter) Value() []byte { return []byte("v") }
func (it *limitErrIter) Close()        {}

func (it *limitErrIter) Next() error {
	it.nextCalls++
	if it.nextCalls >= len(it.keys) {
		return errors.New("injected Next error past limit")
	}
	it.i++
	return nil
}

func TestTikvScanLimitedDoesNotPrefetchPastLimit(t *testing.T) {
	oldIter := tikvIterWithBatch
	t.Cleanup(func() { tikvIterWithBatch = oldIter })
	tikvIterWithBatch = func(_ *tikvTxn, begin, end []byte, keysOnly bool, batch int) kvIterator {
		return &limitErrIter{keys: [][]byte{[]byte("a"), []byte("b")}}
	}
	tx := &tikvTxn{}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("scanLimited called Next past the limit: %v", r)
		}
	}()
	if n := tx.scanLimited([]byte("a"), []byte("z"), false, 2, func(k, v []byte) bool { return true }); n != 2 {
		t.Fatalf("visited = %d, want 2", n)
	}
}

type scanRangeFakeClient struct {
	tkvClient
	done chan struct{}
	once sync.Once
}

func (c *scanRangeFakeClient) txn(ctx context.Context, f func(*kvTxn) error, retry int) error {
	defer c.once.Do(func() { close(c.done) })
	return f(&kvTxn{&tikvTxn{ctx: ctx}, retry})
}

type blockingNextIter struct {
	release chan struct{}
	i       int
}

func (it *blockingNextIter) Valid() bool   { return it.i < 2 }
func (it *blockingNextIter) Key() []byte   { return []byte{byte('a' + it.i)} }
func (it *blockingNextIter) Value() []byte { return []byte("v") }
func (it *blockingNextIter) Close()        {}
func (it *blockingNextIter) Next() error {
	<-it.release
	it.i++
	return nil
}

func TestTikvScanRangeBoundedByTimeout(t *testing.T) {
	oldIter := tikvIterWithBatch
	oldTimeout := statsFlushTimeout
	statsFlushTimeout = 50 * time.Millisecond
	t.Cleanup(func() {
		tikvIterWithBatch = oldIter
		statsFlushTimeout = oldTimeout
	})
	release := make(chan struct{})
	tikvIterWithBatch = func(_ *tikvTxn, begin, end []byte, keysOnly bool, batch int) kvIterator {
		return &blockingNextIter{release: release}
	}
	conf := DefaultConf()
	_, km := newStatsFlushTestMeta(t, conf)
	client := &scanRangeFakeClient{tkvClient: km.client, done: make(chan struct{})}
	km.client = client
	done := make(chan error, 1)
	go func() {
		_, _, _, err := km.scanRange(Background(), []byte("XFE"), []byte("XFF"), nil, 10, true, nil)
		done <- err
	}()
	select {
	case err := <-done:
		close(release)
		<-client.done
		if err == nil {
			t.Fatal("scanRange = nil, want timeout error")
		}
	case <-time.After(300 * time.Millisecond):
		close(release)
		<-client.done
		<-done
		t.Fatal("scanRange blocked past statsFlushTimeout")
	}
}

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
	"reflect"
	"strings"
	"testing"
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
}

func readTxnBool(tx *tikv.KVTxn, name string) bool {
	f := reflect.ValueOf(tx).Elem().FieldByName(name)
	return *(*bool)(unsafe.Pointer(f.UnsafeAddr()))
}

func TestTikvClientTxnUsesCallerContextAndCommitMode(t *testing.T) {
	oldNew, oldTS, oldBegin := tikvNewBackoffer, tikvGetTimestamp, tikvBeginTxn
	oldRO, oldCommit := tikvTxnIsReadOnly, tikvCommitTxn
	t.Cleanup(func() {
		tikvNewBackoffer, tikvGetTimestamp, tikvBeginTxn = oldNew, oldTS, oldBegin
		tikvTxnIsReadOnly, tikvCommitTxn = oldRO, oldCommit
	})
	var beginCtx, commitCtx context.Context
	var lastOpts transaction.TxnOptions
	var lastTx *tikv.KVTxn
	beginCalls := 0
	tikvNewBackoffer = func(c context.Context, maxSleep int) *tikv.Backoffer {
		beginCtx = c
		return tikv.NewBackoffer(c, maxSleep)
	}
	tikvGetTimestamp = func(*tikv.KVStore, *tikv.Backoffer, string) (uint64, error) { return 42, nil }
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

	statsCtx := Background().WithValue(txMethodKey{}, "incrStatsCounter:usedSpace")
	if err := (&tikvClient{}).txn(statsCtx, func(*kvTxn) error { return nil }, 0); err != nil {
		t.Fatalf("txn: %s", err)
	}
	if beginCalls != 1 || beginCtx != statsCtx || commitCtx != statsCtx {
		t.Fatalf("stats txn beginCalls=%d beginCtx=%v commitCtx=%v, want caller ctx", beginCalls, beginCtx, commitCtx)
	}
	if lastOpts.StartTS == nil || *lastOpts.StartTS != 42 {
		t.Fatalf("stats txn StartTS = %v, want 42 from begin(ctx)", lastOpts.StartTS)
	}
	if readTxnBool(lastTx, "enable1PC") || readTxnBool(lastTx, "enableAsyncCommit") {
		t.Fatal("stats counter txn must use plain 2PC")
	}

	normalCtx := Background().WithValue(txMethodKey{}, "incrCounter:nextInode")
	if err := (&tikvClient{}).txn(normalCtx, func(*kvTxn) error { return nil }, 0); err != nil {
		t.Fatalf("txn: %s", err)
	}
	if beginCalls != 2 || beginCtx != normalCtx || commitCtx != normalCtx {
		t.Fatalf("normal txn beginCalls=%d beginCtx=%v commitCtx=%v, want caller ctx", beginCalls, beginCtx, commitCtx)
	}
	if !readTxnBool(lastTx, "enable1PC") || !readTxnBool(lastTx, "enableAsyncCommit") {
		t.Fatal("normal txn must keep 1PC and async commit enabled")
	}
}

func TestTikvScanBatchSize(t *testing.T) {
	if got := tikvScanBatchSize(16); got != 16 {
		t.Fatalf("tikvScanBatchSize(16) = %d, want 16", got)
	}
	if got := tikvScanBatchSize(0); got != tikvDefaultScanBatch {
		t.Fatalf("tikvScanBatchSize(0) = %d, want %d", got, tikvDefaultScanBatch)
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
	if _, err := km.incrStatsCounter(Background(), usedSpace, 1, 42); err != nil {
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

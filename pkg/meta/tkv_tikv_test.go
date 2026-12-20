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
	"strings"
	"testing"

	"github.com/tikv/client-go/v2/tikv"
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
	tikvNewBackoffer = func(c context.Context, maxSleep int) *tikv.Backoffer {
		gotCtx = c
		return tikv.NewBackoffer(c, maxSleep)
	}
	tikvGetTimestamp = func(*tikv.KVStore, *tikv.Backoffer, string) (uint64, error) { return 42, nil }
	tikvBeginTxn = func(*tikv.KVStore, ...tikv.TxnOption) (*tikv.KVTxn, error) { return &tikv.KVTxn{}, nil }
	if _, err := (&tikvClient{}).begin(ctx); err != nil {
		t.Fatalf("begin: %s", err)
	}
	if gotCtx != ctx {
		t.Fatalf("backoffer context = %v, want caller context", gotCtx)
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

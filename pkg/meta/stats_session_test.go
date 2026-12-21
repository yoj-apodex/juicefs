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
	"syscall"
	"testing"
	"time"
)

func TestStatsFlushOverlappingSessionRetry(t *testing.T) {
	_, a := newStatsFlushTestMeta(t, DefaultConf())
	a.sid = 42
	if err := a.doNewSession([]byte("{}"), false); err != nil {
		t.Fatal(err)
	}
	mem := a.client
	a.client = &uncertainClient{tkvClient: mem, memClient: mem}
	a.updateStats(4096, 0)
	a.doFlushStats()
	if !a.statsSpaceMaybeCommitted {
		t.Fatal("missing ambiguity")
	}
	b := &kvMeta{baseMeta: newBaseMeta("memkv", DefaultConf()), client: mem}
	b.en = b
	b.sid = 42
	if _, err := b.Load(false); err != nil {
		t.Fatal(err)
	}
	if err := b.doNewSession([]byte("{\"ProcessID\":42}"), true); err != nil {
		t.Fatal(err)
	}
	b.updateStats(8192, 0)
	b.doFlushStats()
	if b.statsAckSid() == a.statsAckSid() {
		t.Fatal("replacement reused predecessor ACK namespace")
	}
	if err := b.CloseSession(); err != nil {
		t.Fatal(err)
	}
	a.doFlushStats()
	if n, err := a.getCounter(usedSpace); err != nil || n != 12288 {
		t.Fatalf("got %d, want 12288, err=%v", n, err)
	}
}

type staleCleanupGate struct {
	tkvClient
	started, release chan struct{}
}

func (g *staleCleanupGate) txn(ctx context.Context, f func(*kvTxn) error, i int) error {
	blocked := false
	err := g.tkvClient.txn(ctx, func(tx *kvTxn) error {
		err := f(tx)
		for k := range tx.kvtxn.(*memTxn).buffer {
			if len(k) == 18 && k[:2] == "SS" {
				blocked = true
			}
		}
		return err
	}, i)
	if blocked && err == nil {
		close(g.started)
		<-g.release
	}
	return err
}

func TestStatsFlushCloseWaitsForStaleCleanup(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	const ino Ino = 12345
	const sid uint64 = 888
	if err := m.txn(Background(), func(tx *kvTxn) error {
		tx.set(m.sessionKey(sid), m.packInt64(time.Now().Unix()-300))
		tx.set(m.sessionInfoKey(sid), []byte("{}"))
		tx.set(m.inodeKey(ino), m.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 8192, Nlink: 1}))
		tx.set(m.sustainedKey(sid, ino), []byte{1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	g := &staleCleanupGate{m.client, make(chan struct{}), make(chan struct{})}
	m.client = g
	if err := m.NewSession(true); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { m.CleanStaleSessions(m.getSessCtx()); close(done) }()
	select {
	case <-g.started:
	case <-time.After(time.Second):
		t.Fatal("missing deletion")
	}
	time.AfterFunc(150*time.Millisecond, func() { close(g.release) })
	start := time.Now()
	err := m.CloseSession()
	elapsed := time.Since(start)
	<-done
	n, _ := m.getCounter(usedSpace)
	in, _ := m.getCounter(totalInodes)
	if err != nil || n != -8192 || in != -1 {
		t.Fatalf("Close %s err=%v db=%d/%d pending=%d/%d", elapsed, err, n, in, m.newSpace, m.newInodes)
	}
}

type attrReadErrorClient struct {
	tkvClient
	key string
}

func (c *attrReadErrorClient) simpleTxn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	return c.tkvClient.simpleTxn(ctx, func(tx *kvTxn) error {
		err := fn(tx)
		if _, ok := tx.kvtxn.(*memTxn).observed[c.key]; ok {
			return syscall.EIO
		}
		return err
	}, retry)
}

func TestStatsFlushCalibrationRepairReadError(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	const ino = Ino(889)
	first := m.statsCalibrationKey(1, usedSpace, 1)
	if err := m.txn(Background(), func(tx *kvTxn) error {
		tx.set(first, packStatsCalibration(8192, 1, 1))
		tx.set(m.sustainedKey(888, ino), []byte{1})
		tx.set(m.inodeKey(ino), m.marshal(&Attr{Typ: TypeFile, Length: 8192}))
		tx.set(m.counterKey(usedSpace), packCounter(8192))
		tx.set(m.counterKey(totalInodes), packCounter(1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mem := m.client
	m.client = &attrReadErrorClient{m.client, string(m.inodeKey(ino))}
	opt := &CheckOpt{Repair: true, Recursive: true, SyncDirStat: true, Slices: map[Ino][]Slice{}, ShowProgress: func(int) {}}
	checkFailure := func() {
		t.Helper()
		if err := m.Check(Background(), "/", opt); err == nil {
			t.Fatal("incomplete recount succeeded")
		}
		if v, err := m.get(first); err != nil || len(v) == 0 {
			t.Fatalf("missing calibration: %v", err)
		}
		for name, want := range map[string]int64{usedSpace: 8192, totalInodes: 1} {
			if n, err := m.getCounter(name); err != nil || n != want {
				t.Fatalf("%s=%d err=%v, want %d", name, n, err, want)
			}
		}
	}
	checkFailure()
	m.client = mem
	bad := []byte("SSinvalid")
	if err := m.setValue(bad, []byte{1}); err != nil {
		t.Fatal(err)
	}
	checkFailure()
	if err := m.deleteKeys(bad); err != nil {
		t.Fatal(err)
	}
	if err := m.setValue(m.inodeKey(ino), []byte{1}); err != nil {
		t.Fatal(err)
	}
	checkFailure()
	if err := m.setValue(m.inodeKey(ino), m.marshal(&Attr{Typ: TypeFile, Length: 8192})); err != nil {
		t.Fatal(err)
	}
	if err := m.Check(Background(), "/", opt); err != nil {
		t.Fatal(err)
	}
	if v, err := m.get(first); err != nil || len(v) != 0 {
		t.Fatalf("calibration remains after retry: %x err=%v", v, err)
	}

}

func TestStatsFlushCloseRetainsAckAfterUncertainRound(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	m.sid = 88
	if err := m.doNewSession([]byte("{}"), false); err != nil {
		t.Fatal(err)
	}
	m.updateStats(4096, 1)
	m.statsInodesPending = 1
	m.statsInodesToken = expiredStatsToken(t)
	m.statsInodesMaybeCommitted = true
	if err := m.CloseSession(); err != nil {
		t.Fatal(err)
	}
	if keys, err := m.scanKeys(Background(), []byte("XFD")); err != nil || len(keys) != 1 {
		t.Fatalf("XFD=%v err=%v", keys, err)
	}
	if ack, err := m.get(m.statsAckKey(m.sid, usedSpace)); err != nil || len(ack) == 0 {
		t.Fatalf("lost ack after uncertain flush: %v err=%v", ack, err)
	}
}

func TestStatsFlushCalibrationPartialRepairPreservesCounters(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	if err := m.setValue(m.counterKey(usedSpace), packCounter(8192)); err != nil {
		t.Fatal(err)
	}
	if err := m.Check(Background(), "/", &CheckOpt{Repair: true, SyncDirStat: true}); err != nil {
		t.Fatal(err)
	}
	if n, err := m.getCounter(usedSpace); err != nil || n != 8192 {
		t.Fatalf("nonrecursive repair changed usage: %d err=%v", n, err)
	}
}

func TestStatsFlushCalibrationDanglingEntry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		parent Ino
		typ    uint8
	}{
		{"file", RootInode, TypeFile},
		{"directory", RootInode, TypeDirectory},
		{"trash file", TrashInode, TypeFile},
		{"trash directory", TrashInode, TypeDirectory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, m := newStatsFlushTestMeta(t, DefaultConf())
			if tc.parent == TrashInode {
				if err := m.Init(&Format{Name: "test", DirStats: true, TrashDays: 1}, true); err != nil {
					t.Fatal(err)
				}
			}
			const ino Ino = 889
			first := m.statsCalibrationKey(1, usedSpace, 1)
			entry := m.entryKey(tc.parent, "dangling")
			if err := m.txn(Background(), func(tx *kvTxn) error {
				tx.set(first, packStatsCalibration(8192, 1, 1))
				tx.set(entry, m.packEntry(tc.typ, ino))
				tx.set(m.counterKey(usedSpace), packCounter(8192))
				tx.set(m.counterKey(totalInodes), packCounter(1))
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// An ordinary readdirplus can still race unlink.
			var entries []*Entry
			if st := m.doReaddir(Background(), tc.parent, 1, &entries, -1); st != 0 || len(entries) != 1 || entries[0].Attr.Full {
				t.Fatalf("ordinary readdir: %v %v", entries, st)
			}
			opt := &CheckOpt{Repair: true, Recursive: true, SyncDirStat: true, Slices: map[Ino][]Slice{}}
			checkFailure := func() {
				t.Helper()
				if err := m.Check(Background(), "/", opt); err == nil {
					t.Fatal("incomplete recount succeeded")
				}
				if v, err := m.get(first); err != nil || len(v) == 0 {
					t.Fatalf("missing calibration: %v", err)
				}
				for name, want := range map[string]int64{usedSpace: 8192, totalInodes: 1} {
					if n, err := m.getCounter(name); err != nil || n != want {
						t.Fatalf("%s=%d err=%v, want %d", name, n, err, want)
					}
				}
			}
			checkFailure()
			set := func(key, val []byte) {
				t.Helper()
				if err := m.setValue(key, val); err != nil {
					t.Fatal(err)
				}
			}
			set(m.inodeKey(ino), []byte{1})
			checkFailure()
			set(m.inodeKey(ino), m.marshal(&Attr{Typ: tc.typ, Length: 8192, Nlink: 2, Parent: tc.parent}))
			set(entry, []byte{1})
			checkFailure()
			set(entry, m.packEntry(TypeSymlink, ino))
			checkFailure()
			set(entry, m.packEntry(tc.typ, ino))
			root := m.inodeKey(tc.parent)
			saved, err := m.get(root)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.deleteKeys(root); err != nil {
				t.Fatal(err)
			}
			checkFailure()
			set(root, saved)
			if tc.parent == RootInode && tc.typ == TypeFile {
				stat := m.dirStatKey(RootInode)
				set(stat, []byte{1})
				checkFailure()
				if err := m.deleteKeys(stat); err != nil {
					t.Fatal(err)
				}
				key := m.chunkKey(ino, 0)
				set(key, []byte{1})
				checkFailure()
				checkFailure() // Retrying with the same CheckOpt must read the bad slice again.
				if err := m.deleteKeys(key); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.Check(Background(), "/", opt); err != nil {
				t.Fatal(err)
			}
			if v, err := m.get(first); err != nil || len(v) != 0 {
				t.Fatalf("calibration remains after retry: %x err=%v", v, err)
			}
			want := int64(8192)
			if tc.typ == TypeDirectory {
				want = 4096
			}
			if n, err := m.getCounter(usedSpace); err != nil || n != want {
				t.Fatalf("retry: usedSpace=%d err=%v, want %d", n, err, want)
			}
		})
	}
}

func TestStatsFlushCalibrationTrashTransition(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		enabled, unlink, disable, link bool
	}{
		{name: "never enabled", link: true},
		{name: "empty disabled", enabled: true, disable: true},
		{name: "enabled", enabled: true, unlink: true},
		{name: "disabled", enabled: true, unlink: true, disable: true},
		{name: "shared hard link", enabled: true, unlink: true, link: true},
		{name: "shared hard link after disable", enabled: true, unlink: true, disable: true, link: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, m := newStatsFlushTestMeta(t, DefaultConf())
			ctx := Background()
			initTrash := func(days int) {
				t.Helper()
				if err := m.Init(&Format{Name: "test", DirStats: true, TrashDays: days}, true); err != nil {
					t.Fatal(err)
				}
			}
			if tc.enabled {
				initTrash(1)
			}
			var ino, dir Ino
			a := &Attr{}
			check := func(st syscall.Errno) {
				t.Helper()
				if st != 0 {
					t.Fatal(st)
				}
			}
			check(m.Mkdir(ctx, RootInode, "d", 0755, 022, 0, &dir, a))
			check(m.Create(ctx, dir, "f", 0644, 022, 0, &ino, a))
			check(m.Close(ctx, ino))
			check(m.Truncate(ctx, ino, 0, 8192, a, false))
			if tc.link {
				check(m.Link(ctx, ino, RootInode, "also", a))
			}
			if tc.unlink {
				check(m.Unlink(ctx, dir, "f"))
			}
			m.FlushSession()
			if tc.disable {
				initTrash(0)
			}
			key := m.statsCalibrationKey(1, usedSpace, 1)
			if err := m.setValue(key, packStatsCalibration(8192, 1, 1)); err != nil {
				t.Fatal(err)
			}
			space, count := int64(12288), int64(2)
			if tc.unlink {
				space, count = 16384, 3
			} // includes the hourly trash directory
			verify := func() {
				t.Helper()
				for name, want := range map[string]int64{usedSpace: space, totalInodes: count} {
					if n, err := m.getCounter(name); err != nil || n != want {
						t.Fatalf("%s=%d err=%v, want %d", name, n, err, want)
					}
				}
			}
			verify()
			opt := &CheckOpt{Repair: true, Recursive: true, SyncDirStat: true}
			failed := func() {
				t.Helper()
				if err := m.Check(ctx, "/", opt); err == nil {
					t.Fatal("incomplete recount succeeded")
				}
				verify()
				if v, err := m.get(key); err != nil || len(v) == 0 {
					t.Fatalf("lost calibration: %v", err)
				}
			}
			root := m.inodeKey(TrashInode)
			mem := m.client
			m.client = &attrReadErrorClient{mem, string(root)}
			failed()
			m.client = mem
			if tc.unlink {
				saved, err := m.get(root)
				if err != nil {
					t.Fatal(err)
				}
				if err := m.deleteKeys(root); err != nil {
					t.Fatal(err)
				}
				failed()
				if err := m.setValue(root, []byte{1}); err != nil {
					t.Fatal(err)
				}
				failed()
				if err := m.setValue(root, saved); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.Check(ctx, "/", opt); err != nil {
				t.Fatal(err)
			}
			verify()
			if v, err := m.get(key); err != nil || len(v) != 0 {
				t.Fatalf("calibration remains: %x err=%v", v, err)
			}
		})
	}
}

func TestStatsFlushCalibrationDetachedClone(t *testing.T) {
	_, m := newStatsFlushTestMeta(t, DefaultConf())
	ctx := Background()
	const ino Ino = 889
	if st := m.doCloneEntry(ctx, RootInode, RootInode, "clone", ino, new(Attr), 0, 0, true); st != 0 {
		t.Fatal(st)
	}
	m.updateStats(4096, 1)
	m.FlushSession()
	key := m.statsCalibrationKey(1, usedSpace, 1)
	if err := m.setValue(key, packStatsCalibration(4096, 1, 1)); err != nil {
		t.Fatal(err)
	}
	opt := &CheckOpt{Repair: true, Recursive: true, SyncDirStat: true}
	if err := m.Check(ctx, "/", opt); err == nil {
		t.Fatal("detached clone omitted")
	}
	if v, err := m.get(key); err != nil || len(v) == 0 {
		t.Fatalf("lost calibration: %v", err)
	}
	if n, err := m.getCounter(usedSpace); err != nil || n != 4096 {
		t.Fatalf("usage=%d err=%v", n, err)
	}
	if st := m.doAttachDirNode(ctx, RootInode, ino, "clone"); st != 0 {
		t.Fatal(st)
	}
	if err := m.Check(ctx, "/", opt); err != nil {
		t.Fatal(err)
	}
	if v, err := m.get(key); err != nil || len(v) != 0 {
		t.Fatalf("calibration remains: %x err=%v", v, err)
	}
}

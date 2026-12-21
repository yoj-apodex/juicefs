/*
 * JuiceFS, Copyright 2021 Juicedata, Inc.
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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dustin/go-humanize"
	aclAPI "github.com/juicedata/juicefs/pkg/acl"
	"github.com/pkg/errors"

	"github.com/juicedata/juicefs/pkg/utils"
)

type kvtxn interface {
	get(key []byte) []byte
	gets(keys ...[]byte) [][]byte
	// scan stops when handler returns false; begin and end must not be nil
	scan(begin, end []byte, keysOnly bool, handler func(k, v []byte) bool)
	// scanLimited visits at most limit keys (or stops early if handler
	// returns false) and returns the number of keys visited.
	scanLimited(begin, end []byte, keysOnly bool, limit int, handler func(k, v []byte) bool) int
	exist(prefix []byte) bool
	set(key, value []byte)
	append(key []byte, value []byte)
	incrBy(key []byte, value int64) int64
	delete(key []byte)
	id() uint64
}

type kvIterator interface {
	Valid() bool
	Key() []byte
	Value() []byte
	Next() error
	Close()
}

type iterKvTxn interface {
	iter(begin, end []byte, keysOnly bool) kvIterator
}

type tkvClient interface {
	name() string
	simpleTxn(ctx context.Context, f func(*kvTxn) error, retry int) error // should only be used for point get scenarios
	txn(ctx context.Context, f func(*kvTxn) error, retry int) error
	scan(prefix []byte, handler func(key, value []byte) bool) error
	reset(prefix []byte) error
	close() error
	shouldRetry(err error) bool
	gc()
	rewind(id uint64, factor int) uint64 // rewind id of log
	config(key string) interface{}
}

type kvTxn struct {
	kvtxn
	retry int
}

func (tx *kvTxn) deleteKeys(prefix []byte) {
	tx.scan(prefix, nextKey(prefix), true, func(k, v []byte) bool {
		tx.delete(k)
		return true
	})
}

type kvMeta struct {
	*baseMeta
	client tkvClient
	snap   map[Ino]*DumpedEntry

	// Pending counter delta and its idempotency token. Protected by
	// baseMeta.fsStatsLock; a retry after an ambiguous commit reuses the same
	// token so an already-applied increment is not counted twice. The
	// MaybeCommitted flags become true once the transaction callback reached
	// the commit path, so a retry after the dedup window can distinguish a
	// definitely uncommitted delta from one whose commit outcome is unknown.
	statsSpacePending         int64
	statsSpaceToken           int64
	statsSpaceMaybeCommitted  bool
	statsInodesPending        int64
	statsInodesToken          int64
	statsInodesMaybeCommitted bool
	statsLocalSid             uint64 // isolated ack-key namespace for record=false sessions

	// cleanupStatsAck is single-flight per process and across mounts via a
	// lease key; cursors are persisted in XFK keys so cleanup leadership can
	// rotate between mounts.
	statsAckCleanupBusy atomic.Bool
	cleanupTaskMu       sync.Mutex
	cleanupTasks        int
	cleanupEnded        bool
}

var _ Meta = (*kvMeta)(nil)
var _ engine = (*kvMeta)(nil)

var drivers = make(map[string]func(string) (tkvClient, error))

func newTkvClient(driver, addr string) (tkvClient, error) {
	fn, ok := drivers[driver]
	if !ok {
		return nil, fmt.Errorf("unsupported driver %s", driver)
	}
	return fn(addr)
}

func newKVMeta(driver, addr string, conf *Config) (Meta, error) {
	client, err := newTkvClient(driver, addr)
	if err != nil {
		return nil, fmt.Errorf("connect to addr %s: %s", addr, err)
	}
	// TODO: ping server and check latency > Millisecond
	// logger.Warnf("The latency to database is too high: %s", time.Since(start))
	m := &kvMeta{
		baseMeta:      newBaseMeta(addr, conf),
		client:        client,
		statsLocalSid: uint64(newStatsFlushToken()) | (1 << 63), // high bit marks record=false namespace
	}
	m.en = m
	return m, nil
}

func (m *kvMeta) Shutdown() error {
	m.of.close()
	return m.client.close()
}

func (m *kvMeta) Name() string {
	return m.client.name()
}

func (m *kvMeta) doDeleteSlice(id uint64, size uint32) error {
	if !m.getFormat().ChangeLog {
		return m.deleteKeys(m.sliceKey(id, size))
	}
	return m.txn(Background(), func(tx *kvTxn) error {
		tx.delete(m.sliceKey(id, size))
		m.genLog(tx, time.Now(), "DELETESLICE(%d,%d)", id, size)
		return nil
	})
}

func (m *kvMeta) keyLen(args ...interface{}) int {
	var c int
	for _, a := range args {
		switch a := a.(type) {
		case byte:
			c++
		case uint32:
			c += 4
		case uint64:
			c += 8
		case Ino:
			c += 8
		case string:
			c += len(a)
		default:
			panic(fmt.Sprintf("invalid type %T, value %v", a, a))
		}
	}
	return c
}

func (m *kvMeta) fmtKey(args ...interface{}) []byte {
	b := utils.NewBuffer(uint32(m.keyLen(args...)))
	for _, a := range args {
		switch a := a.(type) {
		case byte:
			b.Put8(a)
		case uint32:
			b.Put32(a)
		case uint64:
			b.Put64(a)
		case Ino:
			m.encodeInode(a, b.Get(8))
		case string:
			b.Put([]byte(a))
		default:
			panic(fmt.Sprintf("invalid type %T, value %v", a, a))
		}
	}
	return b.Bytes()
}

/**
  Ino     iiiiiiii
  Length  llllllll
  Indx    nnnn
  name    ...
  sliceId cccccccc
  session ssssssss
  aclId   aaaa

All keys:
  setting            format
  C...               counter
  AiiiiiiiiI         inode attribute
  AiiiiiiiiD...      dentry
  AiiiiiiiiPiiiiiiii parents // for hard links
  AiiiiiiiiCnnnn     file chunks
  AiiiiiiiiS         symlink target
  AiiiiiiiiX...      extented attribute
  Diiiiiiiillllllll  delete inodes
  Fiiiiiiii          Flocks
  Piiiiiiii          POSIX locks
  Kccccccccnnnn      slice refs
  Lttttttttcccccccc  delayed slices
  SEssssssss         session expire time
  SHssssssss         session heartbeat // for legacy client
  SIssssssss         session info
  SSssssssssiiiiiiii sustained inode
  Uiiiiiiii          data length, space and inodes usage in directory
  Niiiiiiii          detached inde
  QDiiiiiiii         directory quota
  Raaaa			     POSIX acl
  ! The "X" prefix represents extensibility features.
  XKDaaaa			 delegation token
  XLOGiiiiiiii       changelog
  XLOGsiiiiiiii      TiKV changelog
  XFCssssssss        stats ack tombstone / reclaim marker
  XFEttttttttssssssss stats tombstone expiry index
  XFK...             stats ack cleanup cursor / cleanup lease
  XFL<name><sid>     recorded-session stats ack key
  XFM<name><sid>     local (record=false) session stats ack key
  XFD<name><sid><token> stats counter delta awaiting manual recalibration
*/

func (m *kvMeta) inodeKey(inode Ino) []byte {
	return m.fmtKey("A", inode, "I")
}

func (m *kvMeta) entryKey(parent Ino, name string) []byte {
	return m.fmtKey("A", parent, "D", name)
}

func (m *kvMeta) parentKey(inode, parent Ino) []byte {
	return m.fmtKey("A", inode, "P", parent)
}

func (m *kvMeta) chunkKey(inode Ino, indx uint32) []byte {
	return m.fmtKey("A", inode, "C", indx)
}

func (m *kvMeta) sliceKey(id uint64, size uint32) []byte {
	return m.fmtKey("K", id, size)
}

func (m *kvMeta) delSliceKey(ts int64, id uint64) []byte {
	return m.fmtKey("L", uint64(ts), id)
}

func (m *kvMeta) symKey(inode Ino) []byte {
	return m.fmtKey("A", inode, "S")
}

func (m *kvMeta) xattrKey(inode Ino, name string) []byte {
	return m.fmtKey("A", inode, "X", name)
}

func (m *kvMeta) flockKey(inode Ino) []byte {
	return m.fmtKey("F", inode)
}

func (m *kvMeta) plockKey(inode Ino) []byte {
	return m.fmtKey("P", inode)
}

func (m *kvMeta) sessionKey(sid uint64) []byte {
	return m.fmtKey("SE", sid)
}

func (m *kvMeta) legacySessionKey(sid uint64) []byte {
	return m.fmtKey("SH", sid)
}

func (m *kvMeta) dirStatKey(inode Ino) []byte {
	return m.fmtKey("U", inode)
}

func (m *kvMeta) detachedKey(inode Ino) []byte {
	return m.fmtKey("N", inode)
}

func (m *kvMeta) dirQuotaKey(inode Ino) []byte {
	return m.fmtKey("QD", inode)
}

func (m *kvMeta) userQuotaKey(uid uint64) []byte {
	return m.fmtKey("QU", uid)
}

func (m *kvMeta) groupQuotaKey(gid uint64) []byte {
	return m.fmtKey("QG", gid)
}

func (m *kvMeta) aclKey(id uint32) []byte {
	return m.fmtKey("R", id)
}

func (m *kvMeta) krbTokenKey(id uint32) []byte {
	return m.fmtKey("XKD", id)
}

type tkvChangelogClient interface {
	logKey(m *kvMeta, id uint64) []byte
	scanLogRange(m *kvMeta, tx *kvTxn, beginID, endID uint64, keysOnly bool, handler func(id uint64, k, v []byte) bool)
}

func (m *kvMeta) logKey(id uint64) []byte {
	if c, ok := m.client.(tkvChangelogClient); ok {
		return c.logKey(m, id)
	}
	return m.fmtKey("XLOG", id)
}

func (m *kvMeta) scanLogRange(tx *kvTxn, beginID, endID uint64, keysOnly bool, handler func(id uint64, k, v []byte) bool) {
	if c, ok := m.client.(tkvChangelogClient); ok {
		c.scanLogRange(m, tx, beginID, endID, keysOnly, handler)
		return
	}
	tx.scan(m.logKey(beginID), m.logKey(endID), keysOnly, func(k, v []byte) bool {
		return handler(binary.BigEndian.Uint64(k[4:]), k, v)
	})
}

func (m *kvMeta) parseACLId(key string) uint32 {
	// trim "R"
	rb := utils.ReadBuffer([]byte(key[1:]))
	return rb.Get32()
}

func (m *kvMeta) parseSid(key string) uint64 {
	buf := []byte(key[2:]) // "SE" or "SH"
	if len(buf) != 8 {
		panic("invalid sid value")
	}
	return binary.BigEndian.Uint64(buf)
}

func (m *kvMeta) sessionInfoKey(sid uint64) []byte {
	return m.fmtKey("SI", sid)
}

func (m *kvMeta) sustainedKey(sid uint64, inode Ino) []byte {
	return m.fmtKey("SS", sid, inode)
}

func (m *kvMeta) encodeInode(ino Ino, buf []byte) {
	binary.LittleEndian.PutUint64(buf, uint64(ino))
}

func (m *kvMeta) decodeInode(buf []byte) Ino {
	return Ino(binary.LittleEndian.Uint64(buf))
}

func (m *kvMeta) delfileKey(inode Ino, length uint64) []byte {
	return m.fmtKey("D", inode, length)
}

func (m *kvMeta) counterKey(key string) []byte {
	return m.fmtKey("C", key)
}

// Used for values that are modified by directly set; mostly timestamps
func (m *kvMeta) packInt64(value int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(value))
	return b
}

func (m *kvMeta) parseInt64(buf []byte) int64 {
	if len(buf) == 0 {
		return 0
	}
	if len(buf) != 8 {
		panic("invalid value")
	}
	return int64(binary.BigEndian.Uint64(buf))
}

// Used for most counter values that are modified by incrBy
func packCounter(value int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(value))
	return b
}

func parseCounter(buf []byte) int64 {
	if len(buf) == 0 {
		return 0
	}
	if len(buf) != 8 {
		panic("invalid counter value")
	}
	return int64(binary.LittleEndian.Uint64(buf))
}

func (m *kvMeta) packEntry(_type uint8, inode Ino) []byte {
	b := utils.NewBuffer(9)
	b.Put8(_type)
	b.Put64(uint64(inode))
	return b.Bytes()
}

func (m *kvMeta) parseEntry(buf []byte) (uint8, Ino) {
	b := utils.FromBuffer(buf)
	return b.Get8(), Ino(b.Get64())
}

func (m *kvMeta) packDirStat(st *dirStat) []byte {
	b := utils.NewBuffer(24)
	b.Put64(uint64(st.length))
	b.Put64(uint64(st.space))
	b.Put64(uint64(st.inodes))
	return b.Bytes()
}

func (m *kvMeta) parseDirStat(buf []byte) *dirStat {
	b := utils.FromBuffer(buf)
	return &dirStat{int64(b.Get64()), int64(b.Get64()), int64(b.Get64())}
}

func (m *kvMeta) packQuota(q *Quota) []byte {
	b := utils.NewBuffer(32)
	b.Put64(uint64(q.MaxSpace))
	b.Put64(uint64(q.MaxInodes))
	b.Put64(uint64(q.UsedSpace))
	b.Put64(uint64(q.UsedInodes))
	return b.Bytes()
}

func (m *kvMeta) parseQuota(buf []byte) *Quota {
	b := utils.FromBuffer(buf)
	return &Quota{
		MaxSpace:   int64(b.Get64()),
		MaxInodes:  int64(b.Get64()),
		UsedSpace:  int64(b.Get64()),
		UsedInodes: int64(b.Get64()),
	}
}

func (m *kvMeta) get(key []byte) ([]byte, error) {
	var value []byte
	err := m.client.simpleTxn(Background(), func(tx *kvTxn) error {
		value = tx.get(key)
		return nil
	}, 0)
	return value, err
}

func (m *kvMeta) scanKeys(ctx context.Context, prefix []byte) ([][]byte, error) {
	var keys [][]byte
	err := m.client.txn(ctx, func(tx *kvTxn) error {
		tx.scan(prefix, nextKey(prefix), true, func(k, v []byte) bool {
			keys = append(keys, k)
			return true
		})
		return nil
	}, 0)
	return keys, err
}

func (m *kvMeta) scanValues(ctx context.Context, prefix []byte, limit int, filter func(k, v []byte) bool) (map[string][]byte, error) {
	if limit == 0 {
		return nil, nil
	}
	values := make(map[string][]byte)
	err := m.client.txn(ctx, func(tx *kvTxn) error {
		var c int
		tx.scan(prefix, nextKey(prefix), false, func(k, v []byte) bool {
			if filter == nil || filter(k, v) {
				values[string(k)] = v
				c++
			}
			return limit < 0 || c < limit
		})
		return nil
	}, 0)
	return values, err
}

func (m *kvMeta) scan(startKey, endKey []byte, limit int, filter func(k, v []byte) bool) ([][]byte, [][]byte, error) {
	if limit == 0 {
		return nil, nil, nil
	}
	var keys, vals [][]byte
	err := m.client.txn(Background(), func(tx *kvTxn) error {
		var c int
		tx.scan(startKey, endKey, false, func(k, v []byte) bool {
			if filter == nil || filter(k, v) {
				keys = append(keys, k)
				vals = append(vals, v)
				c++
			}
			return limit < 0 || c < limit
		})
		return nil
	}, 0)
	return keys, vals, err
}

func (m *kvMeta) doInit(format *Format, force bool) error {
	body, err := m.get(m.fmtKey("setting"))
	if err != nil {
		return err
	}

	if body != nil {
		var old Format
		err = json.Unmarshal(body, &old)
		if err != nil {
			return fmt.Errorf("json: %s", err)
		}
		if !old.DirStats && format.DirStats {
			// remove dir stats as they are outdated
			var keys [][]byte
			prefix := m.fmtKey("U")
			err := m.client.txn(Background(), func(tx *kvTxn) error {
				tx.scan(prefix, nextKey(prefix), true, func(k, v []byte) bool {
					if len(k) == 9 {
						keys = append(keys, k)
					}
					return true
				})
				return nil
			}, 0)
			if err != nil {
				return errors.Wrap(err, "scan dir stats")
			}
			err = m.txn(Background(), func(tx *kvTxn) error {
				for _, key := range keys {
					tx.delete(key)
				}
				if format.ChangeLog {
					m.doGenLog(tx, time.Now(), "INIT_ENABLE_DIRSTATS()")
				}
				return nil
			})
			if err != nil {
				return errors.Wrap(err, "delete dir stats")
			}
		}
		if !old.UserGroupQuota && format.UserGroupQuota {
			// remove user group quota as they are outdated
			userPrefix := m.fmtKey("QU")
			groupPrefix := m.fmtKey("QG")
			err := m.txn(Background(), func(tx *kvTxn) error {
				tx.deleteKeys(userPrefix)
				tx.deleteKeys(groupPrefix)
				if format.ChangeLog {
					m.doGenLog(tx, time.Now(), "INIT_ENABLE_USERGROUPQUOTA()")
				}
				return nil
			})
			if err != nil {
				return errors.Wrap(err, "delete user group quota")
			}
		}
		if err = format.update(&old, force); err != nil {
			return errors.Wrap(err, "update format")
		}
	}

	data, err := json.MarshalIndent(format, "", "")
	if err != nil {
		return fmt.Errorf("json: %s", err)
	}

	ts := time.Now().Unix()
	attr := &Attr{
		Typ:    TypeDirectory,
		Atime:  ts,
		Mtime:  ts,
		Ctime:  ts,
		Nlink:  2,
		Length: 4 << 10,
		Parent: RootInode,
	}
	err = m.txn(Background(), func(tx *kvTxn) error {
		if format.TrashDays > 0 {
			buf := tx.get(m.inodeKey(TrashInode))
			if buf == nil {
				attr.Mode = 0555
				tx.set(m.inodeKey(TrashInode), m.marshal(attr))
			}
		}
		tx.set(m.fmtKey("setting"), data)
		if body == nil || m.client.name() == "memkv" {
			attr.Mode = 0777
			tx.set(m.inodeKey(RootInode), m.marshal(attr))
			tx.incrBy(m.counterKey("nextInode"), 2)
			tx.incrBy(m.counterKey("nextChunk"), 1)
		}
		return nil
	})
	if err != nil {
		return err
	}
	m.setFormat(format)
	return nil
}

func (m *kvMeta) cacheACLs(ctx Context) error {
	if !m.getFormat().EnableACL {
		return nil
	}

	acls, err := m.scanValues(ctx, m.fmtKey("R"), -1, nil)
	if err != nil {
		return err
	}
	for key, val := range acls {
		tmpRule := &aclAPI.Rule{}
		tmpRule.Decode(val)
		m.aclCache.Put(m.parseACLId(key), tmpRule)
	}
	return nil
}

func (m *kvMeta) Reset() error {
	return m.client.reset(nil)
}

func (m *kvMeta) doLoad() ([]byte, error) {
	return m.get(m.fmtKey("setting"))
}

func (m *kvMeta) updateStats(space int64, inodes int64) {
	atomic.AddInt64(&m.newSpace, space)
	atomic.AddInt64(&m.newInodes, inodes)
}

// Bound each counter flush so a stuck transaction cannot hold fsStatsLock for
// the default 50 retries with quadratic backoff (~43s). The unflushed delta
// stays in newSpace/newInodes and is retried by the next tick. A mount Pod
// shutting down may flush again while the background flush runs, so the Pod
// termination grace period must cover two bounded flushes.
var (
	statsFlushTimeout = 10 * time.Second // overridable in tests
	statsFlushRetries = 10               // overridable in tests
)

// A stats-ack cleanup pass is bounded in wall-clock time and holds a
// cross-mount lease shorter than the default session refresh cadence.
var (
	statsAckCleanupPassTimeout = 8 * time.Second
	statsAckCleanupLeaseTTL    = 10 * time.Second
)

func newStatsFlushToken() int64 {
	sec := statsNow().Unix() & ((1 << 34) - 1)
	rnd := rand.Int63n(1 << 29)
	return (sec << 29) | rnd
}

func statsTokenTime(token int64) int64 {
	if token <= 0 {
		return 0
	}
	return (token >> 29) & ((1 << 34) - 1)
}

// statsTokenExpired reports whether a pending token is older than the window
// during which reclaim markers keep its idempotency record. After that window
// the old request must not be applied again, even if its response was lost.
func statsTokenExpired(token int64, now time.Time) bool {
	ts := statsTokenTime(token)
	if ts == 0 {
		// Old/manual tokens carry no timestamp; keep legacy behavior.
		return false
	}
	return ts < now.Unix()-int64((2*statsAckStaleGrace+time.Hour)/time.Second)
}

// statsTokenNeedsEvidence reports whether cleanup must keep the ack/reclaim
// record for token while a delayed retry with that token is still accepted by
// incrStatsCounter. Legacy tokens without a timestamp keep the original
// two-grace cleanup behavior.
func statsTokenNeedsEvidence(token int64, now time.Time) bool {
	if statsTokenTime(token) == 0 {
		return false
	}
	return !statsTokenExpired(token, now)
}

// errStatsFlushUncertain is returned when a pending delta has lost its dedup
// evidence (both ack and reclaim marker were garbage-collected) after its
// transaction callback may already have committed. Re-applying could double
// count and dropping silently could lose the delta, so the caller must report
// it and trigger usage-counter calibration.
var errStatsFlushUncertain = errors.New("stats flush outcome unknown after dedup window")

// statsCalibrationHook is invoked when a lost stats-flush dedup record makes a
// counter delta impossible to classify; tests override it to observe the
// calibration trigger.
var statsCalibrationHook = func(name string, err error) {}

// statsAckKey records the token of the last counter delta a session applied.
// It is written in the same transaction as the counter, so retrying an
// ambiguous commit with the same token is idempotent. It is removed by
// deleteStatsAck after CloseSession stops the flush goroutine; stale-session
// cleanup deliberately leaves it alone because a cleaned session may revive
// through doRefreshSession while a pending retry is still in flight.
func (m *kvMeta) statsAckKey(sid uint64, name string) []byte {
	if m.isLocalStatsSid(sid) {
		// record=false sessions have no SE row or tombstone, so their ack keys
		// live in a separate prefix that cleanup can age out by itself.
		return m.fmtKey("XFM", name, sid)
	}
	return m.fmtKey("XFL", name, sid)
}

const statsCalibrationScanLimit = 256

func (m *kvMeta) statsCalibrationKey(sid uint64, name string, token int64) []byte {
	return m.fmtKey("XFD", name, sid, uint64(token))
}

func packStatsCalibration(delta, token, ts int64) []byte {
	b := make([]byte, 24)
	binary.BigEndian.PutUint64(b[0:8], uint64(delta))
	binary.BigEndian.PutUint64(b[8:16], uint64(token))
	binary.BigEndian.PutUint64(b[16:24], uint64(ts))
	return b
}

func parseStatsCalibration(v []byte) (delta, token, ts int64, ok bool) {
	if len(v) != 24 {
		return 0, 0, 0, false
	}
	delta = int64(binary.BigEndian.Uint64(v[0:8]))
	token = int64(binary.BigEndian.Uint64(v[8:16]))
	ts = int64(binary.BigEndian.Uint64(v[16:24]))
	return delta, token, ts, true
}

// recordStatsCalibration persists a dropped delta before its in-memory pending
// state is cleared, so an operator or background task can still recalibrate the
// counter after the process exits or restarts.
func (m *kvMeta) recordStatsCalibration(name string, sid uint64, delta, token int64, now time.Time) error {
	if m.conf.ReadOnly {
		return nil
	}
	ctx := WrapWithTimeout(Background(), statsFlushTimeout).WithValue(txMaxRetryKey{}, statsFlushRetries)
	defer ctx.Cancel()
	err := m.txn(ctx, func(tx *kvTxn) error {
		tx.set(m.statsCalibrationKey(sid, name, token), packStatsCalibration(delta, token, now.Unix()))
		return nil
	})
	if err == nil && m.statsRecalibrationPendingG != nil {
		m.statsRecalibrationPendingG.Inc()
	}
	return err
}

// refreshStatsCalibrationPending makes durable pending recalibrations visible
// after a restart, both in logs and in the alertable gauge.
func (m *kvMeta) refreshStatsCalibrationPending(ctx Context) error {
	if m.conf.ReadOnly {
		return nil
	}
	vals, err := m.scanValues(ctx, m.fmtKey("XFD"), statsCalibrationScanLimit, nil)
	if err != nil {
		return err
	}
	n := len(vals)
	if m.statsRecalibrationPendingG != nil {
		m.statsRecalibrationPendingG.Set(float64(n))
	}
	if n > 0 {
		logger.Errorf("%d stats counter delta(s) await recalibration after losing dedup evidence; inspect XFD records and run `juicefs fsck --repair --sync-dir-stat`", n)
		for k, v := range vals {
			if delta, token, ts, ok := parseStatsCalibration(v); ok {
				logger.Errorf("Pending stats recalibration: key=%x delta=%d token=%d ts=%d", []byte(k), delta, token, ts)
			} else {
				logger.Errorf("Pending stats recalibration: key=%x raw=%x", []byte(k), v)
			}
		}
	}
	if n >= statsCalibrationScanLimit {
		logger.Errorf("At least %d pending stats recalibration records exist; scan XFD keys manually", n)
	}
	return nil
}

// isLocalStatsSid reports whether sid is this process's record=false
// namespace. Recorded sids come from _JFS_META_SID and may use any uint64
// value, including bit 63, so equality is used instead of a sentinel bit.
func (m *kvMeta) isLocalStatsSid(sid uint64) bool {
	return m.statsLocalSid != 0 && sid == m.statsLocalSid
}

// statsNow is overridable in tests to age tombstones/ack keys without sleeping.
var statsNow = time.Now

const localAckReclaimedFlag = uint64(1) << 63

// Local-session ack values carry the token plus the last update timestamp so
// cleanupStatsAck can reclaim them after a process crash without a tombstone.
func packLocalStatsAck(token, ts int64) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[:8], uint64(token))
	binary.BigEndian.PutUint64(b[8:], uint64(ts))
	return b
}

// packReclaimedLocalStatsAck keeps the token in a reclaimed entry for another
// grace period so an in-flight retry with the same token stays idempotent.
func packReclaimedLocalStatsAck(token, ts int64) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[:8], uint64(token))
	binary.BigEndian.PutUint64(b[8:], uint64(ts)|localAckReclaimedFlag)
	return b
}

func parseLocalStatsAck(buf []byte) (token, ts int64, reclaimed, ok bool) {
	if len(buf) != 16 {
		return 0, 0, false, false
	}
	token = int64(binary.LittleEndian.Uint64(buf[:8]))
	u := binary.BigEndian.Uint64(buf[8:])
	reclaimed = u&localAckReclaimedFlag != 0
	ts = int64(u &^ localAckReclaimedFlag)
	return token, ts, reclaimed, true
}

func parseStatsAckToken(buf []byte) int64 {
	if len(buf) < 8 {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(buf[:8]))
}

// XFC values are either an 8-byte stale-cleanup timestamp, or a reclaim
// marker carrying the timestamp, presence mask and the reclaimed ack tokens
// (so a revived session can compare its pending token with what was actually
// applied).
const (
	statsReclaimMagic = 0xFE
	statsReclaimSize  = 26 // magic(1)+mask(1)+ts(8)+spaceToken(8)+inodesToken(8)
)

func packStatsReclaim(ts int64, mask int, spaceToken, inodesToken int64) []byte {
	b := make([]byte, statsReclaimSize)
	b[0] = statsReclaimMagic
	b[1] = byte(mask)
	binary.BigEndian.PutUint64(b[2:10], uint64(ts))
	binary.BigEndian.PutUint64(b[10:18], uint64(spaceToken))
	binary.BigEndian.PutUint64(b[18:26], uint64(inodesToken))
	return b
}

func (m *kvMeta) statsTombstoneExpiryKey(ts int64, sid uint64) []byte {
	return m.fmtKey("XFE", uint64(ts), sid)
}

func parseStatsTombstoneExpiryKey(key []byte) (ts int64, sid uint64, ok bool) {
	if len(key) != 19 { // "XFE" + 8-byte ts + 8-byte sid
		return 0, 0, false
	}
	return int64(binary.BigEndian.Uint64(key[3:11])), binary.BigEndian.Uint64(key[11:19]), true
}

func parseTombstoneTime(raw []byte) (int64, bool) {
	if len(raw) == 8 {
		return int64(binary.BigEndian.Uint64(raw)), true
	}
	if ts, _, _, _, ok := parseStatsReclaim(raw); ok {
		return ts, true
	}
	return 0, false
}

func statsTombstoneExpiryEnd(cutoff int64) []byte {
	b := make([]byte, 11)
	copy(b, "XFE")
	binary.BigEndian.PutUint64(b[3:], uint64(cutoff)+1)
	return b
}

func parseStatsReclaim(v []byte) (ts int64, mask int, spaceToken, inodesToken int64, ok bool) {
	if len(v) != statsReclaimSize || v[0] != statsReclaimMagic {
		return 0, 0, 0, 0, false
	}
	mask = int(v[1])
	ts = int64(binary.BigEndian.Uint64(v[2:10]))
	spaceToken = int64(binary.BigEndian.Uint64(v[10:18]))
	inodesToken = int64(binary.BigEndian.Uint64(v[18:26]))
	return ts, mask, spaceToken, inodesToken, true
}

// statsReclaimNeedsEvidence reports whether a reclaim marker still holds a
// token whose dedup record must be retained past the current grace period.
func statsReclaimNeedsEvidence(mask int, spaceToken, inodesToken, now int64) bool {
	nowTime := time.Unix(now, 0)
	if mask&1 != 0 && statsTokenNeedsEvidence(spaceToken, nowTime) {
		return true
	}
	return mask&2 != 0 && statsTokenNeedsEvidence(inodesToken, nowTime)
}

// statsAckTombstoneKey marks a stale-cleaned session whose ack keys are kept
// for a grace period so a revived session can retry safely.
func (m *kvMeta) statsAckTombstoneKey(sid uint64) []byte {
	return m.fmtKey("XFC", sid)
}

func (m *kvMeta) statsAckSid() uint64 {
	if m.sid > 0 && !m.localStatsSession.Load() {
		return m.sid
	}
	return m.statsLocalSid
}

func (m *kvMeta) deleteStatsAck(deadline time.Time) error {
	return m.deleteStatsAckEpoch(deadline, m.sessionEpoch.Load())
}

func (m *kvMeta) deleteStatsAckEpoch(deadline time.Time, epoch uint64) error {
	if m.conf.ReadOnly {
		return nil
	}
	if m.sessionEpoch.Load() != epoch {
		// A newer session already started on this Meta; leave its ack keys.
		return nil
	}
	timeout := statsFlushTimeout
	if !deadline.IsZero() {
		rem := time.Until(deadline)
		if rem <= 0 {
			return context.DeadlineExceeded
		}
		if rem < timeout {
			timeout = rem
		}
	}
	sid := m.statsAckSid()
	ctx := WrapWithTimeout(Background().WithValue(txMaxRetryKey{}, statsFlushRetries), timeout)
	defer ctx.Cancel()
	return m.txn(ctx, func(tx *kvTxn) error {
		if m.sessionEpoch.Load() != epoch {
			return nil
		}
		if m.sid > 0 && !m.localStatsSession.Load() && len(tx.get(m.sessionKey(m.sid))) > 0 {
			// The session was revived or recreated; keep its ack keys.
			return nil
		}
		tomb := m.statsAckTombstoneKey(sid)
		tombRaw := tx.get(tomb)
		if ts, ok := parseTombstoneTime(tombRaw); ok {
			tx.delete(m.statsTombstoneExpiryKey(ts, sid))
			tx.delete(tomb)
		} else if len(tombRaw) > 0 {
			// Unknown future tombstone format: leave it and ack keys alone.
			return nil
		}
		tx.delete(m.statsAckKey(sid, usedSpace))
		tx.delete(m.statsAckKey(sid, totalInodes))
		return nil
	})
}

// statsAckStaleGrace is how long ack keys stay after stale-session cleanup
// before cleanupStatsAck reclaims them.
var statsAckStaleGrace = 24 * time.Hour

const (
	statsAckCleanupBatch       = 12 // keep each etcd txn under its 128-op limit
	statsAckCleanupBatchOther  = 64
	statsAckCleanupVisitBudget = 512
	statsAckExpiredVisitBudget = 4096
	statsAckCleanupFetch       = 128
	statsAckOrphanVisitBudget  = 128
)

func (m *kvMeta) statsAckCleanupBatchSize() int {
	if m.client != nil && m.client.name() == "etcd" {
		return statsAckCleanupBatch
	}
	return statsAckCleanupBatchOther
}

func cursorAfter(key []byte) []byte {
	out := make([]byte, len(key))
	copy(out, key)
	for i := len(out) - 1; i >= 0; i-- {
		out[i]++
		if out[i] != 0 {
			return out
		}
	}
	return nil
}

// scanRange visits at most fetchLimit keys in [start, end), returning all keys
// accepted by filter and the cursor after the last visited key (nil when the
// range end was reached). The backend never fetches more than fetchLimit keys.
func (m *kvMeta) scanRange(ctx Context, prefix, end, start []byte, fetchLimit int, keysOnly bool, filter func(k, v []byte) bool) (map[string][]byte, []byte, int, error) {
	if len(start) == 0 {
		start = prefix
	}
	type scanResult struct {
		values  map[string][]byte
		last    []byte
		visited int
		err     error
	}
	tctx := WrapWithTimeout(ctx, statsFlushTimeout)
	defer tctx.Cancel()
	if tctx.Err() != nil {
		return nil, nil, 0, tctx.Err()
	}
	m.cleanupTaskStart()
	ch := make(chan scanResult, 1)
	go func() {
		var values map[string][]byte
		var last []byte
		var visited int
		var err error
		defer func() {
			if r := recover(); r != nil {
				if e, ok := r.(error); ok {
					err = e
				} else {
					err = fmt.Errorf("scan range panic: %v", r)
				}
			}
			res := scanResult{values: values, last: last, visited: visited, err: err}
			if err == nil && last != nil {
				res.last = cursorAfter(last)
			}
			m.cleanupTaskDone()
			ch <- res
		}()
		err = m.client.txn(tctx, func(tx *kvTxn) error {
			// Reset on every callback invocation: FDB may retry the closure.
			values = make(map[string][]byte)
			last = nil
			visited = tx.scanLimited(start, end, keysOnly, fetchLimit, func(k, v []byte) bool {
				last = append(last[:0], k...)
				if filter == nil || filter(k, v) {
					values[string(k)] = v
				}
				return true
			})
			if visited < fetchLimit {
				last = nil
			}
			return nil
		}, 0)
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			return nil, nil, 0, res.err
		}
		return res.values, res.last, res.visited, nil
	case <-tctx.Done():
		// TiKV client-go's Scanner.Next uses context.Background internally, so a
		// backend call can outlive the cleanup deadline. Abandon the read-only
		// scan instead of blocking cleanup; the goroutine finishes on its own
		// and sends to the buffered channel.
		return nil, nil, 0, tctx.Err()
	}
}

func (m *kvMeta) statsCursorKey(name string) []byte {
	return m.fmtKey("XFK", name)
}

// Cleanup leadership rotates between mounts, so cursors are persisted in the
// shared metadata store instead of process memory. Each pass resumes where the
// previous leader stopped and resets to the prefix start after reaching its end.
func (m *kvMeta) loadStatsCursor(ctx Context, name string, prefix []byte) ([]byte, error) {
	key := m.statsCursorKey(name)
	var v []byte
	if err := m.cleanupTxn(ctx, func(tx *kvTxn) error {
		v = tx.get(key)
		return nil
	}); err != nil {
		return nil, err
	}
	if len(v) == 0 || !bytes.HasPrefix(v, prefix) {
		return nil, nil
	}
	return v, nil
}

func (m *kvMeta) saveStatsCursor(ctx Context, name string, cursor []byte) {
	key := m.statsCursorKey(name)
	err := m.cleanupTxn(ctx, func(tx *kvTxn) error {
		if len(cursor) == 0 {
			tx.delete(key)
		} else {
			tx.set(key, cursor)
		}
		return nil
	})
	if err == nil || ctx.Canceled() {
		return
	}
	if len(cursor) == 0 {
		logger.Warnf("Delete stats cleanup cursor %s: %s", name, err)
	} else {
		logger.Warnf("Save stats cleanup cursor %s: %s", name, err)
	}
}

// saveStatsCursorAfterPass saves progress without outliving the cleanup lease:
// it uses only the remaining lease margin after the pass timeout.
func cleanupLeaseTailTimeout() time.Duration {
	// Leave a one-second margin for the lease expiry's Unix-second floor and
	// split the remainder between cursor save and lease release.
	reserve := statsAckCleanupLeaseTTL - statsAckCleanupPassTimeout - time.Second
	if reserve <= 0 {
		reserve = 60 * time.Millisecond
	}
	timeout := reserve / 3
	if timeout < 10*time.Millisecond {
		timeout = 10 * time.Millisecond
	}
	return timeout
}

func (m *kvMeta) saveStatsCursorAfterPass(name string, cursor []byte) {
	ctx := WrapWithTimeout(Background(), cleanupLeaseTailTimeout())
	defer ctx.Cancel()
	m.saveStatsCursor(ctx, name, cursor)
}

// cleanupTxn bounds stats-ack cleanup transactions like a stats flush: a
// cleanup batch must not fall back to the default 50 retries and quadratic
// backoff against a pressured metadata store.
func (m *kvMeta) cleanupTxn(ctx Context, f func(*kvTxn) error) error {
	tctx := WrapWithTimeout(ctx, statsFlushTimeout).WithValue(txMaxRetryKey{}, statsFlushRetries)
	defer tctx.Cancel()
	if tctx.Err() != nil {
		return tctx.Err()
	}
	m.cleanupTaskStart()
	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if r := recover(); r != nil {
				if e, ok := r.(error); ok {
					err = e
				} else {
					err = fmt.Errorf("cleanup txn panic: %v", r)
				}
			}
			m.cleanupTaskDone()
			done <- err
		}()
		err = m.txn(tctx, f)
	}()
	select {
	case err := <-done:
		return err
	case <-tctx.Done():
		return tctx.Err()
	}
}

func (m *kvMeta) cleanupTaskStart() {
	m.cleanupTaskMu.Lock()
	m.cleanupTasks++
	m.cleanupTaskMu.Unlock()
}

func (m *kvMeta) cleanupTaskDone() {
	m.cleanupTaskMu.Lock()
	m.cleanupTasks--
	if m.cleanupTasks == 0 && m.cleanupEnded {
		m.cleanupEnded = false
		m.statsAckCleanupBusy.Store(false)
	}
	m.cleanupTaskMu.Unlock()
}

func (m *kvMeta) beginCleanupStatsAck() {
	m.cleanupTaskMu.Lock()
	m.cleanupEnded = false
	m.cleanupTaskMu.Unlock()
}

func (m *kvMeta) finishCleanupStatsAck(ctx Context, leaseToken uint64) {
	m.cleanupTaskMu.Lock()
	if m.cleanupTasks > 0 {
		// Abandoned tasks still running; keep busy (and the lease until its
		// TTL) so another cleanup pass cannot accumulate more of them.
		m.cleanupEnded = true
		m.cleanupTaskMu.Unlock()
		return
	}
	m.cleanupTaskMu.Unlock()
	if leaseToken != 0 {
		m.releaseCleanupLeaseCtx(ctx, leaseToken)
	}
	m.statsAckCleanupBusy.Store(false)
}

func (m *kvMeta) acquireCleanupLease(ctx Context, now time.Time) (uint64, bool, error) {
	key := m.statsCursorKey("cleanupLease")
	token := uint64(newStatsFlushToken())
	val := make([]byte, 16)
	binary.BigEndian.PutUint64(val[:8], uint64(now.Add(statsAckCleanupLeaseTTL).Unix()))
	binary.BigEndian.PutUint64(val[8:], token)
	acquired := false
	err := m.cleanupTxn(ctx, func(tx *kvTxn) error {
		acquired = false
		cur := tx.get(key)
		nowUnix := statsNow().Unix()
		if len(cur) >= 16 {
			exp := int64(binary.BigEndian.Uint64(cur[:8]))
			// Ignore corrupt or far-future lease values so a single bad row
			// cannot disable cleanup indefinitely.
			if exp > nowUnix+int64(2*statsAckCleanupLeaseTTL/time.Second) {
				exp = 0
			}
			if nowUnix < exp {
				return nil
			}
		}
		tx.set(key, val)
		acquired = true
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	if !acquired {
		return 0, false, nil
	}
	return token, true, nil
}

func (m *kvMeta) releaseCleanupLease(token uint64) {
	m.releaseCleanupLeaseCtx(Background(), token)
}

func (m *kvMeta) releaseCleanupLeaseCtx(ctx Context, token uint64) {
	if ctx.Canceled() {
		fresh := WrapWithTimeout(Background(), cleanupLeaseTailTimeout())
		defer fresh.Cancel()
		ctx = fresh
	}
	key := m.statsCursorKey("cleanupLease")
	_ = m.cleanupTxn(ctx, func(tx *kvTxn) error {
		cur := tx.get(key)
		if len(cur) < 16 || binary.BigEndian.Uint64(cur[8:]) != token {
			return nil
		}
		tx.delete(key)
		return nil
	})
}

func (m *kvMeta) cleanupStatsAck() error {
	return m.cleanupStatsAckCtx(Background())
}

func (m *kvMeta) cleanupStatsAckCtx(ctx Context) error {
	if m.conf.ReadOnly || ctx.Canceled() {
		return nil
	}
	if !m.statsAckCleanupBusy.CompareAndSwap(false, true) {
		return nil
	}
	m.beginCleanupStatsAck()
	now := statsNow()
	passCtx := WrapWithTimeout(ctx, statsAckCleanupPassTimeout)
	defer passCtx.Cancel()
	leaseToken, acquired, err := m.acquireCleanupLease(passCtx, now)
	if err != nil {
		m.finishCleanupStatsAck(passCtx, 0)
		return err
	}
	if !acquired {
		m.finishCleanupStatsAck(passCtx, 0)
		return nil
	}
	cutoff := now.Add(-statsAckStaleGrace).Unix()
	var cleanErr error
	if err := m.cleanupStatsAckTombstones(passCtx, cutoff, now.Unix()); err != nil {
		cleanErr = err
	} else if passCtx.Canceled() {
		cleanErr = passCtx.Err()
	} else if err := m.cleanupStatsAckLocal(passCtx, cutoff, now.Unix()); err != nil {
		cleanErr = err
	} else if passCtx.Canceled() {
		cleanErr = passCtx.Err()
	} else if err := m.cleanupStatsAckOrphans(passCtx, now.Unix()); err != nil {
		cleanErr = err
	} else {
		cleanErr = m.refreshStatsCalibrationPending(passCtx)
	}
	m.finishCleanupStatsAck(passCtx, leaseToken)
	return cleanErr
}

func mapSortedKeys(vals map[string][]byte) []string {
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (m *kvMeta) cleanupStatsAckTombstones(ctx Context, cutoff, now int64) error {
	// XFE indexes tombstones by timestamp so expired entries always sort
	// first. Persist a wrapping cursor because unknown-format entries inside
	// the expiry range are intentionally preserved and could otherwise consume
	// the whole visit budget on every pass.
	prefix := m.fmtKey("XFE")
	end := statsTombstoneExpiryEnd(cutoff)
	loaded, err := m.loadStatsCursor(ctx, "XFE", prefix)
	if err != nil {
		return err
	}
	cursor := loaded
	if len(cursor) > 0 && bytes.Compare(cursor, end) >= 0 {
		cursor = nil
	}
	defer func() {
		if !bytes.Equal(loaded, cursor) {
			m.saveStatsCursorAfterPass("XFE", cursor)
		}
	}()
	spent := 0
	for spent < statsAckExpiredVisitBudget {
		fetch := statsAckCleanupFetch
		if rem := statsAckExpiredVisitBudget - spent; rem < fetch {
			fetch = rem
		}
		if ctx.Canceled() {
			return ctx.Err()
		}
		vals, next, visited, err := m.scanRange(ctx, prefix, end, cursor, fetch, true, nil)
		if err != nil {
			return err
		}
		spent += visited
		if len(vals) > 0 {
			keys := mapSortedKeys(vals)
			batchSize := m.statsAckCleanupBatchSize()
			for i := 0; i < len(keys); i += batchSize {
				j := i + batchSize
				if j > len(keys) {
					j = len(keys)
				}
				if err := m.processTombstoneBatch(ctx, keys[i:j], cutoff, now); err != nil {
					return err
				}
			}
		}
		if next == nil || visited < fetch {
			cursor = nil
			break
		}
		cursor = next
	}
	return nil
}

func (m *kvMeta) processTombstoneBatch(ctx Context, keys []string, cutoff, now int64) error {
	type xfeMeta struct {
		xfe, tomb, sess, ackSpace, ackInodes []byte
		ts                                   int64
		sid                                  uint64
		off                                  int
	}
	return m.cleanupTxn(ctx, func(tx *kvTxn) error {
		var qKeys [][]byte
		var metas []xfeMeta
		for _, k := range keys {
			key := []byte(k)
			ts, sid, ok := parseStatsTombstoneExpiryKey(key)
			if !ok {
				// Unknown key format inside the expiry range: preserve it for
				// forward compatibility with newer clients.
				continue
			}
			if m.isLocalStatsSid(sid) {
				// Local (record=false) acks live in XFM, not this namespace.
				continue
			}
			metas = append(metas, xfeMeta{
				xfe:       key,
				tomb:      m.statsAckTombstoneKey(sid),
				sess:      m.sessionKey(sid),
				ackSpace:  m.statsAckKey(sid, usedSpace),
				ackInodes: m.statsAckKey(sid, totalInodes),
				ts:        ts,
				sid:       sid,
				off:       len(qKeys),
			})
			qKeys = append(qKeys, key, m.statsAckTombstoneKey(sid), m.sessionKey(sid),
				m.statsAckKey(sid, usedSpace), m.statsAckKey(sid, totalInodes))
		}
		if len(metas) == 0 {
			return nil
		}
		res := tx.gets(qKeys...)
		for _, mt := range metas {
			xfeVal := res[mt.off]
			tombVal := res[mt.off+1]
			sessVal := res[mt.off+2]
			ackSpace := res[mt.off+3]
			ackInodes := res[mt.off+4]
			if mt.ts > cutoff {
				continue
			}
			if len(xfeVal) == 0 {
				// Empty-valued index entry: remove it so it cannot consume
				// the visit budget forever.
				tx.delete(mt.xfe)
				continue
			}
			if len(tombVal) == 0 {
				tx.delete(mt.xfe)
				continue
			}
			rawTs, ok := parseTombstoneTime(tombVal)
			if !ok {
				// Unknown tombstone format: leave it and its index untouched.
				continue
			}
			if rawTs != mt.ts {
				// Stale index entry from an overwritten tombstone.
				tx.delete(mt.xfe)
				continue
			}
			// Unknown future session value formats are treated as live so
			// cleanup does not delete their state.
			sessLive := len(sessVal) > 0 && (len(sessVal) != 8 || m.parseInt64(sessVal) > now)
			if len(tombVal) == 8 {
				if sessLive {
					// The session is live again: keep its ack keys and drop
					// the stale tombstone.
					tx.delete(mt.tomb)
					tx.delete(mt.xfe)
					continue
				}
				mask := 0
				var spaceToken, inodesToken int64
				if len(ackSpace) >= 8 {
					mask |= 1
					spaceToken = parseStatsAckToken(ackSpace)
				}
				if len(ackInodes) >= 8 {
					mask |= 2
					inodesToken = parseStatsAckToken(ackInodes)
				}
				tx.delete(mt.ackSpace)
				tx.delete(mt.ackInodes)
				if mask == 0 {
					// No ack tokens to remember; drop the tombstone entirely.
					tx.delete(mt.tomb)
					tx.delete(mt.xfe)
					continue
				}
				// Retain the reclaimed tokens for another grace period so
				// revival can distinguish applied vs unapplied pending.
				tx.set(mt.tomb, packStatsReclaim(now, mask, spaceToken, inodesToken))
				tx.delete(mt.xfe)
				tx.set(m.statsTombstoneExpiryKey(now, mt.sid), []byte{1})
			} else if sessLive {
				// Expired reclaim marker for a live session: renew its grace
				// period and keep the already-applied tokens.
				if _, mask, spaceToken, inodesToken, ok := parseStatsReclaim(tombVal); ok {
					tx.delete(mt.xfe)
					tx.set(mt.tomb, packStatsReclaim(now, mask, spaceToken, inodesToken))
					tx.set(m.statsTombstoneExpiryKey(now, mt.sid), []byte{1})
				} else {
					tx.delete(mt.tomb)
					tx.delete(mt.xfe)
				}
			} else if _, mask, spaceToken, inodesToken, ok := parseStatsReclaim(tombVal); ok && statsReclaimNeedsEvidence(mask, spaceToken, inodesToken, now) {
				// The marker aged out while its tokens are still accepted for
				// deduplication. Keep the tokens and renew the grace period so
				// a delayed retry cannot be applied twice.
				tx.delete(mt.xfe)
				tx.set(mt.tomb, packStatsReclaim(now, mask, spaceToken, inodesToken))
				tx.set(m.statsTombstoneExpiryKey(now, mt.sid), []byte{1})
			} else {
				// Expired reclaim marker with no token still inside its dedup
				// window.
				tx.delete(mt.tomb)
				tx.delete(mt.xfe)
			}
		}
		return nil
	})
}

func (m *kvMeta) cleanupStatsAckLocal(ctx Context, cutoff, now int64) error {
	prefix := m.fmtKey("XFM")
	loaded, err := m.loadStatsCursor(ctx, "XFM", prefix)
	if err != nil {
		return err
	}
	cursor := loaded
	defer func() {
		if !bytes.Equal(loaded, cursor) {
			// Persist progress even when the pass context already expired.
			m.saveStatsCursorAfterPass("XFM", cursor)
		}
	}()
	spent := 0
	for spent < statsAckCleanupVisitBudget {
		fetch := statsAckCleanupFetch
		if rem := statsAckCleanupVisitBudget - spent; rem < fetch {
			fetch = rem
		}
		if ctx.Canceled() {
			return ctx.Err()
		}
		vals, next, visited, err := m.scanRange(ctx, prefix, nextKey(prefix), cursor, fetch, false, func(k, v []byte) bool {
			_, ts, _, ok := parseLocalStatsAck(v)
			return ok && ts <= cutoff
		})
		if err != nil {
			return err
		}
		spent += visited
		if len(vals) > 0 {
			keys := mapSortedKeys(vals)
			batchSize := m.statsAckCleanupBatchSize()
			for i := 0; i < len(keys); i += batchSize {
				j := i + batchSize
				if j > len(keys) {
					j = len(keys)
				}
				batch := keys[i:j]
				err = m.cleanupTxn(ctx, func(tx *kvTxn) error {
					qKeys := make([][]byte, len(batch))
					for idx, k := range batch {
						qKeys[idx] = []byte(k)
					}
					res := tx.gets(qKeys...)
					for idx, k := range batch {
						key := []byte(k)
						token, ts, reclaimed, ok := parseLocalStatsAck(res[idx])
						if !ok || ts > cutoff {
							continue
						}
						if reclaimed {
							if statsTokenNeedsEvidence(token, time.Unix(now, 0)) {
								// Still inside the replay window: renew the
								// reclaimed record instead of deleting it.
								tx.set(key, packReclaimedLocalStatsAck(token, now))
							} else {
								tx.delete(key)
							}
						} else {
							// Keep the token for another grace so a delayed
							// retry of an already-applied commit cannot
							// double count.
							tx.set(key, packReclaimedLocalStatsAck(token, now))
						}
					}
					return nil
				})
				if err != nil {
					return err
				}
			}
		}
		if next == nil || visited < fetch {
			cursor = nil
			break
		}
		cursor = next
	}
	return nil
}

// cleanupStatsAckOrphans reclaims ack keys whose session row disappeared
// without a tombstone (e.g. cleaned up by an older client during a rolling
// upgrade). It is bounded and resumable like the other cleanup passes.
func (m *kvMeta) cleanupStatsAckOrphans(ctx Context, now int64) error {
	prefix := m.fmtKey("XFL")
	loaded, err := m.loadStatsCursor(ctx, "XFL", prefix)
	if err != nil {
		return err
	}
	cursor := loaded
	defer func() {
		if !bytes.Equal(loaded, cursor) {
			m.saveStatsCursorAfterPass("XFL", cursor)
		}
	}()
	spent := 0
	for spent < statsAckOrphanVisitBudget {
		fetch := statsAckCleanupFetch
		if rem := statsAckOrphanVisitBudget - spent; rem < fetch {
			fetch = rem
		}
		if ctx.Canceled() {
			return ctx.Err()
		}
		vals, next, visited, err := m.scanRange(ctx, prefix, nextKey(prefix), cursor, fetch, false, func(k, v []byte) bool {
			if len(k) <= 11 || len(v) < 8 {
				return false
			}
			name := string(k[3 : len(k)-8])
			return name == usedSpace || name == totalInodes
		})
		if err != nil {
			return err
		}
		spent += visited
		if len(vals) > 0 {
			keys := mapSortedKeys(vals)
			batchSize := m.statsAckCleanupBatchSize()
			for i := 0; i < len(keys); i += batchSize {
				j := i + batchSize
				if j > len(keys) {
					j = len(keys)
				}
				batch := keys[i:j]
				err = m.cleanupTxn(ctx, func(tx *kvTxn) error {
					type orphanMeta struct {
						key, tomb, sess, ack []byte
						sid                  uint64
						off                  int
					}
					var qKeys [][]byte
					var metas []orphanMeta
					for _, k := range batch {
						key := []byte(k)
						sid := binary.BigEndian.Uint64(key[len(key)-8:])
						if m.isLocalStatsSid(sid) {
							continue
						}
						metas = append(metas, orphanMeta{
							key: key, tomb: m.statsAckTombstoneKey(sid),
							sess: m.sessionKey(sid), ack: key,
							sid: sid, off: len(qKeys),
						})
						qKeys = append(qKeys, key, m.statsAckTombstoneKey(sid), m.sessionKey(sid))
					}
					if len(metas) == 0 {
						return nil
					}
					res := tx.gets(qKeys...)
					for _, mt := range metas {
						ackVal := res[mt.off]
						tombVal := res[mt.off+1]
						sessVal := res[mt.off+2]
						if len(ackVal) == 0 || len(tombVal) > 0 || len(sessVal) > 0 {
							continue
						}
						tx.set(mt.tomb, m.packInt64(now))
						tx.set(m.statsTombstoneExpiryKey(now, mt.sid), []byte{1})
					}
					return nil
				})
				if err != nil {
					return err
				}
			}
		}
		if next == nil || visited < fetch {
			cursor = nil
			break
		}
		cursor = next
	}
	return nil
}

func (m *kvMeta) flushStatsCounter(parent Context, deadline time.Time, name string, newCounter, cached, pending, token *int64) (bool, error) {
	maybeCommitted := &m.statsInodesMaybeCommitted
	if name == usedSpace {
		maybeCommitted = &m.statsSpaceMaybeCommitted
	}
	if *pending == 0 {
		if v := atomic.LoadInt64(newCounter); v != 0 {
			*pending = v
			*token = newStatsFlushToken()
			*maybeCommitted = false
		}
	}
	delta := *pending
	if delta == 0 {
		return false, nil
	}
	timeout := statsFlushTimeout
	if !deadline.IsZero() {
		rem := time.Until(deadline)
		if rem <= 0 {
			return false, context.DeadlineExceeded
		}
		if rem < timeout {
			timeout = rem
		}
	}
	ctx := WrapWithTimeout(parent, timeout).WithValue(txMaxRetryKey{}, statsFlushRetries)
	v, err := m.incrStatsCounter(ctx, name, delta, token, maybeCommitted)
	ctx.Cancel()
	if err != nil {
		if errors.Is(err, errStatsFlushUncertain) {
			// The commit callback may have succeeded but its dedup record is
			// gone, so neither applying nor silently dropping is safe. Persist
			// the unconfirmed delta for recalibration before dropping it from
			// memory so later deltas are not blocked behind it.
			now := statsNow()
			sid := m.statsAckSid()
			if recErr := m.recordStatsCalibration(name, sid, delta, *token, now); recErr != nil {
				logger.Errorf("Record pending stats recalibration for %s (sid=%d delta=%d token=%d): %s", name, sid, delta, *token, recErr)
			}
			logger.Errorf("Stats counter %s has an unconfirmed delta after its dedup window; recalibrate usage counters with `juicefs fsck --repair --sync-dir-stat`: %s", name, err)
			statsCalibrationHook(name, err)
			*pending = 0
			*token = 0
			*maybeCommitted = false
			atomic.AddInt64(newCounter, -delta)
			return false, err
		}
		return false, err
	}
	*pending = 0
	*token = 0
	*maybeCommitted = false
	atomic.AddInt64(newCounter, -delta)
	atomic.StoreInt64(cached, v)
	return true, nil
}

func (m *kvMeta) flushStatsOnce(parent Context, deadline time.Time) (bool, error) {
	// Each counter gets its own statsFlushTimeout when deadline is zero, so a
	// slow usedSpace flush cannot starve totalInodes.
	okSpace, errSpace := m.flushStatsCounter(parent, deadline, usedSpace, &m.newSpace, &m.usedSpace, &m.statsSpacePending, &m.statsSpaceToken)
	okInodes, errInodes := m.flushStatsCounter(parent, deadline, totalInodes, &m.newInodes, &m.usedInodes, &m.statsInodesPending, &m.statsInodesToken)
	if errSpace != nil {
		return okSpace || okInodes, errSpace
	}
	if errInodes != nil {
		return okSpace || okInodes, errInodes
	}
	return okSpace || okInodes, nil
}

func (m *kvMeta) doFlushStats() {
	m.baseMeta.doFlushStats()
}

func (m *kvMeta) flushStatsCtx(ctx Context) {
	if _, err := m.flushStatsOnce(ctx, time.Time{}); err != nil {
		if ctx.Canceled() {
			logger.Debugf("Update stats interrupted: %s", err)
		} else {
			logger.Warnf("Update stats: %s", err)
		}
	}
}

// flushStatsUntil drains pending and newly accumulated counters before deadline.
// It is used by FlushSession/CloseSession so shutdown cannot leave a confirmed
// pending delta followed by newer increments unflushed.
func (m *kvMeta) flushStatsUntil(deadline time.Time) error {
	failures := 0
	backoff := 5 * time.Millisecond
	var firstUncertain error
	for {
		if m.statsSpacePending == 0 && m.statsInodesPending == 0 &&
			atomic.LoadInt64(&m.newSpace) == 0 && atomic.LoadInt64(&m.newInodes) == 0 {
			return firstUncertain
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			if firstUncertain != nil {
				return firstUncertain
			}
			return context.DeadlineExceeded
		}
		progress, err := m.flushStatsOnce(Background(), deadline)
		if err != nil {
			if errors.Is(err, errStatsFlushUncertain) {
				// The uncertain delta was dropped from pending/newCounter, so
				// retrying cannot fix it. Keep draining other deltas and report
				// the first unrecoverable error once the queue is empty.
				if firstUncertain == nil {
					firstUncertain = err
				}
				continue
			}
			failures++
			if deadline.IsZero() || failures > statsFlushRetries {
				if firstUncertain != nil {
					return firstUncertain
				}
				return err
			}
			if !time.Now().Before(deadline) {
				if firstUncertain != nil {
					return firstUncertain
				}
				return context.DeadlineExceeded
			}
			// Retry transient flush failures while shutdown budget remains.
			if rem := time.Until(deadline); rem < backoff {
				if firstUncertain != nil {
					return firstUncertain
				}
				return err
			}
			time.Sleep(backoff)
			if backoff < 200*time.Millisecond {
				backoff *= 2
				if backoff > 200*time.Millisecond {
					backoff = 200 * time.Millisecond
				}
			}
			continue
		}
		failures = 0
		backoff = 5 * time.Millisecond
		if !progress {
			return firstUncertain
		}
	}
}

func (m *kvMeta) doNewSession(sinfo []byte, update bool) error {
	changeLog := m.getFormat().ChangeLog
	err := m.txn(Background(), func(tx *kvTxn) error {
		tx.set(m.sessionKey(m.sid), m.packInt64(m.expireTime()))
		tx.set(m.sessionInfoKey(m.sid), sinfo)
		// A restarted mount may reuse its sid via _JFS_META_SID; drop any
		// stale tombstone so it cannot later reclaim this live session's ack.
		// Keep a reclaim marker: it holds tokens already applied to counters
		// so a pending retry from a reused Meta is not applied twice.
		tomb := m.statsAckTombstoneKey(m.sid)
		tombRaw := tx.get(tomb)
		if _, mask, spaceToken, inodesToken, reclaim := parseStatsReclaim(tombRaw); reclaim {
			// Refresh the marker expiry so cleanup cannot drop the reclaimed
			// tokens before a pending retry is resolved.
			if ts, ok := parseTombstoneTime(tombRaw); ok {
				tx.delete(m.statsTombstoneExpiryKey(ts, m.sid))
			}
			now := statsNow().Unix()
			tx.set(tomb, packStatsReclaim(now, mask, spaceToken, inodesToken))
			tx.set(m.statsTombstoneExpiryKey(now, m.sid), []byte{1})
		} else if ts, ok := parseTombstoneTime(tombRaw); ok {
			tx.delete(m.statsTombstoneExpiryKey(ts, m.sid))
			tx.delete(tomb)
		} // else: absent or unknown future tombstone format, leave untouched

		if changeLog {
			m.genLog(tx, time.Now(), "NEWSESSION(%d,%d,%s)", m.sid, m.expireTime(), logEncode(sinfo))
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("new session: %s", err)
	}
	if sinfo != nil {
		m.sessionJSON.Store(append([]byte(nil), sinfo...))
	}
	return nil
}

func (m *kvMeta) doRefreshSession() error {
	parent := Background()
	if ctx := m.getSessCtx(); ctx != nil {
		parent = ctx
	}
	var missing bool
	readCtx := WrapWithTimeout(parent, statsFlushTimeout).WithValue(txMaxRetryKey{}, statsFlushRetries)
	err := m.txn(readCtx, func(tx *kvTxn) error {
		missing = false
		if tx.get(m.sessionKey(m.sid)) == nil {
			missing = true
			return nil
		}
		tx.set(m.sessionKey(m.sid), m.packInt64(m.expireTime()))
		return nil
	})
	readCtx.Cancel()
	if err != nil || !missing {
		return err
	}

	logger.Warnf("Session %d was stale and cleaned up, but now it comes back again", m.sid)
	var spaceAck, inodesAck, tombRaw []byte
	waitCtx := WrapWithTimeout(parent, statsFlushTimeout)
	if m.umounting.Load() {
		waitCtx.Cancel()
		return nil
	}
	if !m.lockStatsCtx(waitCtx) {
		waitErr := waitCtx.Err()
		waitCtx.Cancel()
		if m.umounting.Load() || parent.Canceled() {
			return nil
		}
		if waitErr == nil {
			waitErr = context.DeadlineExceeded
		}
		return waitErr
	}
	waitCtx.Cancel()
	defer m.unlockStats()
	ctx := WrapWithTimeout(parent, statsFlushTimeout).WithValue(txMaxRetryKey{}, statsFlushRetries)
	err = m.txn(ctx, func(tx *kvTxn) error {
		tombRaw = tx.get(m.statsAckTombstoneKey(m.sid))
		spaceAck = tx.get(m.statsAckKey(m.sid, usedSpace))
		inodesAck = tx.get(m.statsAckKey(m.sid, totalInodes))
		tx.set(m.sessionKey(m.sid), m.packInt64(m.expireTime()))
		tx.set(m.sessionInfoKey(m.sid), m.currentSessionInfo())
		if _, _, _, _, reclaim := parseStatsReclaim(tombRaw); reclaim {
			if ts, ok := parseTombstoneTime(tombRaw); ok {
				tx.delete(m.statsTombstoneExpiryKey(ts, m.sid))
			}
			tx.delete(m.statsAckTombstoneKey(m.sid))
		} else if ts, ok := parseTombstoneTime(tombRaw); ok {
			tx.delete(m.statsTombstoneExpiryKey(ts, m.sid))
			tx.delete(m.statsAckTombstoneKey(m.sid))
		} // else: absent or unknown future format, leave untouched
		return nil
	})
	ctx.Cancel()
	// Resolve from the captured snapshot even when the transaction returned an
	// error: an ambiguous commit may have revived the session and deleted the
	// tombstone, and waiting for the next refresh would skip this resolution.
	resolveStatsPending(&m.statsSpacePending, &m.statsSpaceToken, &m.newSpace, spaceAck, tombRaw, true)
	resolveStatsPending(&m.statsInodesPending, &m.statsInodesToken, &m.newInodes, inodesAck, tombRaw, false)
	if m.statsSpacePending == 0 {
		m.statsSpaceMaybeCommitted = false
	}
	if m.statsInodesPending == 0 {
		m.statsInodesMaybeCommitted = false
	}
	return err
}

// resolveStatsPending decides whether a pending delta can be retried after the
// session revives. A delta whose ack token is present, or whose token matches
// the token recorded in a reclaim marker, was already applied and is dropped.
// Otherwise (ack absent with a positive tombstone, no tombstone, or a reclaim
// marker for a different token) the delta was never applied and is kept for an
// idempotent retry.
func resolveStatsPending(pending, token, counter *int64, ack, tombRaw []byte, isSpace bool) {
	if *pending == 0 {
		return
	}
	if len(ack) >= 8 {
		if parseStatsAckToken(ack) != *token {
			return
		}
	} else if _, mask, spaceToken, inodesToken, ok := parseStatsReclaim(tombRaw); ok {
		bit, reclaimedToken := 2, inodesToken
		if isSpace {
			bit, reclaimedToken = 1, spaceToken
		}
		if mask&bit == 0 || reclaimedToken != *token {
			return
		}
	} else {
		return
	}
	atomic.AddInt64(counter, -*pending)
	*pending = 0
	*token = 0
}

func (m *kvMeta) getKeysRetry(keys ...[]byte) ([][]byte, error) {
	ctx := WrapWithTimeout(Background(), statsFlushTimeout)
	defer ctx.Cancel()
	retries := statsFlushRetries
	if retries < 1 {
		retries = 1
	}
	var vals [][]byte
	var err error
	for i := 0; i < retries; i++ {
		if ctx.Canceled() {
			return nil, ctx.Err()
		}
		err = m.client.simpleTxn(ctx, func(tx *kvTxn) error {
			vals = tx.gets(keys...)
			return nil
		}, i)
		if err == nil {
			return vals, nil
		}
		if i+1 == retries {
			break
		}
		timer := time.NewTimer(time.Duration(i+1) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, err
}

func (m *kvMeta) doCleanStaleSession(sid uint64) error {
	return m.doCleanStaleSessionInternal(sid, m.sessionEpoch.Load(), nil, sid == m.sid)
}

func (m *kvMeta) doCleanStaleSessionEpoch(sid uint64, epoch uint64) error {
	return m.doCleanStaleSessionInternal(sid, epoch, nil, false)
}

func (m *kvMeta) doCleanStaleSessionAbandon(sid uint64, epoch uint64, abandoned *atomic.Bool) error {
	return m.doCleanStaleSessionInternal(sid, epoch, abandoned, true)
}

func (m *kvMeta) doCleanStaleSessionInternal(sid uint64, epoch uint64, abandoned *atomic.Bool, selfClean bool) error {
	var fail bool
	epochOK := func() bool {
		if m.sessionEpoch.Load() != epoch {
			return false
		}
		return abandoned == nil || !abandoned.Load()
	}
	if !epochOK() {
		return nil
	}
	// Remember the session row as it was when cleanup started. If it is
	// created or refreshed while cleanup scans locks/inodes, cleanup must not
	// delete the newer session's row, locks or sustained inodes.
	vals, err := m.getKeysRetry(m.sessionKey(sid), m.sessionInfoKey(sid), m.legacySessionKey(sid))
	if err != nil {
		return err
	}
	if !epochOK() {
		return nil
	}
	initialSess, initialInfo, initialLegacy := vals[0], vals[1], vals[2]
	hasLegacy := len(initialLegacy) > 0
	if (!selfClean || sid != m.sid) && len(initialSess) > 0 && (len(initialSess) != 8 || m.parseInt64(initialSess) > time.Now().Unix()) {
		// Refreshed, reused or unknown-format before cleanup started; the
		// snapshot is not a stale session and must be left alone.
		return nil
	}
	if (!selfClean || sid != m.sid) && hasLegacy && (len(initialLegacy) != 8 || m.parseInt64(initialLegacy) >= time.Now().Add(-5*time.Minute).Unix()) {
		// Legacy (SH) sessions are stale only after five minutes past expiry.
		return nil
	}
	if selfClean && sid == m.sid {
		// If a session row exists it must be exactly ours (not a partial write
		// or a reused sid). An absent row means stale cleanup already removed
		// it; orphaned locks/sustained entries are still cleaned under the
		// per-transaction session guard.
		own, _ := m.sessionJSON.Load().([]byte)
		if len(own) == 0 {
			return nil
		}
		if hasLegacy && (len(initialLegacy) != 8 || m.parseInt64(initialLegacy) >= time.Now().Add(-5*time.Minute).Unix()) {
			return nil
		}
		if len(initialSess) != 0 || len(initialInfo) != 0 {
			if len(initialSess) != 8 || len(initialInfo) == 0 ||
				!bytes.Equal(initialInfo, own) || m.parseInt64(initialSess) > m.expireTime()+5 {
				return nil
			}
		}
	}
	sessionChangedInTx := func(tx *kvTxn, touch bool) bool {
		if !epochOK() {
			return true
		}
		vals := tx.gets(m.sessionKey(sid), m.sessionInfoKey(sid), m.legacySessionKey(sid))
		curSess, curInfo, curLegacy := vals[0], vals[1], vals[2]
		if !bytes.Equal(curSess, initialSess) || !bytes.Equal(curInfo, initialInfo) ||
			!bytes.Equal(curLegacy, initialLegacy) {
			return true
		}
		if touch {
			// Include the session and legacy-session keys in the write set so
			// backends that only detect write-write conflicts (TiKV) retry when
			// a session (or legacy session) is refreshed or created concurrently.
			if len(curSess) > 0 {
				tx.set(m.sessionKey(sid), curSess)
			} else {
				tx.delete(m.sessionKey(sid))
			}
			if len(curLegacy) > 0 {
				tx.set(m.legacySessionKey(sid), curLegacy)
			} else {
				tx.delete(m.legacySessionKey(sid))
			}
		}
		return false
	}
	guardInTx := func(tx *kvTxn) bool { return sessionChangedInTx(tx, true) }
	// release locks
	ctx := Background()
	if flocks, err := m.scanValues(ctx, m.fmtKey("F"), -1, nil); err == nil {
		for k, v := range flocks {
			if len(k) != 9 || len(v)%17 != 0 {
				logger.Warnf("Skip invalid flock key/value: len(k)=%d len(v)=%d", len(k), len(v))
				continue
			}
			ls := unmarshalFlock(v)
			for o := range ls {
				if o.sid == sid {
					var changed bool
					if err = m.txn(ctx, func(tx *kvTxn) error {
						changed = false
						if guardInTx(tx) {
							changed = true
							return nil
						}
						v := tx.get([]byte(k))
						if len(v)%17 != 0 {
							return nil
						}
						ls := unmarshalFlock(v)
						delete(ls, o)
						if len(ls) > 0 {
							tx.set([]byte(k), marshalFlock(ls))
						} else {
							tx.delete([]byte(k))
						}
						return nil
					}); err != nil {
						logger.Warnf("Delete flock with sid %d: %s", sid, err)
						fail = true
					} else if changed {
						return nil
					}
				}
			}
		}
	} else {
		logger.Warnf("Scan flock with sid %d: %s", sid, err)
		fail = true
	}

	if plocks, err := m.scanValues(ctx, m.fmtKey("P"), -1, nil); err == nil {
		for k, v := range plocks {
			if len(k) != 9 || !validPlockBuffer(v) {
				logger.Warnf("Skip invalid plock key/value: len(k)=%d len(v)=%d", len(k), len(v))
				continue
			}
			ls := unmarshalPlock(v)
			for o := range ls {
				if o.sid == sid {
					var changed bool
					if err = m.txn(ctx, func(tx *kvTxn) error {
						changed = false
						if guardInTx(tx) {
							changed = true
							return nil
						}
						v := tx.get([]byte(k))
						if !validPlockBuffer(v) {
							return nil
						}
						ls := unmarshalPlock(v)
						delete(ls, o)
						if len(ls) > 0 {
							tx.set([]byte(k), marshalPlock(ls))
						} else {
							tx.delete([]byte(k))
						}
						return nil
					}); err != nil {
						logger.Warnf("Delete plock with sid %d: %s", sid, err)
						fail = true
					} else if changed {
						return nil
					}
				}
			}
		}
	} else {
		logger.Warnf("Scan plock with sid %d: %s", sid, err)
		fail = true
	}

	if keys, err := m.scanKeys(ctx, m.fmtKey("SS", sid)); err == nil {
		for _, key := range keys {
			if len(key) != 18 {
				logger.Warnf("Skip invalid sustained key len=%d for sid %d", len(key), sid)
				continue
			}
			inode := m.decodeInode(key[10:]) // "SS" + sid
			sessChanged, derr := m.doDeleteSustainedInodeIf(sid, inode, guardInTx)
			if derr != nil {
				logger.Warnf("Delete sustained inode %d of sid %d: %s", inode, sid, derr)
				fail = true
			} else if sessChanged {
				return nil
			}
		}
	} else {
		logger.Warnf("Scan sustained with sid %d: %s", sid, err)
		fail = true
	}

	if fail {
		return fmt.Errorf("failed to clean up sid %d", sid)
	}
	return m.txn(ctx, func(tx *kvTxn) error {
		if sessionChangedInTx(tx, false) {
			return nil
		}
		tx.delete(m.sessionKey(sid))
		tx.delete(m.legacySessionKey(sid))
		tx.delete(m.sessionInfoKey(sid))
		// Keep any ack key (including one written concurrently after this
		// cleanup) until cleanupStatsAck reclaims it after the grace period.
		// Self-close writes the tombstone too: deleteStatsAck removes it on
		// success, and if that fails or the deadline expires the tombstone is
		// the GC path for the ack keys.
		now := statsNow().Unix()
		tomb := m.statsAckTombstoneKey(sid)
		tombRaw := tx.get(tomb)
		if _, mask, spaceToken, inodesToken, reclaim := parseStatsReclaim(tombRaw); reclaim {
			if ts, ok := parseTombstoneTime(tombRaw); ok {
				tx.delete(m.statsTombstoneExpiryKey(ts, sid))
			}
			// Preserve tokens already reclaimed from earlier ack keys so a
			// pending retry cannot be applied a second time.
			tx.set(tomb, packStatsReclaim(now, mask, spaceToken, inodesToken))
			tx.set(m.statsTombstoneExpiryKey(now, sid), []byte{1})
		} else if ts, ok := parseTombstoneTime(tombRaw); ok {
			tx.delete(m.statsTombstoneExpiryKey(ts, sid))
			tx.set(tomb, m.packInt64(now))
			tx.set(m.statsTombstoneExpiryKey(now, sid), []byte{1})
		} else if len(tombRaw) == 0 {
			tx.set(tomb, m.packInt64(now))
			tx.set(m.statsTombstoneExpiryKey(now, sid), []byte{1})
		} // else: unknown future tombstone format, leave untouched
		if m.getFormat().ChangeLog {
			m.genLog(tx, time.Now(), "CLEANSESSION(%d)", sid)
		}
		return nil
	})
}

func validPlockBuffer(buf []byte) bool {
	for len(buf) > 0 {
		if len(buf) < 20 {
			return false
		}
		n := int(binary.BigEndian.Uint32(buf[16:20]))
		if n < 0 || n > len(buf)-20 {
			return false
		}
		buf = buf[20+n:]
	}
	return true
}

func (m *kvMeta) doFindStaleSessions(limit int) ([]uint64, error) {
	ctx := Background()
	vals, err := m.scanValues(ctx, m.fmtKey("SE"), limit, func(k, v []byte) bool {
		if len(k) != 10 || len(v) != 8 {
			return false
		}
		return m.parseInt64(v) < time.Now().Unix()
	})
	if err != nil {
		return nil, err
	}
	sids := make([]uint64, 0, len(vals))
	for k := range vals {
		sids = append(sids, m.parseSid(k))
	}
	limit -= len(sids)
	if limit <= 0 {
		return sids, nil
	}

	// check clients with version before 1.0-beta3 as well
	vals, err = m.scanValues(ctx, m.fmtKey("SH"), limit, func(k, v []byte) bool {
		if len(k) != 10 || len(v) != 8 {
			return false
		}
		return m.parseInt64(v) < time.Now().Add(time.Minute*-5).Unix()
	})
	if err != nil {
		logger.Errorf("Scan stale legacy sessions: %s", err)
		return sids, nil
	}
	for k := range vals {
		sids = append(sids, m.parseSid(k))
	}
	return sids, nil
}

func (m *kvMeta) getSession(sid uint64, detail bool) (*Session, error) {
	info, err := m.get(m.sessionInfoKey(sid))
	if err != nil {
		return nil, err
	}
	if info == nil {
		info = []byte("{}")
	}
	var s Session
	if err = json.Unmarshal(info, &s); err != nil {
		return nil, fmt.Errorf("corrupted session info; json error: %s", err)
	}
	s.Sid = sid
	if detail {
		ctx := Background()
		inodes, err := m.scanKeys(ctx, m.fmtKey("SS", sid))
		if err != nil {
			return nil, err
		}
		s.Sustained = make([]Ino, 0, len(inodes))
		for _, sinode := range inodes {
			inode := m.decodeInode(sinode[10:]) // "SS" + sid
			s.Sustained = append(s.Sustained, inode)
		}
		flocks, err := m.scanValues(ctx, m.fmtKey("F"), -1, nil)
		if err != nil {
			return nil, err
		}
		for k, v := range flocks {
			inode := m.decodeInode([]byte(k[1:])) // "F"
			ls := unmarshalFlock(v)
			for o, l := range ls {
				if o.sid == sid {
					s.Flocks = append(s.Flocks, Flock{inode, o.sid, string(l)})
				}
			}
		}
		plocks, err := m.scanValues(ctx, m.fmtKey("P"), -1, nil)
		if err != nil {
			return nil, err
		}
		for k, v := range plocks {
			inode := m.decodeInode([]byte(k[1:])) // "P"
			ls := unmarshalPlock(v)
			for o, l := range ls {
				if o.sid == sid {
					s.Plocks = append(s.Plocks, Plock{inode, o.sid, loadLocks(l)})
				}
			}
		}
	}
	return &s, nil
}

func (m *kvMeta) GetSession(sid uint64, detail bool) (*Session, error) {
	var legacy bool
	value, err := m.get(m.sessionKey(sid))
	if err == nil && value == nil {
		legacy = true
		value, err = m.get(m.legacySessionKey(sid))
	}
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, fmt.Errorf("session not found: %d", sid)
	}
	s, err := m.getSession(sid, detail)
	if err != nil {
		return nil, err
	}
	s.Expire = time.Unix(m.parseInt64(value), 0)
	if legacy {
		s.Expire = s.Expire.Add(time.Minute * 5)
	}
	return s, nil
}

func (m *kvMeta) ListSessions() ([]*Session, error) {
	ctx := Background()
	vals, err := m.scanValues(ctx, m.fmtKey("SE"), -1, nil)
	if err != nil {
		return nil, err
	}
	sessions := make([]*Session, 0, len(vals))
	for k, v := range vals {
		s, err := m.getSession(m.parseSid(k), false)
		if err != nil {
			logger.Errorf("get session: %s", err)
			continue
		}
		s.Expire = time.Unix(m.parseInt64(v), 0)
		sessions = append(sessions, s)
	}

	// add clients with version before 1.0-beta3 as well
	vals, err = m.scanValues(ctx, m.fmtKey("SH"), -1, nil)
	if err != nil {
		logger.Errorf("Scan legacy sessions: %s", err)
		return sessions, nil
	}
	for k, v := range vals {
		s, err := m.getSession(m.parseSid(k), false)
		if err != nil {
			logger.Errorf("Get legacy session: %s", err)
			continue
		}
		s.Expire = time.Unix(m.parseInt64(v), 0).Add(time.Minute * 5)
		sessions = append(sessions, s)
	}
	return sessions, nil
}

func (m *kvMeta) genLog(tx *kvTxn, ts time.Time, op string, args ...any) {
	if !m.getFormat().ChangeLog {
		return
	}
	m.doGenLog(tx, ts, op, args...)
}

func (m *kvMeta) doGenLog(tx *kvTxn, ts time.Time, op string, args ...any) {
	id := tx.id()
	if id == 0 {
		return
	}
	op = fmt.Sprintf(op, args...)
	ns := ts.UnixNano()
	log := fmt.Sprintf("%d.%09d|%s|(%d,%d)", ns/1e9, ns%1e9, op, m.sid, m.getTxnId())
	tx.set(m.logKey(id), []byte(log))
}

const changelogProbeFallbacks = 5

func (m *kvMeta) findLastLogKey(tx *kvTxn) uint64 {
	scanRange := func(beginID, endID uint64) uint64 {
		var maxKey uint64
		m.scanLogRange(tx, beginID, endID, true, func(id uint64, k, v []byte) bool {
			if id > maxKey {
				maxKey = id
			}
			return true
		})
		return maxKey
	}

	upper := tx.id()
	if upper == 0 {
		return scanRange(0, ^uint64(0))
	}

	beginID := m.client.rewind(upper, 1)
	endID := upper
	for i := 0; i <= changelogProbeFallbacks; i++ {
		if maxKey := scanRange(beginID, endID); maxKey != 0 {
			return maxKey
		}
		endID = beginID
		beginID = m.client.rewind(beginID, 1<<i)
	}

	return scanRange(0, ^uint64(0))
}

func (m *kvMeta) ScanChangelog(ctx Context, last int64, handler func(ver int64, entry string) error) error {
	if last == 0 {
		_ = m.client.txn(ctx, func(kt *kvTxn) error {
			last = int64(m.findLastLogKey(kt))
			return nil
		}, 0)
		logger.Infof("last version is %d", last)
	}
	saw := make(map[uint64]uint32)
	for {
		if ctx.Canceled() {
			return context.Canceled
		}
		err := m.client.simpleTxn(context.Background(), func(kt *kvTxn) error {
			var err error
			beginID := m.client.rewind(uint64(last), 1)
			now := uint32(time.Now().Unix())
			m.scanLogRange(kt, beginID, ^uint64(0), false, func(id uint64, k, v []byte) bool {
				if saw[id] == 0 {
					saw[id] = now
					last = int64(id)
					if e := handler(int64(id), string(v)); e != nil {
						logger.Errorf("Handle changelog %d: %s", id, e)
						err = e
						return false
					}
				}
				return true
			})
			return err
		}, 0)
		if err != nil {
			logger.Errorf("Scan changelog: %s", err)
			return err
		}
		now := uint32(time.Now().Unix())
		for k, t := range saw {
			if t+60 < now {
				delete(saw, k)
			}
		}
		time.Sleep(time.Second)
	}
}

func (m *kvMeta) doCleanupChangelog(ctx Context, maxAge time.Duration, maxLines int64) error {
	if maxAge <= 0 && maxLines <= 0 {
		return nil
	}

	var lineDeleteCount int64
	if maxLines > 0 {
		var total int64
		err := m.client.simpleTxn(ctx, func(kt *kvTxn) error {
			m.scanLogRange(kt, 0, ^uint64(0), true, func(id uint64, k, v []byte) bool {
				total++
				return true
			})
			return nil
		}, 0)
		if err != nil {
			return err
		}
		if total == 0 {
			return nil
		}
		if total > maxLines {
			lineDeleteCount = total - maxLines
		}
	}

	var cutoff time.Time
	if maxAge > 0 {
		cutoff = time.Now().Add(-maxAge)
	}

	const batchLimit = 1000
	var deleted int64
	var scanned int64
	startID := uint64(0)

	for {
		var batch [][]byte
		done := false
		var nextStartID uint64

		err := m.client.simpleTxn(ctx, func(kt *kvTxn) error {
			m.scanLogRange(kt, startID, ^uint64(0), maxAge <= 0, func(id uint64, k, v []byte) bool {
				if len(batch) >= batchLimit {
					return false
				}
				nextStartID = id + 1
				scanned++
				var expired bool
				if maxAge > 0 {
					t, e := parseChangelogTime(string(v))
					expired = e == nil && t.Before(cutoff)
				}
				overLimit := lineDeleteCount > 0 && scanned <= lineDeleteCount
				if !expired && !overLimit {
					done = true
					return false
				}
				batch = append(batch, k)
				return true
			})
			return nil
		}, 0)
		if err != nil {
			return err
		}
		if len(batch) > 0 {
			if e := m.client.txn(ctx, func(tx *kvTxn) error {
				for _, k := range batch {
					tx.delete(k)
				}
				return nil
			}, 0); e != nil {
				return e
			}
			deleted += int64(len(batch))
		}
		if nextStartID > startID {
			startID = nextStartID
		}

		if done || len(batch) < batchLimit {
			break
		}
	}

	if deleted > 0 {
		logger.Infof("cleaned up %d changelog entries from TKV", deleted)
	}
	return nil
}

func (m *kvMeta) shouldRetry(err error) bool {
	return m.client.shouldRetry(err)
}

func (m *kvMeta) txn(ctx Context, f func(tx *kvTxn) error, inodes ...Ino) error {
	if m.conf.ReadOnly {
		return syscall.EROFS
	}
	start := time.Now()
	defer func() { m.txDist.Observe(time.Since(start).Seconds()) }()
	defer m.txBatchLock(inodes...)()
	var (
		lastErr error
		method  txMethod
	)

	maxRetry := 50
	if val := ctx.Value(txMaxRetryKey{}); val != nil {
		maxRetry = val.(int)
	}
	for i := 0; i < maxRetry; i++ {
		if ctx.Canceled() {
			logger.Warnf("Transaction %s interrupted after %s, tried %d, inodes: %v", method.name(ctx), time.Since(start), i+1, inodes)
			return syscall.EINTR
		}
		err := m.client.txn(ctx, f, i)
		if eno, ok := err.(syscall.Errno); ok && eno == 0 {
			err = nil
		}
		if err != nil && m.shouldRetry(err) {
			m.txRestart.WithLabelValues(method.name(ctx)).Add(1)
			logger.Debugf("Transaction failed, restart it (tried %d): %s", i+1, err)
			lastErr = err
			time.Sleep(time.Millisecond * time.Duration(rand.Int()%((i+1)*(i+1))))
			continue
		} else if err == nil && i > 1 {
			logger.Warnf("Transaction succeeded after %d tries (%s), inodes: %v, method: %s, error: %s", i+1, time.Since(start), inodes, method.name(ctx), lastErr)
		}
		return err
	}
	logger.Warnf("Already tried %d times, returning: %s", maxRetry, lastErr)
	return lastErr
}

func (m *kvMeta) setValue(key, value []byte) error {
	return m.txn(Background(), func(tx *kvTxn) error {
		tx.set(key, value)
		return nil
	})
}

func (m *kvMeta) getCounter(name string) (int64, error) {
	buf, err := m.get(m.counterKey(name))
	return parseCounter(buf), err
}

func (m *kvMeta) incrCounter(name string, value int64) (int64, error) {
	return m.incrCounterCtx(Background(), name, value)
}

func (m *kvMeta) incrCounterCtx(ctx Context, name string, value int64) (int64, error) {
	var new int64
	key := m.counterKey(name)
	ctx = ctx.WithValue(txMethodKey{}, "incrCounter:"+name)
	err := m.txn(ctx, func(tx *kvTxn) error {
		new = tx.incrBy(key, value)
		m.genLog(tx, time.Now(), "INCR_COUNTER(%s,%d)", logEncode2(name), value)
		return nil
	})
	return new, err
}

// incrStatsCounter applies a flush delta idempotently: the token is stored
// next to the counter in the same transaction, so retrying the same pending
// delta after an ambiguous commit returns the current value without adding it
// again. tokenp may be rotated when a stale token is known to be uncommitted;
// maybeCommitted records whether a transaction callback reached the commit
// path and therefore makes the delta's outcome uncertain.
func (m *kvMeta) incrStatsCounter(ctx Context, name string, value int64, tokenp *int64, maybeCommitted *bool) (int64, error) {
	var new int64
	key := m.counterKey(name)
	sid := m.statsAckSid()
	ackKey := m.statsAckKey(sid, name)
	ctx = ctx.WithValue(txMethodKey{}, "incrStatsCounter:"+name)
	token := *tokenp
	reachedCommit := false
	err := m.txn(ctx, func(tx *kvTxn) error {
		vals := tx.gets(ackKey, key)
		ack, cur := vals[0], vals[1]
		if parseStatsAckToken(ack) == token {
			if m.isLocalStatsSid(sid) {
				// Refresh the liveness timestamp (and clear a reclaimed flag)
				// while the owning process is still retrying this token.
				tx.set(ackKey, packLocalStatsAck(token, statsNow().Unix()))
			}
			new = parseCounter(cur)
			return nil
		}
		// If the ack was already reclaimed after an ambiguous commit, its
		// token is recorded in the reclaim marker; treat it as applied.
		if len(ack) == 0 && sid > 0 {
			if _, mask, spaceToken, inodesToken, ok := parseStatsReclaim(tx.get(m.statsAckTombstoneKey(sid))); ok {
				bit, reclaimedToken := 2, inodesToken
				if name == usedSpace {
					bit, reclaimedToken = 1, spaceToken
				}
				if mask&bit != 0 && reclaimedToken == token {
					new = parseCounter(cur)
					return nil
				}
			}
			if statsTokenExpired(token, statsNow()) {
				if maybeCommitted == nil || *maybeCommitted {
					// The token outlived its reclaim marker after a
					// transaction callback may have committed. Replaying
					// could double count, so report and recalibrate.
					return errStatsFlushUncertain
				}
				// No callback ever reached commit for this pending delta, so
				// it is definitely uncommitted. Give the safe retry a fresh
				// token whose dedup evidence will live through the wake-up.
				token = newStatsFlushToken()
				*tokenp = token
			}
		}
		new = parseCounter(cur)
		if value != 0 {
			new += value
			tx.set(key, packCounter(new))
		}
		if m.isLocalStatsSid(sid) {
			tx.set(ackKey, packLocalStatsAck(token, statsNow().Unix()))
		} else {
			tx.set(ackKey, packCounter(token))
		}
		m.genLog(tx, time.Now(), "INCR_COUNTER(%s,%d)", logEncode2(name), value)
		reachedCommit = true
		return nil
	})
	if reachedCommit && maybeCommitted != nil && err != nil && !m.shouldRetry(err) {
		// Retryable backend errors are explicit rollbacks, so the delta is
		// definitely uncommitted; only an ambiguous error makes it uncertain.
		*maybeCommitted = true
	}
	return new, err
}

func (m *kvMeta) setIfSmall(name string, value, diff int64) (bool, error) {
	var changed bool
	key := m.counterKey(name)
	err := m.txn(Background().WithValue(txMethodKey{}, "setIfSmall:"+name), func(tx *kvTxn) error {
		changed = false
		if m.parseInt64(tx.get(key)) > value-diff {
			return nil
		} else {
			changed = true
			tx.set(key, m.packInt64(value))
			m.genLog(tx, time.Now(), "SET(%s,%d)", logEncode2(name), value)
			return nil
		}
	})

	return changed, err
}

func (m *kvMeta) deleteKeys(keys ...[]byte) error {
	if len(keys) == 0 {
		return nil
	}
	return m.txn(Background(), func(tx *kvTxn) error {
		for _, key := range keys {
			tx.delete(key)
		}
		return nil
	})
}

func (m *kvMeta) doLookup(ctx Context, parent Ino, name string, inode *Ino, attr *Attr) syscall.Errno {
	return errno(m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		buf := tx.get(m.entryKey(parent, name))
		if buf == nil {
			return syscall.ENOENT
		}
		foundType, foundIno := m.parseEntry(buf)
		*inode = foundIno
		if attr == nil {
			return nil // found inode but caller doesn't want attr
		}
		if m.conf.OpenCache > 0 && m.of.Check(foundIno, attr) {
			return nil
		}
		a := tx.get(m.inodeKey(foundIno))
		if a != nil {
			m.parseAttr(a, attr)
			m.of.Update(foundIno, attr)
		} else {
			logger.Warnf("no attribute for inode %d (%d, %s)", foundIno, parent, name)
			*attr = Attr{Typ: foundType}
		}
		return nil
	}, 0))
}

func (m *kvMeta) doGetAttr(ctx Context, inode Ino, attr *Attr) syscall.Errno {
	return errno(m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		val := tx.get(m.inodeKey(inode))
		if val == nil {
			return syscall.ENOENT
		}
		m.parseAttr(val, attr)
		return nil
	}, 0))
}

func (m *kvMeta) doSetAttr(ctx Context, inode Ino, set uint16, sugidclearmode uint8, attr *Attr, oldAttr *Attr) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		var cur Attr
		a := tx.get(m.inodeKey(inode))
		if a == nil {
			return syscall.ENOENT
		}
		m.parseAttr(a, &cur)
		if oldAttr != nil {
			*oldAttr = cur
		}
		if cur.Parent > TrashInode {
			return syscall.EPERM
		}
		now := time.Now()

		rule, err := m.getACL(tx, cur.AccessACL)
		if err != nil {
			return err
		}

		rule = rule.Dup()
		dirtyAttr, st := m.mergeAttr(ctx, inode, set, &cur, attr, now, rule)
		if st != 0 {
			return st
		}
		if dirtyAttr == nil {
			return nil
		}

		dirtyAttr.AccessACL, err = m.insertACL(tx, rule)
		if err != nil {
			return err
		}

		dirtyAttr.Ctime = now.Unix()
		dirtyAttr.Ctimensec = uint32(now.Nanosecond())
		tx.set(m.inodeKey(inode), m.marshal(dirtyAttr))
		*attr = *dirtyAttr
		m.genLog(tx, now, "SETATTR(%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d)", inode, set, sugidclearmode, attr.Uid, attr.Gid, attr.Mode, attr.Flags, attr.Atime, attr.Mtime, attr.Atimensec, attr.Mtimensec, attr.Ctime, attr.Ctimensec, attr.AccessACL)
		return nil
	}, inode))
}

func (m *kvMeta) doTruncate(ctx Context, inode Ino, flags uint8, length uint64, delta *dirStat, attr *Attr, skipPermCheck bool) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		*delta = dirStat{}
		a := tx.get(m.inodeKey(inode))
		if a == nil {
			return syscall.ENOENT
		}
		t := Attr{}
		m.parseAttr(a, &t)
		if t.Typ != TypeFile || t.Flags&(FlagImmutable|t.Flags&FlagAppend) != 0 || (flags == 0 && t.Parent > TrashInode) {
			return syscall.EPERM
		}
		if !skipPermCheck {
			if st := m.Access(ctx, inode, MODE_MASK_W, &t); st != 0 {
				return st
			}
		}
		if length == t.Length {
			*attr = t
			return nil
		}
		delta.length = int64(length) - int64(t.Length)
		delta.space = align4K(length) - align4K(t.Length)
		if err := m.checkQuota(ctx, delta.space, 0, t.Uid, t.Gid, m.getParents(tx, inode, t.Parent)...); err != 0 {
			return err
		}
		var left, right = t.Length, length
		if left > right {
			right, left = left, right
		}
		if right/ChunkSize-left/ChunkSize > 1 {
			buf := marshalSlice(0, 0, 0, 0, ChunkSize)
			tx.scan(m.chunkKey(inode, uint32(left/ChunkSize)+1), m.chunkKey(inode, uint32(right/ChunkSize)),
				false, func(k, v []byte) bool {
					tx.set(k, append(v, buf...))
					return true
				})
		}
		l := uint32(right - left)
		if right > (left/ChunkSize+1)*ChunkSize {
			l = ChunkSize - uint32(left%ChunkSize)
		}
		tx.append(m.chunkKey(inode, uint32(left/ChunkSize)), marshalSlice(uint32(left%ChunkSize), 0, 0, 0, l))
		if right > (left/ChunkSize+1)*ChunkSize && right%ChunkSize > 0 {
			tx.append(m.chunkKey(inode, uint32(right/ChunkSize)), marshalSlice(0, 0, 0, 0, uint32(right%ChunkSize)))
		}
		oldLength := t.Length
		t.Length = length
		now := time.Now()
		t.Mtime = now.Unix()
		t.Mtimensec = uint32(now.Nanosecond())
		t.Ctime = now.Unix()
		t.Ctimensec = uint32(now.Nanosecond())
		tx.set(m.inodeKey(inode), m.marshal(&t))
		*attr = t
		m.genLog(tx, now, "TRUNCATE(%d,%d,%d,%d)", inode, oldLength, length, flags)
		return nil
	}, inode))
}

func (m *kvMeta) doFallocate(ctx Context, inode Ino, mode uint8, off uint64, size uint64, delta *dirStat, attr *Attr) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		*delta = dirStat{}
		a := tx.get(m.inodeKey(inode))
		if a == nil {
			return syscall.ENOENT
		}
		t := Attr{}
		m.parseAttr(a, &t)
		if t.Typ == TypeFIFO {
			return syscall.EPIPE
		}
		if t.Typ != TypeFile || (t.Flags&FlagImmutable) != 0 {
			return syscall.EPERM
		}
		if st := m.Access(ctx, inode, MODE_MASK_W, &t); st != 0 {
			return st
		}
		if (t.Flags&FlagAppend) != 0 && (mode&^fallocKeepSize) != 0 {
			return syscall.EPERM
		}
		length := t.Length
		if off+size > t.Length {
			if mode&fallocKeepSize == 0 {
				length = off + size
			}
		}

		old := t.Length
		delta.length = int64(length) - int64(t.Length)
		delta.space = align4K(length) - align4K(t.Length)
		if err := m.checkQuota(ctx, delta.space, 0, t.Uid, t.Gid, m.getParents(tx, inode, t.Parent)...); err != 0 {
			return err
		}
		t.Length = length
		now := time.Now()
		t.Mtime = now.Unix()
		t.Mtimensec = uint32(now.Nanosecond())
		t.Ctime = now.Unix()
		t.Ctimensec = uint32(now.Nanosecond())
		tx.set(m.inodeKey(inode), m.marshal(&t))
		if mode&(fallocZeroRange|fallocPunchHole) != 0 && off < old {
			off, size := off, size
			if off+size > old {
				size = old - off
			}
			for size > 0 {
				indx := uint32(off / ChunkSize)
				coff := off % ChunkSize
				l := size
				if coff+size > ChunkSize {
					l = ChunkSize - coff
				}
				tx.append(m.chunkKey(inode, indx), marshalSlice(uint32(coff), 0, 0, 0, uint32(l)))
				off += l
				size -= l
			}
		}
		*attr = t
		m.genLog(tx, now, "FALLOCATE(%d,%d,%d,%d)", inode, off, size, mode)
		return nil
	}, inode))
}

func (m *kvMeta) doReadlink(ctx Context, inode Ino, noatime bool) (atime int64, target []byte, err error) {
	if noatime {
		target, err = m.get(m.symKey(inode))
		return
	}

	attr := &Attr{}
	now := time.Now()
	err = m.txn(ctx, func(tx *kvTxn) error {
		rs := tx.gets(m.inodeKey(inode), m.symKey(inode))
		if rs[0] == nil {
			return syscall.ENOENT
		}
		m.parseAttr(rs[0], attr)
		if attr.Typ != TypeSymlink {
			return syscall.EINVAL
		}
		if rs[1] == nil {
			return syscall.EIO
		}
		target = rs[1]
		if !m.atimeNeedsUpdate(attr, now) {
			atime = attr.Atime*int64(time.Second) + int64(attr.Atimensec)
			return nil
		}
		attr.Atime = now.Unix()
		attr.Atimensec = uint32(now.Nanosecond())
		atime = now.UnixNano()
		tx.set(m.inodeKey(inode), m.marshal(attr))
		m.genLog(tx, now, "ACCESS(%d)", inode)
		return nil
	}, inode)
	return
}

func (m *kvMeta) doMknod(ctx Context, parent Ino, name string, _type uint8, mode, cumask uint16, path string, inode *Ino, attr *Attr) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		var pattr Attr
		rs := tx.gets(m.inodeKey(parent), m.entryKey(parent, name))
		if rs[0] == nil {
			return syscall.ENOENT
		}
		m.parseAttr(rs[0], &pattr)
		ihGid := m.inheritGid(ctx, _type, pattr.Gid, pattr.Mode)
		if m.checkGroupQuota(ctx, uint64(ihGid), align4K(0), 1) {
			return syscall.EDQUOT
		}
		if pattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if pattr.Parent > TrashInode {
			return syscall.ENOENT
		}
		if st := m.Access(ctx, parent, MODE_MASK_W|MODE_MASK_X, &pattr); st != 0 {
			return st
		}
		if (pattr.Flags & FlagImmutable) != 0 {
			return syscall.EPERM
		}
		if (pattr.Flags & FlagSkipTrash) != 0 {
			attr.Flags |= FlagSkipTrash
		}

		buf := rs[1]
		var foundIno Ino
		var foundType uint8
		if buf != nil {
			foundType, foundIno = m.parseEntry(buf)
		} else if m.conf.CaseInsensi {
			if entry := m.resolveCase(ctx, parent, name); entry != nil {
				foundType, foundIno = entry.Attr.Typ, entry.Inode
			}
		}
		if foundIno != 0 {
			if _type == TypeFile || _type == TypeDirectory {
				a := tx.get(m.inodeKey(foundIno))
				if a != nil {
					m.parseAttr(a, attr)
				} else {
					*attr = Attr{Typ: foundType, Parent: parent} // corrupt entry
				}
				*inode = foundIno
			}
			return syscall.EEXIST
		} else if parent == TrashInode { // user's inode is allocated by prefetch, trash inode is allocated on demand
			key := m.counterKey("nextTrash")
			next := tx.incrBy(key, 1)
			*inode = TrashInode + Ino(next)
		}
		mode &= 07777
		if pattr.DefaultACL != aclAPI.None && _type != TypeSymlink {
			// inherit default acl
			if _type == TypeDirectory {
				attr.DefaultACL = pattr.DefaultACL
			}

			// set access acl by parent's default acl
			rule, err := m.getACL(tx, pattr.DefaultACL)
			if err != nil {
				return err
			}

			if rule.IsMinimal() {
				// simple acl as default
				attr.Mode = mode & (0xFE00 | rule.GetMode())
			} else {
				cRule := rule.ChildAccessACL(mode)
				id, err := m.insertACL(tx, cRule)
				if err != nil {
					return err
				}

				attr.AccessACL = id
				attr.Mode = (mode & 0xFE00) | cRule.GetMode()
			}
		} else {
			attr.Mode = mode & ^cumask
		}
		// inherit storage class
		attr.Tier = pattr.Tier

		var updateParent bool
		now := time.Now()
		if parent != TrashInode {
			if _type == TypeDirectory {
				pattr.Nlink++
				if m.conf.SkipDirNlink <= 0 || tx.retry < m.conf.SkipDirNlink {
					updateParent = true
				} else {
					logger.Warnf("Skip updating nlink of directory %d to reduce conflict", parent)
				}
			}
			if updateParent || now.Sub(time.Unix(pattr.Mtime, int64(pattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
				pattr.Mtime = now.Unix()
				pattr.Mtimensec = uint32(now.Nanosecond())
				pattr.Ctime = now.Unix()
				pattr.Ctimensec = uint32(now.Nanosecond())
				updateParent = true
			}
		}
		attr.Atime = now.Unix()
		attr.Atimensec = uint32(now.Nanosecond())
		attr.Mtime = now.Unix()
		attr.Mtimensec = uint32(now.Nanosecond())
		attr.Ctime = now.Unix()
		attr.Ctimensec = uint32(now.Nanosecond())
		attr.Gid = ihGid
		attr.Mode = m.inheritMode(ctx, _type, pattr.Gid, pattr.Mode, attr.Mode)

		tx.set(m.entryKey(parent, name), m.packEntry(_type, *inode))
		if updateParent {
			tx.set(m.inodeKey(parent), m.marshal(&pattr))
		}
		tx.set(m.inodeKey(*inode), m.marshal(attr))
		if _type == TypeSymlink {
			tx.set(m.symKey(*inode), []byte(path))
		}
		if _type == TypeDirectory {
			tx.set(m.dirStatKey(*inode), m.packDirStat(&dirStat{}))
		}
		behavior := ctx.Value(CtxKey("behavior"))
		if behavior == nil {
			behavior = runtime.GOOS
		}
		m.genLog(tx, now, "CREATE(%d,%s,%d,%d,%d,%d,%d,%s,%s,%t):%d", parent, logEncode2(name), ctx.Uid(), ctx.Gid(), _type, mode, cumask, logEncode2(path), behavior, updateParent, *inode)
		return nil
	}, parent))
}

func (m *kvMeta) doUnlink(ctx Context, parent Ino, name string, attr *Attr, skipCheckTrash ...bool) syscall.Errno {
	var trash Ino
	if !(len(skipCheckTrash) == 1 && skipCheckTrash[0]) {
		if st := m.checkTrash(parent, &trash); st != 0 {
			return st
		}
	}

	if attr == nil {
		attr = &Attr{}
	}
	var _type uint8
	var inode Ino
	var opened bool
	var newSpace, newInode int64
	requestedTrash := trash
	err := m.txn(ctx, func(tx *kvTxn) error {
		trash = requestedTrash
		opened = false
		*attr = Attr{}
		newSpace, newInode = 0, 0
		buf := tx.get(m.entryKey(parent, name))
		if buf == nil && m.conf.CaseInsensi {
			if e := m.resolveCase(ctx, parent, name); e != nil {
				name = string(e.Name)
				buf = m.packEntry(e.Attr.Typ, e.Inode)
			}
		}
		if buf == nil {
			return syscall.ENOENT
		}
		_type, inode = m.parseEntry(buf)
		if _type == TypeDirectory {
			return syscall.EPERM
		}
		keys := [][]byte{m.inodeKey(parent), m.inodeKey(inode)}
		if trash > 0 {
			keys = append(keys, m.entryKey(trash, m.trashEntry(parent, inode, name)))
		}
		rs := tx.gets(keys...)
		if rs[0] == nil {
			return syscall.ENOENT
		}
		var pattr Attr
		m.parseAttr(rs[0], &pattr)
		if pattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if st := m.Access(ctx, parent, MODE_MASK_W|MODE_MASK_X, &pattr); st != 0 {
			return st
		}
		if (pattr.Flags&FlagAppend) != 0 || (pattr.Flags&FlagImmutable) != 0 {
			return syscall.EPERM
		}
		opened = false
		now := time.Now()
		if rs[1] != nil {
			m.parseAttr(rs[1], attr)
			if ctx.Uid() != 0 && pattr.Mode&01000 != 0 && ctx.Uid() != pattr.Uid && ctx.Uid() != attr.Uid {
				return syscall.EACCES
			}
			if (attr.Flags&FlagAppend) != 0 || (attr.Flags&FlagImmutable) != 0 {
				return syscall.EPERM
			}
			if (attr.Flags & FlagSkipTrash) != 0 {
				trash = 0
			}
			if trash > 0 && attr.Nlink > 1 && rs[2] != nil {
				trash = 0
			}
			attr.Ctime = now.Unix()
			attr.Ctimensec = uint32(now.Nanosecond())
			if trash == 0 {
				attr.Nlink--
				if _type == TypeFile && attr.Nlink == 0 && m.sid > 0 {
					opened = m.of.IsOpen(inode)
				}
			} else if attr.Parent > 0 {
				attr.Parent = trash
			}
		} else {
			logger.Warnf("no attribute for inode %d (%d, %s)", inode, parent, name)
			trash = 0
		}

		defer func() { m.of.InvalidateChunk(inode, invalidateAttrOnly) }()
		var updateParent bool
		if !parent.IsTrash() && now.Sub(time.Unix(pattr.Mtime, int64(pattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
			pattr.Mtime = now.Unix()
			pattr.Mtimensec = uint32(now.Nanosecond())
			pattr.Ctime = now.Unix()
			pattr.Ctimensec = uint32(now.Nanosecond())
			updateParent = true
		}

		tx.delete(m.entryKey(parent, name))
		if updateParent {
			tx.set(m.inodeKey(parent), m.marshal(&pattr))
		}
		if attr.Nlink > 0 {
			tx.set(m.inodeKey(inode), m.marshal(attr))
			if trash > 0 {
				newSpace, newInode = align4K(0), 1
				if _type == TypeFile {
					newSpace = align4K(attr.Length)
				}
				tx.set(m.entryKey(trash, m.trashEntry(parent, inode, name)), buf)
				if attr.Parent == 0 {
					tx.incrBy(m.parentKey(inode, trash), 1)
				}
			}
			if attr.Parent == 0 {
				tx.incrBy(m.parentKey(inode, parent), -1)
			}
		} else {
			switch _type {
			case TypeFile:
				if opened {
					tx.set(m.inodeKey(inode), m.marshal(attr))
					tx.set(m.sustainedKey(m.sid, inode), []byte{1})
				} else {
					tx.set(m.delfileKey(inode, attr.Length), m.packInt64(now.Unix()))
					tx.delete(m.inodeKey(inode))
					newSpace, newInode = -align4K(attr.Length), -1
				}
			case TypeSymlink:
				tx.delete(m.symKey(inode))
				fallthrough
			default:
				tx.delete(m.inodeKey(inode))
				newSpace, newInode = -align4K(0), -1
			}
			tx.deleteKeys(m.xattrKey(inode, ""))
			if attr.Parent == 0 {
				tx.deleteKeys(m.fmtKey("A", inode, "P"))
			}
		}
		m.genLog(tx, now, "UNLINK(%d,%s,%d,%t,%t):%d", parent, logEncode2(name), trash, opened, updateParent, inode)
		return nil
	}, parent)
	if err == nil {
		if trash == 0 {
			if _type == TypeFile && attr.Nlink == 0 {
				m.fileDeleted(opened, parent.IsTrash(), inode, attr.Length)
			}
			m.updateStats(newSpace, newInode)
			m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, newSpace, newInode)
		} else {
			if _type == TypeFile {
				m.updateDirStat(ctx, trash, int64(attr.Length), newSpace, newInode)
			} else {
				m.updateDirStat(ctx, trash, 0, newSpace, newInode)
			}
		}
	}
	return errno(err)
}

func (m *kvMeta) doBatchUnlink(ctx Context, parent Ino, entries []*Entry, delta *dirStat, skipCheckTrash ...bool) syscall.Errno {
	if len(entries) == 0 {
		return 0
	}
	// Each entry averages ~6 tx operations, so batch size should be 10000/6
	maxOps := 10000
	if m.Name() == "etcd" {
		maxOps = 128
	}
	batchNum := maxOps / 6

	type entryInfo struct {
		name      string
		inode     Ino
		typ       uint8
		trash     Ino
		attr      *Attr
		trashName string
		buf       []byte
	}
	type dNode struct {
		opened bool
		length uint64
	}
	skipFlags := ignoreAttrFlags(ctx)
	for len(entries) > 0 {
		batchSize := batchNum
		if batchSize > len(entries) {
			batchSize = len(entries)
		}
		batch := entries[:batchSize]
		entries = entries[batchSize:]
		var trash Ino
		if len(skipCheckTrash) == 0 || !skipCheckTrash[0] {
			if st := m.checkTrash(parent, &trash); st != 0 {
				return st
			}
		}

		var entryInfos []*entryInfo
		var batchDirLength, batchDirSpace, batchDirInodes int64
		var batchTrashLength, batchTrashSpace, batchTrashInodes int64
		var batchFsSpace, batchFsInodes int64
		var deltas ugQuotaDeltas
		var delNodes map[Ino]*dNode

		err := m.txn(ctx, func(tx *kvTxn) error {
			batchDirLength, batchDirSpace, batchDirInodes = 0, 0, 0
			batchTrashLength, batchTrashSpace, batchTrashInodes = 0, 0, 0
			batchFsSpace, batchFsInodes = 0, 0
			deltas = make(ugQuotaDeltas)
			delNodes = make(map[Ino]*dNode)
			pbuf := tx.get(m.inodeKey(parent))
			if pbuf == nil {
				return syscall.ENOENT
			}
			var pattr Attr
			m.parseAttr(pbuf, &pattr)
			if pattr.Typ != TypeDirectory {
				return syscall.ENOTDIR
			}
			if st := m.Access(ctx, parent, MODE_MASK_W|MODE_MASK_X, &pattr); st != 0 {
				return st
			}
			if !skipFlags && ((pattr.Flags&FlagAppend) != 0 || (pattr.Flags&FlagImmutable) != 0) {
				return syscall.EPERM
			}

			entryInfos = make([]*entryInfo, 0, len(batch))
			now := time.Now()
			keys := make([][]byte, 0, len(batch))
			for _, entry := range batch {
				keys = append(keys, m.entryKey(parent, string(entry.Name)))
			}
			vals := tx.gets(keys...)
			for idx, entry := range batch {
				if vals[idx] == nil {
					continue
				}
				typ, ino := m.parseEntry(vals[idx])
				if ino != entry.Inode || typ == TypeDirectory || (entry.Attr != nil && typ != entry.Attr.Typ) {
					continue
				}
				info := entryInfo{
					name:  string(entry.Name),
					inode: ino,
					typ:   typ,
					trash: trash,
					buf:   vals[idx],
				}
				entryInfos = append(entryInfos, &info)
			}

			// Collect unique inodes
			inodesSet := make(map[Ino]struct{}, len(entryInfos))
			for _, info := range entryInfos {
				if _, ok := inodesSet[info.inode]; !ok {
					inodesSet[info.inode] = struct{}{}
				}
			}

			// Load inode attrs for all distinct inodes
			if len(inodesSet) > 0 {
				inodesList := make([]Ino, 0, len(inodesSet))
				keys := make([][]byte, 0, len(inodesSet))
				for ino := range inodesSet {
					inodesList = append(inodesList, ino)
					keys = append(keys, m.inodeKey(ino))
				}
				rs := tx.gets(keys...)
				nodeMap := make(map[Ino]*Attr, len(inodesList))
				for i, v := range rs {
					if v == nil {
						continue
					}
					var a Attr
					m.parseAttr(v, &a)
					nodeMap[inodesList[i]] = &a
				}

				// Iterate all target entries, apply basic checks and build info
				for _, info := range entryInfos {
					attr, ok := nodeMap[info.inode]
					if !ok {
						info.trash = 0
						info.attr = nil
						continue
					}
					if ctx.Uid() != 0 && pattr.Mode&01000 != 0 && ctx.Uid() != pattr.Uid && ctx.Uid() != attr.Uid {
						return syscall.EACCES
					}
					if !skipFlags && ((attr.Flags&FlagAppend) != 0 || (attr.Flags&FlagImmutable) != 0) {
						return syscall.EPERM
					}
					if (attr.Flags & FlagSkipTrash) != 0 {
						info.trash = 0
					}
					info.attr = attr
				}
			}

			// Check trash entries for hard links
			for _, info := range entryInfos {
				if info.attr == nil {
					continue
				}
				if info.trash > 0 && info.attr.Nlink > 1 {
					info.trashName = m.trashEntry(parent, info.inode, info.name)
					trashEntryKey := m.entryKey(info.trash, info.trashName)
					if tx.get(trashEntryKey) != nil {
						info.trash = 0
					}
				}
				// Update ctime
				info.attr.Ctime = now.Unix()
				info.attr.Ctimensec = uint32(now.Nanosecond())
				if info.trash > 0 && info.attr.Parent > 0 {
					info.attr.Parent = info.trash
				}
				if info.trash == 0 && info.attr.Nlink > 0 {
					info.attr.Nlink--
				}
			}

			// Check opened status for all inodes with Nlink == 0 after all decrements
			for _, info := range entryInfos {
				if info.attr != nil && info.trash == 0 && info.attr.Nlink == 0 && info.typ == TypeFile {
					opened := false
					if m.sid > 0 {
						opened = m.of.IsOpen(info.inode)
					}
					delNodes[info.inode] = &dNode{opened, info.attr.Length}
				}
			}

			var updateParent bool
			if !parent.IsTrash() && now.Sub(time.Unix(pattr.Mtime, int64(pattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
				pattr.Mtime = now.Unix()
				pattr.Mtimensec = uint32(now.Nanosecond())
				pattr.Ctime = now.Unix()
				pattr.Ctimensec = uint32(now.Nanosecond())
				updateParent = true
			}

			nowUnix := now.Unix()
			visited := make(map[Ino]bool)
			visited[0] = true // skip dummyNode

			for _, info := range entryInfos {
				tx.delete(m.entryKey(parent, info.name))
				if info.attr == nil {
					continue
				}
				if info.typ == TypeFile {
					batchDirLength -= int64(info.attr.Length)
					batchDirSpace -= align4K(info.attr.Length)
				} else {
					batchDirSpace -= align4K(0)
				}
				batchDirInodes--
				if !visited[info.inode] {
					if info.attr.Nlink > 0 {
						tx.set(m.inodeKey(info.inode), m.marshal(info.attr))
					} else {
						switch info.typ {
						case TypeFile:
							if dnode, ok := delNodes[info.inode]; ok && dnode.opened {
								tx.set(m.inodeKey(info.inode), m.marshal(info.attr))
								tx.set(m.sustainedKey(m.sid, info.inode), []byte{1})
							} else {
								tx.set(m.delfileKey(info.inode, info.attr.Length), m.packInt64(nowUnix))
								tx.delete(m.inodeKey(info.inode))
								batchFsSpace -= align4K(info.attr.Length)
								batchFsInodes--
								deltas.add(&ugQuotaDelta{
									Uid:    info.attr.Uid,
									Gid:    info.attr.Gid,
									Space:  -align4K(info.attr.Length),
									Inodes: -1,
								})
							}
						case TypeSymlink:
							tx.delete(m.symKey(info.inode))
							fallthrough
						default:
							tx.delete(m.inodeKey(info.inode))
							batchFsSpace -= align4K(0)
							batchFsInodes--
							deltas.add(&ugQuotaDelta{
								Uid:    info.attr.Uid,
								Gid:    info.attr.Gid,
								Space:  -align4K(0),
								Inodes: -1,
							})
						}
						// Delete xattrs and parent keys
						tx.deleteKeys(m.xattrKey(info.inode, ""))
						if info.attr.Parent == 0 {
							tx.deleteKeys(m.fmtKey("A", info.inode, "P"))
						}
					}
					m.of.InvalidateChunk(info.inode, invalidateAttrOnly)
				}
				visited[info.inode] = true

				if info.trash > 0 {
					if info.trashName == "" {
						info.trashName = m.trashEntry(parent, info.inode, info.name)
					}
					tx.set(m.entryKey(info.trash, info.trashName), info.buf)
					if info.attr.Parent == 0 {
						tx.incrBy(m.parentKey(info.inode, info.trash), 1)
					}
					if info.typ == TypeFile {
						batchTrashLength += int64(info.attr.Length)
						batchTrashSpace += align4K(info.attr.Length)
					} else {
						batchTrashSpace += align4K(0)
					}
					batchTrashInodes++
				}
				if info.attr.Parent == 0 && info.attr.Nlink > 0 {
					tx.incrBy(m.parentKey(info.inode, parent), -1)
				}
			}

			// Update parent directory if needed
			if updateParent {
				tx.set(m.inodeKey(parent), m.marshal(&pattr))
			}
			if len(entryInfos) > 0 {
				names := make([]string, 0, len(entryInfos))
				inodes := make([]string, 0, len(entryInfos))
				for _, info := range entryInfos {
					names = append(names, logEncode2(info.name))
					inodes = append(inodes, strconv.FormatUint(uint64(info.inode), 10))
				}
				m.genLog(tx, now, "UNLINKBATCH(%d,%s,%d,%t):%s", parent, strings.Join(names, ","), trash, updateParent, strings.Join(inodes, ","))
			}

			return nil
		}, parent)

		if err != nil {
			return errno(err)
		}

		// Outside of transaction: trigger data deletion callbacks
		for inode, info := range delNodes {
			m.fileDeleted(info.opened, parent.IsTrash(), inode, info.length)
		}

		delta.length += batchDirLength
		delta.space += batchDirSpace
		delta.inodes += batchDirInodes
		if trash > 0 && (batchTrashSpace != 0 || batchTrashInodes != 0) {
			m.updateDirStat(ctx, trash, batchTrashLength, batchTrashSpace, batchTrashInodes)
		}
		m.updateStats(batchFsSpace, batchFsInodes)
		for _, q := range deltas {
			m.updateUserGroupStat(ctx, q.Uid, q.Gid, q.Space, q.Inodes)
		}
	}
	return 0
}

func (m *kvMeta) doRmdir(ctx Context, parent Ino, name string, pinode *Ino, oldAttr *Attr, skipCheckTrash ...bool) syscall.Errno {
	var trash Ino
	var attr Attr
	if !(len(skipCheckTrash) == 1 && skipCheckTrash[0]) {
		if st := m.checkTrash(parent, &trash); st != 0 {
			return st
		}
	}
	requestedTrash := trash
	err := m.txn(ctx, func(tx *kvTxn) error {
		trash = requestedTrash
		buf := tx.get(m.entryKey(parent, name))
		if buf == nil && m.conf.CaseInsensi {
			if e := m.resolveCase(ctx, parent, name); e != nil {
				name = string(e.Name)
				buf = m.packEntry(e.Attr.Typ, e.Inode)
			}
		}
		if buf == nil {
			return syscall.ENOENT
		}
		_type, inode := m.parseEntry(buf)
		if _type != TypeDirectory {
			return syscall.ENOTDIR
		}
		if pinode != nil {
			*pinode = inode
		}
		rs := tx.gets(m.inodeKey(parent), m.inodeKey(inode), m.dirQuotaKey(inode))
		if rs[0] == nil {
			return syscall.ENOENT
		}
		var pattr Attr
		m.parseAttr(rs[0], &pattr)
		if pattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if st := m.Access(ctx, parent, MODE_MASK_W|MODE_MASK_X, &pattr); st != 0 {
			return st
		}
		if !ignoreAttrFlags(ctx) && ((pattr.Flags&FlagAppend) != 0 || (pattr.Flags&FlagImmutable) != 0) {
			return syscall.EPERM
		}
		if tx.exist(m.entryKey(inode, "")) {
			return syscall.ENOTEMPTY
		}

		now := time.Now()
		if rs[1] != nil {
			m.parseAttr(rs[1], &attr)
			if oldAttr != nil {
				*oldAttr = attr
			}
			if ctx.Uid() != 0 && pattr.Mode&01000 != 0 && ctx.Uid() != pattr.Uid && ctx.Uid() != attr.Uid {
				return syscall.EACCES
			}
			if (attr.Flags & FlagSkipTrash) != 0 {
				trash = 0
			}
			if trash > 0 {
				attr.Ctime = now.Unix()
				attr.Ctimensec = uint32(now.Nanosecond())
				attr.Parent = trash
			}
		} else {
			logger.Warnf("no attribute for inode %d (%d, %s)", inode, parent, name)
			trash = 0
		}
		pattr.Nlink--
		var updateParent bool
		if m.conf.SkipDirNlink <= 0 || tx.retry < m.conf.SkipDirNlink {
			updateParent = true
		} else {
			logger.Warnf("Skip updating nlink of directory %d to reduce conflict", parent)
		}
		if updateParent || now.Sub(time.Unix(pattr.Mtime, int64(pattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
			pattr.Mtime = now.Unix()
			pattr.Mtimensec = uint32(now.Nanosecond())
			pattr.Ctime = now.Unix()
			pattr.Ctimensec = uint32(now.Nanosecond())
			updateParent = true
		}

		if !parent.IsTrash() && updateParent {
			tx.set(m.inodeKey(parent), m.marshal(&pattr))
		}
		tx.delete(m.entryKey(parent, name))
		tx.delete(m.dirStatKey(inode))
		if rs[2] != nil { // avoid creating massive tombstones for quota keys we never set.
			tx.delete(m.dirQuotaKey(inode))
		}
		if trash > 0 {
			tx.set(m.inodeKey(inode), m.marshal(&attr))
			tx.set(m.entryKey(trash, m.trashEntry(parent, inode, name)), buf)
		} else {
			tx.delete(m.inodeKey(inode))
			tx.deleteKeys(m.xattrKey(inode, ""))
		}
		m.genLog(tx, now, "RMDIR(%d,%s,%d):%d", parent, logEncode2(name), trash, inode)
		return nil
	}, parent)
	if err == nil {
		if trash == 0 {
			m.updateStats(-align4K(0), -1)
			m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, -align4K(0), -1)
		} else {
			m.updateDirStat(ctx, trash, 0, align4K(0), 1)
		}
	}
	return errno(err)
}

func (m *kvMeta) doRename(ctx Context, parentSrc Ino, nameSrc string, parentDst Ino, nameDst string, flags uint32, inode, tInode *Ino, attr, tAttr *Attr) syscall.Errno {
	var trash Ino
	if st := m.checkTrash(parentDst, &trash); st != 0 {
		return st
	}
	exchange := flags == RenameExchange
	var opened bool
	var dino Ino
	var dtyp uint8
	var tattr Attr
	var newSpace, newInode int64
	parentLocks := []Ino{parentDst}
	if !parentSrc.IsTrash() { // there should be no conflict if parentSrc is in trash, relax lock to accelerate `restore` subcommand
		parentLocks = append(parentLocks, parentSrc)
	}
	requestedTrash := trash
	err := m.txn(ctx, func(tx *kvTxn) error {
		trash = requestedTrash
		opened = false
		dino, dtyp = 0, 0
		tattr = Attr{}
		newSpace, newInode = 0, 0
		buf := tx.get(m.entryKey(parentSrc, nameSrc))
		if buf == nil && m.conf.CaseInsensi {
			if e := m.resolveCase(ctx, parentSrc, nameSrc); e != nil {
				nameSrc = string(e.Name)
				buf = m.packEntry(e.Attr.Typ, e.Inode)
			}
		}
		if buf == nil {
			return syscall.ENOENT
		}
		typ, ino := m.parseEntry(buf)
		if parentSrc == parentDst && nameSrc == nameDst {
			if inode != nil {
				*inode = ino
			}
			return nil
		}
		rs := tx.gets(m.inodeKey(parentSrc), m.inodeKey(parentDst), m.inodeKey(ino), m.entryKey(parentDst, nameDst))
		if rs[0] == nil || rs[1] == nil || rs[2] == nil {
			return syscall.ENOENT
		}
		var sattr, dattr, iattr Attr
		m.parseAttr(rs[0], &sattr)
		if sattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if st := m.Access(ctx, parentSrc, MODE_MASK_W|MODE_MASK_X, &sattr); st != 0 {
			return st
		}
		m.parseAttr(rs[1], &dattr)
		if dattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if flags&RenameRestore == 0 && dattr.Parent > TrashInode {
			return syscall.ENOENT
		}
		if st := m.Access(ctx, parentDst, MODE_MASK_W|MODE_MASK_X, &dattr); st != 0 {
			return st
		}
		// TODO: check parentDst is a subdir of source node
		if ino == parentDst || ino == dattr.Parent {
			return syscall.EPERM
		}
		m.parseAttr(rs[2], &iattr)
		if (sattr.Flags&FlagAppend) != 0 || (sattr.Flags&FlagImmutable) != 0 || (dattr.Flags&FlagImmutable) != 0 || (iattr.Flags&FlagAppend) != 0 || (iattr.Flags&FlagImmutable) != 0 {
			return syscall.EPERM
		}
		if parentSrc != parentDst && sattr.Mode&0o1000 != 0 && ctx.Uid() != 0 &&
			ctx.Uid() != iattr.Uid && (ctx.Uid() != sattr.Uid || iattr.Typ == TypeDirectory) {
			return syscall.EACCES
		}

		dbuf := rs[3]
		if dbuf == nil && m.conf.CaseInsensi {
			if e := m.resolveCase(ctx, parentDst, nameDst); e != nil {
				if string(e.Name) != nameSrc || parentDst != parentSrc {
					nameDst = string(e.Name)
					dbuf = m.packEntry(e.Attr.Typ, e.Inode)
				}
			}
		}
		var supdate, dupdate bool
		now := time.Now()
		if dbuf != nil {
			if flags&RenameNoReplace != 0 {
				return syscall.EEXIST
			}
			dtyp, dino = m.parseEntry(dbuf)
			a := tx.get(m.inodeKey(dino))
			if a == nil { // corrupt entry
				logger.Warnf("no attribute for inode %d (%d, %s)", dino, parentDst, nameDst)
				trash = 0
			}
			m.parseAttr(a, &tattr)
			if (tattr.Flags&FlagAppend) != 0 || (tattr.Flags&FlagImmutable) != 0 {
				return syscall.EPERM
			}
			if (tattr.Flags & FlagSkipTrash) != 0 {
				trash = 0
			}
			tattr.Ctime = now.Unix()
			tattr.Ctimensec = uint32(now.Nanosecond())
			if exchange {
				if parentSrc != parentDst {
					if dtyp == TypeDirectory {
						tattr.Parent = parentSrc
						dattr.Nlink--
						sattr.Nlink++
						if m.conf.SkipDirNlink <= 0 || tx.retry < m.conf.SkipDirNlink {
							supdate, dupdate = true, true
						} else {
							logger.Warnf("Skip updating nlink of directory %d,%d to reduce conflict", parentSrc, parentDst)
						}
					} else if tattr.Parent > 0 {
						tattr.Parent = parentSrc
					}
				}
			} else if dino == ino {
				return nil
			} else if ctx.Uid() != 0 && sattr.Mode&01000 != 0 && ctx.Uid() != sattr.Uid && ctx.Uid() != iattr.Uid {
				return syscall.EACCES
			} else if typ == TypeDirectory && dtyp != TypeDirectory {
				return syscall.ENOTDIR
			} else if typ != TypeDirectory && dtyp == TypeDirectory {
				return syscall.EISDIR
			} else {
				if dtyp == TypeDirectory {
					if tx.exist(m.entryKey(dino, "")) {
						return syscall.ENOTEMPTY
					}
					dattr.Nlink--
					dupdate = true
					if trash > 0 {
						tattr.Parent = trash
					}
				} else {
					if trash == 0 {
						tattr.Nlink--
						if dtyp == TypeFile && tattr.Nlink == 0 && m.sid > 0 {
							opened = m.of.IsOpen(dino)
						}
					} else if tattr.Parent > 0 {
						tattr.Parent = trash
					}
					defer func() { m.of.InvalidateChunk(dino, invalidateAttrOnly) }()
				}
			}
			if ctx.Uid() != 0 && dattr.Mode&01000 != 0 && ctx.Uid() != dattr.Uid && ctx.Uid() != tattr.Uid {
				return syscall.EACCES
			}
		} else {
			if exchange {
				return syscall.ENOENT
			}
		}
		if ctx.Uid() != 0 && sattr.Mode&01000 != 0 && ctx.Uid() != sattr.Uid && ctx.Uid() != iattr.Uid {
			return syscall.EACCES
		}

		if parentSrc != parentDst {
			if typ == TypeDirectory {
				iattr.Parent = parentDst
				sattr.Nlink--
				dattr.Nlink++
				if m.conf.SkipDirNlink <= 0 || tx.retry < m.conf.SkipDirNlink {
					supdate, dupdate = true, true
				} else {
					logger.Warnf("Skip updating nlink of directory %d,%d to reduce conflict", parentSrc, parentDst)
				}
			} else if iattr.Parent > 0 {
				iattr.Parent = parentDst
			}
		}
		if supdate || now.Sub(time.Unix(sattr.Mtime, int64(sattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
			sattr.Mtime = now.Unix()
			sattr.Mtimensec = uint32(now.Nanosecond())
			sattr.Ctime = now.Unix()
			sattr.Ctimensec = uint32(now.Nanosecond())
			supdate = true
		}
		if dupdate || now.Sub(time.Unix(dattr.Mtime, int64(dattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
			dattr.Mtime = now.Unix()
			dattr.Mtimensec = uint32(now.Nanosecond())
			dattr.Ctime = now.Unix()
			dattr.Ctimensec = uint32(now.Nanosecond())
			dupdate = true
		}
		iattr.Ctime = now.Unix()
		iattr.Ctimensec = uint32(now.Nanosecond())
		if inode != nil {
			*inode = ino
		}
		if attr != nil {
			*attr = iattr
		}
		if dino > 0 {
			*tInode = dino
			*tAttr = tattr
		}

		if exchange { // dino > 0
			tx.set(m.entryKey(parentSrc, nameSrc), dbuf)
			tx.set(m.inodeKey(dino), m.marshal(&tattr))
			if parentSrc != parentDst && tattr.Parent == 0 {
				tx.incrBy(m.parentKey(dino, parentSrc), 1)
				tx.incrBy(m.parentKey(dino, parentDst), -1)
			}
		} else {
			tx.delete(m.entryKey(parentSrc, nameSrc))
			if dino > 0 {
				if trash > 0 {
					newSpace, newInode = align4K(0), 1
					if dtyp == TypeFile {
						newSpace = align4K(tattr.Length)
					}
					tx.set(m.inodeKey(dino), m.marshal(&tattr))
					tx.set(m.entryKey(trash, m.trashEntry(parentDst, dino, nameDst)), dbuf)
					if tattr.Parent == 0 {
						tx.incrBy(m.parentKey(dino, trash), 1)
						tx.incrBy(m.parentKey(dino, parentDst), -1)
					}
				} else if dtyp != TypeDirectory && tattr.Nlink > 0 {
					tx.set(m.inodeKey(dino), m.marshal(&tattr))
					if tattr.Parent == 0 {
						tx.incrBy(m.parentKey(dino, parentDst), -1)
					}
				} else {
					if dtyp == TypeFile {
						if opened {
							tx.set(m.inodeKey(dino), m.marshal(&tattr))
							tx.set(m.sustainedKey(m.sid, dino), []byte{1})
						} else {
							tx.set(m.delfileKey(dino, tattr.Length), m.packInt64(now.Unix()))
							tx.delete(m.inodeKey(dino))
							newSpace, newInode = -align4K(tattr.Length), -1
						}
					} else {
						if dtyp == TypeSymlink {
							tx.delete(m.symKey(dino))
						}
						tx.delete(m.inodeKey(dino))
						newSpace, newInode = -align4K(0), -1
					}
					tx.deleteKeys(m.xattrKey(dino, ""))
					if tattr.Parent == 0 {
						tx.deleteKeys(m.fmtKey("A", dino, "P"))
					}
				}
				if dtyp == TypeDirectory {
					if quotaKey := m.dirQuotaKey(dino); tx.get(quotaKey) != nil { // avoid creating massive tombstones for quota keys we never set.
						tx.delete(quotaKey)
					}
				}
			}
		}
		if parentDst != parentSrc {
			if !parentSrc.IsTrash() && supdate {
				tx.set(m.inodeKey(parentSrc), m.marshal(&sattr))
			}
			if iattr.Parent == 0 {
				tx.incrBy(m.parentKey(ino, parentDst), 1)
				tx.incrBy(m.parentKey(ino, parentSrc), -1)
			}
		}
		tx.set(m.inodeKey(ino), m.marshal(&iattr))
		tx.set(m.entryKey(parentDst, nameDst), buf)
		if dupdate {
			tx.set(m.inodeKey(parentDst), m.marshal(&dattr))
		}
		m.genLog(tx, now, "MOVE(%d,%s,%d,%s,%d,%d,%d):%d", parentSrc, logEncode2(nameSrc), parentDst, logEncode2(nameDst), flags, dino, trash, ino)
		return nil
	}, parentLocks...)

	if err == nil && !exchange && dino > 0 {
		if trash > 0 {
			if dtyp == TypeFile {
				m.updateDirStat(ctx, trash, int64(tattr.Length), newSpace, newInode)
			} else {
				m.updateDirStat(ctx, trash, 0, newSpace, newInode)
			}
		} else if trash == 0 {
			if dtyp == TypeFile && tattr.Nlink == 0 {
				m.fileDeleted(opened, false, dino, tattr.Length)
			}
			m.updateStats(newSpace, newInode)
			m.updateUserGroupStat(ctx, tattr.Uid, tattr.Gid, newSpace, newInode)
		}
	}
	return errno(err)
}

func (m *kvMeta) doLink(ctx Context, inode, parent Ino, name string, attr *Attr) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		rs := tx.gets(m.inodeKey(parent), m.inodeKey(inode), m.entryKey(parent, name))
		if rs[0] == nil || rs[1] == nil {
			return syscall.ENOENT
		}
		var pattr, iattr Attr
		m.parseAttr(rs[0], &pattr)
		if pattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if pattr.Parent > TrashInode {
			return syscall.ENOENT
		}
		if st := m.Access(ctx, parent, MODE_MASK_W|MODE_MASK_X, &pattr); st != 0 {
			return st
		}
		if pattr.Flags&FlagImmutable != 0 {
			return syscall.EPERM
		}
		m.parseAttr(rs[1], &iattr)
		if iattr.Typ == TypeDirectory {
			return syscall.EPERM
		}
		if (iattr.Flags&FlagAppend) != 0 || (iattr.Flags&FlagImmutable) != 0 {
			return syscall.EPERM
		}
		buf := rs[2]
		if buf != nil || m.conf.CaseInsensi && m.resolveCase(ctx, parent, name) != nil {
			return syscall.EEXIST
		}

		var updateParent bool
		now := time.Now()
		if now.Sub(time.Unix(pattr.Mtime, int64(pattr.Mtimensec))) >= m.conf.SkipDirMtime*time.Duration(tx.retry+1) {
			pattr.Mtime = now.Unix()
			pattr.Mtimensec = uint32(now.Nanosecond())
			pattr.Ctime = now.Unix()
			pattr.Ctimensec = uint32(now.Nanosecond())
			updateParent = true
		}
		oldParent := iattr.Parent
		iattr.Parent = 0
		iattr.Ctime = now.Unix()
		iattr.Ctimensec = uint32(now.Nanosecond())
		iattr.Nlink++
		tx.set(m.entryKey(parent, name), m.packEntry(iattr.Typ, inode))
		if updateParent {
			tx.set(m.inodeKey(parent), m.marshal(&pattr))
		}
		tx.set(m.inodeKey(inode), m.marshal(&iattr))
		if oldParent > 0 {
			tx.incrBy(m.parentKey(inode, oldParent), 1)
		}
		tx.incrBy(m.parentKey(inode, parent), 1)
		if attr != nil {
			*attr = iattr
		}
		m.genLog(tx, now, "LINK(%d,%d,%s,%t):%d", inode, parent, logEncode2(name), updateParent, iattr.Nlink)
		return nil
	}, parent))
}

func (m *kvMeta) fillAttr(entries []*Entry) (err error) {
	if len(entries) == 0 {
		return nil
	}
	var keys = make([][]byte, len(entries))
	for i, e := range entries {
		keys[i] = m.inodeKey(e.Inode)
	}
	var rs [][]byte
	err = m.client.simpleTxn(Background(), func(tx *kvTxn) error {
		rs = tx.gets(keys...)
		return nil
	}, 0)
	if err != nil {
		return err
	}
	for j, re := range rs {
		if re != nil {
			m.parseAttr(re, entries[j].Attr)
			// If `readdirplus` returns complete attributes, kernel may not invoke `GetAttr`. Therefore, we must also validate chunk cache here to prevent stale cache, which may lead to data corruption.
			m.of.Update(entries[j].Inode, entries[j].Attr)
		}
	}
	return err
}

func (m *kvMeta) doReaddir(ctx Context, inode Ino, plus uint8, entries *[]*Entry, limit int) syscall.Errno {
	// TODO: handle big directory
	vals, err := m.scanValues(ctx, m.entryKey(inode, ""), limit, nil)
	if err != nil {
		return errno(err)
	}
	prefix := len(m.entryKey(inode, ""))
	for name, buf := range vals {
		typ, ino := m.parseEntry(buf)
		if len(name) == prefix {
			logger.Errorf("Corrupt entry with empty name: inode %d parent %d", ino, inode)
			continue
		}
		*entries = append(*entries, &Entry{
			Inode: ino,
			Name:  []byte(name)[prefix:],
			Attr:  &Attr{Typ: typ},
		})
	}

	if plus != 0 && len(*entries) != 0 {
		if ctx.Canceled() {
			return errno(ctx.Err())
		}
		batchSize := 4096
		nEntries := len(*entries)
		if nEntries <= batchSize {
			err = m.fillAttr(*entries)
		} else {
			indexCh := make(chan []*Entry, 10)
			var wg sync.WaitGroup
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for es := range indexCh {
						if e := m.fillAttr(es); e != nil {
							err = e
							break
						}
					}
				}()
			}
			for i := 0; i < nEntries; i += batchSize {
				if i+batchSize > nEntries {
					indexCh <- (*entries)[i:]
				} else {
					indexCh <- (*entries)[i : i+batchSize]
				}
			}
			close(indexCh)
			wg.Wait()
		}
		if err != nil {
			return errno(err)
		}
	}
	return 0
}

func (m *kvMeta) doScanSustainedInodes(ctx Context, fn func(uid, gid uint32, length uint64) error) error {
	vals, err := m.scanKeys(ctx, m.fmtKey("SS"))
	if err != nil {
		return err
	}
	var attr Attr
	for _, k := range vals {
		b := utils.FromBuffer(k[2:])
		if b.Len() != 16 {
			logger.Warnf("Invalid sustainedKey: %v", k)
			continue
		}
		_ = b.Get64()
		inode := m.decodeInode(b.Get(8))
		if eno := m.doGetAttr(ctx, inode, &attr); eno != 0 {
			logger.Warnf("Get attr of sustained inode %d: %s", inode, eno)
			continue
		}
		if err := fn(attr.Uid, attr.Gid, attr.Length); err != nil {
			return err
		}
	}
	return nil
}

func (m *kvMeta) doDeleteSustainedInode(sid uint64, inode Ino) error {
	_, err := m.doDeleteSustainedInodeIf(sid, inode, nil)
	return err
}

// doDeleteSustainedInodeIf deletes a sustained inode unless guard reports
// inside the deletion transaction that the owning session changed since
// cleanup began.
func (m *kvMeta) doDeleteSustainedInodeIf(sid uint64, inode Ino, guard func(*kvTxn) bool) (changed bool, err error) {
	var attr Attr
	var newSpace int64
	err = m.txn(Background(), func(tx *kvTxn) error {
		newSpace = 0
		changed = false
		if guard != nil && guard(tx) {
			changed = true
			return nil
		}
		a := tx.get(m.inodeKey(inode))
		if a == nil {
			return nil
		}
		if len(a) < 63 {
			logger.Warnf("Skip malformed attr of inode %d (len=%d)", inode, len(a))
			return nil
		}
		m.parseAttr(a, &attr)
		newSpace = -align4K(attr.Length)
		tx.set(m.delfileKey(inode, attr.Length), m.packInt64(time.Now().Unix()))
		tx.delete(m.inodeKey(inode))
		tx.delete(m.sustainedKey(sid, inode))
		m.genLog(tx, time.Now(), "DELSUSTAINED(%d,%d)", sid, inode)
		return nil
	}, inode)
	if err == nil && !changed && newSpace < 0 {
		m.updateStats(newSpace, -1)
		m.tryDeleteFileData(inode, attr.Length, false)
		m.updateUserGroupStat(Background(), attr.Uid, attr.Gid, newSpace, -1)
	}
	return changed, err
}

func (m *kvMeta) doRead(ctx Context, inode Ino, indx uint32) ([]*slice, syscall.Errno) {
	val, err := m.get(m.chunkKey(inode, indx))
	if err != nil {
		return nil, errno(err)
	}
	return readSliceBuf(val), 0
}

func (m *kvMeta) doList(ctx Context, inode Ino) ([]*slice, syscall.Errno) {
	vals, err := m.scanValues(ctx, m.fmtKey("A", inode, "C"), -1, nil)
	if err != nil {
		logger.Warnf("list of inode %d: %s", inode, err)
		return nil, errno(err)
	}
	var slices []*slice
	for _, v := range vals {
		ss := readSliceBuf(v)
		if ss == nil {
			continue
		}
		slices = append(slices, ss...)
	}

	return slices, 0
}

func (m *kvMeta) doWrite(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, numSlices *int, delta *dirStat, attr *Attr) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		*delta = dirStat{}
		*attr = Attr{}
		rs := tx.gets(m.inodeKey(inode), m.chunkKey(inode, indx))
		if rs[0] == nil {
			return syscall.ENOENT
		}
		m.parseAttr(rs[0], attr)
		if attr.Typ != TypeFile {
			return syscall.EPERM
		}
		if len(rs[1])%sliceBytes != 0 {
			logger.Errorf("Invalid chunk value for inode %d indx %d: %d", inode, indx, len(rs[1]))
			return syscall.EIO
		}
		newleng := uint64(indx)*ChunkSize + uint64(off) + uint64(slice.Len)
		if newleng > attr.Length {
			delta.length = int64(newleng - attr.Length)
			delta.space = align4K(newleng) - align4K(attr.Length)
			attr.Length = newleng
		}
		if err := m.checkQuota(ctx, delta.space, 0, attr.Uid, attr.Gid, m.getParents(tx, inode, attr.Parent)...); err != 0 {
			return err
		}
		now := time.Now()
		attr.Mtime = mtime.Unix()
		attr.Mtimensec = uint32(mtime.Nanosecond())
		attr.Ctime = now.Unix()
		attr.Ctimensec = uint32(now.Nanosecond())
		val := marshalSlice(off, slice.Id, slice.Size, slice.Off, slice.Len)
		for i := 0; i < len(rs[1]); i += sliceBytes {
			if bytes.Equal(rs[1][i:i+sliceBytes], val) {
				logger.Warnf("Write same slice for inode %d indx %d sliceId %d", inode, indx, slice.Id)
				return nil
			}
		}
		val = append(rs[1], val...)
		tx.set(m.inodeKey(inode), m.marshal(attr))
		tx.set(m.chunkKey(inode, indx), val)
		*numSlices = len(val) / sliceBytes
		m.genLog(tx, now, "WRITE(%d,%d,%d,%d,%d,%d,%d):%d", inode, indx, off, slice.Id, slice.Len, attr.Mtime, attr.Mtimensec, *numSlices)
		return nil
	}, inode))
}

func (m *kvMeta) CopyFileRange(ctx Context, fin Ino, offIn uint64, fout Ino, offOut uint64, size uint64, flags uint32, copied, outLength *uint64) syscall.Errno {
	defer m.timeit("CopyFileRange", time.Now())
	var newLength, newSpace int64
	f := m.of.find(fout)
	if f != nil {
		f.Lock()
		defer f.Unlock()
	}
	defer func() { m.of.InvalidateChunk(fout, invalidateAllChunks) }()
	var sattr, attr Attr
	err := m.txn(ctx, func(tx *kvTxn) error {
		newLength, newSpace = 0, 0
		rs := tx.gets(m.inodeKey(fin), m.inodeKey(fout))
		if rs[0] == nil || rs[1] == nil {
			return syscall.ENOENT
		}
		sattr = Attr{}
		m.parseAttr(rs[0], &sattr)
		if sattr.Typ != TypeFile {
			return syscall.EINVAL
		}
		if offIn >= sattr.Length {
			if copied != nil {
				*copied = 0
			}
			return nil
		}
		size := size
		if offIn+size > sattr.Length {
			size = sattr.Length - offIn
		}
		attr = Attr{}
		m.parseAttr(rs[1], &attr)
		if attr.Typ != TypeFile {
			return syscall.EINVAL
		}
		if (attr.Flags&FlagImmutable) != 0 || (attr.Flags&FlagAppend) != 0 {
			return syscall.EPERM
		}

		newleng := offOut + size
		if newleng > attr.Length {
			newLength = int64(newleng - attr.Length)
			newSpace = align4K(newleng) - align4K(attr.Length)
			attr.Length = newleng
		}
		if err := m.checkQuota(ctx, newSpace, 0, attr.Uid, attr.Gid, m.getParents(tx, fout, attr.Parent)...); err != 0 {
			return err
		}
		now := time.Now()
		attr.Mtime = now.Unix()
		attr.Mtimensec = uint32(now.Nanosecond())
		attr.Ctime = now.Unix()
		attr.Ctimensec = uint32(now.Nanosecond())
		if outLength != nil {
			*outLength = attr.Length
		}

		vals := make(map[string][]byte)
		tx.scan(m.chunkKey(fin, uint32(offIn/ChunkSize)), m.chunkKey(fin, uint32((offIn+size)/ChunkSize)+1),
			false, func(k, v []byte) bool {
				vals[string(k)] = v
				return true
			})
		chunks := make(map[uint32][]*slice)
		for indx := uint32(offIn / ChunkSize); indx <= uint32((offIn+size)/ChunkSize); indx++ {
			if v, ok := vals[string(m.chunkKey(fin, indx))]; ok {
				chunks[indx] = readSliceBuf(v)
				if chunks[indx] == nil {
					return syscall.EIO
				}
			}
		}

		coff := offIn / ChunkSize * ChunkSize
		chunksMap := make(map[string][]byte)
		for coff < offIn+size {
			if coff%ChunkSize != 0 {
				panic("coff")
			}
			// Add a zero chunk for hole
			ss := append([]*slice{{len: ChunkSize}}, chunks[uint32(coff/ChunkSize)]...)
			cs := buildSlice(ss)
			for _, s := range cs {
				pos := coff
				coff += uint64(s.Len)
				if pos < offIn+size && pos+uint64(s.Len) > offIn {
					if pos < offIn {
						dec := offIn - pos
						s.Off += uint32(dec)
						pos += dec
						s.Len -= uint32(dec)
					}
					if pos+uint64(s.Len) > offIn+size {
						dec := pos + uint64(s.Len) - (offIn + size)
						s.Len -= uint32(dec)
					}
					doff := pos - offIn + offOut
					indx := uint32(doff / ChunkSize)
					dpos := uint32(doff % ChunkSize)
					if dpos+s.Len > ChunkSize {
						chunksMap[string(m.chunkKey(fout, indx))] = append(chunksMap[string(m.chunkKey(fout, indx))], marshalSlice(dpos, s.Id, s.Size, s.Off, ChunkSize-dpos)...)
						if s.Id > 0 {
							tx.incrBy(m.sliceKey(s.Id, s.Size), 1)
						}
						skip := ChunkSize - dpos
						chunksMap[string(m.chunkKey(fout, indx+1))] = append(chunksMap[string(m.chunkKey(fout, indx+1))], marshalSlice(0, s.Id, s.Size, s.Off+skip, s.Len-skip)...)
						if s.Id > 0 {
							tx.incrBy(m.sliceKey(s.Id, s.Size), 1)
						}
					} else {
						chunksMap[string(m.chunkKey(fout, indx))] = append(chunksMap[string(m.chunkKey(fout, indx))], marshalSlice(dpos, s.Id, s.Size, s.Off, s.Len)...)
						if s.Id > 0 {
							tx.incrBy(m.sliceKey(s.Id, s.Size), 1)
						}
					}
				}
			}
		}
		for k, v := range chunksMap {
			tx.append([]byte(k), v)
		}
		tx.set(m.inodeKey(fout), m.marshal(&attr))
		m.genLog(tx, now, "COPYFILERANGE(%d,%d,%d,%d,%d):%d", fin, offIn, fout, offOut, size, attr.Length)
		if copied != nil {
			*copied = size
		}
		return nil
	}, fout)
	if err == nil {
		m.updateParentStat(ctx, fout, attr.Parent, newLength, newSpace)
		m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, newSpace, 0)
	}
	return errno(err)
}

func (m *kvMeta) getParents(tx *kvTxn, inode, parent Ino) []Ino {
	if parent > 0 {
		return []Ino{parent}
	}
	var ps []Ino
	prefix := m.fmtKey("A", inode, "P")
	tx.scan(prefix, nextKey(prefix), false, func(k, v []byte) bool {
		if len(k) == 1+8+1+8 && parseCounter(v) > 0 {
			ps = append(ps, m.decodeInode([]byte(k[10:])))
		}
		return true
	})
	return ps
}

func (m *kvMeta) doGetParents(ctx Context, inode Ino) map[Ino]int {
	vals, err := m.scanValues(ctx, m.fmtKey("A", inode, "P"), -1, func(k, v []byte) bool {
		// parents: AiiiiiiiiPiiiiiiii
		return len(k) == 1+8+1+8 && parseCounter(v) > 0
	})
	if err != nil {
		logger.Warnf("Scan parent key of inode %d: %s", inode, err)
		return nil
	}
	ps := make(map[Ino]int)
	for k, v := range vals {
		ps[m.decodeInode([]byte(k[10:]))] = int(parseCounter(v))
	}
	return ps
}

func (m *kvMeta) doSyncDirStat(ctx Context, ino Ino) (*dirStat, syscall.Errno) {
	if m.conf.ReadOnly {
		return nil, syscall.EROFS
	}
	stat, st := m.calcDirStat(ctx, ino)
	if st != 0 {
		return nil, st
	}
	err := m.client.txn(ctx, func(tx *kvTxn) error {
		if tx.get(m.inodeKey(ino)) == nil {
			return syscall.ENOENT
		}
		tx.set(m.dirStatKey(ino), m.packDirStat(stat))
		m.genLog(tx, time.Now(), "DIRSTAT(%d,%d,%d,%d)", ino, stat.length, stat.space, stat.inodes)
		return nil
	}, 0)
	if err != nil && m.shouldRetry(err) {
		// other clients have synced
		err = nil
	}
	return stat, errno(err)
}

func (m *kvMeta) doUpdateDirStat(ctx Context, batch map[Ino]dirStat) error {
	syncMap := make(map[Ino]bool, 0)
	for _, group := range m.groupBatch(batch, 20) {
		err := m.txn(ctx, func(tx *kvTxn) error {
			keys := make([][]byte, 0, len(group))
			for _, ino := range group {
				keys = append(keys, m.dirStatKey(ino))
			}
			for i, rawStat := range tx.gets(keys...) {
				ino := group[i]
				if rawStat == nil {
					syncMap[ino] = true
					continue
				}
				st := m.parseDirStat(rawStat)
				stat := batch[ino]
				st.length += stat.length
				st.space += stat.space
				st.inodes += stat.inodes
				if st.length < 0 || st.space < 0 || st.inodes < 0 {
					logger.Warnf("dir stat of inode %d is invalid: %+v, try to sync", ino, st)
					syncMap[ino] = true
					continue
				}
				tx.set(keys[i], m.packDirStat(st))
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	if len(syncMap) > 0 {
		m.parallelSyncDirStat(ctx, syncMap).Wait()
	}
	return nil
}

func (m *kvMeta) doGetDirStat(ctx Context, ino Ino, trySync bool) (*dirStat, syscall.Errno) {
	rawStat, err := m.get(m.dirStatKey(ino))
	if err != nil {
		return nil, errno(err)
	}
	if rawStat != nil {
		return m.parseDirStat(rawStat), 0
	}
	if trySync {
		return m.doSyncDirStat(ctx, ino)
	}
	return nil, 0
}

func (m *kvMeta) doFindDeletedFiles(ts int64, limit int) (map[Ino]uint64, error) {
	if limit == 0 {
		return nil, nil
	}
	klen := 1 + 8 + 8
	files := make(map[Ino]uint64)
	var count int
	err := m.client.scan(m.fmtKey("D"), func(k, v []byte) bool {
		if len(k) == klen && len(v) == 8 && m.parseInt64(v) < ts {
			rb := utils.FromBuffer([]byte(k)[1:])
			files[m.decodeInode(rb.Get(8))] = rb.Get64()
			count++
		}
		return limit < 0 || count < limit
	})
	return files, err
}

func (m *kvMeta) doCleanupSlices(ctx Context, count *uint64) error {
	if m.Name() == "tikv" {
		m.client.gc()
	}
	klen := 1 + 8 + 4
	var sErr, cErr error
	if sErr = m.client.scan(m.fmtKey("K"), func(k, v []byte) bool {
		if len(k) == klen && len(v) == 8 && parseCounter(v) <= 0 {
			rb := utils.FromBuffer(k[1:])
			id := rb.Get64()
			size := rb.Get32()
			refs := parseCounter(v)
			if refs < 0 {
				m.deleteSlice(id, size)
				if count != nil {
					*count++
				}
			} else {
				m.cleanupZeroRef(id, size)
			}
			if ctx.Canceled() {
				cErr = ctx.Err()
				return false
			}
		}
		return true
	}); sErr != nil {
		return sErr
	}
	return cErr
}

func (m *kvMeta) deleteChunk(inode Ino, indx uint32) error {
	key := m.chunkKey(inode, indx)
	var todel []*slice
	err := m.txn(Background(), func(tx *kvTxn) error {
		todel = todel[:0]
		buf := tx.get(key)
		slices := readSliceBuf(buf)
		if slices == nil {
			logger.Errorf("Corrupt value for inode %d chunk index %d, use `gc` to clean up leaked slices", inode, indx)
		}
		tx.delete(key)
		for _, s := range slices {
			if s.id > 0 && tx.incrBy(m.sliceKey(s.id, s.size), -1) < 0 {
				todel = append(todel, s)
			}
		}
		m.genLog(tx, time.Now(), "DELCHUNK(%d,%d)", inode, indx)
		return nil
	}, inode)
	if err != nil {
		return err
	}
	for _, s := range todel {
		m.deleteSlice(s.id, s.size)
	}
	return nil
}

func (m *kvMeta) cleanupZeroRef(id uint64, size uint32) {
	_ = m.txn(Background(), func(tx *kvTxn) error {
		v := tx.incrBy(m.sliceKey(id, size), 0)
		if v != 0 {
			return syscall.EINVAL
		}
		tx.delete(m.sliceKey(id, size))
		return nil
	})
}

func (m *kvMeta) doDeleteFileData(inode Ino, length uint64) {
	keys, err := m.scanKeys(Background(), m.fmtKey("A", inode, "C"))
	if err != nil {
		logger.Warnf("delete chunks of inode %d: %s", inode, err)
		return
	}
	for i := range keys {
		idx := binary.BigEndian.Uint32(keys[i][10:])
		err := m.deleteChunk(inode, idx)
		if err != nil {
			logger.Warnf("delete chunk %d:%d: %s", inode, idx, err)
			return
		}
	}
	_ = m.deleteKeys(m.delfileKey(inode, length))
}

func (m *kvMeta) doCleanupDelayedSlices(ctx Context, edge int64) (int, error) {
	var count int
	var ss []Slice
	var rs []int64
	var keys [][]byte
	var batch int = 1e5
	for {
		if err := m.client.txn(ctx, func(tx *kvTxn) error {
			keys = keys[:0]
			var c int
			tx.scan(m.delSliceKey(0, 0), m.delSliceKey(edge, 0),
				true, func(k, v []byte) bool {
					if len(k) == 1+8+8 { // delayed slices: Lttttttttcccccccc
						keys = append(keys, k)
						c++
					}
					return c < batch
				})
			return nil
		}, 0); err != nil {
			logger.Warnf("Scan delayed slices: %s", err)
			return count, err
		}

		for _, key := range keys {
			if ctx.Canceled() {
				return count, ctx.Err()
			}
			if err := m.txn(ctx, func(tx *kvTxn) error {
				ss, rs = ss[:0], rs[:0]
				buf := tx.get(key)
				if len(buf) == 0 {
					return nil
				}
				m.decodeDelayedSlices(buf, &ss)
				if len(ss) == 0 {
					return fmt.Errorf("invalid value for delayed slices %q: %v", key, buf)
				}
				for _, s := range ss {
					rs = append(rs, tx.incrBy(m.sliceKey(s.Id, s.Size), -1))
				}
				tx.delete(key)
				b := utils.ReadBuffer(key[1:])
				ts := int64(b.Get64())
				id := b.Get64()
				m.genLog(tx, time.Now(), "CLEANUP_DELAYED_SLICES(%d,%d)", id, ts)
				return nil
			}); err != nil {
				logger.Warnf("Cleanup delayed slices %q: %s", key, err)
				continue
			}
			for i, s := range ss {
				if rs[i] < 0 {
					m.deleteSlice(s.Id, s.Size)
					count++
				}
				if ctx.Canceled() {
					return count, ctx.Err()
				}
			}
		}
		if len(keys) < batch {
			break
		}
	}
	return count, nil
}

func (m *kvMeta) doCompactChunk(inode Ino, indx uint32, buf []byte, ss []*slice, skipped int, pos uint32, id uint64, size uint32, delayed []byte) syscall.Errno {
	st := errno(m.txn(Background(), func(tx *kvTxn) error {
		buf2 := tx.get(m.chunkKey(inode, indx))
		if len(buf2) < len(buf) || !bytes.Equal(buf, buf2[:len(buf)]) {
			logger.Infof("chunk %d:%d was changed %d -> %d", inode, indx, len(buf), len(buf2))
			return syscall.EINVAL
		}

		buf2 = append(append(buf2[:skipped*sliceBytes], marshalSlice(pos, id, size, 0, size)...), buf2[len(buf):]...)
		tx.set(m.chunkKey(inode, indx), buf2)
		// create the key to tracking it
		tx.set(m.sliceKey(id, size), make([]byte, 8))
		if delayed != nil {
			if len(delayed) > 0 {
				tx.set(m.delSliceKey(time.Now().Unix(), id), delayed)
			}
		} else {
			for _, s := range ss {
				if s.id > 0 {
					tx.incrBy(m.sliceKey(s.id, s.size), -1)
				}
			}
		}
		m.genLog(tx, time.Now(), "COMPACTCHUNK(%d,%d,%d,%d,%d,%d,%d)", inode, indx, skipped, len(ss), pos, id, size)
		return nil
	}, inode)) // less conflicts with `write`
	// there could be false-negative that the compaction is successful, double-check
	if st != 0 && st != syscall.EINVAL {
		refs, e := m.get(m.sliceKey(id, size))
		if e == nil {
			if len(refs) > 0 {
				st = 0
			} else {
				logger.Infof("compacted chunk %d was not used", id)
				st = syscall.EINVAL
			}
		}
	}

	if st == syscall.EINVAL {
		_ = m.txn(Background(), func(tx *kvTxn) error {
			tx.incrBy(m.sliceKey(id, size), -1)
			return nil
		})
	} else if st == 0 {
		m.cleanupZeroRef(id, size)
		if delayed == nil {
			var refs int64
			for _, s := range ss {
				if s.id > 0 && m.client.txn(Background(), func(tx *kvTxn) error {
					refs = tx.incrBy(m.sliceKey(s.id, s.size), 0)
					return nil
				}, 0) == nil && refs < 0 {
					m.deleteSlice(s.id, s.size)
				}
			}
		}
	}
	return st
}

func (m *kvMeta) scanAllChunks(ctx Context, ch chan<- cchunk, bar *utils.Bar) error {
	// AiiiiiiiiCnnnn     file chunks
	klen := 1 + 8 + 1 + 4
	return m.client.scan(m.fmtKey("A"), func(k, v []byte) bool {
		if len(k) == klen && k[1+8] == 'C' && len(v) > sliceBytes {
			bar.IncrTotal(1)
			ch <- cchunk{
				inode:  m.decodeInode(k[1:9]),
				indx:   binary.BigEndian.Uint32(k[10:]),
				slices: len(v) / sliceBytes,
			}
		}
		return true
	})
}

func (m *kvMeta) ListSlices(ctx Context, slices map[Ino][]Slice, scanPending, delete bool, showProgress func()) syscall.Errno {
	if delete {
		_ = m.doCleanupSlices(ctx, nil)
	}
	// AiiiiiiiiCnnnn     file chunks
	klen := 1 + 8 + 1 + 4
	if err := m.client.scan(m.fmtKey("A"), func(key, value []byte) bool {
		if len(key) != klen || key[1+8] != 'C' {
			return true
		}
		inode := m.decodeInode([]byte(key)[1:9])
		ss := readSliceBuf(value)
		if ss == nil {
			logger.Errorf("Corrupt value for inode %d chunk key %s", inode, key)
			return true
		}
		for _, s := range ss {
			if s.id > 0 {
				slices[inode] = append(slices[inode], Slice{Id: s.id, Size: s.size})
				if showProgress != nil {
					showProgress()
				}
			}
		}
		return true
	}); err != nil {
		return errno(err)
	}

	if scanPending {
		// slice refs: Kccccccccnnnn
		klen = 1 + 8 + 4
		_ = m.client.scan(m.fmtKey("K"), func(k, v []byte) bool {
			if len(k) == klen && len(v) == 8 && parseCounter(v) < 0 {
				rb := utils.FromBuffer([]byte(k)[1:])
				slices[0] = append(slices[0], Slice{Id: rb.Get64(), Size: rb.Get32()})
			}
			return true

		})
	}

	if m.getFormat().TrashDays == 0 {
		return 0
	}
	return errno(m.scanTrashSlices(ctx, func(ss []Slice, _ int64) (bool, error) {
		slices[1] = append(slices[1], ss...)
		if showProgress != nil {
			for range ss {
				showProgress()
			}
		}
		return false, nil
	}))
}

func (m *kvMeta) scanTrashSlices(ctx Context, scan trashSliceScan) error {
	if scan == nil {
		return nil
	}

	// delayed slices: Lttttttttcccccccc
	klen := 1 + 8 + 8
	var ss []Slice
	var rs []int64
	return m.client.scan(m.fmtKey("L"), func(key, value []byte) bool {
		if len(key) != klen || len(value) == 0 {
			return true
		}
		var clean bool
		var err error
		err = m.txn(ctx, func(tx *kvTxn) error {
			ss, rs = ss[:0], rs[:0]
			v := tx.get(key)
			if len(v) == 0 {
				return nil
			}
			b := utils.ReadBuffer(key[1:])
			ts := b.Get64()
			m.decodeDelayedSlices(v, &ss)
			clean, err = scan(ss, int64(ts))
			if err != nil {
				return err
			}
			if clean {
				for _, s := range ss {
					rs = append(rs, tx.incrBy(m.sliceKey(s.Id, s.Size), -1))
				}
				tx.delete(key)
				id := b.Get64()
				m.genLog(tx, time.Now(), "CLEANUP_TRASH_SLICES(%d,%d)", id, int64(ts))
			}
			return nil
		})
		if err != nil {
			logger.Warnf("scan trash slices %s: %s", key, err)
			return true
		}
		if clean && len(rs) == len(ss) {
			for i, s := range ss {
				if rs[i] < 0 {
					m.deleteSlice(s.Id, s.Size)
				}
			}
		}
		return true
	})
}

func (m *kvMeta) scanPendingSlices(ctx Context, scan pendingSliceScan) error {
	if scan == nil {
		return nil
	}

	// slice refs: Kiiiiiiiissss
	klen := 1 + 8 + 4
	return m.client.scan(m.fmtKey("K"), func(key, v []byte) bool {
		refs := parseCounter(v)
		if len(key) == klen && refs < 0 {
			b := utils.ReadBuffer([]byte(key)[1:])
			id := b.Get64()
			size := b.Get32()
			clean, err := scan(id, size)
			if err != nil {
				logger.Warnf("scan pending deleted slices %d %d: %s", id, size, err)
				return true
			}
			if clean {
				// TODO: m.deleteSlice(id, size)
				// avoid lint warning
				_ = clean
			}
		}
		return true
	})
}

func (m *kvMeta) scanPendingFiles(ctx Context, scan pendingFileScan) error {
	if scan == nil {
		return nil
	}
	// deleted files: Diiiiiiiissssssss
	klen := 1 + 8 + 8

	var scanErr error
	if err := m.client.scan(m.fmtKey("D"), func(key, val []byte) bool {
		if scanErr != nil {
			return true
		}
		if len(key) != klen {
			scanErr = fmt.Errorf("invalid key %x", key)
			return true
		}
		ino := m.decodeInode(key[1:9])
		size := binary.BigEndian.Uint64(key[9:])
		ts := m.parseInt64(val)
		_, scanErr = scan(ino, size, ts)
		return true
	}); err != nil {
		return err
	}

	return scanErr
}

func (m *kvMeta) doRepair(ctx Context, inode Ino, attr *Attr) syscall.Errno {
	prefix := m.entryKey(inode, "")
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		attr.Nlink = 2
		tx.scan(prefix, nextKey(prefix), false, func(k, v []byte) bool {
			typ, _ := m.parseEntry(v)
			if typ == TypeDirectory {
				attr.Nlink++
			}
			return true
		})
		tx.set(m.inodeKey(inode), m.marshal(attr))
		m.genLog(tx, time.Now(), "REPAIRDIR(%d)", inode)
		return nil
	}, inode))
}

func (m *kvMeta) GetXattr(ctx Context, inode Ino, name string, vbuff *[]byte) syscall.Errno {
	defer m.timeit("GetXattr", time.Now())
	inode = m.checkRoot(inode)
	buf, err := m.get(m.xattrKey(inode, name))
	if err != nil {
		return errno(err)
	}
	if buf == nil {
		return ENOATTR
	}
	*vbuff = buf
	return 0
}

func (m *kvMeta) ListXattr(ctx Context, inode Ino, names *[]byte) syscall.Errno {
	defer m.timeit("ListXattr", time.Now())
	inode = m.checkRoot(inode)
	keys, err := m.scanKeys(ctx, m.xattrKey(inode, ""))
	if err != nil {
		return errno(err)
	}
	*names = nil
	prefix := len(m.xattrKey(inode, ""))
	for _, name := range keys {
		*names = append(*names, name[prefix:]...)
		*names = append(*names, 0)
	}

	val, err := m.get(m.inodeKey(inode))
	if err != nil {
		return errno(err)
	}
	if val == nil {
		return syscall.ENOENT
	}
	attr := &Attr{}
	m.parseAttr(val, attr)
	setXAttrACL(names, attr.AccessACL, attr.DefaultACL)
	return 0
}

func (m *kvMeta) doSetXattr(ctx Context, inode Ino, name string, value []byte, flags uint32) syscall.Errno {
	if len(value) == 0 && m.Name() == "tikv" {
		return syscall.EINVAL
	}
	key := m.xattrKey(inode, name)
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		v := tx.get(key)
		switch flags {
		case XattrCreate:
			if v != nil {
				return syscall.EEXIST
			}
		case XattrReplace:
			if v == nil {
				return ENOATTR
			}
		}
		if v == nil || !bytes.Equal(v, value) {
			tx.set(key, value)
		}
		m.genLog(tx, time.Now(), "SETXATTR(%d,%s,%s,%d)", inode, logEncode2(name), logEncode(value), flags)
		return nil
	}))
}

func (m *kvMeta) doRemoveXattr(ctx Context, inode Ino, name string) syscall.Errno {
	key := m.xattrKey(inode, name)
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		value := tx.get(key)
		if value == nil {
			return ENOATTR
		}
		tx.delete(key)
		m.genLog(tx, time.Now(), "REMOVEXATTR(%d,%s)", inode, logEncode2(name))
		return nil
	}))
}

func (m *kvMeta) getQuotaKey(qtype uint32, key uint64) ([]byte, error) {
	switch qtype {
	case DirQuotaType:
		return m.dirQuotaKey(Ino(key)), nil
	case UserQuotaType:
		return m.userQuotaKey(key), nil
	case GroupQuotaType:
		return m.groupQuotaKey(key), nil
	default:
		return nil, fmt.Errorf("invalid quota type: %d", qtype)
	}
}

func (m *kvMeta) doGetQuota(ctx Context, qtype uint32, key uint64) (*Quota, error) {
	quotaKey, err := m.getQuotaKey(qtype, key)
	if err != nil {
		return nil, err
	}

	buf, err := m.get(quotaKey)
	if err != nil {
		return nil, err
	}
	if buf == nil {
		return nil, nil
	}
	if len(buf) != 32 {
		return nil, fmt.Errorf("invalid quota value: %v", buf)
	}

	return m.parseQuota(buf), nil
}

func (m *kvMeta) doSetQuota(ctx Context, qtype uint32, key uint64, quota *Quota) (bool, error) {
	quotaKey, err := m.getQuotaKey(qtype, key)
	if err != nil {
		return false, err
	}

	var created bool
	err = m.txn(ctx, func(tx *kvTxn) error {
		buf := tx.get(quotaKey)
		var origin *Quota
		var exists bool
		if len(buf) == 32 {
			origin = m.parseQuota(buf)
			exists = true
		} else if len(buf) != 0 {
			return fmt.Errorf("invalid quota value: %v", buf)
		}

		if !exists {
			created = true
			origin = new(Quota)
			origin.MaxInodes, origin.MaxSpace = -1, -1
		} else {
			created = false
		}

		if quota.MaxSpace >= 0 {
			origin.MaxSpace = quota.MaxSpace
		}
		if quota.MaxInodes >= 0 {
			origin.MaxInodes = quota.MaxInodes
		}
		if quota.UsedSpace >= 0 {
			origin.UsedSpace = quota.UsedSpace
		}
		if quota.UsedInodes >= 0 {
			origin.UsedInodes = quota.UsedInodes
		}
		tx.set(quotaKey, m.packQuota(origin))
		m.genLog(tx, time.Now(), "SETQUOTA(%d,%d,%d,%d)", qtype, key, quota.MaxSpace, quota.MaxInodes)
		return nil
	})
	return created, err
}

func (m *kvMeta) doDelQuota(ctx Context, qtype uint32, key uint64) error {
	quotaKey, err := m.getQuotaKey(qtype, key)
	if err != nil {
		return err
	}

	if qtype == UserQuotaType || qtype == GroupQuotaType {
		quota := &Quota{}
		val, err := m.get(quotaKey)
		if err != nil {
			return err
		}
		if len(val) > 0 {
			quota = m.parseQuota(val)
		}
		quota.MaxSpace = -1
		quota.MaxInodes = -1
		return m.txn(ctx, func(tx *kvTxn) error {
			tx.set(quotaKey, m.packQuota(quota))
			m.genLog(tx, time.Now(), "DELQUOTA(%d,%d)", qtype, key)
			return nil
		})
	} else {
		// For dir quotas, remove all data
		return m.deleteKeys(quotaKey)
	}
}

func (m *kvMeta) doLoadQuotas(ctx Context) (map[uint64]*Quota, map[uint64]*Quota, map[uint64]*Quota, error) {
	format := m.getFormat()
	dirQuotas := make(map[uint64]*Quota)
	userQuotas := make(map[uint64]*Quota)
	groupQuotas := make(map[uint64]*Quota)

	quotaTypes := []struct {
		enabled bool
		prefix  string
		name    string
		quotas  map[uint64]*Quota
		decode  func(k string) uint64
	}{
		{format.DirStats, "QD", "dir", dirQuotas, func(k string) uint64 { return uint64(m.decodeInode([]byte(k[2:]))) }}, // skip prefix
		{format.UserGroupQuota, "QU", "user", userQuotas, func(k string) uint64 { return binary.BigEndian.Uint64([]byte(k[2:])) }},
		{format.UserGroupQuota, "QG", "group", groupQuotas, func(k string) uint64 { return binary.BigEndian.Uint64([]byte(k[2:])) }},
	}

	for _, qt := range quotaTypes {
		if !qt.enabled {
			continue
		}
		pairs, err := m.scanValues(ctx, m.fmtKey(qt.prefix), -1, nil)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to load %q quotas: %w", qt.name, err)
		}
		for k, v := range pairs {
			qt.quotas[qt.decode(k)] = m.parseQuota(v)
		}
	}

	return dirQuotas, userQuotas, groupQuotas, nil
}

func (m *kvMeta) cleanUgUsage(ctx Context, qtype uint32) error {
	if qtype != UserQuotaType && qtype != GroupQuotaType {
		return fmt.Errorf("invalid quota type: %d", qtype)
	}

	var prefix string
	if qtype == UserQuotaType {
		prefix = "QU"
	} else {
		prefix = "QG"
	}

	pairs, err := m.scanValues(ctx, m.fmtKey(prefix), -1, nil)
	if err != nil {
		return fmt.Errorf("failed to scan %s quotas: %w", prefix, err)
	}
	return m.txn(ctx, func(tx *kvTxn) error {
		for k, v := range pairs {
			if len(v) != 32 {
				continue
			}
			quota := m.parseQuota(v)
			quota.UsedSpace = 0
			quota.UsedInodes = 0
			tx.set([]byte(k), m.packQuota(quota))
		}
		return nil
	})
}

func (m *kvMeta) doSyncVolumeStat(ctx Context, used, inodes int64) error {
	if m.conf.ReadOnly {
		return syscall.EROFS
	}
	if err := m.doScanSustainedInodes(ctx, func(uid, gid uint32, length uint64) error {
		used += align4K(length)
		inodes++
		return nil
	}); err != nil {
		return err
	}
	logger.Debugf("Used space: %s, inodes: %d", humanize.IBytes(uint64(used)), inodes)
	err := m.setValue(m.counterKey(totalInodes), packCounter(inodes))
	if err != nil {
		return fmt.Errorf("set total inodes: %w", err)
	}
	return m.setValue(m.counterKey(usedSpace), packCounter(used))
}

func (m *kvMeta) doFlushQuotas(ctx Context, quotas []*iQuota) error {
	return m.txn(ctx, func(tx *kvTxn) error {
		keys := make([][]byte, 0, len(quotas))
		qs := make([]*iQuota, 0, len(quotas))
		for _, q := range quotas {
			key, err := m.getQuotaKey(q.qtype, q.qkey)
			if err != nil {
				return err
			}
			keys = append(keys, key)
			qs = append(qs, q)
		}
		for i, v := range tx.gets(keys...) {
			if len(v) == 0 {
				if qs[i].qtype == UserQuotaType || qs[i].qtype == GroupQuotaType {
					quota := &Quota{
						MaxSpace:   -1,
						MaxInodes:  -1,
						UsedSpace:  qs[i].quota.newSpace,
						UsedInodes: qs[i].quota.newInodes,
					}
					tx.set(keys[i], m.packQuota(quota))
				}
				continue
			}
			if len(v) != 32 {
				logger.Errorf("Invalid quota value: %v", v)
				continue
			}
			q := m.parseQuota(v)
			q.UsedSpace += qs[i].quota.newSpace
			q.UsedInodes += qs[i].quota.newInodes
			tx.set(keys[i], m.packQuota(q))
		}
		return nil
	})
}

func (m *kvMeta) dumpEntry(inode Ino, e *DumpedEntry, showProgress func(totalIncr, currentIncr int64)) error {
	ctx := Background()
	return m.client.txn(ctx, func(tx *kvTxn) error {
		a := tx.get(m.inodeKey(inode))
		if a == nil {
			logger.Warnf("inode %d not found", inode)
		}

		attr := &Attr{Nlink: 1}
		m.parseAttr(a, attr)
		if a == nil && e.Attr != nil {
			attr.Typ = typeFromString(e.Attr.Type)
			if attr.Typ == TypeDirectory {
				attr.Nlink = 2
			}
		}
		dumpAttr(attr, e.Attr)
		e.Attr.Inode = inode

		var xattrs []*DumpedXattr
		tx.scan(m.xattrKey(inode, ""), nextKey(m.xattrKey(inode, "")), false, func(k, v []byte) bool {
			xattrs = append(xattrs, &DumpedXattr{string(k[10:]), string(v)}) // "A" + inode + "X"
			return true
		})
		if len(xattrs) > 0 {
			sort.Slice(xattrs, func(i, j int) bool { return xattrs[i].Name < xattrs[j].Name })
			e.Xattrs = xattrs
		}

		accessACl, err := m.getACL(tx, attr.AccessACL)
		if err != nil {
			return err
		}
		e.AccessACL = dumpACL(accessACl)
		defaultACL, err := m.getACL(tx, attr.DefaultACL)
		if err != nil {
			return err
		}
		e.DefaultACL = dumpACL(defaultACL)

		if attr.Typ == TypeFile {
			e.Chunks = e.Chunks[:0]
			vals := make(map[string][]byte)
			tx.scan(m.chunkKey(inode, 0), m.chunkKey(inode, uint32(attr.Length/ChunkSize)+1),
				false, func(k, v []byte) bool {
					vals[string(k)] = v
					return true
				})
			for indx := uint32(0); uint64(indx)*ChunkSize < attr.Length; indx++ {
				v, ok := vals[string(m.chunkKey(inode, indx))]
				if !ok {
					continue
				}
				ss := readSliceBuf(v)
				if ss == nil {
					logger.Errorf("Corrupt value for inode %d chunk index %d", inode, indx)
				}
				slices := make([]*DumpedSlice, 0, len(ss))
				for _, s := range ss {
					slices = append(slices, &DumpedSlice{Id: s.id, Pos: s.pos, Size: s.size, Off: s.off, Len: s.len})
				}
				e.Chunks = append(e.Chunks, &DumpedChunk{indx, slices})
			}
		} else if attr.Typ == TypeSymlink {
			l := tx.get(m.symKey(inode))
			if l == nil {
				logger.Warnf("no link target for inode %d", inode)
			}
			e.Symlink = string(l)
		} else if attr.Typ == TypeDirectory {
			vals, err := m.scanValues(ctx, m.entryKey(inode, ""), 10000, nil)
			if err != nil {
				return err
			}
			if showProgress != nil {
				showProgress(int64(len(e.Entries)), 0)
			}
			if len(vals) < 10000 {
				e.Entries = make(map[string]*DumpedEntry, len(vals))
				for k, value := range vals {
					name := k[10:]
					ce := entryPool.Get()
					ce.Name = name
					typ, inode := m.parseEntry(value)
					ce.Attr.Inode = inode
					ce.Attr.Type = typeToString(typ)
					e.Entries[name] = ce
				}
			}
		}
		return nil
	}, 0)
}

func (m *kvMeta) dumpDir(ctx Context, inode Ino, tree *DumpedEntry, bw *bufio.Writer, depth, threads int, showProgress func(totalIncr, currentIncr int64)) error {
	bwWrite := func(s string) {
		if _, err := bw.WriteString(s); err != nil {
			panic(err)
		}
	}
	if tree.Entries == nil {
		// retry for large directory
		vals, err := m.scanValues(ctx, m.entryKey(inode, ""), -1, nil)
		if err != nil {
			return err
		}
		tree.Entries = make(map[string]*DumpedEntry, len(vals))
		for k, value := range vals {
			name := k[10:]
			ce := entryPool.Get()
			ce.Name = name
			typ, inode := m.parseEntry(value)
			ce.Attr.Inode = inode
			ce.Attr.Type = typeToString(typ)
			tree.Entries[name] = ce
		}
		if showProgress != nil {
			showProgress(int64(len(tree.Entries))-10000, 0)
		}
	}
	var entries []*DumpedEntry
	for _, e := range tree.Entries {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	_ = tree.writeJsonWithOutEntry(bw, depth)

	ms := make([]sync.Mutex, threads)
	conds := make([]*sync.Cond, threads)
	ready := make([]bool, threads)
	var err error
	for c := 0; c < threads; c++ {
		conds[c] = sync.NewCond(&ms[c])
		if c < len(entries) {
			go func(c int) {
				for i := c; i < len(entries) && err == nil; i += threads {
					e := entries[i]
					er := m.dumpEntry(e.Attr.Inode, e, showProgress)
					ms[c].Lock()
					ready[c] = true
					if er != nil {
						err = er
					}
					conds[c].Signal()
					for ready[c] && err == nil {
						conds[c].Wait()
					}
					ms[c].Unlock()
				}
			}(c)
		}
	}

	for i, e := range entries {
		c := i % threads
		ms[c].Lock()
		for !ready[c] && err == nil {
			conds[c].Wait()
		}
		ready[c] = false
		conds[c].Signal()
		ms[c].Unlock()
		if err != nil {
			return err
		}
		if e.Attr.Type == "directory" {
			err = m.dumpDir(ctx, e.Attr.Inode, e, bw, depth+2, threads, showProgress)
		} else {
			err = e.writeJSON(bw, depth+2)
		}
		if err != nil {
			return err
		}
		entries[i] = nil
		entryPool.Put(e)
		if i != len(entries)-1 {
			bwWrite(",")
		}
		if showProgress != nil {
			showProgress(0, 1)
		}
	}
	bwWrite(fmt.Sprintf("\n%s}\n%s}", strings.Repeat(jsonIndent, depth+1), strings.Repeat(jsonIndent, depth)))
	return nil
}

func (m *kvMeta) dumpDirFast(inode Ino, tree *DumpedEntry, bw *bufio.Writer, depth int, showProgress func(totalIncr, currentIncr int64)) error {
	bwWrite := func(s string) {
		if _, err := bw.WriteString(s); err != nil {
			panic(err)
		}
	}
	var names []string
	entries := tree.Entries
	for n, de := range entries {
		if !de.Attr.full && de.Attr.Inode != TrashInode {
			logger.Warnf("Corrupt inode: %d, missing attribute", inode)
		}
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	_ = tree.writeJsonWithOutEntry(bw, depth)
	for i, name := range names {
		e := entries[name]
		e.Name = name
		inode := e.Attr.Inode
		if e.Attr.Type == "directory" {
			_ = m.dumpDirFast(inode, e, bw, depth+2, showProgress)
		} else {
			_ = e.writeJSON(bw, depth+2)
		}
		if i != len(entries)-1 {
			bwWrite(",")
		}
		if showProgress != nil {
			showProgress(0, 1)
		}
	}
	bwWrite(fmt.Sprintf("\n%s}\n%s}", strings.Repeat(jsonIndent, depth+1), strings.Repeat(jsonIndent, depth)))
	return nil
}

func (m *kvMeta) DumpMeta(w io.Writer, root Ino, threads int, keepSecret, fast, skipTrash bool) (err error) {
	defer func() {
		if p := recover(); p != nil {
			debug.PrintStack()
			if e, ok := p.(error); ok {
				err = e
			} else {
				err = errors.Errorf("DumpMeta error: %v", p)
			}
		}
	}()
	ctx := Background()
	var (
		lastChangelog int64
		changeLogs    []*DumpedChangeLog
	)
	if m.getFormat().ChangeLog {
		err = m.client.txn(ctx, func(tx *kvTxn) error {
			maxKey := m.findLastLogKey(tx)
			if maxKey == 0 {
				return nil
			}
			beginID := m.client.rewind(maxKey, 1)
			m.scanLogRange(tx, beginID, maxKey+1, false, func(id uint64, k, v []byte) bool {
				changeLogs = append(changeLogs, &DumpedChangeLog{
					Version: int64(id),
					Entry:   string(v),
				})
				return true
			})
			lastChangelog = int64(maxKey)
			return nil
		}, 0)
		if err != nil {
			return err
		}
	}
	vals, err := m.scanValues(ctx, m.fmtKey("D"), -1, nil)
	if err != nil {
		return err
	}
	dels := make([]*DumpedDelFile, 0, len(vals))
	for k, v := range vals {
		b := utils.FromBuffer([]byte(k[1:])) // "D"
		if b.Len() != 16 {
			logger.Warnf("invalid delfileKey: %s", k)
			continue
		}
		inode := m.decodeInode(b.Get(8))
		dels = append(dels, &DumpedDelFile{inode, b.Get64(), m.parseInt64(v)})
	}

	progress := utils.NewProgress(false)
	defer progress.Done()
	var tree, trash *DumpedEntry
	root = m.checkRoot(root)

	bInodes, _ := m.get(m.counterKey(totalInodes))
	inodeTotal := parseCounter(bInodes)
	if root == RootInode && fast { // make snap
		m.snap = make(map[Ino]*DumpedEntry)
		defer func() {
			m.snap = nil
		}()
		bar := progress.AddCountBar("Scan keys", 0)
		bUsed, _ := m.get(m.counterKey(usedSpace))
		used := parseCounter(bUsed)
		var guessKeyTotal int64 = 3 // setting, nextInode, nextChunk
		if inodeTotal > 0 {
			guessKeyTotal += int64(math.Ceil((float64(used/inodeTotal/(64*1024*1024)) + float64(3)) * float64(inodeTotal)))
		}
		bar.SetCurrent(0) // Reset
		bar.SetTotal(guessKeyTotal)
		threshold := 0.1
		var cnt int

		if err = m.cacheACLs(Background()); err != nil {
			return err
		}

		err := m.client.scan(nil, func(key, value []byte) bool {
			if len(key) > 9 && key[0] == 'A' {
				ino := m.decodeInode(key[1:9])
				e := m.snap[ino]
				if e == nil {
					e = &DumpedEntry{Attr: &DumpedAttr{Inode: ino}}
					m.snap[ino] = e
				}
				switch key[9] {
				case 'I':
					attr := &Attr{Nlink: 1}
					m.parseAttr(value, attr)
					dumpAttr(attr, e.Attr)
					e.Attr.Inode = ino
					e.AccessACL = dumpACL(m.aclCache.Get(attr.AccessACL))
					e.DefaultACL = dumpACL(m.aclCache.Get(attr.DefaultACL))
				case 'C':
					indx := binary.BigEndian.Uint32(key[10:])
					ss := readSliceBuf(value)
					if ss == nil {
						logger.Errorf("Corrupt value for inode %d chunk index %d", ino, indx)
					}
					slices := make([]*DumpedSlice, 0, len(ss))
					for _, s := range ss {
						slices = append(slices, &DumpedSlice{Id: s.id, Pos: s.pos, Size: s.size, Off: s.off, Len: s.len})
					}
					e.Chunks = append(e.Chunks, &DumpedChunk{indx, slices})
				case 'D':
					name := string(key[10:])
					typ, inode := m.parseEntry(value)
					child := m.snap[inode]
					if child == nil {
						child = &DumpedEntry{Attr: &DumpedAttr{Inode: inode, Type: typeToString(typ)}}
						m.snap[inode] = child
					} else if child.Attr.Type == "" {
						child.Attr.Type = typeToString(typ)
					}
					if e.Entries == nil {
						e.Entries = map[string]*DumpedEntry{}
					}
					e.Entries[name] = child
				case 'X':
					e.Xattrs = append(e.Xattrs, &DumpedXattr{string(key[10:]), string(value)})
				case 'S':
					e.Symlink = string(value)
				}
			}
			cnt++
			if cnt%100 == 0 && bar.Current() > int64(math.Ceil(float64(guessKeyTotal)*(1-threshold))) {
				guessKeyTotal += int64(math.Ceil(float64(guessKeyTotal) * threshold))
				bar.SetTotal(guessKeyTotal)
			}
			bar.Increment()
			return true
		})
		if err != nil {
			return err
		}
		bar.Done()
		tree = m.snap[root]
		if !skipTrash {
			trash = m.snap[TrashInode]
			if trash == nil {
				trash = &DumpedEntry{
					Attr: &DumpedAttr{
						Inode: TrashInode,
						Type:  "directory",
						Nlink: 2,
					},
				}
				m.snap[TrashInode] = trash
			}
		}
	} else {
		tree = &DumpedEntry{
			Attr: &DumpedAttr{
				Inode: root,
				Type:  "directory",
			},
		}
		if err = m.dumpEntry(root, tree, nil); err != nil {
			return err
		}
		if root == RootInode && !skipTrash {
			trash = &DumpedEntry{
				Attr: &DumpedAttr{
					Inode: TrashInode,
					Type:  "directory",
				},
			}
			if err = m.dumpEntry(TrashInode, trash, nil); err != nil {
				return err
			}
		}
	}

	if tree == nil || tree.Attr == nil {
		return errors.New("The entry of the root inode was not found")
	}
	tree.Name = "FSTree"

	var rs [][]byte
	err = m.txn(Background(), func(tx *kvTxn) error {
		rs = tx.gets(m.counterKey(usedSpace),
			m.counterKey(totalInodes),
			m.counterKey("nextInode"),
			m.counterKey("nextChunk"),
			m.counterKey("nextSession"),
			m.counterKey("nextTrash"))
		return nil
	})
	if err != nil {
		return err
	}
	cs := make([]int64, len(rs))
	for i, r := range rs {
		if r != nil {
			cs[i] = parseCounter(r)
		}
	}

	vals, err = m.scanValues(ctx, m.fmtKey("SS"), -1, nil)
	if err != nil {
		return err
	}
	ss := make(map[uint64][]Ino)
	for k := range vals {
		b := utils.FromBuffer([]byte(k[2:])) // "SS"
		if b.Len() != 16 {
			return fmt.Errorf("invalid sustainedKey: %s", k)
		}
		sid := b.Get64()
		inode := m.decodeInode(b.Get(8))
		ss[sid] = append(ss[sid], inode)
	}
	sessions := make([]*DumpedSustained, 0, len(ss))
	for k, v := range ss {
		sessions = append(sessions, &DumpedSustained{k, v})
	}

	// Fetch dir quotas
	pairs, err := m.scanValues(ctx, m.fmtKey("QD"), -1, func(k, v []byte) bool {
		return len(k) == 10 && len(v) == 32
	})
	if err != nil {
		return err
	}
	dirQuotas := make(map[Ino]*DumpedQuota, len(pairs))
	for k, v := range pairs {
		q := m.parseQuota(v)
		dirQuotas[m.decodeInode([]byte(k[2:]))] = &DumpedQuota{
			MaxSpace:   q.MaxSpace,
			MaxInodes:  q.MaxInodes,
			UsedSpace:  q.UsedSpace,
			UsedInodes: q.UsedInodes,
		}
	}

	// Fetch user and group quotas
	ugQuotas := make(map[string]map[uint64]*DumpedQuota)
	for _, prefix := range []string{"QU", "QG"} {
		pairs, err := m.scanValues(ctx, m.fmtKey(prefix), -1, func(k, v []byte) bool {
			return len(k) == 10 && len(v) == 32
		})
		if err != nil {
			return err
		}
		quotas := make(map[uint64]*DumpedQuota, len(pairs))
		for k, v := range pairs {
			q := m.parseQuota(v)
			if q.MaxSpace == -1 && q.MaxInodes == -1 {
				continue
			}
			quotas[binary.BigEndian.Uint64([]byte(k[2:]))] = &DumpedQuota{
				MaxSpace:   q.MaxSpace,
				MaxInodes:  q.MaxInodes,
				UsedSpace:  q.UsedSpace,
				UsedInodes: q.UsedInodes,
			}
		}
		ugQuotas[prefix] = quotas
	}

	dm := DumpedMeta{
		Setting: m.GetFormat(),
		Counters: &DumpedCounters{
			UsedSpace:     cs[0],
			UsedInodes:    cs[1],
			NextInode:     cs[2],
			NextChunk:     cs[3],
			NextSession:   cs[4],
			NextTrash:     cs[5],
			LastChangelog: lastChangelog,
		},
		Sustained:   sessions,
		DelFiles:    dels,
		ChangeLog:   changeLogs,
		Quotas:      dirQuotas,
		UserQuotas:  ugQuotas["QU"],
		GroupQuotas: ugQuotas["QG"],
	}
	if root != RootInode {
		dm.UserQuotas = nil
		dm.GroupQuotas = nil
	}
	if !keepSecret && dm.Setting.SecretKey != "" {
		dm.Setting.SecretKey = "removed"
		logger.Warnf("Secret key is removed for the sake of safety")
	}
	if !keepSecret && dm.Setting.SessionToken != "" {
		dm.Setting.SessionToken = "removed"
		logger.Warnf("Session token is removed for the sake of safety")
	}
	bw, err := dm.writeJsonWithOutTree(w)
	if err != nil {
		return err
	}
	useTotal := root == RootInode && !skipTrash
	bar := progress.AddCountBar("Dumped entries", 1) // with root
	if useTotal {
		bar.SetTotal(inodeTotal)
	}
	bar.Increment()
	if trash != nil {
		trash.Name = "Trash"
		bar.IncrTotal(1)
		bar.Increment()
	}
	showProgress := func(totalIncr, currentIncr int64) {
		if !useTotal {
			bar.IncrTotal(totalIncr)
		}
		bar.IncrInt64(currentIncr)
	}
	if m.snap != nil {
		if err = m.dumpDirFast(root, tree, bw, 1, showProgress); err != nil {
			return err
		}
	} else {
		showProgress(int64(len(tree.Entries)), 0)
		if err = m.dumpDir(ctx, root, tree, bw, 1, threads, showProgress); err != nil {
			return err
		}
	}
	if trash != nil {
		if _, err = bw.WriteString(","); err != nil {
			return err
		}
		if m.snap != nil {
			if err = m.dumpDirFast(TrashInode, trash, bw, 1, showProgress); err != nil {
				return err
			}
		} else {
			showProgress(int64(len(tree.Entries)), 0)
			if err = m.dumpDir(ctx, TrashInode, trash, bw, 1, threads, showProgress); err != nil {
				return err
			}
		}
	}
	if _, err = bw.WriteString("\n}\n"); err != nil {
		return err
	}

	return bw.Flush()
}

type pair struct {
	key   []byte
	value []byte
}

func (m *kvMeta) loadEntry(e *DumpedEntry, kv chan *pair, aclMaxId *uint32) {
	inode := e.Attr.Inode
	attr := loadAttr(e.Attr)
	attr.Parent = e.Parents[0]
	if attr.Typ == TypeFile {
		attr.Length = e.Attr.Length
		for _, c := range e.Chunks {
			if len(c.Slices) == 0 {
				continue
			}
			slices := make([]byte, 0, sliceBytes*len(c.Slices))
			for _, s := range c.Slices {
				slices = append(slices, marshalSlice(s.Pos, s.Id, s.Size, s.Off, s.Len)...)
			}
			kv <- &pair{m.chunkKey(inode, c.Index), slices}
		}
	} else if attr.Typ == TypeDirectory {
		attr.Length = 4 << 10
		var stat dirStat
		for name, c := range e.Entries {
			length := uint64(0)
			if typeFromString(c.Attr.Type) == TypeFile {
				length = c.Attr.Length
			}
			stat.length += int64(length)
			stat.space += align4K(length)
			stat.inodes++

			kv <- &pair{m.entryKey(inode, string(unescape(name))), m.packEntry(typeFromString(c.Attr.Type), c.Attr.Inode)}
		}
		kv <- &pair{m.dirStatKey(inode), m.packDirStat(&stat)}
	} else if attr.Typ == TypeSymlink {
		symL := unescape(e.Symlink)
		attr.Length = uint64(len(symL))
		kv <- &pair{m.symKey(inode), []byte(symL)}
	}
	for _, x := range e.Xattrs {
		kv <- &pair{m.xattrKey(inode, x.Name), []byte(unescape(x.Value))}
	}

	attr.AccessACL = m.saveACL(loadACL(e.AccessACL), aclMaxId)
	attr.DefaultACL = m.saveACL(loadACL(e.DefaultACL), aclMaxId)
	kv <- &pair{m.inodeKey(inode), m.marshal(attr)}
}

func (m *kvMeta) LoadMeta(r io.Reader) error {
	var exist bool
	err := m.txn(Background(), func(tx *kvTxn) error {
		exist = tx.exist(m.fmtKey())
		return nil
	})
	if err != nil {
		return err
	}
	if exist {
		return fmt.Errorf("Database %s://%s is not empty", m.Name(), m.addr)
	}

	kv := make(chan *pair, 10000)
	batch := 10000
	if m.Name() == "etcd" {
		batch = 128
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var buffer []*pair
			var total int
			for p := range kv {
				buffer = append(buffer, p)
				total += len(p.key) + len(p.value)
				if len(buffer) >= batch || total > 5<<20 {
					err := m.txn(Background(), func(tx *kvTxn) error {
						for _, p := range buffer {
							tx.set(p.key, p.value)
						}
						return nil
					})
					if err != nil {
						logger.Fatalf("write %d pairs: %s", len(buffer), err)
					}
					buffer = buffer[:0]
					total = 0
				}
			}
			if len(buffer) > 0 {
				err := m.txn(Background(), func(tx *kvTxn) error {
					for _, p := range buffer {
						tx.set(p.key, p.value)
					}
					return nil
				})
				if err != nil {
					logger.Fatalf("write %d pairs: %s", len(buffer), err)
				}
			}
		}()
	}

	var aclMaxId uint32
	dm, counters, parents, refs, err := loadEntries(r, func(e *DumpedEntry) { m.loadEntry(e, kv, &aclMaxId) }, nil)
	if err != nil {
		return err
	}
	m.setFormat(&dm.Setting)

	if err = m.loadDumpedACLs(Background()); err != nil {
		return err
	}

	format, _ := json.MarshalIndent(dm.Setting, "", "")
	kv <- &pair{m.fmtKey("setting"), format}
	kv <- &pair{m.counterKey(usedSpace), packCounter(counters.UsedSpace)}
	kv <- &pair{m.counterKey(totalInodes), packCounter(counters.UsedInodes)}
	kv <- &pair{m.counterKey("nextInode"), packCounter(counters.NextInode)}
	kv <- &pair{m.counterKey("nextChunk"), packCounter(counters.NextChunk)}
	kv <- &pair{m.counterKey("nextSession"), packCounter(counters.NextSession)}
	kv <- &pair{m.counterKey("nextTrash"), packCounter(counters.NextTrash)}
	for _, d := range dm.DelFiles {
		kv <- &pair{m.delfileKey(d.Inode, d.Length), m.packInt64(d.Expire)}
	}
	for k, v := range refs {
		if v > 1 {
			kv <- &pair{m.sliceKey(k.id, k.size), packCounter(v - 1)}
		}
	}
	close(kv)
	wg.Wait()

	// update nlinks and parents for hardlinks
	st := make(map[Ino]int64)
	err = m.txn(Background(), func(tx *kvTxn) error {
		for i, ps := range parents {
			if len(ps) > 1 {
				a := tx.get(m.inodeKey(i))
				// reset nlink and parent
				binary.BigEndian.PutUint32(a[47:51], uint32(len(ps))) // nlink
				binary.BigEndian.PutUint64(a[63:71], 0)
				tx.set(m.inodeKey(i), a)
				for k := range st {
					delete(st, k)
				}
				for _, p := range ps {
					st[p] = st[p] + 1
				}
				for p, c := range st {
					tx.set(m.parentKey(i, p), packCounter(c))
				}
			}
		}
		return nil
	})
	m.loadDumpedQuotas(Background(), dm)
	return err
}

func (m *kvMeta) doCloneEntry(ctx Context, srcIno Ino, parent Ino, name string, ino Ino, originAttr *Attr, cmode uint8, cumask uint16, top bool) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		a := tx.get(m.inodeKey(srcIno))
		if a == nil {
			return syscall.ENOENT
		}
		m.parseAttr(a, originAttr)
		attr := *originAttr
		if eno := m.Access(ctx, srcIno, MODE_MASK_R, &attr); eno != 0 {
			return eno
		}
		attr.Parent = parent
		now := time.Now()
		if cmode&CLONE_MODE_PRESERVE_ATTR == 0 {
			attr.Uid = ctx.Uid()
			attr.Gid = ctx.Gid()
			attr.Mode &= ^cumask
			attr.Atime = now.Unix()
			attr.Mtime = now.Unix()
			attr.Ctime = now.Unix()
			attr.Atimensec = uint32(now.Nanosecond())
			attr.Mtimensec = uint32(now.Nanosecond())
			attr.Ctimensec = uint32(now.Nanosecond())
		}
		// TODO: preserve hardlink
		if attr.Typ == TypeFile && attr.Nlink > 1 {
			attr.Nlink = 1
		}

		if top {
			var pattr Attr
			a = tx.get(m.inodeKey(parent))
			if a == nil {
				return syscall.ENOENT
			}
			m.parseAttr(a, &pattr)
			if pattr.Typ != TypeDirectory {
				return syscall.ENOTDIR
			}
			if (pattr.Flags & FlagImmutable) != 0 {
				return syscall.EPERM
			}
			if tx.get(m.entryKey(parent, name)) != nil {
				return syscall.EEXIST
			}
			if eno := m.Access(ctx, parent, MODE_MASK_W|MODE_MASK_X, &pattr); eno != 0 {
				return eno
			}
			if attr.Typ != TypeDirectory {
				now := time.Now()
				pattr.Mtime = now.Unix()
				pattr.Mtimensec = uint32(now.Nanosecond())
				pattr.Ctime = now.Unix()
				pattr.Ctimensec = uint32(now.Nanosecond())
				tx.set(m.inodeKey(parent), m.marshal(&pattr))
			}
		}

		tx.set(m.inodeKey(ino), m.marshal(&attr))
		prefix := m.xattrKey(srcIno, "")
		tx.scan(prefix, nextKey(prefix), false, func(k, v []byte) bool {
			tx.set(m.xattrKey(ino, string(k[len(prefix):])), v)
			return true
		})
		if top && attr.Typ == TypeDirectory {
			tx.set(m.detachedKey(ino), m.packInt64(time.Now().Unix()))
		} else {
			tx.set(m.entryKey(parent, name), m.packEntry(attr.Typ, ino))
		}

		switch attr.Typ {
		case TypeDirectory:
			tx.set(m.dirStatKey(ino), tx.get(m.dirStatKey(srcIno)))
		case TypeFile:
			if attr.Length != 0 {
				vals := make(map[string][]byte)
				tx.scan(m.chunkKey(srcIno, 0), m.chunkKey(srcIno, uint32(attr.Length/ChunkSize)+1),
					false, func(k, v []byte) bool {
						vals[string(k)] = v
						return true
					})

				refKeys := make([][]byte, 0, len(vals))
				for indx := uint32(0); indx <= uint32(attr.Length/ChunkSize); indx++ {
					if v, ok := vals[string(m.chunkKey(srcIno, indx))]; ok {
						tx.set(m.chunkKey(ino, indx), v)
						ss := readSliceBuf(v)
						for _, s := range ss {
							if s.id > 0 {
								refKeys = append(refKeys, m.sliceKey(s.id, s.size))
							}
						}
					}
				}
				refs := tx.gets(refKeys...)
				for i := range refKeys {
					tx.set(refKeys[i], packCounter(parseCounter(refs[i])+1))
				}
			}
		case TypeSymlink:
			tx.set(m.symKey(ino), tx.get(m.symKey(srcIno)))
		}
		m.genLog(tx, time.Now(), "CLONE(%d,%d,%s,%d,%d,%d,%t):%d", srcIno, parent, logEncode2(name), ino, cmode, cumask, top, ino)
		return nil
	}, srcIno))
}

func (m *kvMeta) doFindDetachedNodes(t time.Time) []Ino {
	vals, err := m.scanValues(Background(), m.fmtKey("N"), -1, func(k, v []byte) bool {
		return len(k) == 9 && m.parseInt64(v) < t.Unix()
	})
	if err != nil {
		logger.Errorf("Scan detached nodes error: %s", err)
		return nil
	}
	var inodes []Ino
	for k := range vals {
		inodes = append(inodes, m.decodeInode([]byte(k)[1:]))
	}
	return inodes
}

func (m *kvMeta) doCleanupDetachedNode(ctx Context, ino Ino) syscall.Errno {
	buf, err := m.get(m.inodeKey(ino))
	if err != nil || buf == nil {
		return errno(err)
	}
	rmConcurrent := make(chan int, 10)
	if eno := m.emptyDir(withIgnoredAttrFlags(ctx), ino, true, nil, rmConcurrent); eno != 0 {
		return eno
	}
	m.updateStats(-align4K(0), -1)
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		tx.delete(m.inodeKey(ino))
		tx.deleteKeys(m.xattrKey(ino, ""))
		tx.delete(m.dirStatKey(ino))
		tx.delete(m.detachedKey(ino))
		m.genLog(tx, time.Now(), "CLEANUP(%d)", ino)
		return nil
	}, ino))
}

func (m *kvMeta) doBatchClone(ctx Context, srcParent Ino, dstParent Ino, entries []*Entry, cmode uint8, cumask uint16, result *batchCloneResult) syscall.Errno {
	if len(entries) == 0 {
		return 0
	}

	type cloneInfo struct {
		srcIno Ino
		dstIno Ino
		name   string
	}

	cloneInfos := make([]*cloneInfo, len(entries))
	srcInodes := make([]Ino, 0, len(entries))
	srcInodeSet := make(map[Ino]struct{}, len(entries))
	for i, e := range entries {
		dstIno, err := m.nextInode()
		if err != nil {
			return errno(err)
		}
		cloneInfos[i] = &cloneInfo{srcIno: e.Inode, dstIno: dstIno, name: string(e.Name)}
		if _, exists := srcInodeSet[e.Inode]; !exists {
			srcInodeSet[e.Inode] = struct{}{}
			srcInodes = append(srcInodes, e.Inode)
		}
	}

	return errno(m.txn(ctx, func(tx *kvTxn) error {
		now := time.Now()
		*result = batchCloneResult{deltas: make(ugQuotaDeltas)}

		// validate destination parent
		pa := tx.get(m.inodeKey(dstParent))
		if pa == nil {
			return syscall.ENOENT
		}
		var pattr Attr
		m.parseAttr(pa, &pattr)
		if pattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if (pattr.Flags & FlagImmutable) != 0 {
			return syscall.EPERM
		}
		if eno := m.Access(ctx, dstParent, MODE_MASK_W|MODE_MASK_X, &pattr); eno != 0 {
			return eno
		}

		// batch fetch all source inodes
		srcKeys := make([][]byte, len(srcInodes))
		for i, ino := range srcInodes {
			srcKeys[i] = m.inodeKey(ino)
		}
		srcVals := tx.gets(srcKeys...)
		srcNodeMap := make(map[Ino][]byte, len(srcInodes))
		for i, ino := range srcInodes {
			if srcVals[i] == nil {
				return syscall.ENOENT
			}
			srcNodeMap[ino] = srcVals[i]
		}

		type fileCloneInfo struct {
			srcIno Ino
			dstIno Ino
			length uint64
		}
		type symlinkCloneInfo struct {
			srcIno Ino
			dstIno Ino
		}
		fileClones := make([]fileCloneInfo, 0)
		symlinkClones := make([]symlinkCloneInfo, 0)

		for _, info := range cloneInfos {
			sv, ok := srcNodeMap[info.srcIno]
			if !ok {
				return syscall.ENOENT
			}
			var attr Attr
			m.parseAttr(sv, &attr)
			if attr.Typ == TypeDirectory {
				return syscall.EINVAL
			}
			if eno := m.Access(ctx, info.srcIno, MODE_MASK_R, &attr); eno != 0 {
				return eno
			}

			attr.Parent = dstParent
			if cmode&CLONE_MODE_PRESERVE_ATTR == 0 {
				attr.Uid = ctx.Uid()
				attr.Gid = ctx.Gid()
				attr.Mode &= ^cumask
				attr.Atime = now.Unix()
				attr.Mtime = now.Unix()
				attr.Ctime = now.Unix()
				attr.Atimensec = uint32(now.Nanosecond())
				attr.Mtimensec = uint32(now.Nanosecond())
				attr.Ctimensec = uint32(now.Nanosecond())
			}
			if attr.Typ == TypeFile && attr.Nlink > 1 {
				attr.Nlink = 1
			}

			// check entry does not exist
			if tx.get(m.entryKey(dstParent, info.name)) != nil {
				return syscall.EEXIST
			}
			if m.conf.CaseInsensi {
				if e := m.resolveCase(ctx, dstParent, info.name); e != nil {
					return syscall.EEXIST
				}
			}

			// write destination inode and entry
			tx.set(m.inodeKey(info.dstIno), m.marshal(&attr))
			tx.set(m.entryKey(dstParent, info.name), m.packEntry(attr.Typ, info.dstIno))

			switch attr.Typ {
			case TypeFile:
				if attr.Length > 0 {
					fileClones = append(fileClones, fileCloneInfo{srcIno: info.srcIno, dstIno: info.dstIno, length: attr.Length})
				}
			case TypeSymlink:
				symlinkClones = append(symlinkClones, symlinkCloneInfo{srcIno: info.srcIno, dstIno: info.dstIno})
			}

			// copy xattrs
			prefix := m.xattrKey(info.srcIno, "")
			tx.scan(prefix, nextKey(prefix), false, func(k, v []byte) bool {
				tx.set(m.xattrKey(info.dstIno, string(k[len(prefix):])), v)
				return true
			})

			entrySpace := align4K(attr.Length)
			if attr.Typ == TypeFile {
				result.length += int64(attr.Length)
			}
			result.space += entrySpace
			result.inodes++
			result.deltas.add(&ugQuotaDelta{
				Uid:    attr.Uid,
				Gid:    attr.Gid,
				Space:  entrySpace,
				Inodes: 1,
			})
		}

		// copy file chunks and update slice refs
		refCounts := make(map[string]int) // sliceKey -> delta
		for _, fc := range fileClones {
			tx.scan(m.chunkKey(fc.srcIno, 0), m.chunkKey(fc.srcIno, uint32(fc.length/ChunkSize)+1),
				false, func(k, v []byte) bool {
					// extract chunk index from key
					indx := binary.BigEndian.Uint32(k[len(k)-4:])
					tx.set(m.chunkKey(fc.dstIno, indx), v)
					for _, s := range readSliceBuf(v) {
						if s.id > 0 {
							refCounts[string(m.sliceKey(s.id, s.size))]++
						}
					}
					return true
				})
		}
		if len(refCounts) > 0 {
			refKeys := make([][]byte, 0, len(refCounts))
			for k := range refCounts {
				refKeys = append(refKeys, []byte(k))
			}
			refs := tx.gets(refKeys...)
			for i, k := range refKeys {
				tx.set(k, packCounter(parseCounter(refs[i])+int64(refCounts[string(k)])))
			}
		}

		// copy symlinks
		for _, sc := range symlinkClones {
			target := tx.get(m.symKey(sc.srcIno))
			if target == nil {
				return syscall.ENOENT
			}
			tx.set(m.symKey(sc.dstIno), target)
		}

		return nil
	}, dstParent))
}

func (m *kvMeta) doAttachDirNode(ctx Context, parent Ino, inode Ino, name string) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		a := tx.get(m.inodeKey(parent))
		if a == nil {
			return syscall.ENOENT
		}
		var pattr Attr
		m.parseAttr(a, &pattr)
		if pattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if pattr.Parent > TrashInode {
			return syscall.ENOENT
		}
		if (pattr.Flags & FlagImmutable) != 0 {
			return syscall.EPERM
		}
		if tx.get(m.entryKey(parent, name)) != nil {
			return syscall.EEXIST
		}

		pattr.Nlink++
		now := time.Now()
		pattr.Mtime = now.Unix()
		pattr.Mtimensec = uint32(now.Nanosecond())
		pattr.Ctime = now.Unix()
		pattr.Ctimensec = uint32(now.Nanosecond())
		tx.set(m.inodeKey(parent), m.marshal(&pattr))
		tx.set(m.entryKey(parent, name), m.packEntry(TypeDirectory, inode))
		tx.delete(m.detachedKey(inode))
		m.genLog(tx, now, "ATTACH(%d,%d,%s)", inode, parent, logEncode2(name))
		return nil
	}, parent))
}

func (m *kvMeta) doTouchAtime(ctx Context, inode Ino, attr *Attr, now time.Time) (bool, error) {
	var updated bool
	err := m.txn(ctx, func(tx *kvTxn) error {
		a := tx.get(m.inodeKey(inode))
		if a == nil {
			return syscall.ENOENT
		}
		m.parseAttr(a, attr)
		if !m.atimeNeedsUpdate(attr, now) {
			return nil
		}
		attr.Atime = now.Unix()
		attr.Atimensec = uint32(now.Nanosecond())
		tx.set(m.inodeKey(inode), m.marshal(attr))
		updated = true
		m.genLog(tx, now, "ACCESS(%d)", inode)
		return nil
	}, inode)
	return updated, err
}

func (m *kvMeta) doSetFacl(ctx Context, ino Ino, aclType uint8, rule *aclAPI.Rule) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		val := tx.get(m.inodeKey(ino))
		if val == nil {
			return syscall.ENOENT
		}
		attr := &Attr{}
		m.parseAttr(val, attr)

		if ctx.Uid() != 0 && ctx.Uid() != attr.Uid {
			return syscall.EPERM
		}

		if attr.Flags&FlagImmutable != 0 {
			return syscall.EPERM
		}

		oriACL, oriMode := getAttrACLId(attr, aclType), attr.Mode

		// https://github.com/torvalds/linux/blob/480e035fc4c714fb5536e64ab9db04fedc89e910/fs/fuse/acl.c#L143-L151
		// TODO: check linux capabilities
		if ctx.Uid() != 0 && !inGroup(ctx, attr.Gid) {
			// clear sgid
			attr.Mode &= 05777
		}

		if rule.IsEmpty() {
			// remove acl
			setAttrACLId(attr, aclType, aclAPI.None)
		} else if rule.IsMinimal() && aclType == aclAPI.TypeAccess {
			// remove acl
			setAttrACLId(attr, aclType, aclAPI.None)
			// set mode
			attr.Mode &= 07000
			attr.Mode |= ((rule.Owner & 7) << 6) | ((rule.Group & 7) << 3) | (rule.Other & 7)
		} else {
			// set acl
			rule.InheritPerms(attr.Mode)
			aclId, err := m.insertACL(tx, rule)
			if err != nil {
				return err
			}
			setAttrACLId(attr, aclType, aclId)

			// set mode
			if aclType == aclAPI.TypeAccess {
				attr.Mode &= 07000
				attr.Mode |= ((rule.Owner & 7) << 6) | ((rule.Mask & 7) << 3) | (rule.Other & 7)
			}
		}

		// update attr
		if oriACL != getAttrACLId(attr, aclType) || oriMode != attr.Mode {
			now := time.Now()
			attr.Ctime = now.Unix()
			attr.Ctimensec = uint32(now.Nanosecond())
			tx.set(m.inodeKey(ino), m.marshal(attr))
			m.genLog(tx, now, "SETFACL(%d,%d,%s)", ino, aclType, logEncode(rule.Encode()))
		}
		return nil
	}, ino))
}

func (m *kvMeta) doGetFacl(ctx Context, ino Ino, aclType uint8, aclId uint32, rule *aclAPI.Rule) syscall.Errno {
	return errno(m.client.txn(ctx, func(tx *kvTxn) error {
		if aclId == aclAPI.None {
			val := tx.get(m.inodeKey(ino))
			if val == nil {
				return syscall.ENOENT
			}
			attr := &Attr{}
			m.parseAttr(val, attr)
			m.of.Update(ino, attr)

			aclId = getAttrACLId(attr, aclType)
		}

		a, err := m.getACL(tx, aclId)
		if err != nil {
			return err
		}
		if a == nil {
			return ENOATTR
		}
		*rule = *a
		return nil
	}, 0))
}

func (m *kvMeta) insertACL(tx *kvTxn, rule *aclAPI.Rule) (uint32, error) {
	if rule == nil || rule.IsEmpty() {
		return aclAPI.None, nil
	}

	if err := m.tryLoadMissACLs(tx); err != nil {
		logger.Warnf("load miss acls error: %s", err)
	}

	var aclId uint32
	if aclId = m.aclCache.GetId(rule); aclId == aclAPI.None {
		newId, err := m.incrCounter(aclCounter, 1)
		if err != nil {
			return aclAPI.None, err
		}
		aclId = uint32(newId)

		tx.set(m.aclKey(aclId), rule.Encode())
		m.aclCache.Put(aclId, rule)
	}
	return aclId, nil
}

func (m *kvMeta) tryLoadMissACLs(tx *kvTxn) error {
	missIds := m.aclCache.GetMissIds()
	if len(missIds) > 0 {
		missKeys := make([][]byte, len(missIds))
		for i, id := range missIds {
			missKeys[i] = m.aclKey(id)
		}

		acls := tx.gets(missKeys...)
		for i, data := range acls {
			var rule aclAPI.Rule
			if len(data) > 0 {
				rule.Decode(data)
			}
			m.aclCache.Put(missIds[i], &rule)
		}
	}
	return nil
}

func (m *kvMeta) getACL(tx *kvTxn, id uint32) (*aclAPI.Rule, error) {
	if id == aclAPI.None {
		return nil, nil
	}
	if cRule := m.aclCache.Get(id); cRule != nil {
		return cRule, nil
	}

	val := tx.get(m.aclKey(id))
	if val == nil {
		return nil, syscall.EIO
	}

	rule := &aclAPI.Rule{}
	rule.Decode(val)
	m.aclCache.Put(id, rule)
	return rule, nil
}

func (m *kvMeta) loadDumpedACLs(ctx Context) error {
	id2Rule := m.aclCache.GetAll()
	if len(id2Rule) == 0 {
		return nil
	}

	return m.txn(ctx, func(tx *kvTxn) error {
		maxId := uint32(0)
		for id, rule := range id2Rule {
			if id > maxId {
				maxId = id
			}
			tx.set(m.aclKey(id), rule.Encode())
		}
		tx.set(m.counterKey(aclCounter), packCounter(int64(maxId)))
		m.genLog(tx, time.Now(), "LOADDUMPEDACLS(%d)", maxId)
		return nil
	})
}

func (m *kvMeta) doStoreToken(ctx Context, token []byte) (id uint32, st syscall.Errno) {
	err := m.txn(ctx, func(tx *kvTxn) error {
		newId, err := m.incrCounter(krbTokenCounter, 1)
		if err != nil {
			return err
		}
		tx.set(m.krbTokenKey(uint32(newId)), token)
		id = uint32(newId)
		m.genLog(tx, time.Now(), "STORETOKEN(%d,%s)", id, logEncode(token))
		return nil
	})
	return id, errno(err)
}

func (m *kvMeta) doUpdateToken(ctx Context, id uint32, token []byte) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		if tx.get(m.krbTokenKey(id)) == nil {
			return syscall.ENOENT
		}
		tx.set(m.krbTokenKey(id), token)
		m.genLog(tx, time.Now(), "UPDATETOKEN(%d,%s)", id, logEncode(token))
		return nil
	}))
}

func (m *kvMeta) doLoadToken(ctx Context, id uint32) (token []byte, st syscall.Errno) {
	err := m.txn(ctx, func(tx *kvTxn) error { // TODO: simpletxn
		token = tx.get(m.krbTokenKey(id))
		if token == nil {
			return syscall.ENOENT
		}
		return nil
	})
	return token, errno(err)
}

func (m *kvMeta) doDeleteTokens(ctx Context, ids []uint32) syscall.Errno {
	return errno(m.txn(ctx, func(tx *kvTxn) error {
		for _, id := range ids {
			tx.delete(m.krbTokenKey(id))
		}
		strIds := make([]string, len(ids))
		for i, id := range ids {
			strIds[i] = strconv.FormatUint(uint64(id), 10)
		}
		m.genLog(tx, time.Now(), "DELETETOKENS(%s)", strings.Join(strIds, ","))
		return nil
	}))
}

func (m *kvMeta) doListTokens(ctx Context) (tokens map[uint32][]byte, st syscall.Errno) {
	tokens = make(map[uint32][]byte)
	err := m.client.scan(m.fmtKey("XKD"), func(k, v []byte) bool {
		rb := utils.FromBuffer(k[3:])
		id := rb.Get32()
		tokens[id] = v
		return true
	})
	return tokens, errno(err)
}

type kvDirHandler struct {
	dirHandler
}

func (m *kvMeta) newDirHandler(inode Ino, plus bool, entries []*Entry) DirHandler {
	s := &kvDirHandler{
		dirHandler: dirHandler{
			inode:       inode,
			plus:        plus,
			initEntries: entries,
			fetcher:     m.getDirFetcher(),
			batchNum:    DirBatchNum["kv"],
		},
	}
	s.batch, _ = s.fetch(Background(), 0)
	return s
}

func (m *kvMeta) getDirFetcher() dirFetcher {
	return func(ctx Context, inode Ino, cursor interface{}, offset, limit int, plus bool) (interface{}, []*Entry, error) {
		var startKey []byte
		sCursor := ""
		var total int
		if cursor == nil {
			if offset > 0 {
				total += offset
			}
		} else {
			limit += 1 // skip the cursor
			sCursor = string(cursor.([]byte))
		}
		total += limit
		startKey = m.entryKey(inode, sCursor)
		endKey := nextKey(m.entryKey(inode, ""))

		keys, vals, err := m.scan(startKey, endKey, total, nil)
		if err != nil {
			return nil, nil, err
		}

		if cursor != nil {
			// The cursor may have been deleted concurrently
			if len(keys) > 0 && bytes.Equal(keys[0], startKey) {
				keys, vals = keys[1:], vals[1:]
			} else if len(keys) > limit-1 {
				keys, vals = keys[:limit-1], vals[:limit-1]
			}
		}

		if total > limit && offset <= len(keys) {
			keys, vals = keys[offset:], vals[offset:]
		}

		prefix := len(m.entryKey(inode, ""))
		entries := make([]*Entry, 0, len(keys))
		var name []byte
		var typ uint8
		var ino Ino
		for i, buf := range vals {
			name = keys[i]
			typ, ino = m.parseEntry(buf)
			if len(name) == prefix {
				logger.Errorf("Corrupt entry with empty name: inode %d parent %d", ino, inode)
				continue
			}
			entries = append(entries, &Entry{
				Inode: ino,
				Name:  []byte(name)[prefix:],
				Attr:  &Attr{Typ: typ},
			})
		}

		if plus {
			if err = m.fillAttr(entries); err != nil {
				return nil, nil, err
			}
		}

		if len(entries) == 0 {
			return nil, nil, nil
		}
		return entries[len(entries)-1].Name, entries, nil
	}
}

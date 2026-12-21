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
	"bufio"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Minimal in-process RESP server for Redis metadata cleanup tests. It supports
// only the commands used by session cleanup and its setup/assertions.
type fakeRedisData struct {
	mu     sync.Mutex
	kv     map[string]string
	hashes map[string]map[string]string
	zsets  map[string]map[string]float64
	sets   map[string]map[string]struct{}
	ver    map[string]uint64
	onCmd  func(args []string)
}

type fakeRedisServer struct {
	ln      net.Listener
	db      *fakeRedisData
	watched []string
}

func newFakeRedisData() *fakeRedisData {
	return &fakeRedisData{
		kv:     make(map[string]string),
		hashes: make(map[string]map[string]string),
		zsets:  make(map[string]map[string]float64),
		sets:   make(map[string]map[string]struct{}),
		ver:    make(map[string]uint64),
	}
}

func startFakeRedis(t *testing.T) *fakeRedisServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake redis: %s", err)
	}
	srv := &fakeRedisServer{ln: ln, db: newFakeRedisData()}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.serve(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return srv
}

func (s *fakeRedisServer) touchLocked(key string) {
	s.db.ver[key]++
}

func (s *fakeRedisServer) hashLocked(key string) map[string]string {
	h := s.db.hashes[key]
	if h == nil {
		h = make(map[string]string)
		s.db.hashes[key] = h
	}
	return h
}

func (s *fakeRedisServer) zsetLocked(key string) map[string]float64 {
	z := s.db.zsets[key]
	if z == nil {
		z = make(map[string]float64)
		s.db.zsets[key] = z
	}
	return z
}

func (s *fakeRedisServer) setLocked(key string) map[string]struct{} {
	ss := s.db.sets[key]
	if ss == nil {
		ss = make(map[string]struct{})
		s.db.sets[key] = ss
	}
	return ss
}

func (s *fakeRedisServer) callHookLocked(args []string) {
	if s.db.onCmd != nil {
		s.db.onCmd(args)
	}
}

func (s *fakeRedisServer) serve(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	var inMulti bool
	var queue [][]string
	watched := make(map[string]uint64)
	for {
		args, err := readFakeRESP(br)
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		var reply string
		switch cmd {
		case "EXEC":
			s.db.mu.Lock()
			ok := true
			for k, v := range watched {
				if s.db.ver[k] != v {
					ok = false
					break
				}
			}
			if !ok {
				reply = "*-1\r\n"
			} else {
				var sb strings.Builder
				fmt.Fprintf(&sb, "*%d\r\n", len(queue))
				for _, q := range queue {
					sb.WriteString(s.execLocked(q))
				}
				reply = sb.String()
			}
			s.db.mu.Unlock()
			inMulti, queue, watched = false, nil, make(map[string]uint64)
		case "DISCARD":
			// DISCARD unwatches all keys and drops the queued transaction.
			inMulti, queue, watched = false, nil, make(map[string]uint64)
			reply = "+OK\r\n"
		case "MULTI":
			inMulti, queue = true, nil
			reply = "+OK\r\n"
		case "WATCH":
			s.db.mu.Lock()
			for _, k := range args[1:] {
				watched[k] = s.db.ver[k]
				s.watched = append(s.watched, k)
			}
			s.db.mu.Unlock()
			reply = "+OK\r\n"
		case "UNWATCH":
			s.db.mu.Lock()
			s.callHookLocked(args)
			s.db.mu.Unlock()
			watched = make(map[string]uint64)
			reply = "+OK\r\n"
		default:
			s.db.mu.Lock()
			s.callHookLocked(args)
			if inMulti {
				queue = append(queue, args)
				reply = "+QUEUED\r\n"
			} else {
				reply = s.execLocked(args)
			}
			s.db.mu.Unlock()
		}
		if _, err := bw.WriteString(reply); err != nil {
			return
		}
		if err := bw.Flush(); err != nil {
			return
		}
	}
}

func readFakeRESP(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return nil, nil
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("bad bulk header %q", hdr)
		}
		size, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func fakeBulk(v string, exists bool) string {
	if !exists {
		return "$-1\r\n"
	}
	return fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
}

func (s *fakeRedisServer) execLocked(args []string) string {
	cmd := strings.ToUpper(args[0])
	switch cmd {
	case "PING":
		return "+PONG\r\n"
	case "CLIENT", "SELECT":
		return "+OK\r\n"
	case "SCRIPT":
		return fakeBulk("0000000000000000000000000000000000000000", true)
	case "GET":
		v, ok := s.db.kv[args[1]]
		return fakeBulk(v, ok)
	case "SET":
		s.db.kv[args[1]] = args[2]
		s.touchLocked(args[1])
		return "+OK\r\n"
	case "DEL":
		var n int
		for _, k := range args[1:] {
			_, inKV := s.db.kv[k]
			_, inH := s.db.hashes[k]
			_, inZ := s.db.zsets[k]
			_, inS := s.db.sets[k]
			if inKV || inH || inZ || inS {
				n++
				delete(s.db.kv, k)
				delete(s.db.hashes, k)
				delete(s.db.zsets, k)
				delete(s.db.sets, k)
				s.touchLocked(k)
			}
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "HGET":
		v, ok := s.hashLocked(args[1])[args[2]]
		return fakeBulk(v, ok)
	case "HSET":
		h := s.hashLocked(args[1])
		var added int
		for i := 2; i+1 < len(args); i += 2 {
			if _, ok := h[args[i]]; !ok {
				added++
			}
			h[args[i]] = args[i+1]
		}
		s.touchLocked(args[1])
		return fmt.Sprintf(":%d\r\n", added)
	case "HSETNX":
		h := s.hashLocked(args[1])
		if _, ok := h[args[2]]; ok {
			return ":0\r\n"
		}
		h[args[2]] = args[3]
		s.touchLocked(args[1])
		return ":1\r\n"
	case "HKEYS":
		h := s.hashLocked(args[1])
		keys := make([]string, 0, len(h))
		for k := range h {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var sb strings.Builder
		fmt.Fprintf(&sb, "*%d\r\n", len(keys))
		for _, k := range keys {
			sb.WriteString(fakeBulk(k, true))
		}
		return sb.String()
	case "HDEL":
		h := s.hashLocked(args[1])
		var n int
		for _, f := range args[2:] {
			if _, ok := h[f]; ok {
				delete(h, f)
				n++
			}
		}
		if len(h) == 0 {
			delete(s.db.hashes, args[1])
		}
		if n > 0 {
			s.touchLocked(args[1])
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "ZADD":
		z := s.zsetLocked(args[1])
		score, err := strconv.ParseFloat(args[2], 64)
		if err != nil {
			return "-ERR bad score\r\n"
		}
		member := args[3]
		_, existed := z[member]
		z[member] = score
		s.touchLocked(args[1])
		if existed {
			return ":0\r\n"
		}
		return ":1\r\n"
	case "ZSCORE":
		score, ok := s.zsetLocked(args[1])[args[2]]
		if !ok {
			return "$-1\r\n"
		}
		return fakeBulk(strconv.FormatFloat(score, 'g', -1, 64), true)
	case "ZREM":
		z := s.zsetLocked(args[1])
		var n int
		for _, m := range args[2:] {
			if _, ok := z[m]; ok {
				delete(z, m)
				n++
			}
		}
		if len(z) == 0 {
			delete(s.db.zsets, args[1])
		}
		if n > 0 {
			s.touchLocked(args[1])
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "SADD":
		ss := s.setLocked(args[1])
		var added int
		for _, m := range args[2:] {
			if _, ok := ss[m]; !ok {
				ss[m] = struct{}{}
				added++
			}
		}
		s.touchLocked(args[1])
		return fmt.Sprintf(":%d\r\n", added)
	case "SMEMBERS":
		ss := s.setLocked(args[1])
		members := make([]string, 0, len(ss))
		for m := range ss {
			members = append(members, m)
		}
		sort.Strings(members)
		var sb strings.Builder
		fmt.Fprintf(&sb, "*%d\r\n", len(members))
		for _, m := range members {
			sb.WriteString(fakeBulk(m, true))
		}
		return sb.String()
	case "SREM":
		ss := s.setLocked(args[1])
		var n int
		for _, m := range args[2:] {
			if _, ok := ss[m]; ok {
				delete(ss, m)
				n++
			}
		}
		if len(ss) == 0 {
			delete(s.db.sets, args[1])
		}
		if n > 0 {
			s.touchLocked(args[1])
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "INCRBY":
		v, _ := strconv.ParseInt(s.db.kv[args[1]], 10, 64)
		d, _ := strconv.ParseInt(args[2], 10, 64)
		v += d
		s.db.kv[args[1]] = strconv.FormatInt(v, 10)
		s.touchLocked(args[1])
		return fmt.Sprintf(":%d\r\n", v)
	case "DECRBY":
		v, _ := strconv.ParseInt(s.db.kv[args[1]], 10, 64)
		d, _ := strconv.ParseInt(args[2], 10, 64)
		v -= d
		s.db.kv[args[1]] = strconv.FormatInt(v, 10)
		s.touchLocked(args[1])
		return fmt.Sprintf(":%d\r\n", v)
	case "DECR":
		v, _ := strconv.ParseInt(s.db.kv[args[1]], 10, 64)
		v--
		s.db.kv[args[1]] = strconv.FormatInt(v, 10)
		s.touchLocked(args[1])
		return fmt.Sprintf(":%d\r\n", v)
	default:
		return fmt.Sprintf("-ERR unknown command '%s'\r\n", args[0])
	}
}

func (s *fakeRedisServer) watchedKeys() []string {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	return append([]string(nil), s.watched...)
}

func newFakeRedisMeta(t *testing.T) (*redisMeta, *fakeRedisServer) {
	t.Helper()
	srv := startFakeRedis(t)
	client := redis.NewClient(&redis.Options{
		Addr:            srv.ln.Addr().String(),
		Protocol:        2,
		DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })
	conf := testConfig()
	conf.NoBGJob = true
	base := newBaseMeta("redis://"+srv.ln.Addr().String(), conf)
	base.setFormat(&Format{Name: "test"})
	m := &redisMeta{baseMeta: base, rdb: client}
	base.en = m
	return m, srv
}

func seedFakeRedisSession(t *testing.T, m *redisMeta, sid uint64, info string) string {
	t.Helper()
	m.sid = sid
	m.localStatsSession.Store(false)
	if err := m.doNewSession([]byte(info), false); err != nil {
		t.Fatalf("doNewSession: %s", err)
	}
	return strconv.FormatUint(sid, 10)
}

func setFakeSessionScore(t *testing.T, m *redisMeta, ssid string, expire int64) {
	t.Helper()
	if err := m.rdb.ZAdd(Background(), m.allSessions(), redis.Z{Score: float64(expire), Member: ssid}).Err(); err != nil {
		t.Fatalf("ZAdd score: %s", err)
	}
}

func fakeRedisSessionPresent(t *testing.T, m *redisMeta, sid uint64, ssid string) (hash, score, gen bool) {
	t.Helper()
	_, hashErr := m.rdb.HGet(Background(), m.sessionInfos(), ssid).Result()
	_, scoreErr := m.rdb.ZScore(Background(), m.allSessions(), ssid).Result()
	_, genErr := m.rdb.Get(Background(), m.sessionGenKey(sid)).Result()
	return hashErr == nil, scoreErr == nil, genErr == nil
}

func TestRedisCleanupGuardsWithFakeServer(t *testing.T) {
	t.Run("epoch", func(t *testing.T) {
		m, _ := newFakeRedisMeta(t)
		const sid = uint64(66)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		setFakeSessionScore(t, m, ssid, time.Now().Add(-time.Hour).Unix())
		staleEpoch := m.sessionEpoch.Load()
		m.sessionEpoch.Add(1)
		if err := m.doCleanStaleSessionEpoch(sid, staleEpoch); err != nil {
			t.Fatal(err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); !h || !s || !g {
			t.Fatalf("stale epoch cleanup removed session state: hash=%v score=%v gen=%v", h, s, g)
		}
	})
	t.Run("abandoned", func(t *testing.T) {
		m, _ := newFakeRedisMeta(t)
		const sid = uint64(67)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		setFakeSessionScore(t, m, ssid, time.Now().Add(-time.Hour).Unix())
		var abandoned atomic.Bool
		abandoned.Store(true)
		if err := m.doCleanStaleSessionAbandon(sid, m.sessionEpoch.Load(), &abandoned); err != nil {
			t.Fatal(err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); !h || !s || !g {
			t.Fatalf("abandoned cleanup removed session state: hash=%v score=%v gen=%v", h, s, g)
		}
	})
	t.Run("self-clean mismatched info", func(t *testing.T) {
		m, _ := newFakeRedisMeta(t)
		const sid = uint64(68)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		setFakeSessionScore(t, m, ssid, time.Now().Add(-time.Hour).Unix())
		if err := m.rdb.HSet(Background(), m.sessionInfos(), ssid, `{"remote":true}`).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.doCleanStaleSession(sid); err != nil {
			t.Fatal(err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); !h || !s || !g {
			t.Fatalf("mismatched self-clean removed session state: hash=%v score=%v gen=%v", h, s, g)
		}
	})
	t.Run("self-clean missing info", func(t *testing.T) {
		m, _ := newFakeRedisMeta(t)
		const sid = uint64(69)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		setFakeSessionScore(t, m, ssid, time.Now().Add(-time.Hour).Unix())
		if err := m.rdb.HDel(Background(), m.sessionInfos(), ssid).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.doCleanStaleSession(sid); err != nil {
			t.Fatal(err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); h || !s || !g {
			t.Fatalf("partial-info self-clean removed session state: hash=%v score=%v gen=%v", h, s, g)
		}
	})
	t.Run("self-clean future score", func(t *testing.T) {
		m, _ := newFakeRedisMeta(t)
		const sid = uint64(70)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		setFakeSessionScore(t, m, ssid, time.Now().Add(time.Hour).Unix())
		if err := m.doCleanStaleSession(sid); err != nil {
			t.Fatal(err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); !h || !s || !g {
			t.Fatalf("future-score self-clean removed session state: hash=%v score=%v gen=%v", h, s, g)
		}
	})
}

func TestRedisCleanupHighBitSid(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	srv.db.mu.Lock()
	srv.watched = nil
	srv.db.mu.Unlock()
	const sid = (uint64(1) << 63) | 42
	ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
	if err := m.doCleanStaleSession(sid); err != nil {
		t.Fatal(err)
	}
	if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); h || s || g {
		t.Fatalf("high-bit session not cleaned: hash=%v score=%v gen=%v", h, s, g)
	}
	for _, k := range srv.watchedKeys() {
		if k == m.sessionInfos() || k == m.allSessions() {
			t.Fatalf("cleanup watched global session key %q", k)
		}
	}
}

func TestRedisCleanupRemovesLockAndSustainedWithoutGlobalWatch(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	srv.db.mu.Lock()
	srv.watched = nil
	srv.db.mu.Unlock()
	const sid = uint64(72)
	ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
	const ino Ino = 124
	lk := m.flockKey(ino)
	ctx := Background()
	if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.Set(ctx, m.inodeKey(ino), string(m.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1})), 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(ctx, m.sustained(sid), strconv.FormatUint(uint64(ino), 10)).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.doCleanStaleSession(sid); err != nil {
		t.Fatal(err)
	}
	if ifields, err := m.rdb.HKeys(ctx, lk).Result(); err != nil || len(ifields) != 0 {
		t.Fatalf("lock fields remain: %v err=%v", ifields, err)
	}
	if members, err := m.rdb.SMembers(ctx, m.lockedKey(sid)).Result(); err != nil || len(members) != 0 {
		t.Fatalf("locked index remains: %v err=%v", members, err)
	}
	if v, err := m.rdb.Get(ctx, m.inodeKey(ino)).Result(); err != redis.Nil || v != "" {
		t.Fatalf("sustained inode remains: %q err=%v", v, err)
	}
	if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); h || s || g {
		t.Fatalf("session remains: hash=%v score=%v gen=%v", h, s, g)
	}
	for _, k := range srv.watchedKeys() {
		if k == m.sessionInfos() || k == m.allSessions() {
			t.Fatalf("cleanup watched global session key %q", k)
		}
	}
}

func TestRedisCleanupLockTxnAndNoGlobalWatch(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	const sid = uint64(71)
	ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
	const ino Ino = 123
	lk := m.flockKey(ino)
	if err := m.rdb.HSet(Background(), lk, ssid+"_1", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(Background(), m.lockedKey(sid), lk).Err(); err != nil {
		t.Fatal(err)
	}
	srv.db.mu.Lock()
	srv.watched = nil
	var injected bool
	srv.db.onCmd = func(args []string) {
		if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == lk {
			injected = true
			// Simulate another mount reusing the sid before EXEC.
			srv.db.kv[m.sessionGenKey(sid)] = newRedisSessionGen()
			srv.touchLocked(m.sessionGenKey(sid))
			srv.hashLocked(m.sessionInfos())[ssid] = `{"remote":true}`
			srv.touchLocked(m.sessionInfos())
		}
	}
	srv.db.mu.Unlock()
	if err := m.doCleanStaleSession(sid); err != nil {
		t.Fatal(err)
	}
	srv.db.mu.Lock()
	watched := append([]string(nil), srv.watched...)
	srv.db.mu.Unlock()
	for _, k := range watched {
		if k == m.sessionInfos() || k == m.allSessions() {
			t.Fatalf("cleanup watched global session key %q: %v", k, watched)
		}
	}
	if v, err := m.rdb.HGet(Background(), lk, ssid+"_1").Result(); err != nil || v != "0" {
		t.Fatalf("reused session lock field = %q err=%v, want preserved", v, err)
	}
	members, err := m.rdb.SMembers(Background(), m.lockedKey(sid)).Result()
	if err != nil || len(members) != 1 || members[0] != lk {
		t.Fatalf("reused session locked index = %v err=%v, want [%s] preserved", members, err, lk)
	}
}

func TestRedisCleanupLegacyRemovedInOnePass(t *testing.T) {
	m, _ := newFakeRedisMeta(t)
	const sid = uint64(73)
	ssid := strconv.FormatUint(sid, 10)
	ctx := Background()
	if err := m.rdb.HSet(ctx, m.sessionInfos(), ssid, `{"stale":true}`).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.ZAdd(ctx, legacySessions, redis.Z{Score: float64(time.Now().Add(-time.Hour).Unix()), Member: ssid}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
		t.Fatal(err)
	}
	if _, err := m.rdb.HGet(ctx, m.sessionInfos(), ssid).Result(); err != redis.Nil {
		t.Fatalf("session info remains: err=%v", err)
	}
	if _, err := m.rdb.ZScore(ctx, legacySessions, ssid).Result(); err != redis.Nil {
		t.Fatalf("legacy session remains after one pass: err=%v", err)
	}
}

func TestRedisCleanupFinalAndSustainedIdentityGuards(t *testing.T) {
	t.Run("final", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(74)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		srv.db.mu.Lock()
		var injected bool
		srv.db.onCmd = func(args []string) {
			if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == m.sessionInfos() {
				injected = true
				srv.db.kv[m.sessionGenKey(sid)] = newRedisSessionGen()
				srv.touchLocked(m.sessionGenKey(sid))
				srv.hashLocked(m.sessionInfos())[ssid] = `{"remote":true}`
				srv.touchLocked(m.sessionInfos())
			}
		}
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSession(sid); err != nil {
			t.Fatal(err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); !h || !s || !g {
			t.Fatalf("final guard deleted concurrently reused session: hash=%v score=%v gen=%v", h, s, g)
		}
	})
	t.Run("sustained", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(75)
		ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
		const ino Ino = 125
		ctx := Background()
		if err := m.rdb.Set(ctx, m.inodeKey(ino), string(m.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1})), 0).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.sustained(sid), strconv.FormatUint(uint64(ino), 10)).Err(); err != nil {
			t.Fatal(err)
		}
		srv.db.mu.Lock()
		var injected bool
		srv.db.onCmd = func(args []string) {
			if !injected && strings.ToUpper(args[0]) == "ZADD" && len(args) > 1 && args[1] == m.delfiles() {
				injected = true
				srv.db.kv[m.sessionGenKey(sid)] = newRedisSessionGen()
				srv.touchLocked(m.sessionGenKey(sid))
				srv.hashLocked(m.sessionInfos())[ssid] = `{"remote":true}`
				srv.touchLocked(m.sessionInfos())
			}
		}
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSession(sid); err != nil {
			t.Fatal(err)
		}
		if v, err := m.rdb.Get(ctx, m.inodeKey(ino)).Result(); err != nil || v == "" {
			t.Fatalf("sustained guard deleted concurrently reused inode: %q err=%v", v, err)
		}
		members, err := m.rdb.SMembers(ctx, m.sustained(sid)).Result()
		if err != nil || len(members) != 1 || members[0] != strconv.FormatUint(uint64(ino), 10) {
			t.Fatalf("sustained guard changed sustained members: %v err=%v", members, err)
		}
		if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); !h || !s || !g {
			t.Fatalf("sustained guard deleted reused session: hash=%v score=%v gen=%v", h, s, g)
		}
	})
}

func TestRedisCleanupStopsOnEpochChangeBetweenBatches(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	const sid = uint64(76)
	ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
	ctx := Background()
	for i := 0; i < redisCleanupBatchSize+1; i++ {
		lk := m.flockKey(Ino(1000 + i))
		if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
			t.Fatal(err)
		}
	}
	srv.db.mu.Lock()
	var injected bool
	srv.db.onCmd = func(args []string) {
		if !injected && strings.ToUpper(args[0]) == "UNWATCH" {
			injected = true
			m.sessionEpoch.Add(1)
		}
	}
	srv.db.mu.Unlock()
	if err := m.doCleanStaleSession(sid); err != nil {
		t.Fatal(err)
	}
	members, err := m.rdb.SMembers(ctx, m.lockedKey(sid)).Result()
	if err != nil {
		t.Fatal(err)
	}
	// One remainder lock in the second batch must survive the epoch change.
	if len(members) == 0 {
		t.Fatalf("cleanup continued after epoch change and removed all locks")
	}
	if len(members) >= redisCleanupBatchSize+1 {
		t.Fatalf("first batch was not cleaned: %d locks remain", len(members))
	}
}

func TestRedisCleanupDetectsOldWriterRefresh(t *testing.T) {
	seedOld := func(t *testing.T, m *redisMeta, sid uint64, ssid, info string) {
		t.Helper()
		m.sid = sid
		m.localStatsSession.Store(false)
		m.sessionJSON.Store([]byte(info))
		ctx := Background()
		if err := m.rdb.HSet(ctx, m.sessionInfos(), ssid, info).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.ZAdd(ctx, m.allSessions(), redis.Z{Score: float64(time.Now().Add(-time.Hour).Unix()), Member: ssid}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	refreshOld := func(srv *fakeRedisServer, m *redisMeta, sid uint64, ssid string) {
		delete(srv.db.kv, m.sessionGenKey(sid)) // old clients never create the generation key
		srv.hashLocked(m.sessionInfos())[ssid] = `{"old-refreshed":true}`
		srv.touchLocked(m.sessionInfos())
		if z := srv.zsetLocked(m.allSessions()); z != nil {
			z[ssid] = float64(time.Now().Add(time.Hour).Unix())
		}
		srv.touchLocked(m.allSessions())
	}
	t.Run("final", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(77)
		ssid := strconv.FormatUint(sid, 10)
		seedOld(t, m, sid, ssid, `{"old":true}`)
		srv.db.mu.Lock()
		var injected bool
		srv.db.onCmd = func(args []string) {
			if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == m.sessionInfos() {
				injected = true
				refreshOld(srv, m, sid, ssid)
			}
		}
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		if v, err := m.rdb.HGet(Background(), m.sessionInfos(), ssid).Result(); err != nil || v != `{"old-refreshed":true}` {
			t.Fatalf("old-writer refreshed info lost: %q err=%v", v, err)
		}
		if _, err := m.rdb.ZScore(Background(), m.allSessions(), ssid).Result(); err != nil {
			t.Fatalf("old-writer refreshed score lost: %v", err)
		}
	})
	t.Run("lock", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(78)
		ssid := strconv.FormatUint(sid, 10)
		seedOld(t, m, sid, ssid, `{"old":true}`)
		const ino Ino = 126
		lk := m.flockKey(ino)
		ctx := Background()
		if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
			t.Fatal(err)
		}
		srv.db.mu.Lock()
		var injected bool
		srv.db.onCmd = func(args []string) {
			if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == lk {
				injected = true
				refreshOld(srv, m, sid, ssid)
			}
		}
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		if v, err := m.rdb.HGet(ctx, lk, ssid+"_1").Result(); err != nil || v != "0" {
			t.Fatalf("old-writer refreshed lock field lost: %q err=%v", v, err)
		}
	})
}

func TestRedisCleanupMissingSessionRowCleansOrphanLocks(t *testing.T) {
	m, _ := newFakeRedisMeta(t)
	const sid = uint64(79)
	ssid := strconv.FormatUint(sid, 10)
	seedFakeRedisSession(t, m, sid, `{"local":true}`)
	ctx := Background()
	if err := m.rdb.Del(ctx, m.sessionGenKey(sid)).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.HDel(ctx, m.sessionInfos(), ssid).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.ZRem(ctx, m.allSessions(), ssid).Err(); err != nil {
		t.Fatal(err)
	}
	const ino Ino = 127
	lk := m.flockKey(ino)
	if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
		t.Fatal(err)
	}
	const sinode Ino = 128
	if err := m.rdb.Set(ctx, m.inodeKey(sinode), string(m.marshal(&Attr{Typ: TypeFile, Mode: 0644, Length: 0, Nlink: 1})), 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(ctx, m.sustained(sid), strconv.FormatUint(uint64(sinode), 10)).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.doCleanStaleSession(sid); err != nil {
		t.Fatal(err)
	}
	if v, err := m.rdb.Get(ctx, m.inodeKey(sinode)).Result(); err != redis.Nil || v != "" {
		t.Fatalf("missing-row self-clean left sustained inode: %q err=%v", v, err)
	}
	if members, err := m.rdb.SMembers(ctx, m.sustained(sid)).Result(); err != nil || len(members) != 0 {
		t.Fatalf("missing-row self-clean left sustained members: %v err=%v", members, err)
	}
	if fields, err := m.rdb.HKeys(ctx, lk).Result(); err != nil || len(fields) != 0 {
		t.Fatalf("missing-row self-clean left lock fields: %v err=%v", fields, err)
	}
	if members, err := m.rdb.SMembers(ctx, m.lockedKey(sid)).Result(); err != nil || len(members) != 0 {
		t.Fatalf("missing-row self-clean left locked index: %v err=%v", members, err)
	}
}

func TestRedisCleanupLegacyFreshAndRefresh(t *testing.T) {
	t.Run("fresh", func(t *testing.T) {
		m, _ := newFakeRedisMeta(t)
		const sid = uint64(80)
		ssid := strconv.FormatUint(sid, 10)
		ctx := Background()
		if err := m.rdb.ZAdd(ctx, legacySessions, redis.Z{Score: float64(time.Now().Add(-time.Minute).Unix()), Member: ssid}).Err(); err != nil {
			t.Fatal(err)
		}
		const ino Ino = 130
		lk := m.flockKey(ino)
		if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		if v, err := m.rdb.HGet(ctx, lk, ssid+"_1").Result(); err != nil || v != "0" {
			t.Fatalf("fresh legacy session lost lock field: %q err=%v", v, err)
		}
		if _, err := m.rdb.ZScore(ctx, legacySessions, ssid).Result(); err != nil {
			t.Fatalf("fresh legacy session score removed: %v", err)
		}
	})
	t.Run("refreshed during lock cleanup", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(81)
		ssid := strconv.FormatUint(sid, 10)
		ctx := Background()
		if err := m.rdb.ZAdd(ctx, legacySessions, redis.Z{Score: float64(time.Now().Add(-time.Hour).Unix()), Member: ssid}).Err(); err != nil {
			t.Fatal(err)
		}
		const ino Ino = 131
		lk := m.flockKey(ino)
		if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
			t.Fatal(err)
		}
		srv.db.mu.Lock()
		var injected bool
		srv.db.onCmd = func(args []string) {
			if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == lk {
				injected = true
				srv.zsetLocked(legacySessions)[ssid] = float64(time.Now().Add(time.Hour).Unix())
				srv.touchLocked(legacySessions)
			}
		}
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		if v, err := m.rdb.HGet(ctx, lk, ssid+"_1").Result(); err != nil || v != "0" {
			t.Fatalf("refreshed legacy session lost lock field: %q err=%v", v, err)
		}
		if _, err := m.rdb.ZScore(ctx, legacySessions, ssid).Result(); err != nil {
			t.Fatalf("refreshed legacy session score removed: %v", err)
		}
	})
	t.Run("refreshed during final cleanup", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(82)
		ssid := strconv.FormatUint(sid, 10)
		ctx := Background()
		if err := m.rdb.ZAdd(ctx, legacySessions, redis.Z{Score: float64(time.Now().Add(-time.Hour).Unix()), Member: ssid}).Err(); err != nil {
			t.Fatal(err)
		}
		srv.db.mu.Lock()
		var injected bool
		srv.db.onCmd = func(args []string) {
			if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == m.sessionInfos() {
				injected = true
				srv.zsetLocked(legacySessions)[ssid] = float64(time.Now().Add(time.Hour).Unix())
				srv.touchLocked(legacySessions)
			}
		}
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		if _, err := m.rdb.ZScore(ctx, legacySessions, ssid).Result(); err != nil {
			t.Fatalf("legacy session refreshed during final cleanup removed: %v", err)
		}
	})
}

func TestRedisCleanupStopsWhenAbandonedInsideBatch(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	const sid = uint64(83)
	ssid := strconv.FormatUint(sid, 10)
	ctx := Background()
	// Old-writer style session (no generation key) so the global session key
	// is watched and an unrelated refresh forces a batch retry.
	if err := m.rdb.HSet(ctx, m.sessionInfos(), ssid, `{"old":true}`).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.ZAdd(ctx, m.allSessions(), redis.Z{Score: float64(time.Now().Add(-time.Hour).Unix()), Member: ssid}).Err(); err != nil {
		t.Fatal(err)
	}
	const ino Ino = 134
	lk := m.flockKey(ino)
	if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
		t.Fatal(err)
	}
	var abandoned atomic.Bool
	var touched, hdelAfterAbandon atomic.Int32
	srv.db.mu.Lock()
	srv.db.onCmd = func(args []string) {
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "HKEYS":
			if !abandoned.Load() {
				abandoned.Store(true)
			}
			if abandoned.Load() && touched.Add(1) <= 2 {
				srv.touchLocked(m.allSessions())
			}
		case "HDEL":
			if len(args) > 1 && args[1] == lk && abandoned.Load() {
				hdelAfterAbandon.Add(1)
			}
		}
	}
	srv.db.mu.Unlock()
	if err := m.doCleanStaleSessionAbandon(sid, m.sessionEpoch.Load(), &abandoned); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if n := hdelAfterAbandon.Load(); n > 0 {
		t.Fatalf("cleanup queued %d lock deletions after abandonment", n)
	}
	if fields, err := m.rdb.HKeys(ctx, lk).Result(); err != nil || len(fields) != 1 {
		t.Fatalf("abandoned cleanup changed lock fields: %v err=%v", fields, err)
	}
}

func TestRedisCleanupInvalidSustainedMemberDoesNotBlockSession(t *testing.T) {
	m, _ := newFakeRedisMeta(t)
	const sid = uint64(84)
	ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
	ctx := Background()
	if err := m.rdb.SAdd(ctx, m.sustained(sid), "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.doCleanStaleSession(sid); err != nil {
		t.Fatalf("invalid sustained member blocked cleanup: %v", err)
	}
	if h, s, g := fakeRedisSessionPresent(t, m, sid, ssid); h || s || g {
		t.Fatalf("session not cleaned with invalid sustained member: hash=%v score=%v gen=%v", h, s, g)
	}
}

func TestRedisCleanupLingeringGenLegacyRefresh(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	const sid = uint64(85)
	ssid := seedFakeRedisSession(t, m, sid, `{"new":true}`)
	// Expired score with a lingering generation key from the old session.
	expiry := time.Now().Add(-time.Minute).Unix()
	setFakeSessionScore(t, m, ssid, expiry)
	if err := m.rdb.Set(Background(), m.sessionGenKey(sid), newRedisSessionGen(expiry), time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	srv.db.mu.Lock()
	var injected bool
	srv.db.onCmd = func(args []string) {
		if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == m.sessionInfos() {
			injected = true
			srv.hashLocked(m.sessionInfos())[ssid] = `{"legacy-refreshed":true}`
			srv.touchLocked(m.sessionInfos())
			if z := srv.zsetLocked(m.allSessions()); z != nil {
				z[ssid] = float64(time.Now().Add(time.Hour).Unix())
			}
			srv.touchLocked(m.allSessions())
		}
	}
	srv.db.mu.Unlock()
	if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if !injected {
		t.Fatal("refresh injection did not run")
	}
	info, err := m.rdb.HGet(Background(), m.sessionInfos(), ssid).Result()
	if err != nil || info != `{"legacy-refreshed":true}` {
		t.Fatalf("legacy refresh with lingering gen lost info: %q err=%v", info, err)
	}
	score, err := m.rdb.ZScore(Background(), m.allSessions(), ssid).Result()
	if err != nil || score <= float64(time.Now().Unix()) {
		t.Fatalf("legacy refresh with lingering gen lost score: %v err=%v", score, err)
	}
}

func TestRedisCleanupWatchKeysScoped(t *testing.T) {
	t.Run("expired modern", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		m.conf.Heartbeat = 12 * time.Second
		const sid = uint64(86)
		ssid := strconv.FormatUint(sid, 10)
		ctx := Background()
		expire := time.Now().Add(-time.Hour).Unix()
		if err := m.rdb.HSet(ctx, m.sessionInfos(), ssid, `{"new":true}`).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.ZAdd(ctx, m.allSessions(), redis.Z{Score: float64(expire), Member: ssid}).Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.Set(ctx, m.sessionGenKey(sid), fmt.Sprintf("%d-1-1-%d", time.Now().UnixNano(), expire), 0).Err(); err != nil {
			t.Fatal(err)
		}
		const ino Ino = 135
		lk := m.flockKey(ino)
		if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
			t.Fatal(err)
		}
		srv.db.mu.Lock()
		srv.watched = nil
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		var info, score bool
		for _, k := range srv.watchedKeys() {
			info = info || k == m.sessionInfos()
			score = score || k == m.allSessions()
			if k == legacySessions {
				t.Fatal("unexpected legacy watch")
			}
		}
		if !info || !score {
			t.Fatal("expired generation must also watch session info and score")
		}
	})
	t.Run("legacy", func(t *testing.T) {
		m, srv := newFakeRedisMeta(t)
		const sid = uint64(87)
		ssid := strconv.FormatUint(sid, 10)
		ctx := Background()
		if err := m.rdb.ZAdd(ctx, legacySessions, redis.Z{Score: float64(time.Now().Add(-time.Hour).Unix()), Member: ssid}).Err(); err != nil {
			t.Fatal(err)
		}
		const ino Ino = 136
		lk := m.flockKey(ino)
		if err := m.rdb.HSet(ctx, lk, ssid+"_1", "0").Err(); err != nil {
			t.Fatal(err)
		}
		if err := m.rdb.SAdd(ctx, m.lockedKey(sid), lk).Err(); err != nil {
			t.Fatal(err)
		}
		srv.db.mu.Lock()
		srv.watched = nil
		srv.db.mu.Unlock()
		if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
			t.Fatal(err)
		}
		var sawLegacy bool
		for _, k := range srv.watchedKeys() {
			if k == m.sessionInfos() || k == m.allSessions() {
				t.Fatalf("legacy cleanup watched hot heartbeat key %q", k)
			}
			if k == legacySessions {
				sawLegacy = true
			}
		}
		if !sawLegacy {
			t.Fatal("legacy cleanup did not watch legacySessions")
		}
	})
}

func TestRedisCleanupLegacyRefreshBeforeLockDelete(t *testing.T) {
	m, srv := newFakeRedisMeta(t)
	const sid = uint64(71)
	ssid := seedFakeRedisSession(t, m, sid, `{"local":true}`)
	expiry := time.Now().Add(-time.Minute).Unix()
	setFakeSessionScore(t, m, ssid, expiry)
	if err := m.rdb.Set(Background(), m.sessionGenKey(sid), newRedisSessionGen(expiry), time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	const ino Ino = 123
	lk := m.flockKey(ino)
	if err := m.rdb.HSet(Background(), lk, ssid+"_1", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.rdb.SAdd(Background(), m.lockedKey(sid), lk).Err(); err != nil {
		t.Fatal(err)
	}
	srv.db.mu.Lock()
	srv.watched = nil
	var injected bool
	srv.db.onCmd = func(args []string) {
		if !injected && strings.ToUpper(args[0]) == "HDEL" && len(args) > 1 && args[1] == lk {
			injected = true
			// Simulate another mount reusing the sid before EXEC.
			srv.zsetLocked(m.allSessions())[ssid] = float64(time.Now().Add(time.Hour).Unix())
			srv.touchLocked(m.allSessions())
			srv.hashLocked(m.sessionInfos())[ssid] = `{"remote":true}`
			srv.touchLocked(m.sessionInfos())
		}
	}
	srv.db.mu.Unlock()
	if err := m.doCleanStaleSessionEpoch(sid, m.sessionEpoch.Load()); err != nil {
		t.Fatal(err)
	}
	if !injected {
		t.Fatal("refresh injection did not run")
	}
	if v, err := m.rdb.HGet(Background(), lk, ssid+"_1").Result(); err != nil || v != "0" {
		t.Fatalf("reused session lock field = %q err=%v, want preserved", v, err)
	}
	members, err := m.rdb.SMembers(Background(), m.lockedKey(sid)).Result()
	if err != nil || len(members) != 1 || members[0] != lk {
		t.Fatalf("reused session locked index = %v err=%v, want [%s] preserved", members, err, lk)
	}
}

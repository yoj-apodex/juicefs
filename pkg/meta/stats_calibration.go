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
	"encoding/binary"
	"fmt"
	"time"
)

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

// Use the flush context so saving the record shares the shutdown deadline.
// A retry after a lost response must not rewrite the original timestamp.
func (m *kvMeta) recordStatsCalibration(ctx Context, name string, sid uint64, delta, token int64, now time.Time) error {
	key := m.statsCalibrationKey(sid, name, token)
	var inserted bool
	err := m.txn(ctx, func(tx *kvTxn) error {
		v := tx.get(key)
		inserted = v == nil
		if inserted {
			tx.set(key, packStatsCalibration(delta, token, now.Unix()))
		} else if d, t, _, ok := parseStatsCalibration(v); !ok || d != delta || t != token {
			return fmt.Errorf("conflicting recalibration record %x", key)
		}
		return nil
	})
	if err == nil && inserted && m.statsRecalibrationPendingG != nil {
		m.statsRecalibrationPendingG.Inc()
	}
	return err
}

func (m *kvMeta) scanStatsCalibrations(ctx Context, visit func(string, []byte)) error {
	prefix := m.fmtKey("XFD")
	var cursor []byte
	for {
		vals, next, _, err := m.scanRange(ctx, prefix, nextKey(prefix), cursor, statsAckCleanupFetch, false, nil)
		if err != nil {
			return err
		}
		for k, v := range vals {
			visit(k, v)
		}
		if next == nil {
			return nil
		}
		cursor = next
	}
}

func (m *kvMeta) refreshStatsCalibrationPending(ctx Context) error {
	if m.conf.ReadOnly {
		return nil
	}
	n := 0
	err := m.scanStatsCalibrations(ctx, func(k string, v []byte) {
		n++
		if n <= 10 {
			if delta, token, ts, ok := parseStatsCalibration(v); ok {
				logger.Errorf("Pending stats recalibration: key=%x delta=%d token=%d ts=%d", k, delta, token, ts)
			} else {
				logger.Errorf("Unknown stats recalibration format: key=%x", k)
			}
		}
	})
	if err != nil {
		return err
	}
	if m.statsRecalibrationPendingG != nil {
		m.statsRecalibrationPendingG.Set(float64(n))
	}
	if m.statsRecalibrationScanG != nil {
		m.statsRecalibrationScanG.SetToCurrentTime()
	}
	if n > 0 {
		logger.Errorf("%d pending stats recalibrations (up to 10 shown). Quiesce writers and run `juicefs fsck META-URL --path / --recursive --repair --sync-dir-stat`", n)
	}
	return nil
}

// Only a complete offline recount requires a stable tree. Ordinary
// directory reads and partial fsck still tolerate concurrent unlinks.
type volumeRecountKey struct{}

// Check acknowledges only known records observed before a complete volume
// recount. Records added or changed during repair still need investigation.
func (m *kvMeta) Check(ctx Context, path string, opt *CheckOpt) error {
	if path != "/" || !opt.Recursive || !opt.Repair || !opt.SyncDirStat {
		return m.baseMeta.Check(ctx, path, opt)
	}
	// A detached clone already consumes space, but neither root walk
	// can see it. Cleanup would subtract its usage again after a recount.
	if err := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		if tx.exist(m.fmtKey("N")) {
			return fmt.Errorf("cannot recount usage while detached clone directories remain")
		}
		return nil
	}, 0); err != nil {
		return err
	}
	snapshot := make(map[string][]byte)
	err := m.scanStatsCalibrations(ctx, func(k string, v []byte) {
		_, token, _, ok := parseStatsCalibration(v)
		if !ok {
			return
		}
		for _, name := range []string{usedSpace, totalInodes} {
			prefix := "XFD" + name
			if len(k) == len(prefix)+16 && k[:len(prefix)] == prefix && int64(binary.BigEndian.Uint64([]byte(k[len(k)-8:]))) == token {
				snapshot[k] = bytes.Clone(v)
			}
		}
	})
	if err != nil {
		return fmt.Errorf("snapshot stats recalibrations: %w", err)
	}
	// Slices is both the output and the visited set. A retry must not
	// skip reads completed during an earlier, incomplete walk.
	if opt.Slices == nil {
		opt.Slices = make(map[Ino][]Slice)
	} else {
		clear(opt.Slices)
	}
	if err := m.baseMeta.Check(ctx.WithValue(volumeRecountKey{}, true), path, opt); err != nil {
		return err
	}
	keys := mapSortedKeys(snapshot)
	for len(keys) > 0 {
		n := min(len(keys), m.statsAckCleanupBatchSize())
		if err := m.txn(ctx, func(tx *kvTxn) error {
			for _, key := range keys[:n] {
				if bytes.Equal(tx.get([]byte(key)), snapshot[key]) {
					tx.delete([]byte(key))
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("acknowledge stats recalibrations: %w", err)
		}
		keys = keys[n:]
	}
	return m.refreshStatsCalibrationPending(ctx)
}

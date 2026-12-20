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

import "testing"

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

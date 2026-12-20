/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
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

package cmd

import (
	"flag"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/urfave/cli/v2"
)

func TestGetMetaConfStatsFlushPeriod(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want time.Duration
	}{
		{"default", nil, time.Second},
		{"configured", []string{"--stats-flush-period=5s"}, 5 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			app := &cli.App{Name: "juicefs", Flags: metaFlags()}
			set := flag.NewFlagSet("test", flag.ContinueOnError)
			for _, f := range metaFlags() {
				if err := f.Apply(set); err != nil {
					t.Fatalf("apply flag: %s", err)
				}
			}
			if err := set.Parse(tc.args); err != nil {
				t.Fatalf("parse args: %s", err)
			}
			ctx := cli.NewContext(app, set, nil)
			conf := getMetaConf(ctx, "/mnt/test", false)
			if conf.StatsFlushPeriod != tc.want {
				t.Fatalf("StatsFlushPeriod = %s, want %s", conf.StatsFlushPeriod, tc.want)
			}
		})
	}
}

func TestArgsOrder(t *testing.T) {
	var app = &cli.App{
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:    "verbose",
				Aliases: []string{"v"},
			},
			&cli.Int64Flag{
				Name:    "key",
				Aliases: []string{"k"},
			},
		},
		Commands: []*cli.Command{
			{
				Name: "cmd",
				Flags: []cli.Flag{
					&cli.Int64Flag{
						Name: "k2",
					},
				},
			},
		},
	}

	var cases = [][]string{
		{"test", "cmd", "a", "-k2", "v2", "b", "--v"},
		{"test", "--v", "cmd", "-k2", "v2", "a", "b"},
		{"test", "cmd", "a", "-k2=v", "--h"},
		{"test", "cmd", "-k2=v", "--h", "a"},
	}
	for i := 0; i < len(cases); i += 2 {
		oreded := reorderOptions(app, cases[i])
		if !reflect.DeepEqual(cases[i+1], oreded) {
			t.Fatalf("expecte %v, but got %v", cases[i+1], oreded)
		}
	}
}

func TestHandleSysMountArgs(t *testing.T) {
	var cases = []struct {
		args    []string
		newArgs string
		fail    bool
	}{
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "no-usage-report"},
			"juicefs mount -d --no-usage-report memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "no-usage-report=true"},
			"juicefs mount -d --no-usage-report=true memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "cache-size=204800"},
			"juicefs mount -d --cache-size=204800 memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "stats-flush-period=5s"},
			"juicefs mount -d --stats-flush-period=5s memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "verbose"},
			"juicefs mount -d --verbose memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "debug"},
			"juicefs mount -d --debug -o debug memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "cache-size=204800,no-usage-report=false,free-space-ratio=0.5,cache-dir=/data/juicfs,metrics=0.0.0.0:9567"},
			"juicefs mount -d --cache-size=204800 --no-usage-report=false --free-space-ratio=0.5 --cache-dir=/data/juicfs --metrics=0.0.0.0:9567 memkv:// /jfs",
			false,
		},
		{
			[]string{"/mount.juicefs", "memkv://", "/jfs", "-o", "cache-size"},
			"",
			true,
		},
	}
	for _, c := range cases {
		rawNewArgs, err := handleSysMountArgs(c.args)
		if c.fail && err == nil {
			t.Fatalf("expect error, but got nil")
		}
		if !c.fail && err != nil {
			t.Fatalf("expect nil, but got %v", err)
		}
		newArgs := strings.Join(rawNewArgs, " ")
		if c.newArgs != newArgs {
			t.Fatalf("expect `%v`, but got `%v`", c.newArgs, newArgs)
		}
	}
}

func TestParseStatsFlushPeriodOverflow(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"25h", 24 * time.Hour},
		{"100000000000h", 24 * time.Hour},
		{"180000d", 24 * time.Hour},
		{"213504d", 24 * time.Hour},
		{"1000000d", 24 * time.Hour},
		{"1e6d", 24 * time.Hour},
		{"1e18", 24 * time.Hour},
		{"1e10", 24 * time.Hour},
		{"10000000000", 24 * time.Hour},
		{"9223372037", 24 * time.Hour},
		{"999999999999999999999", 24 * time.Hour},
		{"1e3s", 1000 * time.Second},
		{"1e5ms", 100 * time.Second},
		{" 5s ", 5 * time.Second},
		{"2m", 2 * time.Minute},
		{"2h30m", 150 * time.Minute},
		{"1d2h", 24 * time.Hour},
		{"1e309", 24 * time.Hour},
		{"1e309s", 24 * time.Hour},
		{"1e400s", 24 * time.Hour},
		{"-1s", 0},
		{"-1e400s", 0},
		{"abc", 0},
		{"0", 0},
	}
	for _, tc := range cases {
		if got := parseStatsFlushPeriod(tc.in); got != tc.want {
			t.Fatalf("parseStatsFlushPeriod(%q) = %s, want %s", tc.in, got, tc.want)
		}
	}
}

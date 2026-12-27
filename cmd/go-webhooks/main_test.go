package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestDestinationURLsNeedASchemeAndAHost(t *testing.T) {
	for _, ok := range []string{"http://127.0.0.1:9000/in", "https://hooks.example.test", "http://h.test/a?b=c"} {
		if problem := checkDestination(ok); problem != "" {
			t.Errorf("%q refused: %s", ok, problem)
		}
	}
	for _, bad := range []string{"ftp://x.test", "127.0.0.1:9000", "http://", "https:///path", "HTTP://x.test", "http://x.test/%zz"} {
		if checkDestination(bad) == "" {
			t.Errorf("%q accepted", bad)
		}
	}
}

func noEnv(string) (string, bool) { return "", false }

func envWith(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := vars[k]; return v, ok }
}

func TestDefaultsAndRepeatedDestinations(t *testing.T) {
	cfg, _, done := parseConfig(nil, noEnv, &bytes.Buffer{}, &bytes.Buffer{})
	if done {
		t.Fatal("no flags should start the relay")
	}
	want := config{port: 8787, dataDir: "relay-data"}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("defaults = %+v, want %+v", cfg, want)
	}

	cfg, _, done = parseConfig([]string{
		"--port", "9001", "--listen-all", "--data-dir", "d",
		"--to", "http://a.test/x", "--to", "https://b.test/y",
	}, noEnv, &bytes.Buffer{}, &bytes.Buffer{})
	if done {
		t.Fatal("valid flags refused")
	}
	want = config{port: 9001, listenAll: true, dataDir: "d", to: []string{"http://a.test/x", "https://b.test/y"}}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("parsed %+v, want %+v", cfg, want)
	}
}

func TestTheTokenComesFromTheFlagOrRelayToken(t *testing.T) {
	cfg, _, _ := parseConfig(nil, envWith(map[string]string{"RELAY_TOKEN": "from-env"}), &bytes.Buffer{}, &bytes.Buffer{})
	if cfg.token != "from-env" {
		t.Errorf("token = %q, want the RELAY_TOKEN value", cfg.token)
	}
	cfg, _, _ = parseConfig([]string{"--token", "from-flag"}, envWith(map[string]string{"RELAY_TOKEN": "from-env"}), &bytes.Buffer{}, &bytes.Buffer{})
	if cfg.token != "from-flag" {
		t.Errorf("token = %q, want the flag to win", cfg.token)
	}
}

func TestUsageErrorsExitWith2(t *testing.T) {
	cases := []struct {
		args []string
		env  map[string]string
		want string
	}{
		{[]string{"--to", "ftp://x.test"}, nil, "error: destination must start with http:// or https://: ftp://x.test"},
		{[]string{"--to", "http://"}, nil, "error: destination has no host: http://"},
		{[]string{"--token", ""}, nil, "error: --token / RELAY_TOKEN is set but empty"},
		{nil, map[string]string{"RELAY_TOKEN": ""}, "error: --token / RELAY_TOKEN is set but empty"},
		{[]string{"--port", "70000"}, nil, "error: --port must be from 0 to 65535"},
		{[]string{"--port", "many"}, nil, "invalid value"},
		{[]string{"--nope"}, nil, "flag provided but not defined: -nope"},
		{[]string{"extra"}, nil, `error: unexpected argument "extra"`},
	}
	for _, c := range cases {
		var stderr bytes.Buffer
		_, code, done := parseConfig(c.args, envWith(c.env), &bytes.Buffer{}, &stderr)
		if !done || code != exitUsage {
			t.Errorf("%v: done %v code %d, want exit 2", c.args, done, code)
		}
		if !strings.Contains(stderr.String(), c.want) {
			t.Errorf("%v: stderr = %q, want it to contain %q", c.args, stderr.String(), c.want)
		}
	}
}

func TestHelpAndVersionExitWith0(t *testing.T) {
	var stdout, stderr bytes.Buffer
	_, code, done := parseConfig([]string{"--version"}, noEnv, &stdout, &stderr)
	if !done || code != exitOK || stdout.String() != "go-webhooks "+Version+"\n" {
		t.Errorf("--version: code %d, stdout %q", code, stdout.String())
	}
	stdout.Reset()
	_, code, done = parseConfig([]string{"--help"}, noEnv, &stdout, &stderr)
	if !done || code != exitOK || !strings.Contains(stderr.String(), "-data-dir") {
		t.Errorf("--help: code %d, output %q", code, stderr.String())
	}
}

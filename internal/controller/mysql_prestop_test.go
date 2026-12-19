package controller

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestMySQLPreStopCommand pins the hook's text. Changing it changes every
// pod template; deploymentPodRenderVersion must move with it.
func TestMySQLPreStopCommand(t *testing.T) {
	want := []string{"sh", "-c",
		`T=; command -v timeout >/dev/null 2>&1 && T="timeout -s KILL 15"; MYSQL_PWD="$(cat /etc/mysql/creds/operator/password)" $T mysql --connect-timeout=5 -u "$(cat /etc/mysql/creds/operator/username)" -e 'SET SESSION lock_wait_timeout = 5; SET GLOBAL super_read_only = ON' >/dev/null 2>&1 || true`}
	if got := mysqlPreStopCommand(); !slices.Equal(got, want) {
		t.Fatalf("preStop = %q\nwant      %q", got, want)
	}
	if strings.Contains(mysqlPreStopScript, " -p") {
		t.Fatal("the password must stay off argv")
	}
}

// preStopBin is a PATH directory holding the tools the hook runs, a fake
// mysql that records its arguments and then runs body, and timeout only
// when withTimeout is set.
func preStopBin(t *testing.T, body string, withTimeout bool) (bin, argsFile string) {
	t.Helper()
	bin = t.TempDir()
	tools := []string{"cat", "sleep"}
	if withTimeout {
		tools = append(tools, "timeout")
	}
	for _, tool := range tools {
		path, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s not on PATH: %v", tool, err)
		}
		if err := os.Symlink(path, filepath.Join(bin, tool)); err != nil {
			t.Fatal(err)
		}
	}
	argsFile = filepath.Join(t.TempDir(), "mysql-args")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argsFile + "\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(bin, "mysql"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin, argsFile
}

// runPreStop runs script under sh with PATH set to bin only.
func runPreStop(t *testing.T, script, bin string) (time.Duration, error) {
	t.Helper()
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("sh not on PATH: %v", err)
	}
	cmd := exec.Command(sh, "-c", script)
	cmd.Env = []string{"PATH=" + bin}
	start := time.Now()
	err = cmd.Run()
	return time.Since(start), err
}

func TestMySQLPreStopRuns(t *testing.T) {
	wantArgs := "--connect-timeout=5\n-u\n\n-e\nSET SESSION lock_wait_timeout = 5; SET GLOBAL super_read_only = ON\n"

	// The hook's bound is 15 seconds; the test shortens only that number.
	shortened := strings.Replace(mysqlPreStopScript, "timeout -s KILL 15", "timeout -s KILL 1", 1)
	if shortened == mysqlPreStopScript {
		t.Fatal("the hook no longer contains its timeout bound")
	}

	t.Run("a mysql that hangs is killed at the bound", func(t *testing.T) {
		bin, argsFile := preStopBin(t, "exec sleep 60", true)
		took, err := runPreStop(t, shortened, bin)
		if err != nil {
			t.Fatalf("the hook exited non-zero: %v", err)
		}
		if took > 10*time.Second {
			t.Fatalf("the hook took %s, want about the 1s bound", took)
		}
		if args, _ := os.ReadFile(argsFile); string(args) != wantArgs {
			t.Fatalf("mysql args = %q, want %q", args, wantArgs)
		}
	})
	t.Run("without timeout the fence still runs", func(t *testing.T) {
		bin, argsFile := preStopBin(t, "exit 0", false)
		if _, err := runPreStop(t, mysqlPreStopScript, bin); err != nil {
			t.Fatalf("the hook exited non-zero: %v", err)
		}
		if args, err := os.ReadFile(argsFile); err != nil || string(args) != wantArgs {
			t.Fatalf("mysql was not run as the fence: args=%q err=%v", args, err)
		}
	})
	t.Run("a failed fence still exits 0", func(t *testing.T) {
		bin, _ := preStopBin(t, "exit 1", true)
		if _, err := runPreStop(t, mysqlPreStopScript, bin); err != nil {
			t.Fatalf("the hook exited non-zero: %v", err)
		}
	})
}

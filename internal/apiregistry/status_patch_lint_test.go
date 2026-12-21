package apiregistry

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

const (
	breakGlassStatusStart = "bloodraven:break-glass-status-write:start"
	breakGlassStatusEnd   = "bloodraven:break-glass-status-write:end"
)

// statusSubresourceRe matches kubectl's --subresource=status and
// --subresource status forms (with any horizontal whitespace between the flag
// and its value).
var statusSubresourceRe = regexp.MustCompile(`--subresource(?:=|[ \t]+)status\b`)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// scanStatusWriteInGoSource inspects string literals in a Go source file and
// returns a finding for each literal containing a --subresource status token.
func scanStatusWriteInGoSource(relPath, src string) ([]string, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, relPath, src, 0)
	if err != nil {
		return nil, err
	}
	var findings []string
	ast.Inspect(f, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		val, err := strconv.Unquote(lit.Value)
		if err != nil {
			val = lit.Value
		}
		if m := statusSubresourceRe.FindString(val); m != "" {
			pos := fset.Position(lit.Pos())
			findings = append(findings, fmt.Sprintf("%s:%d: production Go string literal embeds manual status-patch flag %q", relPath, pos.Line, m))
		}
		return true
	})
	return findings, nil
}

// scanStatusWriteInDoc inspects a documentation or skill file and reports any
// --subresource=status / --subresource status token outside a marked
// break-glass block, as well as unclosed break-glass markers.
func scanStatusWriteInDoc(relPath, content string) []string {
	var findings []string
	inBreakGlass := false
	openLine := 0
	for i, line := range strings.Split(content, "\n") {
		lineNo := i + 1
		if strings.Contains(line, breakGlassStatusStart) {
			inBreakGlass = true
			openLine = lineNo
			continue
		}
		if strings.Contains(line, breakGlassStatusEnd) {
			inBreakGlass = false
			continue
		}
		if inBreakGlass {
			continue
		}
		if m := statusSubresourceRe.FindString(line); m != "" {
			findings = append(findings, fmt.Sprintf("%s:%d: manual status-patch flag %q outside a %s..%s break-glass block",
				relPath, lineNo, m, breakGlassStatusStart, breakGlassStatusEnd))
		}
	}
	if inBreakGlass {
		findings = append(findings, fmt.Sprintf("%s:%d: unclosed %s block", relPath, openLine, breakGlassStatusStart))
	}
	return findings
}

func isExcludedGoPath(rel string) bool {
	rel = filepath.ToSlash(rel)
	if strings.HasSuffix(rel, "_test.go") {
		return true
	}
	if strings.Contains("/"+rel+"/", "/testdata/") {
		return true
	}
	// Playground tooling is break-glass and never emits user-facing messages
	// (proposals/20-api-v1beta1.md section 4, A-88).
	if strings.HasPrefix(rel, "internal/playground/") || strings.HasPrefix(rel, "cmd/playground-chaos/") {
		return true
	}
	return false
}

// TestNoManualStatusPatchInstructions enforces the E18 rule:
//   - No production Go string literal under internal/ or cmd/ (excluding
//     _test.go, testdata/, internal/playground/, and cmd/playground-chaos/)
//     may embed --subresource=status or --subresource status.
//   - No documentation or doctor skill file under site/ or .agents/ may
//     contain --subresource=status or --subresource status outside an
//     explicit break-glass block.
func TestNoManualStatusPatchInstructions(t *testing.T) {
	root := repoRoot(t)
	var findings []string

	for _, dir := range []string{"internal", "cmd"} {
		base := filepath.Join(root, dir)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if d.IsDir() {
				name := d.Name()
				if name == "testdata" || name == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || isExcludedGoPath(rel) {
				return nil
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			ff, err := scanStatusWriteInGoSource(filepath.ToSlash(rel), string(b))
			if err != nil {
				return err
			}
			findings = append(findings, ff...)
			return nil
		})
		if err != nil {
			t.Fatalf("walking %s: %v", dir, err)
		}
	}

	docRoots := []string{"site/content", "site/app", ".agents"}
	skipDocDirs := map[string]bool{
		"node_modules": true,
		"dist":         true,
		".nuxt":        true,
		".output":      true,
		".git":         true,
	}
	for _, dir := range docRoots {
		base := filepath.Join(root, dir)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if skipDocDirs[d.Name()] {
					return filepath.SkipDir
				}
				return nil
			}
			if isBinaryAsset(path) {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			findings = append(findings, scanStatusWriteInDoc(filepath.ToSlash(rel), string(b))...)
			return nil
		})
		if err != nil {
			t.Fatalf("walking %s: %v", dir, err)
		}
	}

	if len(findings) > 0 {
		t.Fatalf("found %d disallowed manual status-patch instruction(s):\n%s", len(findings), strings.Join(findings, "\n"))
	}
}

// TestStatusWriteLintSelfTest verifies that the E18 lint catches both
// --subresource=status and --subresource status in production Go string
// literals and unlabelled docs, while allowing _test.go negative assertions,
// playground tooling, and explicitly marked break-glass doc blocks.
func TestStatusWriteLintSelfTest(t *testing.T) {
	t.Run("production Go equals form fails", func(t *testing.T) {
		src := "package foo\nconst msg = \"run kubectl patch mfg x --subresource=status\"\n"
		got, err := scanStatusWriteInGoSource("internal/controller/sample.go", src)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d findings (%v), want 1", len(got), got)
		}
	})

	t.Run("production Go space form fails", func(t *testing.T) {
		src := "package foo\nconst msg = \"run kubectl patch mfg x --subresource status\"\n"
		got, err := scanStatusWriteInGoSource("internal/state/sample.go", src)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d findings (%v), want 1", len(got), got)
		}
	})

	t.Run("production Go clean message passes", func(t *testing.T) {
		src := "package foo\nconst msg = \"see /docs/backup-and-restore/backup-restore#break-glass-releasing-the-reclone-queue\"\n"
		got, err := scanStatusWriteInGoSource("internal/controller/sample.go", src)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatalf("got unexpected findings: %v", got)
		}
	})

	t.Run("excluded Go paths", func(t *testing.T) {
		for _, tc := range []struct {
			path string
			want bool
		}{
			{"internal/controller/restore_reclones_test.go", true},
			{"internal/playground/kube/mfg.go", true},
			{"cmd/playground-chaos/reset.go", true},
			{"internal/controller/testdata/fixture.go", true},
			{"internal/controller/runner.go", false},
			{"internal/state/matrix.go", false},
			{"cmd/bloodraven/main.go", false},
		} {
			if got := isExcludedGoPath(tc.path); got != tc.want {
				t.Errorf("isExcludedGoPath(%q) = %v, want %v", tc.path, got, tc.want)
			}
		}
	})

	t.Run("doc outside break-glass fails for both forms", func(t *testing.T) {
		for _, doc := range []string{
			"Run `kubectl patch mfg orders --subresource=status -p '{}'`",
			"Run `kubectl patch mfg orders --subresource status -p '{}'`",
		} {
			got := scanStatusWriteInDoc("site/content/docs/sample.md", doc)
			if len(got) != 1 {
				t.Errorf("doc %q: got %d findings (%v), want 1", doc, len(got), got)
			}
		}
	})

	t.Run("doc inside break-glass block passes", func(t *testing.T) {
		doc := strings.Join([]string{
			"Break-glass, unsupported:",
			"<!-- " + breakGlassStatusStart + " -->",
			"kubectl patch mfg orders --subresource=status -p '{}'",
			"kubectl patch mfg orders --subresource status -p '{}'",
			"<!-- " + breakGlassStatusEnd + " -->",
		}, "\n")
		if got := scanStatusWriteInDoc("site/content/docs/sample.md", doc); len(got) != 0 {
			t.Fatalf("got unexpected findings: %v", got)
		}
	})

	t.Run("unclosed break-glass block fails", func(t *testing.T) {
		doc := "<!-- " + breakGlassStatusStart + " -->\nkubectl patch mfg orders --subresource=status\n"
		if got := scanStatusWriteInDoc("site/content/docs/sample.md", doc); len(got) != 1 {
			t.Fatalf("got %d findings (%v), want 1", len(got), got)
		}
	})
}

func isBinaryAsset(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico", ".woff", ".woff2", ".pdf", ".mp4", ".webm", ".lock":
		return true
	}
	return false
}

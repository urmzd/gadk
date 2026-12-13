// Package namecheck fails when the retired names saige (the SDK before the
// Humagen rename) or fiber (orchestration before its rename) appear in the
// repository outside the allowlist below. Every allowed name is a reader
// for stored or in-flight data, a compatibility constant, a fixture of a
// legacy format or history. Add an entry only with the reason it must stay.
package namecheck

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// retired matches the retired names in any case, so prose is caught too.
var retired = regexp.MustCompile(`(?i)saige|fiber`)

// history are paths whose every line may hold a retired name: records of
// the past, fixtures written by older releases, and this guard.
var history = []struct{ path, why string }{
	{"CHANGELOG.md", "release history, generated"},
	{"docs/guides/upgrading.md", "upgrade history, which names what each release renamed"},
	{"agent/internal/testdata/legacy/", "ledgers and gob records older releases wrote, which the legacy readers are tested against"},
	{"internal/namecheck/", "this guard and its allowlist"},
}

// kept lists the retired names live code still holds. A line passes when
// every retired name in it lies inside one of the tokens allowed for its
// path. paths are files, or directories ending in a slash.
var kept = []struct {
	token string
	why   string
	paths []string
}{
	// Durable names that recorded runs hold. The legacy name is replayed,
	// the new one written.
	{"saige.agent.run", "workflow.LegacyDefaultWorkflow: runs recorded before the rename carry it",
		[]string{"agent/durable/workflow/workflow.go"}},
	{"saige.batch", "AwaitBatch replays steps and events recorded under the legacy names; batch.LegacyChannel wakes Wait for older publishers",
		[]string{"agent/durable/workflow/batch.go", "agent/batch/runner.go", "docs/guides/batch.md"}},
	{"saige.durable.local", "local.LegacySignalChannel: Await hears older publishers",
		[]string{"agent/durable/local/signal.go"}},
	{"saige.eval.online", "online.LegacyChannel: Watch hears older announcers",
		[]string{"eval/online/sampler.go"}},
	{"fiber/session/v1", "session.Key.LegacyID: sessions opened before 2026-12-04 hold IDs in this domain",
		[]string{"orchestration/session/session.go"}},
	{"fiber/policy/v1", "a test that a pin stored under the old policy domain still verifies",
		[]string{"orchestration/definition/resolver_test.go"}},

	// Stored data an older release wrote, read and never written.
	{"saige-memory", "memory files written before the rename carry this header",
		[]string{"agent/memory/filestore.go"}},
	{"saige_key", "results of a Google batch an older release submitted carry this label",
		[]string{"agent/provider/google/batch.go", "docs/guides/batch.md"}},
	{"saige_tag", "an OpenAI batch an older release submitted carries this tag",
		[]string{"agent/provider/openai/batch.go"}},
	{"urmzd/saige/agent/types.", "gob type names old durable runs wrote",
		[]string{"agent/internal/durablecodec/legacy.go"}},
	{"saige-artifact", "types.LegacyArtifactScheme and workspace.LegacyURIScheme: stored media references",
		[]string{"agent/types/source.go", "agent/workspace/workspace.go"}},
	{"saige/v1", "definition.LegacyAPIVersion and LegacyProfileAPIVersion: stored definitions and profiles carry it",
		[]string{"agent/definition/definition.go", "agent/definition/definition.schema.json", "agent/definition/profile.go"}},
	{".saige.yml", "a test that the old profile suffix is refused",
		[]string{"agent/definition/profile.go", "agent/definition/profile_test.go"}},
	{".saigeignore", "RAG file sources still read the old ignore file",
		[]string{"rag/source/filesystem.go", "rag/source/filter_test.go", "rag/README.md"}},

	// Names kept in place: renaming them splits processes of two releases
	// or changes stored keys.
	{"saige_agent_definitions", "Postgres table, trigger and notify channel existing databases hold",
		[]string{"agent/definition/pgsource/", "postgres/sql/agents.sql", "docs/guides/agent-definitions.md"}},
	{"saige_batch_jobs", "Postgres table existing databases hold",
		[]string{"postgres/batchstore.go", "postgres/batchstore_test.go", "postgres/sql/batch.sql", "docs/guides/batch.md"}},
	{"saige_cache", "Postgres table existing databases hold",
		[]string{"postgres/cachestore.go", "postgres/cachestore_test.go", "postgres/sql/notify.sql", "docs/architecture/cache-contracts.md"}},
	{"saige_notifications", "Postgres table existing databases hold",
		[]string{"postgres/notifier.go", "postgres/notifier_test.go", "postgres/sql/notify.sql"}},
	{"saige_ names", "the comment that explains the kept table names",
		[]string{"postgres/sql/"}},
	{"saige.migrations", "advisory lock an older release takes under this name",
		[]string{"postgres/migrate.go"}},
	{"saige.agent_node.children:", "advisory lock an older release takes under this name",
		[]string{"agent/pgstore/node.go"}},
	{"saige_accounting_id", "JSON field of run.usage.v1; a new name is a new event type",
		[]string{"orchestration/event/run.go", "docs/architecture/orchestration.md"}},
	{"saige-extract", "extractor name that keys every stored extraction and appears in prompts",
		[]string{"orchestration/attachment/resolve/"}},
	{"`saige` and `fiber`", "the contributor rule that names the retired names",
		[]string{"AGENTS.md"}},
}

// lockfiles hold names of other projects' dependencies, never ours.
var lockfiles = map[string]bool{"go.sum": true, "go.work.sum": true, "package-lock.json": true, "pnpm-lock.yaml": true, "yarn.lock": true, "Cargo.lock": true, "uv.lock": true}

func TestNoRetiredNames(t *testing.T) {
	root := moduleRoot(t)
	used := map[[2]string]bool{}
	for _, rel := range trackedFiles(t, root) {
		if inHistory(rel) || lockfiles[path.Base(rel)] {
			continue
		}
		if retired.MatchString(rel) {
			t.Errorf("%s: the path holds a retired name", rel)
		}
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if errors.Is(err, fs.ErrNotExist) {
			continue // deleted in the working tree
		}
		if err != nil {
			t.Fatal(err)
		}
		if bytes.IndexByte(data[:min(len(data), 8000)], 0) >= 0 {
			continue // binary
		}
		if !retired.Match(data) {
			continue
		}
		for i, line := range bytes.Split(data, []byte("\n")) {
			if !retired.Match(line) {
				continue
			}
			if !allowed(rel, string(line), used) {
				t.Errorf("%s:%d: a retired name outside the allowlist: %s", rel, i+1, strings.TrimSpace(string(line)))
			}
		}
	}
	for _, k := range kept {
		for _, p := range k.paths {
			if !used[[2]string{k.token, p}] {
				t.Errorf("allowlist entry %q for %s matches nothing: remove it", k.token, p)
			}
		}
	}
}

// trackedFiles are the files git tracks under root, and new files it does
// not ignore, as slash-separated paths relative to root.
func trackedFiles(t *testing.T, root string) []string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	cmd := exec.Command("git", "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && bytes.Contains(exit.Stderr, []byte("not a git repository")) {
			t.Skip("not a git checkout")
		}
		t.Fatalf("git ls-files: %v", err)
	}
	var files []string
	for _, f := range bytes.Split(out, []byte{0}) {
		if len(f) > 0 {
			files = append(files, string(f))
		}
	}
	slices.Sort(files)
	return slices.Compact(files)
}

// allowed reports whether every retired name in line lies inside a token
// kept for rel, and marks the entries it used.
func allowed(rel, line string, used map[[2]string]bool) bool {
	for _, m := range retired.FindAllStringIndex(line, -1) {
		covered := false
		for _, k := range kept {
			for _, p := range k.paths {
				if !under(rel, p) {
					continue
				}
				if covers(line, k.token, m[0]) {
					used[[2]string{k.token, p}] = true
					covered = true
				}
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

// covers reports whether an occurrence of token in line spans index i.
func covers(line, token string, i int) bool {
	for from := 0; ; {
		j := strings.Index(line[from:], token)
		if j < 0 {
			return false
		}
		start := from + j
		if start <= i && i < start+len(token) {
			return true
		}
		from = start + 1
	}
}

func under(rel, entry string) bool {
	if strings.HasSuffix(entry, "/") {
		return strings.HasPrefix(rel, entry)
	}
	return rel == entry
}

func inHistory(rel string) bool {
	for _, h := range history {
		if under(rel, h.path) {
			return true
		}
	}
	return false
}

// moduleRoot is the directory of the go.mod above this package.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && filepath.Base(filepath.Dir(dir)) != "" {
			data, err := os.ReadFile(filepath.Join(dir, "go.mod"))
			if err == nil && bytes.HasPrefix(data, []byte("module github.com/urmzd/humagen-sdk\n")) {
				return dir
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no humagen-sdk go.mod above the test")
		}
		dir = parent
	}
}

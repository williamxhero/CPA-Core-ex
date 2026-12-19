package resourcecatalog

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// blockJournalRemoval replaces journal.json with a non-empty directory so os.Remove
// fails the way a persistent Windows file lock would (an empty dir would delete
// like a file on Windows).
func blockJournalRemoval(t *testing.T, stateDir string) {
	t.Helper()
	journal := filepath.Join(stateDir, "journal.json")
	if err := os.Remove(journal); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(journal, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(journal, "block"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
}

func unblockJournalRemoval(t *testing.T, stateDir string) {
	t.Helper()
	journal := filepath.Join(stateDir, "journal.json")
	if err := os.RemoveAll(journal); err != nil {
		t.Fatal(err)
	}
}

// An orphaned journal left by a transient remove failure must not latch the
// catalog permanently: Reconcile replays recovery, clears the failed flag only
// after the durable store re-verifies clean, and publication resumes.
func TestOrphanedJournalIsRemovedAndCatalogRecovers(t *testing.T) {
	c, path, _, before := publicationFixture(t)

	files, _, err := sources(c.configPath, c.authDir)
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{}
	seals := map[string]string{}
	for _, f := range files {
		values[f.path] = seal(c.key, f.original)
		seals[f.path] = seal(c.key, []byte(f.fileID))
	}
	p := publication{ID: "6ee26bfc-a9ab-4ad9-bb41-d76ab49b6e3d", Format: 2, Next: *c.state, Sources: values, FileSeals: seals}
	if err = c.writePublication(&p); err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(c.stateDir, "journal.json")
	if _, err = os.Stat(journal); err != nil {
		t.Fatal("journal was not written")
	}

	// Simulate a transient remove failure: journal.json is blocked as a directory
	// while reconcile attempts to finish the outstanding publication.
	blockJournalRemoval(t, c.stateDir)

	err = c.Reconcile(before.Version)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("blocked journal removal: got %v, want ErrUnavailable", err)
	}
	if _, statErr := os.Stat(journal); statErr != nil {
		t.Fatal("blocked path removed the journal unexpectedly")
	}
	if _, snapErr := c.Snapshot(); !errors.Is(snapErr, ErrUnavailable) {
		t.Fatalf("latched catalog served a snapshot: %v", snapErr)
	}

	// Transient fault clears: the directory holding journal.json is removed so the
	// next reconcile can delete the real journal file. Re-create the real journal
	// file first — blocking it as a directory discarded the original file.
	unblockJournalRemoval(t, c.stateDir)
	if err = c.writePublication(&p); err != nil {
		t.Fatal(err)
	}

	err = c.Reconcile(c.Version())
	if err != nil {
		t.Fatalf("recovery reconcile failed: %v", err)
	}
	if _, err = os.Stat(journal); !os.IsNotExist(err) {
		t.Fatal("journal remained after recovery")
	}
	if _, err = c.Snapshot(); err != nil {
		t.Fatalf("snapshot still unavailable after recovery: %v", err)
	}

	// Publication must be usable again: a real source change reconciles cleanly.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte(replaceOnce(string(data), "synthetic-A", "synthetic-B")), 0600); err != nil {
		t.Fatal(err)
	}
	version := c.Version()
	if err = c.Reconcile(version); err != nil {
		t.Fatalf("post-recovery reconcile failed: %v", err)
	}
}

// removeJournalWithRetry must ride out a transient lock: removal fails while
// journal.json is blocked, then succeeds once the block clears between attempts.
func TestJournalRemoveRetriesTransientFailure(t *testing.T) {
	c, _, _, _ := publicationFixture(t)
	stateDir := c.stateDir
	journal := filepath.Join(stateDir, "journal.json")

	// Write a real journal file, then replace it with a non-empty directory to
	// block removal the way a persistent Windows file lock would.
	files, _, err := sources(c.configPath, c.authDir)
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{}
	seals := map[string]string{}
	for _, f := range files {
		values[f.path] = seal(c.key, f.original)
		seals[f.path] = seal(c.key, []byte(f.fileID))
	}
	p := publication{ID: "6ee26bfc-a9ab-4ad9-bb41-d76ab49b6e3d", Format: 2, Next: *c.state, Sources: values, FileSeals: seals}
	if err = c.writePublication(&p); err != nil {
		t.Fatal(err)
	}
	blockJournalRemoval(t, stateDir)

	// While blocked, every retry fails and the error is ErrUnavailable.
	if err = removeJournalWithRetry(stateDir); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("blocked removal returned %v, want ErrUnavailable", err)
	}
	if _, statErr := os.Stat(journal); statErr != nil {
		t.Fatal("blocked removal deleted the journal path unexpectedly")
	}

	// A transient lock clears between retries: while removeJournalWithRetry runs,
	// a goroutine waits out the first attempt, clears the block directory, and
	// restores a real journal file so the next attempt deletes it for real.
	go func() {
		time.Sleep(40 * time.Millisecond)
		_ = os.RemoveAll(journal)
		_ = os.WriteFile(journal, []byte(`{"data":{},"seal":"x"}`), 0600)
	}()
	if err = removeJournalWithRetry(stateDir); err != nil {
		t.Fatalf("transient-blocked removal failed: %v", err)
	}
	if _, statErr := os.Stat(journal); !os.IsNotExist(statErr) {
		t.Fatal("journal still present after transient block cleared")
	}
}

// The failed latch must clear only when the durable store re-verifies clean.
// A latched catalog with a healthy store recovers on the next Reconcile; one
// whose journal cannot be removed stays fail-closed.
func TestFailedLatchClearsOnlyAfterStorageVerified(t *testing.T) {
	c, _, _, _ := publicationFixture(t)

	// Latch the catalog as if a prior reconcile hit a storage fault, then confirm
	// the recovery path clears it once storageHealthyLocked re-verifies clean.
	c.failed = true
	if _, err := c.Snapshot(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("latched catalog served a snapshot: %v", err)
	}
	if err := c.Reconcile(c.Version()); err != nil {
		t.Fatalf("recovery reconcile failed: %v", err)
	}
	if c.failed {
		t.Fatal("failed latch not cleared after storage verified clean")
	}
	if _, err := c.Snapshot(); err != nil {
		t.Fatalf("snapshot unavailable after latch cleared: %v", err)
	}

	// Now latch again but leave an unremovable journal: recovery must keep the
	// catalog fail-closed and never clear the flag on an unverified store.
	files, _, err := sources(c.configPath, c.authDir)
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{}
	seals := map[string]string{}
	for _, f := range files {
		values[f.path] = seal(c.key, f.original)
		seals[f.path] = seal(c.key, []byte(f.fileID))
	}
	p := publication{ID: "6ee26bfc-a9ab-4ad9-bb41-d76ab49b6e3d", Format: 2, Next: *c.state, Sources: values, FileSeals: seals}
	if err = c.writePublication(&p); err != nil {
		t.Fatal(err)
	}
	blockJournalRemoval(t, c.stateDir)
	c.failed = true

	for i := 0; i < 3; i++ {
		err = c.Reconcile(c.Version())
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("attempt %d: got %v, want ErrUnavailable", i, err)
		}
	}
	if !c.failed {
		t.Fatal("failed latch cleared while journal still blocked")
	}
	if _, err = c.Snapshot(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("catalog served snapshot while latched: %v", err)
	}

	// Even a version-mismatched caller cannot sneak past the latch check.
	stale := c.Version()
	stale.Revision++
	if err = c.Reconcile(stale); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale version while latched: got %v, want ErrConflict", err)
	}
}

// A healthy catalog takes the recovery path as a no-op: Reconcile still
// verifies the version and publishes normally without disturbing state.
func TestRecoverWithNoJournalIsNoOp(t *testing.T) {
	c, path, _, before := publicationFixture(t)

	if c.failed {
		t.Fatal("fresh catalog unexpectedly latched")
	}
	version := c.Version()
	if err := c.Reconcile(version); err != nil {
		t.Fatalf("healthy reconcile failed: %v", err)
	}
	after, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if after.Version != before.Version {
		t.Fatal("no-op reconcile advanced the version")
	}

	// Confirm the same path works when sources actually changed.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte(replaceOnce(string(data), "synthetic-A", "synthetic-C")), 0600); err != nil {
		t.Fatal(err)
	}
	if err = c.Reconcile(c.Version()); err != nil {
		t.Fatalf("changed-source reconcile failed: %v", err)
	}
}

func replaceOnce(s, old, new string) string {
	out := ""
	for {
		i := indexOf(s, old)
		if i < 0 {
			return out + s
		}
		out += s[:i] + new
		s = s[i+len(old):]
	}
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

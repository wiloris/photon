package media

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestViewsVerifiedLifecycleAndLimits(t *testing.T) {
	root := filepath.Join(t.TempDir(), "views")
	v, err := NewViews(root, 4, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	open := func(s string) (ViewGrant, error) {
		return v.Open(context.Background(), func(w io.Writer) error { _, e := io.WriteString(w, s); return e })
	}
	if g, e := open("too big"); e == nil || g.Path != "" {
		t.Fatal("oversized grant", e)
	}
	g, e := v.Open(context.Background(), func(w io.Writer) error { io.WriteString(w, "bad"); return errors.New("integrity") })
	if e == nil || g.Path != "" {
		t.Fatal("partial export exposed")
	}
	files, _ := os.ReadDir(root)
	if len(files) != 0 {
		t.Fatal("failed plaintext retained")
	}
	a, e := open("good")
	if e != nil {
		t.Fatal(e)
	}
	st, _ := os.Stat(a.Path)
	if st.Mode().Perm() != 0600 {
		t.Fatal(st.Mode())
	}
	b, e := open("also")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = open("full"); !errors.Is(e, ErrQuota) {
		t.Fatal("no view bound", e)
	}
	if err = v.Release("../escape"); err == nil {
		t.Fatal("path traversal")
	}
	if err = v.Release(a.ID); err != nil {
		t.Fatal(err)
	}
	if _, e = os.Stat(a.Path); !os.IsNotExist(e) {
		t.Fatal("released path remains")
	}
	if err = v.Release(a.ID); err != nil {
		t.Fatal("release not idempotent", err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	if _, e = os.Stat(b.Path); !os.IsNotExist(e) {
		t.Fatal("close kept plaintext")
	}
	if strings.Contains(a.String(), a.Path) {
		t.Fatal("log leaks path")
	}
}
func TestViewsExpiryCrashAndCancel(t *testing.T) {
	root := filepath.Join(t.TempDir(), "views")
	v, e := NewViews(root, 64, 10*time.Millisecond)
	if e != nil {
		t.Fatal(e)
	}
	g, e := v.Open(context.Background(), func(w io.Writer) error { _, e := io.WriteString(w, "secret"); return e })
	if e != nil {
		t.Fatal(e)
	}
	deadline := time.Now().Add(time.Second)
	for {
		_, e = os.Stat(g.Path)
		if os.IsNotExist(e) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no expiry")
		}
		time.Sleep(time.Millisecond)
	}
	v.Close()
	v, e = NewViews(root, 64, time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	g, e = v.Open(context.Background(), func(w io.Writer) error { _, e := io.WriteString(w, "secret"); return e })
	if e != nil {
		t.Fatal(e)
	}
	// Simulated process crash: no Close cleanup, timers cannot survive a process.
	v.leases[g.ID].Stop()
	v.root.Close()
	reopened, e := NewViews(root, 64, time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	if _, e = os.Stat(g.Path); !os.IsNotExist(e) {
		t.Fatal("orphan plaintext survived restart")
	}
	ctx, cancel := context.WithCancel(context.Background())
	g, e = reopened.Open(ctx, func(w io.Writer) error { cancel(); _, e := io.WriteString(w, "secret"); return e })
	if !errors.Is(e, context.Canceled) || g.Path != "" {
		t.Fatal("cancel exposed file", e)
	}
}
func TestViewsRejectForeignDirectoryEntries(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "user-file")
	if e := os.WriteFile(p, []byte("retain"), 0600); e != nil {
		t.Fatal(e)
	}
	if v, e := NewViews(root, 64, time.Hour); e == nil {
		v.Close()
		t.Fatal("foreign file accepted")
	}
	if b, e := os.ReadFile(p); e != nil || string(b) != "retain" {
		t.Fatal("foreign file removed")
	}
}

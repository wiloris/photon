package media_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	storage "github.com/wiloris/photon/photon-core/adapters/bbolt"
	"github.com/wiloris/photon/photon-core/adapters/mediafs"
	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
	"github.com/wiloris/photon/photon-core/services/media"
	bolt "go.etcd.io/bbolt"
)

var ctx = context.Background()
var stateKey = bytes.Repeat([]byte{0x71}, 32)

func openDB(t *testing.T, path string) *storage.Storage {
	t.Helper()
	st, err := storage.New(path, []storage.Migration{{Version: 1, Up: func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists([]byte(media.Namespace)); return err }}})
	if err != nil {
		t.Fatal(err)
	}
	if err = st.Migrate(ctx, 1); err != nil {
		t.Fatal(err)
	}
	return st
}

func setup(t *testing.T) (*storage.Storage, *mediafs.Store, string, string) {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "objects")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	objects, err := mediafs.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(root, "db")
	st := openDB(t, db)
	t.Cleanup(func() { objects.Close(); st.Close(ctx) })
	return st, objects, db, dir
}
func service(t *testing.T, st ports.Storage, objects media.ObjectStore, key []byte, account string) *media.Preparation {
	t.Helper()
	p, err := media.NewPreparation(ctx, st, objects, aesgcm.New(), key, account, media.DefaultMaxCipherBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}
func request(n int) media.PrepareRequest {
	return media.PrepareRequest{ID: "req1", SourceRevision: "revision1", Name: "private-name.txt", MIME: "text/plain", Size: uint64(n)}
}
func ciphertext(t *testing.T, p *media.Preparation) []byte {
	t.Helper()
	r, err := p.OpenCiphertext(ctx, "req1")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPreparationRestartKeepsBytesAndSecrets(t *testing.T) {
	st, objects, db, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	plain := bytes.Repeat([]byte("sensitive-content"), 10000)
	r, err := p.Prepare(ctx, request(len(plain)), bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	before := ciphertext(t, p)
	if bytes.Contains(before, plain[:100]) {
		t.Fatal("plaintext object")
	}
	var decoded bytes.Buffer
	if err := attach.Open(ctx, aesgcm.New(), r.Descriptor, bytes.NewReader(before), &decoded); err != nil || !bytes.Equal(decoded.Bytes(), plain) {
		t.Fatalf("roundtrip: %v", err)
	}
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEach(media.Namespace, func(_, v []byte) error {
			for _, secret := range [][]byte{[]byte(r.Request.Name), []byte(r.Request.MIME), r.Descriptor.Key, plain[:100]} {
				if bytes.Contains(v, secret) {
					t.Fatal("secret stored in clear")
				}
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	p.Close()
	st.Close(ctx)
	reopened := openDB(t, db)
	defer reopened.Close(ctx)
	p2 := service(t, reopened, objects, stateKey, "alice")
	again, err := p2.Prepare(ctx, request(len(plain)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Object != r.Object || !bytes.Equal(again.Descriptor.Key, r.Descriptor.Key) || !bytes.Equal(ciphertext(t, p2), before) {
		t.Fatal("retry re-encrypted")
	}
	changed := request(len(plain))
	changed.SourceRevision = "revision2"
	if _, err = p2.Prepare(ctx, changed, nil); !errors.Is(err, media.ErrPreparationConflict) {
		t.Fatal(err)
	}
	_, err = media.NewPreparation(ctx, reopened, objects, aesgcm.New(), bytes.Repeat([]byte{3}, 32), "alice", media.DefaultMaxCipherBytes)
	if !errors.Is(err, media.ErrSecretRecord) {
		t.Fatal(err)
	}
	other := service(t, reopened, objects, stateKey, "bob")
	if _, err = other.Lookup(ctx, "req1"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatal(err)
	}
}

type failStorage struct {
	ports.Storage
	after bool
	armed *bool
}

var errCrash = errors.New("simulated storage acknowledgement failure")

func (s failStorage) Update(ctx context.Context, fn func(ports.WriteTx) error) error {
	if !*s.armed {
		return s.Storage.Update(ctx, fn)
	}
	if s.after {
		if err := s.Storage.Update(ctx, fn); err != nil {
			return err
		}
	}
	return errCrash
}
func TestPreparationCommitFailureRecovery(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before-db", true: "lost-db-ack"}[after], func(t *testing.T) {
			st, objects, _, dir := setup(t)
			armed := false
			p := service(t, failStorage{st, after, &armed}, objects, stateKey, "alice")
			armed = true
			if _, err := p.Prepare(ctx, request(3), bytes.NewReader([]byte("abc"))); !errors.Is(err, errCrash) {
				t.Fatal(err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 1 {
				t.Fatalf("durable candidate lost: %v %d", err, len(entries))
			}
			next := service(t, st, objects, stateKey, "alice")
			record, err := next.Lookup(ctx, "req1")
			if after {
				if err != nil {
					t.Fatal(err)
				}
				if record.Object != entries[0].Name() {
					t.Fatal("wrong candidate")
				}
				if _, err = next.Prepare(ctx, request(3), nil); err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ports.ErrNotFound) {
				t.Fatal(err)
			}
		})
	}
}

func TestPreparationRejectsCorruptionWithoutReseal(t *testing.T) {
	st, objects, _, dir := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	r, err := p.Prepare(ctx, request(3), bytes.NewReader([]byte("abc")))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, r.Object)
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt([]byte{99}, 50); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if _, err = p.OpenCiphertext(ctx, "req1"); !errors.Is(err, media.ErrLocalData) {
		t.Fatal(err)
	}
	if _, err = p.Prepare(ctx, request(3), bytes.NewReader([]byte("abc"))); !errors.Is(err, media.ErrLocalData) {
		t.Fatal(err)
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err = p.Prepare(ctx, request(3), nil); !errors.Is(err, media.ErrLocalData) {
		t.Fatal(err)
	}
}

func TestPreparationBoundsAndCancellation(t *testing.T) {
	for _, body := range []string{"ab", "abcd"} {
		t.Run(body, func(t *testing.T) {
			st, objects, _, dir := setup(t)
			p := service(t, st, objects, stateKey, "alice")
			if _, err := p.Prepare(ctx, request(3), bytes.NewBufferString(body)); !errors.Is(err, media.ErrSourceSize) {
				t.Fatal(err)
			}
			entries, _ := os.ReadDir(dir)
			if len(entries) != 0 {
				t.Fatal("partial leaked")
			}
		})
	}
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	c, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Prepare(c, request(3), bytes.NewBufferString("abc")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	bad := request(0)
	bad.Size = ^uint64(0)
	if _, err := p.Prepare(ctx, bad, nil); !errors.Is(err, media.ErrPreparation) {
		t.Fatal(err)
	}
	p.Close()
	if _, err := p.Lookup(ctx, "req1"); !errors.Is(err, media.ErrSecretRecord) {
		t.Fatal(err)
	}
}

type failCommitObjects struct{ media.ObjectStore }
type failCommitDraft struct{ media.ObjectDraft }

func (s failCommitObjects) Create(c context.Context) (media.ObjectDraft, error) {
	d, err := s.ObjectStore.Create(c)
	if err != nil {
		return nil, err
	}
	return failCommitDraft{d}, nil
}
func (d failCommitDraft) Commit(context.Context) (string, error) { return "", errCrash }

func TestFailedObjectCommitCannotPublishMetadata(t *testing.T) {
	st, objects, _, dir := setup(t)
	p := service(t, st, failCommitObjects{objects}, stateKey, "alice")
	if _, err := p.Prepare(ctx, request(3), bytes.NewBufferString("abc")); !errors.Is(err, errCrash) {
		t.Fatal(err)
	}
	if _, err := p.Lookup(ctx, "req1"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("draft not aborted")
	}
}

type generatedSource struct {
	remaining int64
	maxRead   int
}

func (s *generatedSource) Read(b []byte) (int, error) {
	if len(b) > s.maxRead {
		s.maxRead = len(b)
	}
	if s.remaining == 0 {
		return 0, io.EOF
	}
	n := len(b)
	if int64(n) > s.remaining {
		n = int(s.remaining)
	}
	for i := range b[:n] {
		b[i] = byte(i)
	}
	s.remaining -= int64(n)
	return n, nil
}
func TestPreparationReadsBoundedChunks(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	const size = 4 << 20
	source := &generatedSource{remaining: size}
	if _, err := p.Prepare(ctx, request(size), source); err != nil {
		t.Fatal(err)
	}
	if source.remaining != 0 || source.maxRead > attach.ChunkSize {
		t.Fatalf("unbounded read: %d", source.maxRead)
	}
}

func TestRecordBindingRejectsCopyAndMissingKeyMarker(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	if _, err := p.Prepare(ctx, request(3), bytes.NewBufferString("abc")); err != nil {
		t.Fatal(err)
	}
	var recordKey, markerKey, record []byte
	if err := st.View(ctx, func(tx ports.ReadTx) error {
		return tx.ForEach(media.Namespace, func(k, v []byte) error {
			if bytes.HasSuffix(k, []byte("/req1")) {
				recordKey = bytes.Clone(k)
				record = bytes.Clone(v)
			}
			if bytes.HasSuffix(k, []byte("/key-check")) {
				markerKey = bytes.Clone(k)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	other := append(bytes.Clone(recordKey[:len(recordKey)-4]), []byte("req2")...)
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return tx.Put(media.Namespace, other, record) }); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Lookup(ctx, "req2"); !errors.Is(err, media.ErrSecretRecord) {
		t.Fatal(err)
	}
	if err := st.Update(ctx, func(tx ports.WriteTx) error { return tx.Delete(media.Namespace, markerKey) }); err != nil {
		t.Fatal(err)
	}
	if _, err := media.NewPreparation(ctx, st, objects, aesgcm.New(), stateKey, "alice", media.DefaultMaxCipherBytes); !errors.Is(err, media.ErrSecretRecord) {
		t.Fatal(err)
	}
}

type gatedSource struct {
	ready   chan<- struct{}
	proceed <-chan struct{}
	source  io.Reader
	started bool
}

func (s *gatedSource) Read(b []byte) (int, error) {
	if !s.started {
		s.started = true
		s.ready <- struct{}{}
		<-s.proceed
	}
	return s.source.Read(b)
}
func TestConcurrentPreparationsChooseOneDurableObject(t *testing.T) {
	st, objects, _, _ := setup(t)
	a := service(t, st, objects, stateKey, "alice")
	b := service(t, st, objects, stateKey, "alice")
	ready := make(chan struct{}, 2)
	proceed := make(chan struct{})
	type result struct {
		prepared media.Prepared
		err      error
	}
	results := make(chan result, 2)
	for _, p := range []*media.Preparation{a, b} {
		go func(p *media.Preparation) {
			r, err := p.Prepare(ctx, request(3), &gatedSource{ready: ready, proceed: proceed, source: bytes.NewBufferString("abc")})
			results <- result{r, err}
		}(p)
		// The next preparation's GC must encounter the first live draft.
		<-ready
	}
	close(proceed)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent prepare: %v %v", first.err, second.err)
	}
	if first.prepared.Object != second.prepared.Object || !bytes.Equal(first.prepared.Descriptor.Key, second.prepared.Descriptor.Key) {
		t.Fatal("two winners")
	}
	if !bytes.Equal(ciphertext(t, a), ciphertext(t, b)) {
		t.Fatal("inconsistent ciphertext")
	}
}

type errorSource struct{}

func (errorSource) Read([]byte) (int, error) { return 0, errors.New("private /secret/user/file.txt") }
func TestSourceErrorsDoNotExposePaths(t *testing.T) {
	st, objects, _, _ := setup(t)
	p := service(t, st, objects, stateKey, "alice")
	if _, err := p.Prepare(ctx, request(3), errorSource{}); !errors.Is(err, media.ErrSourceRead) || bytes.Contains([]byte(err.Error()), []byte("private")) {
		t.Fatal("source error leaked")
	}
}

type gatedCommitStore struct {
	media.LocalStore
	committed chan string
	release   <-chan struct{}
}
type gatedCommitDraft struct {
	media.ObjectDraft
	store gatedCommitStore
}

func (s gatedCommitStore) Create(ctx context.Context) (media.ObjectDraft, error) {
	d, err := s.LocalStore.Create(ctx)
	if err != nil {
		return nil, err
	}
	return &gatedCommitDraft{ObjectDraft: d, store: s}, nil
}
func (d *gatedCommitDraft) Commit(ctx context.Context) (string, error) {
	ref, err := d.ObjectDraft.Commit(ctx)
	if err == nil {
		d.store.committed <- ref
		<-d.store.release
	}
	return ref, err
}
func TestConcurrentPreparationGCPreservesCommittedCandidate(t *testing.T) {
	st, objects, _, _ := setup(t)
	committed := make(chan string, 1)
	release := make(chan struct{})
	a := service(t, st, gatedCommitStore{objects, committed, release}, stateKey, "alice")
	b := service(t, st, objects, stateKey, "alice")
	done := make(chan error, 1)
	go func() { _, err := a.Prepare(ctx, request(3), bytes.NewBufferString("abc")); done <- err }()
	ref := <-committed
	// No DB reference exists yet. The second preparation's GC must not remove
	// this durable candidate between filesystem publication and metadata commit.
	other := request(3)
	other.ID = "req2"
	_, err := b.Prepare(ctx, other, bytes.NewBufferString("xyz"))
	close(release)
	firstErr := <-done
	if err != nil || firstErr != nil {
		t.Fatal("concurrent preparation failed", err, firstErr)
	}
	r, err := a.Lookup(ctx, "req1")
	if err != nil || r.Object != ref {
		t.Fatal("candidate metadata lost", err)
	}
	if !bytes.Equal(ciphertext(t, a), ciphertext(t, b)) {
		t.Fatal("candidate unavailable after commit")
	}
	if err := b.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	reader, err := a.OpenCiphertext(ctx, "req1")
	if err != nil {
		t.Fatal("GC deleted referenced candidate", err)
	}
	reader.Close()
}

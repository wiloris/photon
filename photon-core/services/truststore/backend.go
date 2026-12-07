package truststore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
)

// Namespace — namespace состояния доверия в ports.Storage инстанса (ADR §4.7).
const Namespace = "photon.servertrust"

var (
	keyState  = []byte("state")
	keyMarker = []byte("created")
)

// StorageBackend — запись в namespace ports.Storage. Namespace создаёт миграция инстанса.
type StorageBackend struct{ St ports.Storage }

func (b StorageBackend) Load() ([]byte, bool, error) {
	var state []byte
	var marker bool
	err := b.St.View(context.Background(), func(tx ports.ReadTx) error {
		v, err := tx.Get(Namespace, keyState)
		switch {
		case err == nil:
			state = append([]byte(nil), v...)
		case !errors.Is(err, ports.ErrNotFound):
			return err
		}
		_, err = tx.Get(Namespace, keyMarker)
		switch {
		case err == nil:
			marker = true
		case !errors.Is(err, ports.ErrNotFound):
			return err
		}
		return nil
	})
	return state, marker, err
}

func (b StorageBackend) Save(state []byte) error {
	return b.St.Update(context.Background(), func(tx ports.WriteTx) error { return tx.Put(Namespace, keyState, state) })
}

// storeMarker — содержимое маркера инициализированного хранилища (ADR-141). Читается только наличие маркера,
// поэтому маркер, записанный до перехода (engram-server-trust-store/1), действует как есть.
var storeMarker = []byte("photon-server-trust-store/1\n")

func (b StorageBackend) SaveMarker() error {
	return b.St.Update(context.Background(), func(tx ports.WriteTx) error {
		return tx.Put(Namespace, keyMarker, storeMarker)
	})
}

func (b StorageBackend) Quarantine(state []byte) error {
	k := []byte("corrupt-" + strconv.FormatInt(time.Now().UnixMilli(), 10))
	return b.St.Update(context.Background(), func(tx ports.WriteTx) error { return tx.Put(Namespace, k, state) })
}

// FileBackend — файл Path (desktop без хранилища, ADR §4.7); маркер — Path+".created", повреждённая
// запись — Path+".corrupt-<мс>". Каталог должен существовать.
type FileBackend struct{ Path string }

func (b FileBackend) Load() ([]byte, bool, error) {
	_ = os.Remove(b.Path + ".tmp") // недописанная запись прошлого сбоя не читается
	state, err := os.ReadFile(b.Path)
	if errors.Is(err, os.ErrNotExist) {
		state, err = nil, nil
	}
	if err != nil {
		return nil, false, err
	}
	_, merr := os.Stat(b.Path + ".created")
	if merr != nil && !errors.Is(merr, os.ErrNotExist) {
		return nil, false, merr
	}
	return state, merr == nil, nil
}

func (b FileBackend) Save(state []byte) error { return atomicWrite(b.Path, state) }

func (b FileBackend) SaveMarker() error {
	if _, err := os.Stat(b.Path + ".created"); err == nil {
		return nil
	}
	return atomicWrite(b.Path+".created", storeMarker)
}

func (b FileBackend) Quarantine(state []byte) error {
	return atomicWrite(b.Path+".corrupt-"+strconv.FormatInt(time.Now().UnixMilli(), 10), state)
}

// atomicWrite: временный файл → fsync → rename → fsync каталога.
func atomicWrite(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename: %w", err)
	}
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}

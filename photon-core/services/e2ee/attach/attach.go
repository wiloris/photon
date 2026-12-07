// Package attach — контракт вложений E2EE PEACE (ADR-149 §6): шифрование файла на клиенте до выгрузки, ключ — только
// внутри сообщения E2EE, проверка целостности при скачивании. Только формат и потоковое шифрование поверх
// ports.Crypto: выгрузку, хранение и показ делает Media Adapter (не реализован, см. docs/e2ee-attachments.md).
//
// Формат шифротекста — последовательность кусков, каждый со своей длиной (4 байта, big-endian) и AEAD порта:
//
//	кусок i = ports.Crypto.Encrypt(ключ, открытый кусок, привязка(i))
//
// Привязка — версия формата и номер куска; ключ у каждого вложения свой, число кусков — в описании, которое
// приходит внутри E2EE. Поэтому перестановка кусков и кусок из другого вложения обнаруживаются на самом куске
// (до вывода его открытого текста), обрезка — по числу кусков, дописанный хвост — по хешу шифротекста, подмена
// любого байта — AEAD. Последний открытый кусок дополняется нулями до полного размера:
// сервер видит только число кусков, а не точный размер файла. Хеш SHA-256 всего шифротекста — в описании: им
// клиент проверяет выгруженное и скачанное ещё до расшифровки (и им же сервер может адресовать объект).
//
// Описание (Descriptor) — ключ, размеры, хеш — передаётся только внутри сообщения E2EE. Имя,
// тип и превью файла — тоже там же (превью — отдельным зашифрованным вложением); серверу не уходит ничего, кроме
// шифротекста.
package attach

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/wiloris/photon/photon-core/ports"
)

const (
	// ChunkSize — размер открытого куска по умолчанию.
	ChunkSize = 64 << 10
	// MaxChunkSize — предел размера куска (защита разбора от огромной длины).
	MaxChunkSize = 1 << 20
	// MaxChunks — предел числа кусков (≈ 64 ГиБ при размере по умолчанию).
	MaxChunks = 1 << 20

	bindVers = "photon-attach-v1\x00"
)

var (
	// ErrIntegrity — шифротекст не соответствует описанию: подменён, обрезан, переставлен, дописан или чужой.
	ErrIntegrity = errors.New("attach: attachment integrity check failed")
	// ErrDescriptor — описание вложения негодно.
	ErrDescriptor = errors.New("attach: malformed descriptor")
)

// Descriptor — всё, что нужно получателю для скачивания и расшифровки. Только внутри сообщения E2EE.
type Descriptor struct {
	Key        []byte `json:"k"`  // ключ вложения (ports.SymmetricKey)
	Size       uint64 `json:"n"`  // размер открытого файла
	ChunkSize  uint32 `json:"cs"` // размер открытого куска
	Chunks     uint32 `json:"c"`  // число кусков
	CipherHash []byte `json:"h"`  // SHA-256 всего шифротекста
	CipherSize uint64 `json:"cn"` // размер всего шифротекста
}

// String не раскрывает ключ.
func (d Descriptor) String() string {
	return fmt.Sprintf("attach.Descriptor{Size:%d Chunks:%d}", d.Size, d.Chunks)
}
func (d Descriptor) GoString() string { return d.String() }

// Validate — описание согласовано само с собой.
func (d Descriptor) Validate() error {
	switch {
	case len(d.Key) == 0, len(d.CipherHash) != sha256.Size,
		d.ChunkSize == 0, d.ChunkSize > MaxChunkSize, d.Chunks == 0, d.Chunks > MaxChunks,
		d.CipherSize == 0, d.CipherSize >= math.MaxInt64,
		d.Size > uint64(d.Chunks)*uint64(d.ChunkSize),
		d.Chunks > 1 && d.Size <= uint64(d.Chunks-1)*uint64(d.ChunkSize):
		return ErrDescriptor
	}
	return nil
}

func binding(i uint32) []byte {
	return binary.BigEndian.AppendUint32(append(make([]byte, 0, len(bindVers)+4), bindVers...), i)
}

// Seal шифрует r в w кусками по chunkSize (0 — ChunkSize) новым ключом вложения. Описание — для сообщения E2EE.
func Seal(ctx context.Context, c ports.Crypto, r io.Reader, w io.Writer, chunkSize int) (Descriptor, error) {
	if chunkSize <= 0 {
		chunkSize = ChunkSize
	}
	if chunkSize > MaxChunkSize {
		return Descriptor{}, ErrDescriptor
	}
	key, err := c.GenerateKey(ctx)
	if err != nil {
		return Descriptor{}, err
	}
	d := Descriptor{Key: key, ChunkSize: uint32(chunkSize)}
	h := sha256.New()
	out := io.MultiWriter(w, h)
	cur := make([]byte, chunkSize)
	n, err := io.ReadFull(r, cur)
	for {
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			return Descriptor{}, err
		}
		d.Size += uint64(n)
		// Последний ли кусок: попытка прочесть следующий.
		next := make([]byte, chunkSize)
		var m int
		var nerr error
		last := err != nil // EOF / ErrUnexpectedEOF — данных больше нет
		if !last {
			m, nerr = io.ReadFull(r, next)
			last = m == 0 && (errors.Is(nerr, io.EOF) || errors.Is(nerr, io.ErrUnexpectedEOF))
		}
		plain := cur
		if last {
			clear(plain[n:]) // дополнение нулями до полного куска
		}
		if d.Chunks >= MaxChunks {
			return Descriptor{}, ErrDescriptor
		}
		ct, eerr := c.Encrypt(ctx, key, plain, binding(d.Chunks))
		if eerr != nil {
			return Descriptor{}, eerr
		}
		var lenb [4]byte
		binary.BigEndian.PutUint32(lenb[:], uint32(len(ct)))
		if _, werr := out.Write(lenb[:]); werr != nil {
			return Descriptor{}, werr
		}
		if _, werr := out.Write(ct); werr != nil {
			return Descriptor{}, werr
		}
		d.CipherSize += uint64(4 + len(ct))
		d.Chunks++
		if last {
			break
		}
		cur, n, err = next, m, nerr
	}
	d.CipherHash = h.Sum(nil)
	return d, nil
}

// Open проверяет и расшифровывает r в w по описанию d. Открытый текст пишется по мере проверки кусков, но
// верен только при Open == nil: вызывающий пишет во временный файл и принимает его лишь после успеха (иначе —
// удаляет). Хеш всего шифротекста сверяется в конце; подмена любого куска обнаруживается раньше — на нём.
func Open(ctx context.Context, c ports.Crypto, d Descriptor, r io.Reader, w io.Writer) error {
	if err := d.Validate(); err != nil {
		return err
	}
	h := sha256.New()
	in := io.TeeReader(io.LimitReader(r, int64(d.CipherSize)+1), h)
	var total uint64
	var left = d.Size
	for i := uint32(0); i < d.Chunks; i++ {
		var lenb [4]byte
		if _, err := io.ReadFull(in, lenb[:]); err != nil {
			return ErrIntegrity
		}
		n := binary.BigEndian.Uint32(lenb[:])
		if n == 0 || n > d.ChunkSize+MaxChunkSize {
			return ErrIntegrity
		}
		ct := make([]byte, n)
		if _, err := io.ReadFull(in, ct); err != nil {
			return ErrIntegrity
		}
		total += uint64(4 + n)
		plain, err := c.Decrypt(ctx, d.Key, ct, binding(i))
		if err != nil || len(plain) != int(d.ChunkSize) {
			return ErrIntegrity
		}
		take := uint64(len(plain))
		if take > left {
			take = left
			if !bytes.Equal(plain[take:], make([]byte, len(plain)-int(take))) {
				return ErrIntegrity // дополнение не нулевое
			}
		}
		if _, err := w.Write(plain[:take]); err != nil {
			return err
		}
		left -= take
	}
	// Ничего после последнего куска (прочитанный хвост входит в хеш); хеш и размер — как в описании.
	var extra [1]byte
	_, _ = in.Read(extra[:])
	if total != d.CipherSize || left != 0 || !bytes.Equal(h.Sum(nil), d.CipherHash) {
		return ErrIntegrity
	}
	return nil
}

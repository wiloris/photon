// Package servertrust — эталонная проверка доверия к серверу ENGRAM: цепочка сертификатов точки и
// подписанный статус доверия (только отзыв, порог 2 из 3).
//
// Спецификация — docs/server-trust.md; архитектура — ADR «Доверие к серверу» (принят 2026-10-12,
// редакция 9). Пакет чистый: без сети, хранилища, часов и портов. Время и состояние передаёт
// вызывающий, результат — новое состояние; входное состояние не изменяется.
package servertrust

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"sort"
	"time"
)

// State — состояние клиента (спецификация §2). Нулевое значение — начальное состояние.
// MinLeafNotBefore и TFloor: нулевое время означает «отсутствует».
type State struct {
	Version          uint64
	Payload          []byte
	Revoked          map[string]bool
	Distrusted       map[string]bool
	MinLeafNotBefore time.Time
	TFloor           time.Time
}

// Clone возвращает независимую копию.
func (s State) Clone() State {
	c := State{
		Version:          s.Version,
		Payload:          bytes.Clone(s.Payload),
		Revoked:          make(map[string]bool, len(s.Revoked)),
		Distrusted:       make(map[string]bool, len(s.Distrusted)),
		MinLeafNotBefore: s.MinLeafNotBefore,
		TFloor:           s.TFloor,
	}
	for k := range s.Revoked {
		c.Revoked[k] = true
	}
	for k := range s.Distrusted {
		c.Distrusted[k] = true
	}
	return c
}

// Equal сравнивает состояния по смыслу (nil и пустое множество равны).
func (s State) Equal(o State) bool {
	return s.Version == o.Version && bytes.Equal(s.Payload, o.Payload) &&
		sameSet(s.Revoked, o.Revoked) && sameSet(s.Distrusted, o.Distrusted) &&
		s.MinLeafNotBefore.Equal(o.MinLeafNotBefore) && s.TFloor.Equal(o.TFloor)
}

// Sorted возвращает элементы множества по возрастанию.
func Sorted(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

// clockT — T = max(C, t_floor), спецификация §3.
func (s State) clockT(c time.Time) time.Time {
	if s.TFloor.After(c) {
		return s.TFloor
	}
	return c
}

// KeyID — base64url без дополнения от SHA-256 SubjectPublicKeyInfo (спецификация §1).
func KeyID(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// validAt — notBefore ≤ t ≤ notAfter.
func validAt(cert *x509.Certificate, t time.Time) bool {
	return !t.Before(cert.NotBefore) && !t.After(cert.NotAfter)
}

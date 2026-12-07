// Package hashtags — правило распознавания и нормализации хештегов Photon (PHOTON_HASHTAGS_ARCHITECTURE.md §2,
// ADR-151). Чистые функции без ввода-вывода, часов и состояния: одно и то же правило исполняют клиент (приватный
// индекс E2EE) и Photon Server (индекс открытого контента), поэтому тег, выделенный на одной стороне, совпадает с
// выделенным на другой.
//
// Любое изменение поведения этого пакета — новая RuleVersion: производные индексы хранят версию и перестраиваются
// при её смене, иначе старые ключи перестали бы совпадать с новыми.
package hashtags

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// RuleVersion — версия правила §2. Хранится производными индексами.
const RuleVersion = 1

const (
	// MaxTagRunes — предел ключа в рунах. Тело длиннее — не тег целиком (обрезка дала бы ложный тег).
	MaxTagRunes = 64
	// MaxTagBytes — следствие MaxTagRunes (руна UTF-8 ≤ 4 байт), не отдельная проверка: предел для размеров ключей
	// хранилищ.
	MaxTagBytes = 4 * MaxTagRunes
	// MaxTagsPerText — различных тегов на текст; остальные отбрасываются детерминированно (Result.Truncated).
	MaxTagsPerText = 30
)

const (
	zwnj = '‌'
	zwj  = '‍'
)

// Tag — различный тег текста: ключ и написание первого вхождения.
type Tag struct {
	Key     string `json:"tag"`
	Display string `json:"display"`
}

// Occurrence — вхождение тега, включая маркер. Смещения — полуинтервалы в байтах UTF-8 и в кодовых единицах UTF-16
// (индексы String JVM/Kotlin).
type Occurrence struct {
	Key        string `json:"tag"`
	Display    string `json:"display"`
	ByteStart  int    `json:"byte_start"`
	ByteEnd    int    `json:"byte_end"`
	UTF16Start int    `json:"utf16_start"`
	UTF16End   int    `json:"utf16_end"`
}

// Result — теги текста в порядке первого появления.
type Result struct {
	Tags        []Tag        `json:"tags"`
	Occurrences []Occurrence `json:"occurrences"`
	Truncated   bool         `json:"truncated"`
}

// Keys — ключи различных тегов в порядке первого появления.
func (r Result) Keys() []string {
	out := make([]string, len(r.Tags))
	for i, t := range r.Tags {
		out[i] = t.Key
	}
	return out
}

func isMarker(r rune) bool { return r == '#' || r == '＃' }

// isBody — символ тела тега: буква, метка, десятичная цифра, соединитель.
func isBody(r rune) bool {
	return unicode.IsLetter(r) || unicode.Is(unicode.M, r) || unicode.Is(unicode.Nd, r) || unicode.Is(unicode.Pc, r)
}

// blocksBefore — символ слева, при котором маркер не начинает тег: «C#», «abc#x», «&#123;», «##x», «/#frag», «@#».
func blocksBefore(r rune) bool {
	return isBody(r) || isMarker(r) || r == '&' || r == '/' || r == '@' || r == '\\'
}

// blocksAfter — символ сразу за телом, при котором тега нет: «#a#b», «#a@b».
func blocksAfter(r rune) bool { return isMarker(r) || r == '@' }

// ignorable — невидимые символы, которые давали бы разные ключи одинаковых на вид тегов.
func ignorable(r rune) bool {
	return r == zwnj || r == zwj || (r >= 0xFE00 && r <= 0xFE0F) || (r >= 0xE0100 && r <= 0xE01EF)
}

// cherokeeUpper — строчные чероки → прописные, как в CaseFolding.txt (AB70..ABBF → 13A0..13EF, 13F8..13FD →
// 13F0..13F5). Свёртка x/text v0.17 для чероки не идемпотентна (Ꭰ → ꭰ → Ꭰ): без этого ключ не был бы
// неподвижной точкой Normalize, и запрос не находил бы проиндексированный тег. Явное отображение не зависит от
// версии x/text у клиента (v0.38) и сервера (v0.17).
func cherokeeUpper(r rune) rune {
	switch {
	case r >= 0xAB70 && r <= 0xABBF:
		return r - 0xAB70 + 0x13A0
	case r >= 0x13F8 && r <= 0x13FD:
		return r - 0x13F8 + 0x13F0
	}
	return r
}

func utf16Len(r rune) int {
	if r >= 0x10000 && r <= utf8.MaxRune {
		return 2
	}
	return 1
}

// Extract — теги текста по правилу §2.1–2.3. Некорректный UTF-8 допустим: такой байт — граница, не символ тега.
func Extract(text string) Result {
	res := Result{Tags: []Tag{}, Occurrences: []Occurrence{}}
	seen := map[string]string{} // ключ → написание первого вхождения
	prev := rune(-1)            // символ слева; -1 — начало текста
	u16 := 0
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		if !isMarker(r) || (prev >= 0 && blocksBefore(prev)) {
			prev, i, u16 = r, i+size, u16+utf16Len(r)
			continue
		}
		start, start16 := i, u16
		j, j16 := i+size, u16+utf16Len(r)
		bodyStart := j
		last := rune(-1) // последний символ тела
		for j < len(text) {
			c, n := utf8.DecodeRuneInString(text[j:])
			if c == utf8.RuneError && n == 1 {
				break
			}
			if isBody(c) {
				last, j, j16 = c, j+n, j16+utf16Len(c)
				continue
			}
			if (c == zwnj || c == zwj) && last >= 0 {
				if nx, _ := utf8.DecodeRuneInString(text[j+n:]); j+n < len(text) && isBody(nx) {
					j, j16 = j+n, j16+1 // ZWJ/ZWNJ — только между символами тела
					continue
				}
			}
			break
		}
		body := text[bodyStart:j]
		if after, _ := utf8.DecodeRuneInString(text[j:]); body != "" && !(j < len(text) && blocksAfter(after)) {
			if key, ok := normalizeBody(body, true); ok {
				display := norm.NFC.String(body)
				first, dup := seen[key]
				if !dup && len(res.Tags) == MaxTagsPerText {
					res.Truncated = true
				} else {
					if !dup {
						seen[key], first = display, display
						res.Tags = append(res.Tags, Tag{Key: key, Display: display})
					}
					res.Occurrences = append(res.Occurrences, Occurrence{Key: key, Display: first, ByteStart: start, ByteEnd: j,
						UTF16Start: start16, UTF16End: j16})
				}
			}
		}
		// Продолжение — за телом: внутри отвергнутого тела новый тег не начинается.
		if j == bodyStart {
			prev, i, u16 = r, j, j16
			continue
		}
		lr, _ := utf8.DecodeLastRuneInString(text[:j])
		prev, i, u16 = lr, j, j16
	}
	return res
}

// normalizeBody — ключ §2.2: NFKC → полная свёртка → NFKC, без невидимых символов, ё → е, прописные чероки. Ключ
// всегда в NFKC и неподвижная точка Normalize (исчерпывающий тест). Ведущая метка отвергается: она слилась бы с
// маркером. needLetter=false — префикс набираемого тега (§2.4).
func normalizeBody(body string, needLetter bool) (string, bool) {
	if body == "" || !utf8.ValidString(body) {
		return "", false
	}
	s := norm.NFKC.String(body)
	s = cases.Fold().String(s)
	s = norm.NFKC.String(s)
	var b strings.Builder
	b.Grow(len(s))
	letter := false
	runes := 0
	for _, r := range s {
		if ignorable(r) {
			continue
		}
		if r == 'ё' {
			r = 'е'
		}
		r = cherokeeUpper(r)
		if !isBody(r) || (runes == 0 && unicode.Is(unicode.M, r)) {
			return "", false
		}
		letter = letter || unicode.IsLetter(r)
		runes++
		b.WriteRune(r)
	}
	key := b.String()
	if runes == 0 || runes > MaxTagRunes || (needLetter && !letter) {
		return "", false
	}
	return key, true
}

func stripMarker(q string) string {
	q = strings.TrimSpace(q)
	if r, n := utf8.DecodeRuneInString(q); isMarker(r) {
		q = q[n:]
	}
	return q
}

// Normalize — ключ запроса точного совпадения: тело тега с необязательным маркером. ok=false — запрос не тег.
func Normalize(q string) (string, bool) {
	q = stripMarker(q)
	if !bodyOnly(q) {
		return "", false
	}
	return normalizeBody(q, true)
}

// NormalizePrefix — ключ набираемого префикса: как Normalize, но буква не обязательна.
func NormalizePrefix(q string) (string, bool) {
	q = stripMarker(q)
	if !bodyOnly(q) {
		return "", false
	}
	return normalizeBody(q, false)
}

// bodyOnly — строка целиком из символов тела (ZWJ/ZWNJ — внутри): запрос «#a b» не урезается до «a».
func bodyOnly(q string) bool {
	if q == "" {
		return false
	}
	for _, r := range q {
		if !isBody(r) && r != zwnj && r != zwj && !ignorable(r) {
			return false
		}
	}
	return true
}

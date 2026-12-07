package hashtags

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

func keys(text string) []string { return Extract(text).Keys() }

func TestScriptsAndCase(t *testing.T) {
	cases := []struct {
		text string
		want []string
	}{
		{"Hello #World", []string{"world"}},
		{"#Привет мир", []string{"привет"}},
		{"#ЁЛКА и #елка", []string{"елка"}},             // ё → е: один тег
		{"#Straße #STRASSE", []string{"strasse"}},       // полное свёртывание ß → ss
		{"#ΣΟΦΙΑ #σοφιας", []string{"σοφια", "σοφιασ"}}, // Σ и конечная ς → σ
		{"#مرحبا", []string{"مرحبا"}},
		{"#שלום", []string{"שלום"}},
		{"#नमस्ते", []string{"नमस्ते"}},   // метки деванагари внутри тела
		{"#สวัสดี", []string{"สวัสดี"}},   // тайские метки
		{"#東京 #서울", []string{"東京", "서울"}}, // CJK и хангыль
		{"#ｔａｇ", []string{"tag"}},         // полноширинные → ASCII (NFKC)
		{"＃tag", []string{"tag"}},         // полноширинный маркер
		{"#ﬁle", []string{"file"}},        // лигатура
		{"#snake_case", []string{"snake_case"}},
		{"#tag2024", []string{"tag2024"}},
		{"#2024", nil},
		{"#123 #_", nil},
		{"#café #cafe", []string{"café", "cafe"}}, // диакритика сохраняется
	}
	for _, c := range cases {
		got := keys(c.text)
		if len(got) == 0 && len(c.want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("Extract(%q) = %q, want %q", c.text, got, c.want)
		}
	}
}

func TestComposedAndDecomposedAreOneTag(t *testing.T) {
	composed := "#й"    // U+0439
	decomposed := "#й" // и + combining breve
	r := Extract(composed + " " + decomposed)
	if len(r.Tags) != 1 || len(r.Occurrences) != 2 {
		t.Fatalf("got %+v", r)
	}
	if r.Tags[0].Key != "й" || r.Tags[0].Display != "й" {
		t.Fatalf("key/display: %+v", r.Tags[0])
	}
}

func TestPersianZWNJ(t *testing.T) {
	with := "#می‌خواهم"
	without := "#میخواهم"
	r := Extract(with + " " + without)
	if len(r.Tags) != 1 {
		t.Fatalf("ZWNJ must not split keys: %+v", r.Tags)
	}
	if r.Tags[0].Display != "می‌خواهم" {
		t.Fatalf("display must keep ZWNJ: %q", r.Tags[0].Display)
	}
	if strings.ContainsRune(r.Tags[0].Key, '‌') {
		t.Fatal("key must not contain ZWNJ")
	}
	// ZWNJ на краю — не часть тела
	if got := keys("#abc‌ x"); !reflect.DeepEqual(got, []string{"abc"}) {
		t.Fatalf("trailing ZWNJ: %q", got)
	}
	if got := keys("#‌abc"); got != nil && len(got) != 0 {
		t.Fatalf("leading ZWNJ: %q", got)
	}
}

func TestBoundaries(t *testing.T) {
	cases := map[string][]string{
		"C# and F#":              nil,
		"abc#tag":                nil,
		"&#123; &#x41;":          nil,
		"##tag":                  nil,
		"http://h.example/#frag": nil,
		"mail@#x":                nil,
		`path\#x`:                nil,
		"#a#b":                   nil,
		"#a@b":                   nil,
		"(#tag)":                 {"tag"},
		"«#тег»":                 {"тег"},
		"#tag, #two. #three!":    {"tag", "two", "three"},
		"#tag😀":                  {"tag"}, // эмодзи завершает тело
		"#ta‮g":                  {"ta"},  // управляющий Bidi завершает тело
		"# tag":                  nil,
		"#":                      nil,
		"#tag-name":              {"tag"},
		"#́abc":                  nil, // тело не начинается с метки
		"start\n#line":           {"line"},
		"#tag\x80rest":           {"tag"}, // некорректный UTF-8 — граница
		"x \xff#tag":             {"tag"},
	}
	for text, want := range cases {
		got := keys(text)
		if len(got) == 0 && len(want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("Extract(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestDuplicatesKeepFirstDisplay(t *testing.T) {
	r := Extract("#Go #GO #go")
	if len(r.Tags) != 1 || r.Tags[0].Display != "Go" || len(r.Occurrences) != 3 {
		t.Fatalf("%+v", r)
	}
	for _, o := range r.Occurrences {
		if o.Display != "Go" || o.Key != "go" {
			t.Fatalf("occurrence %+v", o)
		}
	}
}

func TestLengthLimit(t *testing.T) {
	ok := strings.Repeat("a", MaxTagRunes)
	if got := keys("#" + ok); len(got) != 1 {
		t.Fatalf("64 runes must be a tag")
	}
	if got := keys("#" + ok + "a"); len(got) != 0 {
		t.Fatalf("65 runes must not be truncated into a tag: %q", got)
	}
	// Предел байтов: 64 руны по 4 байта = 256 — на границе.
	if got := keys("#" + strings.Repeat("𝒶", MaxTagRunes)); len(got) != 1 {
		t.Fatalf("64 four-byte runes = 256 bytes must pass: %q", got)
	}
	// NFKC может удлинить тело: проверка после нормализации.
	if got := keys("#" + strings.Repeat("ﬃ", 22)); len(got) != 0 { // 22 → 66 рун после NFKC
		t.Fatalf("over limit after NFKC: %q", got)
	}
}

func TestCountLimit(t *testing.T) {
	var b strings.Builder
	for i := 0; i < MaxTagsPerText+5; i++ {
		fmt.Fprintf(&b, "#t%c ", 'a'+rune(i%26))
		fmt.Fprintf(&b, "#x%d ", i)
	}
	r := Extract(b.String())
	if len(r.Tags) != MaxTagsPerText || !r.Truncated {
		t.Fatalf("tags=%d truncated=%v", len(r.Tags), r.Truncated)
	}
	// Повтор уже принятого тега после предела — вхождение, не усечение.
	r2 := Extract(strings.Repeat("#same ", 100))
	if len(r2.Tags) != 1 || r2.Truncated || len(r2.Occurrences) != 100 {
		t.Fatalf("%d %v %d", len(r2.Tags), r2.Truncated, len(r2.Occurrences))
	}
}

func TestOffsets(t *testing.T) {
	text := "😀 #Тег и #𝒶b"
	r := Extract(text)
	if len(r.Occurrences) != 2 {
		t.Fatalf("%+v", r)
	}
	u := utf16.Encode([]rune(text))
	for _, o := range r.Occurrences {
		if text[o.ByteStart] != '#' {
			t.Fatalf("byte_start does not point to marker: %+v", o)
		}
		got := string(utf16.Decode(u[o.UTF16Start:o.UTF16End]))
		if got != text[o.ByteStart:o.ByteEnd] {
			t.Fatalf("utf16 slice %q != byte slice %q", got, text[o.ByteStart:o.ByteEnd])
		}
	}
	if r.Occurrences[0].UTF16Start != 3 { // 😀 — суррогатная пара + пробел
		t.Fatalf("utf16 start = %d", r.Occurrences[0].UTF16Start)
	}
}

func TestNormalizeQuery(t *testing.T) {
	for q, want := range map[string]string{"#Ёлка": "елка", "ЁЛКА": "елка", " #Go ": "go", "＃ｔａｇ": "tag"} {
		if got, ok := Normalize(q); !ok || got != want {
			t.Errorf("Normalize(%q) = %q,%v want %q", q, got, ok, want)
		}
	}
	for _, q := range []string{"", "#", "#a b", "#a#b", "123", "a.b", "#́a"} {
		if got, ok := Normalize(q); ok {
			t.Errorf("Normalize(%q) = %q, want rejection", q, got)
		}
	}
	if got, ok := NormalizePrefix("#2"); !ok || got != "2" {
		t.Errorf("prefix of digits must be allowed: %q %v", got, ok)
	}
	if got, ok := NormalizePrefix("Ёл"); !ok || got != "ел" {
		t.Errorf("prefix: %q %v", got, ok)
	}
}

// Ключ, выданный Extract, — неподвижная точка Normalize: индекс и запрос сходятся.
func TestKeyIsFixedPoint(t *testing.T) {
	for _, text := range []string{"#Straße", "#ΣΟΦΙΑΣ", "#ｔａｇ", "#й", "#می‌خواهم", "#ЁЖИК", "#ǅemal"} {
		for _, tg := range Extract(text).Tags {
			if k, ok := Normalize(tg.Key); !ok || k != tg.Key {
				t.Errorf("Normalize(key %q) = %q,%v", tg.Key, k, ok)
			}
			if k, ok := Normalize(tg.Display); !ok || k != tg.Key {
				t.Errorf("Normalize(display %q) = %q,%v; key %q", tg.Display, k, ok, tg.Key)
			}
		}
	}
}

func FuzzExtract(f *testing.F) {
	for _, s := range []string{"#tag", "C#", "#a#b", "#й", "#می‌خواهم", "#2024", "&#1;", "#ﬃ", "\xff#x", "😀#😀 #😀x"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		r := Extract(text)
		r2 := Extract(text)
		if !reflect.DeepEqual(r, r2) {
			t.Fatal("non-deterministic")
		}
		if len(r.Tags) > MaxTagsPerText {
			t.Fatal("too many tags")
		}
		seen := map[string]bool{}
		for _, tg := range r.Tags {
			if seen[tg.Key] {
				t.Fatalf("duplicate key %q", tg.Key)
			}
			seen[tg.Key] = true
			if k, ok := Normalize(tg.Key); !ok || k != tg.Key {
				t.Fatalf("key %q is not a fixed point: %q %v", tg.Key, k, ok)
			}
			if !norm.NFKC.IsNormalString(tg.Key) {
				t.Fatalf("key %q is not NFKC", tg.Key)
			}
			if !utf8.ValidString(tg.Key) || utf8.RuneCountInString(tg.Key) > MaxTagRunes || len(tg.Key) > MaxTagBytes {
				t.Fatalf("key bounds: %q", tg.Key)
			}
		}
		lastEnd := 0
		for _, o := range r.Occurrences {
			if !seen[o.Key] || o.ByteStart < lastEnd || o.ByteEnd <= o.ByteStart || o.ByteEnd > len(text) {
				t.Fatalf("bad occurrence %+v", o)
			}
			if c, _ := utf8.DecodeRuneInString(text[o.ByteStart:]); !isMarker(c) {
				t.Fatalf("occurrence does not start at marker: %+v", o)
			}
			if o.UTF16End <= o.UTF16Start {
				t.Fatalf("utf16 offsets %+v", o)
			}
			lastEnd = o.ByteEnd
		}
	})
}

// Внутренний NFKC до свёртки обязателен: без него «ϒ» (U+03D2) давал бы прописную «Υ».
func TestInnerNFKCBeforeFold(t *testing.T) {
	if got := keys("#ϒ #υ"); !reflect.DeepEqual(got, []string{"υ"}) {
		t.Fatalf("%q", got)
	}
}

// Отображаемое написание — NFC, даже когда первое вхождение разложено.
func TestDisplayIsNFC(t *testing.T) {
	r := Extract("#й #й")
	if len(r.Tags) != 1 || r.Tags[0].Display != "й" {
		t.Fatalf("%+v", r.Tags)
	}
}

// Запрос принимается, только если Extract признал бы его тегом целиком: «①» — не символ тела, хотя NFKC даёт «1».
func TestNormalizeRejectsWhatExtractSplits(t *testing.T) {
	if got := keys("#a①"); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("extract %q", got)
	}
	if k, ok := Normalize("a①"); ok {
		t.Fatalf("Normalize(a①) = %q", k)
	}
}

// Чероки: обе формы — один ключ, и ключ — неподвижная точка (свёртка x/text не идемпотентна).
func TestCherokee(t *testing.T) {
	r := Extract("#Ꭰ #ꭰ")
	if len(r.Tags) != 1 {
		t.Fatalf("%+v", r.Tags)
	}
	if k, ok := Normalize(r.Tags[0].Key); !ok || k != r.Tags[0].Key {
		t.Fatalf("not a fixed point: %q → %q", r.Tags[0].Key, k)
	}
}

// Исчерпывающе: для каждого символа тела (один и в паре с латинской буквой) ключ — неподвижная точка Normalize.
func TestExhaustiveFixedPoint(t *testing.T) {
	if testing.Short() {
		t.Skip("exhaustive")
	}
	bad := 0
	for r := rune(0); r <= utf8.MaxRune && bad < 10; r++ {
		if r >= 0xD800 && r <= 0xDFFF || !isBody(r) {
			continue
		}
		for _, s := range []string{"a" + string(r), string(r) + "a"} {
			k, ok := Normalize(s)
			if !ok {
				continue
			}
			if !norm.NFKC.IsNormalString(k) {
				t.Errorf("%U: key %q is not NFKC", r, k)
				bad++
			}
			if k2, ok2 := Normalize(k); !ok2 || k2 != k {
				t.Errorf("%U: %q → %q → %q,%v", r, s, k, k2, ok2)
				bad++
			}
		}
	}
}

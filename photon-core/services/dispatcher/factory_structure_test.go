package dispatcher

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Структурный тест обхода фабрики (servertrust-port-plan.md §3, тест 3; transport-trust.md §2.2): в
// services/ транспорты QUIC и TCP, autodial.Dialer и tls.Config создаются только в transport_factory.go.
// Новый конструктор в любом другом файле — способ открыть соединение мимо проверки ServerTrust; тест
// падает раньше, чем такой путь появится в сборке.
func TestTransportOnlyFromFactory(t *testing.T) {
	forbidden := []string{"quicadapter.New(", "quic.New(", "quicgo.Dial", "tcpadapter.New(", "tcp.New(", "tcpadapter.Server(", "autodial.New(", "tls.Config{", "InsecureSkipVerify: true", "InsecureSkipVerify = true"}
	const factory = "dispatcher/transport_factory.go"
	root := filepath.Join("..") // services/
	checked := 0
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		// testdata в сборку services/ не входит (как и _test.go): там — проверочные программы, например
		// insecurecheck, которая и доказывает, что выпускная сборка отвергает InsecureSkipVerify.
		if info.IsDir() && info.Name() == "testdata" {
			return filepath.SkipDir
		}
		if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		checked++
		rel, _ := filepath.Rel(root, path)
		if filepath.ToSlash(rel) == factory {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(raw), "\n") {
			code := line
			if j := strings.Index(code, "//"); j >= 0 {
				code = code[:j]
			}
			for _, f := range forbidden {
				if strings.Contains(code, f) {
					t.Errorf("%s:%d: %q вне фабрики транспорта — соединение мимо проверки ServerTrust", rel, i+1, f)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 20 {
		t.Fatalf("проверка ничего не измерила: просмотрено %d файлов", checked)
	}
	// Сама фабрика обязана существовать и содержать конструктор — иначе тест пуст.
	raw, err := os.ReadFile(filepath.Join(root, factory))
	if err != nil || !strings.Contains(string(raw), "quicadapter.New(") || !strings.Contains(string(raw), "tcpadapter.New(") || !strings.Contains(string(raw), "autodial.New(") {
		t.Fatalf("фабрика не найдена или не создаёт транспорт: %v", err)
	}
}

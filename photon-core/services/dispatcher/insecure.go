package dispatcher

import "testing"

// insecureAllowed — insecure_skip_verify принимается только в непроизводственной сборке (ADR-137 п. 1):
// тестовом бинарнике Go или сборке с тегом photon_insecure. В выпускаемой сборке флаг конфигурации — ошибка,
// и включить его конфигурацией нельзя: это не «режим разработки», а свойство самой сборки.
func insecureAllowed() bool { return insecureBuild || testing.Testing() }

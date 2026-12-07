package autodial

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
)

// SecurityFailure — необязательный интерфейс ошибки адаптера транспорта:
// адаптер сам относит её к подлинности сервера (TLS, сертификат, ALPN,
// проверка вызывающего). Не часть ports (ADR-020): autodial узнаёт его по
// утиной типизации, адаптеры не импортируют autodial, autodial — их
// библиотеки.
type SecurityFailure interface {
	SecurityFailure() bool
}

// DefaultFallback — классификация docs/transport-trust.md §2.1, закрытая
// по умолчанию: переход только при ошибке доступности.
//
//   - отказ безопасности (SecurityFailure, TLS alert, проверка сертификата,
//     x509, не-TLS ответ) — стоп, даже если ошибка заодно сетевая;
//   - отмена и дедлайн вызывающего — стоп;
//   - net.Error (отказ соединения, нет маршрута, таймаут, сброс) — переход;
//   - всё прочее — стоп: неизвестное — не повод пробовать другой путь.
//
// Порядок существенен: ошибка QUIC с TLS-кодом заодно сообщает
// net.ErrClosed, и проверка доступности первой пропустила бы отказ
// доверия на следующий маршрут.
func DefaultFallback(err error) bool {
	if err == nil || IsSecurityFailure(err) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ne net.Error
	return errors.As(err, &ne)
}

// IsSecurityFailure — ошибка относится к подлинности сервера.
func IsSecurityFailure(err error) bool {
	var sf SecurityFailure
	if errors.As(err, &sf) && sf.SecurityFailure() {
		return true
	}
	var (
		alert tls.AlertError
		cve   *tls.CertificateVerificationError
		rhe   tls.RecordHeaderError
		ua    x509.UnknownAuthorityError
		ci    x509.CertificateInvalidError
		he    x509.HostnameError
	)
	if errors.As(err, &alert) || errors.As(err, &cve) || errors.As(err, &rhe) ||
		errors.As(err, &ua) || errors.As(err, &ci) || errors.As(err, &he) {
		return true
	}
	// Удалённый alert crypto/tls отдаёт как *net.OpError{Op: "remote
	// error"} — net.Error, который без этой проверки прошёл бы как
	// недоступность.
	var oe *net.OpError
	return errors.As(err, &oe) && oe.Op == "remote error"
}

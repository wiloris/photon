// Package ports — см. storage.go для общих правил пакета.
package ports

import (
	"context"
	"time"
)

// ExternalIdentity — claims, извлечённые из проверенного ID-токена
// внешнего Identity Provider. Дополнительные данные профиля опциональны.
type ExternalIdentity struct {
	// Provider — стабильный идентификатор Identity Provider (выбирается
	// реализацией адаптера, например "google", "apple" или иной — не
	// отображаемое имя, а идентификатор, по которому AccountService
	// ищет запись). Не зашит как enum/константа в порт — это деталь
	// адаптера. Обязателен: Subject уникален только внутри одного
	// IdP, не глобально.
	Provider string

	// Subject — стабильный идентификатор пользователя у Provider
	// (OIDC "sub"). Account ищется по паре (Provider, Subject), не
	// по одному Subject и не по Email — email может отсутствовать
	// или измениться, а один и тот же Subject в принципе может
	// существовать одновременно у разных IdP без конфликта: сегодня
	// единственный Provider — Google, но как только появится второй
	// (Apple, корпоративный OIDC), Subject без Provider перестаёт
	// быть надёжным ключом (см. docs/account-device-flow.md,
	// сценарий 1).
	Subject string

	// Email — может быть пустым, если IdP его не предоставляет.
	// Не используется как ключ поиска Account.
	Email string

	// Profile claims are optional and have no effect on account matching.
	GivenName, FamilyName, DisplayName, PictureURL string

	// Nonce — claim "nonce" токена (OIDC Core §3.1.2.1); пусто, если его нет. Адаптер обязан заполнять поле:
	// по нему вызывающий привязывает токен к своей операции (ADR-138). Порт nonce не сверяет — сверяет
	// services/account (VerifyWithNonce), чтобы правило было одно и его нельзя было забыть в адаптере.
	Nonce string

	// IssuedAt, ExpiresAt — claims "iat" и "exp". ExpiresAt нужен вызывающему, чтобы хранить запись об
	// использованном токене ровно до его истечения (ADR-138). Нулевое — claim отсутствует.
	IssuedAt, ExpiresAt time.Time
}

// IdentityProvider — порт проверки внешнего OAuth/OIDC ID-токена.
// Первая реализация — adapters/googleoidc (Google); архитектурно
// заменим на другой (Apple, Microsoft, GitHub, корпоративный OIDC) —
// см. ADR-021, ARCHITECTURE.md раздел 9.1. Ни один метод, тип или имя
// в этом файле не упоминает Google — см. ADR-011/013.
//
// Не путать с ports.Identity (identity.go) — та же путаница, от
// которой предостерегает разница имён: Identity — криптографическая
// личность устройства (Ed25519, локальная, не требует сети);
// IdentityProvider — проверка внешней OAuth-личности пользователя
// (сетевой вызов к стороннему IdP). Разные концепции, разные порты,
// поэтому ExternalIdentity — отдельный тип, а не переиспользование
// имени Identity для другого смысла.
//
// Не описывает вход/логин как таковой (это services/account, поверх
// этого порта) — только проверку токена, который уже получен
// вызывающим кодом от IdP каким-то другим способом (эта часть — не
// ответственность ядра, а конкретного bindings/клиента, инициирующего
// OAuth-flow).
type IdentityProvider interface {
	// VerifyIDToken проверяет подпись и срок действия token, возвращая
	// claims. ErrTokenInvalid — токен невалиден, просрочен, или подпись
	// не прошла проверку у данного IdP; порт не различает эти случаи
	// для вызывающего кода (см. errors.go).
	VerifyIDToken(ctx context.Context, token string) (ExternalIdentity, error)
}

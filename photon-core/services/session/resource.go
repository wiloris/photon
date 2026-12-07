package session

import (
	"fmt"

	photonpb "github.com/wiloris/photon/photon-core/protobuf"
)

// ResourceFor выводит строку resource для header-фрейма из action-кода.
//
// Зачем это вообще нужно. ADR-026 п.1 убрал параметр resource из
// Photon_SendAction: на уровне ABI строка избыточна, потому что action-код
// определяет ресурс числовым диапазоном. На проводе header-фрейм строку
// содержит и ТРЕБУЕТ ({"action":100,"resource":"PostResource"}). Значит
// вывести её обязан кто-то между ABI и проводом — этот слой. Противоречия
// между ADR нет; это ровно то место, где «схема ≠ провод» становится кодом
// (ADR-034, «Следствие, требующее внимания в Phase 12.5»).
//
// Две РАЗНЫЕ проверки, и обе обязательны:
//
//  1. код существует в enum Action (photon-core/protobuf) — источник истины
//     тот же, что уже использует photon-bindings/c/photon.go;
//  2. код попадает в известный диапазон ресурсов.
//
// Первая без второй пропустила бы будущий код вне известных диапазонов, для
// которого ресурс не определён; вторая без первой пропустила бы, например,
// 150 — он лежит в диапазоне Post, но такого action'а не существует.
//
// Случай «код добавили, диапазон забыли» с тех пор реализовался: при вводе
// MediaResource (700-702, ADR-049 §8) TestT8_EveryEnumActionHasResource упал
// раньше, чем что-либо дошло до сети. Механизм сработал ровно так, как здесь
// описано. Сервер отверг бы его
// невнятной ошибкой уже по сети, вдали от причины.
//
// Таблица диапазонов не выписана по памяти: подтверждена перекрёстной
// проверкой всех 48 вызовов action(...) в test-client/test_photon.go —
// клиенте, проверенном против живого сервера. Каждая сотня отображается
// ровно в один resource, исключений нет.
// ResourceLocalFeed — ресурс ЛОКАЛЬНЫХ действий (ADR-064).
//
// Отличается от остальных тем, что на провод не выходит: диспетчер исполняет
// такие действия хранилищем инстанса и до сессии не доходит. Имя всё равно
// выдаёт ResourceFor, а не отдельная проверка диапазона в диспетчере: арбитр
// кодов остаётся один, и новый диапазон нельзя завести мимо него.
const ResourceLocalFeed = "LocalFeedResource"

func ResourceFor(action int32) (string, error) {
	if _, known := photonpb.Action_name[action]; !known || action == 0 {
		return "", fmt.Errorf("%w: %d", ErrUnknownAction, action)
	}

	switch {
	case action >= 100 && action <= 199:
		return "PostResource", nil
	case action >= 200 && action <= 299:
		return "UserResource", nil
	case action >= 300 && action <= 399:
		return "ChannelResource", nil
	case action >= 400 && action <= 499:
		return "EngramResource", nil
	case action >= 500 && action <= 599:
		return "FileResource", nil
	case action >= 600 && action <= 699:
		return "WallResource", nil
	case action >= 700 && action <= 799:
		return "MediaResource", nil
	case action >= 800 && action <= 899:
		return ResourceLocalFeed, nil
	case action >= 900 && action <= 999:
		// Разговоры ENGRAM (ADR-099 §2.1). Строка — та же, что Bridge ждёт в
		// конверте; маршрут Bridge, как и для остальных сотен, идёт по коду.
		return "ConversationResource", nil
	case action >= 1000 && action <= 1099:
		// P2P ENGRAM (ADR-116 §4): ключи устройств, Chat Roulette,
		// signalling, TURN.
		return "P2PResource", nil
	case action >= 1100 && action <= 1199:
		// Серверный индекс тегов (ADR-151): разговор и публичная проекция.
		return "HashtagResource", nil
	case action >= 1200 && action <= 1299:
		// Устройства аккаунта Photon Server (ADR-136 п. 10).
		return "DeviceResource", nil
	case action >= 1300 && action <= 1399:
		// MLS через Photon Server (ADR-146): KeyPackage, Commit, конверты.
		return "E2EEResource", nil
	}

	// Достижимо только если в enum Action появится код вне известных
	// диапазонов. Тогда молчать нельзя: пустой resource на проводе — это
	// отказ сервера с текстом, по которому причину не найти.
	return "", fmt.Errorf("%w: %d", ErrNoResourceForAction, action)
}

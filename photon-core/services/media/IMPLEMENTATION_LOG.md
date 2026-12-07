# services/media — IMPLEMENTATION_LOG

Клиентская половина медийного среза: `Upload`, `Download`, `Info` поверх
`session.DoStream`. Журнал ведётся про **весь срез**, а не только про этот
пакет: срез прошёл через четыре модуля, и разносить его находки по четырём
журналам значило бы потерять связь между ними. Серверная половина —
`photon-quic-bridge/IMPLEMENTATION_LOG.md`, раздел про props на границе
plugin RPC.

Замороженная основа — **ADR-048** (модель объекта, состав `photon_media`,
правила допуска) и **ADR-049** (кадрирование, дедлайны, бюджет стримов), плюс
**ADR-050**, отозвавший измерение §6 ADR-049. Ни один из трёх срезом не
менялся. Спецификация написана **до** кода: `photon-core/docs/media-transfer.md`
(`7e40891`).

---

## Этапы

Порядок не хронология, а зависимость: каждый следующий этап опирался на уже
закрытый и ни один не забегал вперёд.

| этап | что | где | коммит |
|---|---|---|---|
| 1 | `MediaResource`, действия 700/701/702 в схеме | `photon-core/protobuf` | `aeedf74` |
| 2 | `MediaStore`, `objMedia`, единая точка авторизации | Bridge | `ab0e58b` |
| 3 | `DoStream` и потоковый `Codec` — потоковый вызов в ядре | `services/session` | `acba4c4` |
| 4 | клиентская половина | `services/media` | `2fc704a` |
| 4 | серверная половина: приём, отдача, прикрепление | Bridge | `8ec753e` |
| 5 | провод: 700/701 обрабатываются потоково, мимо конвертного `Dispatch`, но **не** мимо авторизации | Bridge | `ed47e11` |
| 6 | live acceptance | `cmd/mediaslice` | `cefafcd`, `6e4d6d3` |

Этап 3 существует отдельно от этапа 4 не ради дробности. `DoStream` не знает
ни о медиа, ни о хранилище: это потоковый вызов поверх `ports.Transport`, и
`ports/*.go` ради него не менялись — девятый компонент подряд без правки
контракта (ADR-020).

---

## Что нашёл этап 6

Прогон против живого Bridge нашёл **два дефекта продакшн-кода и четыре
ложных PASS в самом прогоне**. Ни один из них не был виден ни ревью, ни
локальным тестам — и это главный результат этапа.

### 1. `[]main.MediaRef` в `Props` — граница plugin RPC

`createPost` клал в `Props` (это `model.StringInterface`, то есть
`map[string]any`) значение плагин-локального типа. Props уезжают в хост через
plugin API поверх `net/rpc` с **gob**-кодеком; gob кодирует значение,
лежащее в интерфейсе, **по имени типа**, и имя обязано быть известно ОБЕИМ
сторонам. Хост регистрирует шесть имён (`plugin/client_rpc.go`), и
плагин-локального среди них нет:

```
RPC call to CreatePost API failed: gob: type not registered for interface: []main.MediaRef
```

**Почему `gob.Register` не является решением.** Регистрация процессо-локальна,
а граница — межпроцессная: зарегистрировав тип у себя, плагин заставил бы
**хост** декодировать имя `[]main.MediaRef`, которого в хосте нет ни в одном
пакете. Отказ переехал бы с кодирования на декодирование, то есть спрятался
бы на шаг дальше.

Довод сильнее первого и от gob не зависящий: props хранятся в БД как JSON, и
любой их читатель — webapp, наш же `getFeed` — получает JSON-формы. Записывая
структуру, мы записывали бы то, чего при чтении не бывает.

**Свойство контракта, вытекающее отсюда** (место в спецификации — ADR-048 §3,
он заморожен, поэтому фиксируется здесь): после round-trip через JSON props
состоят **только** из `map[string]any`, `[]any`, `string`, `float64`, `bool`
и `nil`. В частности, **числа декодируются как `float64`** — `size` в
`photon_media` целочислен по смыслу, но на чтении это `float64` с точным
диапазоном до 2⁵³. Для размеров медиа предел недостижим; фиксируется, чтобы
читатель props не рассчитывал на `int64`.

Исправление — `mediaPropsValue` в Bridge: `json.Marshal` → `[]any`. Проверка —
`server/media_rpc_test.go`, проходящий **настоящую** пару `net/rpc` + gob.
Оракул там требует JSON-канонических типов на дальней стороне, а не просто
успешного кодирования, и потому отвергает обе неверные починки: и
типизированную запись, и `gob.Register`.

### 2. Цепочка RPC zombie

Дефект №1 сам по себе стоил бы одного отказа. Стоил он гораздо больше:

1. `Client.send` падает на `WriteRequest` **после** записи заголовка запроса —
   поток десинхронизирован (`net/rpc/client.go`);
2. хост не разбирает продолжение и рвёт соединение; `input()` доходит до конца
   и ставит **`client.shutdown = true` навсегда**. Дальше всё —
   `ErrShutdown`, чей текст буквально `connection is shut down`. Реконнекта у
   плагина нет;
3. сгенерированный клиент plugin API при отказе `Call` **только пишет в лог** и
   возвращает `(nil, nil)`. Проверка `appErr != nil` такую неудачу не видит,
   и следом идёт `created.Id` — разыменование nil;
4. паника ловится `recover()` в `handleStream`, стрим закрывается без ответа;
   клиент получает `malformed frame from server: response: EOF`;
5. хост ничего не замечает: health-check шлёт `Control.Ping` по **отдельному
   control-стриму** (`go-plugin/rpc_client.go`), который жив. Плагин
   «здоров», а `authorizeSession` → `GetSession` → `ErrShutdown` → `unauthorized`
   на всё подряд.

**Невосстановимость — свойство стека `net/rpc` + go-plugin, а не наша ошибка
жизненного цикла.** Наших ошибок было две: отправили некодируемое значение и
разыменовали `nil` при неудавшемся вызове.

### 3. Два следствия, намеренно НЕ закрытые этим срезом

Оба записаны как отдельные решения, а не как недоделка.

**`(nil, nil)` — общая форма, а не частный случай.** В `server/` вызывается 43
различных метода plugin API (без логирования), и **любой** из них при мёртвом
транспорте вернёт нули без ошибки. Защищён один — `CreatePost`, тот, что упал.
Принятое правило: **защищать разыменования там, где результат фактически
используется**, а не заворачивать все 43 вызова. Массовый рефакторинг сейчас
не делается: он тронул бы десятки файлов ради риска, который на большинстве
путей не реализуется (результат не разыменовывается), и его цена несоизмерима
с объёмом медийного среза.

**`unauthorized` при невозможности `GetSession`.** Поведение **fail-closed** и
в этом правильное: не сумев подтвердить субъекта, сервер отказывает. Но оно
создаёт **диагностическую неоднозначность** — отказ авторизации неотличим от
отказа инфраструктуры, что живой прогон и продемонстрировал: сломанный Bridge
выглядел как строгий. Развести их — отдельное архитектурное решение, а не
часть Media MVP: путь ревалидации сессии несёт на себе матрицу Phase 14, и
менять его семантику походя нельзя.

---

## Четыре ложных PASS в самом прогоне

Прогон против сломанного сервера дал зелёные строки там, где не измерял
ничего. Это второй по важности результат этапа 6 — и он про метод, а не про
медиа.

| проверка | что принимала | почему зеленела на мёртвом сервере |
|---|---|---|
| N1–N4 | любой отказ | всё подряд отвергалось как `unauthorized` |
| S1 | любую не-контекстную ошибку | мгновенный `unauthorized` считался «стрим освобождён за 0 s» |

Исправлено тремя механизмами в `cmd/mediaslice`:

- **`serverDenial` / `denialReason`** — отказ сервера отличим от сбоя вызова, а
  контрактные причины (`forbidden`, `unavailable`, `invalid`) отличимы от
  `unauthorized`, который пишет ревалидация сессии, а не медийный путь;
- **свидетель** — перед проверками отказа тот же субъект обязан выполнить
  положительный вызов. Не выполнил — отказы рядом объявляются
  `NOT EXECUTED`, не `PASS` и не `FAIL`. Обвинить сервер в том, чего не
  измеряли, ничем не лучше, чем зачесть это успехом;
- **порог времени у S1** — ответ обязан прийти не раньше половины серверного
  дедлайна (`-stall-deadline`) и не быть отказом по авторизации.

Проверено четырьмя мутациями на внутрипроцессном двойнике — все падают.
Отдельно: снятие **обеих** проверок причины у S1 даёт «прогон зелёный, хотя
сервер сломан»; поодиночке каждая из них для этого стимула избыточна, и это
записано честно, а не выдано за две независимые страховки.

**Сильнее мутаций оказалось другое.** Один и тот же измеритель на одном и том
же сервере дал разные вердикты до и после исправления Bridge: сломанный —
`NOT EXECUTED`/`FAIL`, исправный — `PASS`. Форму сломанного сервера в этом
эксперименте задавал не автор теста.

---

## Live acceptance

Развёрнутая сборка сверена по sha256 с локальной (`9dcb472f…57ec`), бандл —
после передачи. Стенд — `203.0.113.10`, Mattermost 9.11, субъекты A и B с
разными сессиями.

**30 проверок: PASS 28, FAIL 0, NOT EXECUTED 2.**

| группа | что доказано |
|---|---|
| P1–P4, U1, I1–I4 | загрузка 12 МиБ; 702 сообщает размер и sha256, совпавшие с независимо посчитанными |
| A1–A6 | пост с `photon_media`; props собраны из хранилища, ложь клиента (`sha=0000…`, `size=1`, `name=lie.txt`) отброшена; повтор прикрепления отвергнут |
| D1–D4 | 701 скачал 12 МиБ; независимый sha256 скачанного совпал с исходником |
| N1–N5 | отказы с контрактной причиной `forbidden` при живом свидетеле; `STORED` подтверждён поведением |
| S1 | брошенный стрим освобождён за **30 s** при серверном дедлайне 30 s, причина `invalid: media: read body: deadline exceeded` |
| C1 | **130** последовательных стримов на одном соединении, из них 44 медийных — кредит `MAX_STREAMS` не деградировал после медийной передачи (регрессия на дефект, исправленный `4215b1d`) |
| E1–E2 | тело прошло побайтово при содержимом, непереносимом через JSON; пик кучи клиента +1.06 МБ на 12.58 МБ переданных |

Измерения: upload 1m21s (0.1 МиБ/с), download 23.3 s (0.5 МиБ/с), медиана
первых десяти вызовов 108 ms, последних десяти 97 ms.

**После `createPost` с вложением выполнено ещё 20 проверок**, а в журнале
сервера — ноль gob-ошибок, ноль паник, ноль `connection is shut down`. Это и
есть доказательство, что дефект №1 больше не сжигает соединение с хостом.

---

## Две оставшиеся проверки — разной природы

Их нельзя закрывать одинаково, и путать их вредно.

**E3 — «сервер не буферизует файл целиком»: ЗАКРЫТО замером 2026-09-10, уже
после прогона.** До замера серверная сторона держалась на
`TestMediaPathNeverReadsWholeBodyIntoMemory`, запрещающем `io.ReadAll` в
медийном пути. Это запрет **одного написания**, а не свойства: накопление в
`bytes.Buffer`, рост среза через `append` или буферизация внутри чужой
библиотеки его не нарушают.

Замер — относительный, два размера через живой Bridge, один и тот же процесс
плагина (PID 293860, старт 17:31:02, между прогонами не перезапускался), 7
потоков до и после. Инструмент — `VmRSS` и `VmHWM` из `/proc/<pid>/status`:
выборка каждые 200 мс плюс монотонный high-water mark. Файл на диске памятью
не считается: blob пишется обычными `write`, а `VmRSS` страничный кэш не
включает.

| | 12 MiB | 96 MiB |
|---|---|---|
| размер файла | 12 582 912 | 100 663 296 |
| длительность | 16.58 с | 4m30.26s |
| `VmRSS` до прогона | 22 408 kB | 23 916 kB |
| пик `VmRSS` (выборка) | 23 916 kB | 24 972 kB |
| **Δ пик − база** | **1 508 kB** | **1 056 kB** |
| отсчётов | 211 | 1403 |
| `VmHWM` после | 24 792 kB | 24 972 kB |

**Файл вырос в 8.0 раза — прирост памяти НЕ вырос вовсе:** 1 056 kB против
1 508 kB, отношение **0.70**. При накоплении `O(file_size)` прирост на 96 MiB
обязан был бы составить ≈ 12 000 kB.

Решающее наблюдение — абсолютное и от GC не зависящее: **`VmHWM` после
передачи 96 MiB равен 24 972 kB, то есть вчетверо МЕНЬШЕ самого файла.**
`VmHWM` — монотонный максимум, который ведёт ядро; запаздывание GC может лишь
дольше удерживать RSS высоким, то есть повышает шанс поймать пик, а не
спрятать его. Процесс, собравший бы 96 MiB в память, оставил бы след
≥ 96 MB — следа нет.

Форма подтверждает то же: RSS вышел на полку за первые 30 с (23 916 → 24 944
kB) и до конца 4.5-минутной передачи не изменился больше чем на 28 kB.

Что реально передавалось — подтверждено **тремя независимыми источниками**:
собственный sha256 клиента до отправки, ответ сервера, и `sha256sum` блоба на
диске сервера. Для 96 MiB —
`3787f71d30eab99411f9b60bc852e1997ad2d42a610a9c017a55e20cbe662f28`,
100 663 296 байт; для 12 MiB —
`36a005d3…8fc20c`, 12 582 912 байт. Совпали все три.

**Границы утверждения** — их стоит держать при себе, потому что замер их не
покрывает: измерена **одна последовательная загрузка**; параллельные передачи
не измерялись, и фиксированный буфер на стрим при N одновременных передачах
умножается на N. Направление 701 (отдача) этим экспериментом тоже не
измерялось. Постоянного сэмплера не заведено — оснастка снята с сервера
сразу после замера.

**N6 — «недоступный объект отвергается как `unavailable`»: стимула не
существует.** `MediaExpired` и `MediaDeleted` объявлены (`mediastore.go`), но
**не присваиваются нигде** в продакшн-коде; планировщика нет, и ADR-049 §11
это прямо признаёт. Единственный потребитель обоих состояний — `HasBytes()`.
Сделать стимул означало бы построить реапер, то есть новый механизм со своими
проектными вопросами, — а подделать переход состояния ради строки в отчёте
значило бы писать код ради закрытия пункта roadmap. **N6 остаётся
`NOT EXECUTED` с критерием возврата: она возвращается вместе с реапером.**

> **Критерий возврата выполнен 2026-09-13 (ADR-055).** Стимул дала уборка C:
> удаление поста переводит media в `DELETED`. N6 исполняется, добавлена
> симметричная N7. Запись выше оставлена как была — она верна на свой момент,
> и переписывать её задним числом значило бы стирать причину, по которой
> проверка полгода стояла невыполненной.

---

## Дефект модели, найденный уборкой самого прогона

`ATTACHED`-объект **переживает удаление своего поста**. Хука на удаление нет,
состояние не меняется. По ADR-048 §11 `ATTACHED` означает «объект назван в
`photon_media` ЖИВОГО поста» — значит инвариант нарушается штатным действием
пользователя.

Последствия конкретны: такой объект уже не прикрепить (проверка
`already attached` сработает), освободить его нечем, и он остаётся навсегда.
На стенде после прогонов — 5 объектов, 37 МБ, и ноль живых постов в тестовом
канале: ни один из них больше недостижим через пост.

Найдено не ревью и не тестом, а **уборкой прогона**: она удалила созданные
посты, а объекты остались. Задача — `ROADMAP.md`, «Media lifecycle cleanup».

---

## Уборка C (2026-09-13, ADR-055): что стоит помнить

Спецификация до кода — `photon-core/docs/media-deletion.md`. Реализация вся на
стороне Bridge; `photon-core` изменился только оснасткой прогона.

**Надгробие — не деталь реализации, а условие правильного ответа.** Соблазн
был вызвать готовый `DiscardObject` и убрать объект целиком. Это тихо сломало
бы контракт: без `meta.json` резолв `objMedia` отказывает, и клиент получает
`forbidden` — то есть удалённая запись становится неотличима от никогда не
существовавшей (`media-transfer.md` §5, ADR-039). Проверка, принимающая «любой
отказ», приняла бы такую подмену за успех — поэтому N6 и N7 сверяют точную
строку причины.

**Порядок «сначала состояние, потом байты» выбран по цене отказа посередине,
а не по вкусу.** Сбой после `PutMeta` оставляет `DELETED` с байтами на диске:
ответ клиенту верный, не освобождено только место, и следующий проход добьёт
байты. Обратный порядок оставил бы `AVAILABLE`, заявляющий отсутствующие
байты, и `Download` ответил бы `forbidden`. Тот же довод, что в `Upload`, где
метаданные пишутся только после фиксации тела.

**Два теста прошли по совпадению, и это стоило отдельного прохода.**

1. Мутация «переводить любое состояние, включая `STORED`» **выжила**: тест,
   названный «STORED не трогается», отсеивал объект раньше — проверкой
   владения, потому что у `STORED` пустой `post_id`. Он проходил одинаково с
   веткой состояния и без неё. Понадобился второй тест с синтетическим входом
   (`STORED` + непустой `post_id`), который продакшн сегодня не пишет: без
   него ветка была бы непроверяемой, а мутация — невидимой.
2. Мутация «слепой `PutMeta`, не читая состояние», в первой формулировке
   **не собралась**: `case MediaDeleted` дважды в одном `switch` — ошибка
   компиляции. Мутация, отвергнутая компилятором, ничего не доказывает о
   тестах; пришлось переформулировать её как снятие всего `switch`.

**Тестовый двойник оказался слабее настоящего хранилища.** Новый тест «отказ
записи состояния не трогает байты» падал не на коде, а на `fakeMediaStore`:
его `Get` отдавал указатель на хранимый объект, поэтому мутация в памяти была
видна хранилищу даже при неудавшемся `PutMeta`. Настоящий `fsMediaStore`
декодирует `meta.json` заново на каждый `Get`. Двойник исправлен — теперь
копирует на чтении так же, как уже копировал на записи.

**Чего сознательно не сделано:** уборки A, B, D и E (ADR-048 §12), квоты,
ретроактивная уборка накопленных объектов, срок жизни надгробия, `post_deleted`
в push. Последний назван явно, потому что хук — естественное место, где это
событие однажды родится, и втянуть его по дороге было проще всего.

---

## Уборка C-2 (2026-09-13, ADR-056): живость поста на чтении

Спецификация — `photon-core/docs/media-liveness.md`. Реализация целиком на
стороне Bridge; в `photon-core` изменилась только оснастка прогона.

**Что заставило завести срез.** Live acceptance уборки C нашёл orphan-path, до
которого событие не доходит: при каскадном удалении треда
`MessageHasBeenDeleted` приходит только для корня. Тесты его поймать не могли
по построению — они подают событие сами, то есть проверяют обработку, а не то,
какие события присылает Mattermost.

**Разведка до решения — три замера, ни одного предположения.**

- **D1**: обход треда после каскада невозможен. `104 getThread` по мёртвому
  корню отвечает `forbidden`; у постов нет ни одного метода с
  `includeDeleted`;
- **D2**: при удалении **одиночного** ответа событие приходит и уборка C
  отрабатывает штатно — значит дыра ровно одна, каскад, а не «ответы вообще»;
- **D3**: «пост удалён» и «вызов не удался» различимы — 404 против
  `(nil, nil)` и 5xx. Это и был гейт: без него решение выродилось бы в
  fail-open, ничего не закрывающий.

**Побочно исправлена собственная ошибка в документах.** Путь закрытия
назывался «перехват `MessageWillBeDeleted`». Такого хука нет вовсе;
формулировка была предложена по аналогии и разошлась по трём документам, пока
разведка её не опровергла. Записано как есть, а не переписано задним числом.

**N8 и N9 в прогоне.** N8 создаёт сироту сама (корень + ответ, удаляется
корень) и проверяет механизм. N9 берёт **уже лежащий** на сервере объект,
осиротевший до появления кода, и доказывает, что закрыт класс, а не путь;
идентификатор приходит флагом `-orphan-media`, а не зашит — прогон обязан
оставаться переносимым между стендами, и без флага проверка объявляется
`NOT EXECUTED`.

**Различающая мутация двойника.** «Сервер с уборкой C, но без живости» роняет
**только N8**, оставляя N6 и N7 зелёными. Если бы падали все три, N8 не
отличала бы уборку по событию от проверки при чтении — и была бы лишней.

`photon-core` — **399 тестов** (было 396: +3 теста мутаций прогона).

**Измерено:** цена оракула на чтении — медиана `702` 204.5 → 208.4 мс,
**+3.85 мс**; изолировано на одном соединении сравнением `STORED` (оракул не
вызывается) с прикреплённым объектом живого поста.

## 2026-11-10 — Media Platform: local preparation / application profile

Основание — PHOTON_MEDIA_IMPLEMENTATION_PLAN.md, ADR-150. Исторические Bridge
разделы выше не определяют актуальную серверную архитектуру Photon.

Реализованы `Preparation` поверх существующего Storage/Crypto/attach,
`ObjectStore` с рабочим `adapters/mediafs`, encrypted prepared records с
account/record binding и key marker. Prepare bounded, retry после reopen DB
сохраняет прежний key/object/ciphertext, conflict отклоняет другой source
revision. Object publish: file Sync → no-replace link → directory Sync → temp
unlink → directory Sync → DB. Unknown DB error не удаляет published candidate.

`attach` получил явный AES-GCM profile validator/size estimator и безопасные
bounds CipherSize. `application.go` реализует versioned bounded envelope,
ordered refs, unique IDs/roles и строгий JSON parser. Ключи не выводятся через
String/GoString. Ни codec, ни preparation не подключены к старому sender.

Проверены targeted packages services/media, services/e2ee/attach,
adapters/mediafs, включая race detector. Новые сценарии: DB reopen, lost DB
ACK, failed object Commit, wrong key и missing marker, AAD record swapping,
corrupt/missing object, source bounds/cancel, bounded chunk reads, concurrent
preparations, no-replace collision, path/symlink rejection, malformed envelope.

Границы: библиотечный Go API, private FS проверен на Linux. Нет Dispatcher
composition/namespace migration в production, source staging ABI, quotas/GC,
server binding/resume и UI. Orphans сохраняются до безопасного GC. Полные этапы
1/2A ещё не объявляются закрытыми; завершён их локальный рабочий срез. Следующий
срез — production lifecycle/source staging с quota/cleanup и key reset hook,
затем единый PendingSend + server atomic publication (2B).


### Media local composition — 2026-11-11

Продолжение ADR-150: actions 870–873 зарегистрированы для create/commit/status/cancel
источника через существующий JSON SendAction; новых C symbols нет. Dispatcher
владеет mediafs вместе с файловой БД; migration v5 добавляет namespace. Секретные
source records шифруются существующим Crypto и account-bound derived key.
Резервируются plaintext и ожидаемый ciphertext; receipts ограничены отдельным
лимитом. Startup recovery отменяет неполный импорт и удаляет только доказанные
orphans. Prepared и reverse index сохраняются одной Storage.Update; потеря index
не разрешает удалить живой объект. E2EE reset hook атомарно инвалидирует Media,
сохраняя ciphertext. Не добавлялись транспорт или криптографический алгоритм.

Проверены Go Media/mediafs/E2EE/Dispatcher с race detector: restart, повторы,
quota, cancel, повреждения и key-loss/reset rollback. Контракт и ограничения —
`photon-core/docs/media-local-lifecycle.md` (от корня репозитория).
MLS publication, серверный resume, SDK wrappers и платформенные UI ещё отсутствуют.

## 2026-11-11 — 2B Core + Photon Server

Реализованы SendMedia от prepared source IDs, ciphertext-only UploadPrepared,
source ownership, staged/exact E2EE PendingSend и reconciliation в deliver/resend.
Server publication lifecycle 1314–1318 работает в существующем conversation slot:
ordered atomic binding, bounded holds, immutable deadline, terminal receipts,
Status/Cancel/expiry, Item.Attachments и существующий delete/GC. Unknown blob
registration сохраняет bytes; публикация blob проходит file+directory Sync.

ReceiveBound атомарно сохраняет authenticated bytes и binding context; SDK view
не содержит keys/Descriptor. ReceiveMedia сверяет trusted length/hash/AEAD до
выдачи оригинала доверенному внутреннему sink. Local actions 874/875 доступны
через существующий C ABI; platform wrappers/viewer/resume ещё не реализованы.

Проверены реальные MLS и wire: multi-attachment roundtrip, lost ACK, unknown
server commit, restart, automatic Sync, malformed/unsupported/mismatch, terminal
ratchet, explicit retry без Seal, отказ reuse принятого source. Server tests:
rollback после binding/event failure, Send/Cancel/GC, expiry и clock rollback,
ACL loss, foreign uploader, delete, fencing, unknown upload registration.
Подробности: docs/media-publication.md (от корня Go-модуля).

## 2026-11-11 — stage 3A: durable managed upload tasks

Added encrypted bounded task journal and worker on existing Preparation/Storage,
control revision and attempt-generation fencing; dispatcher actions 876–883.
E2EE PendingSend owns the exact send and now records managed task/epoch;
automatic Sync respects durable controls. Epoch changes reconcile/cancel the
old intent and require an explicit new-operation retry. No new transport,
dependencies, migration or production server change. See docs/media-tasks.md.
Core race tests and real MLS/server media regressions passed. Stage 3 remains
partial: cache, eviction and gallery are next.

## 2026-11-11 — verified durable receive cache

Added cache.go using existing Preparation, encrypted Storage records and immutable
ObjectStore. Full verification before trusted export, bounded admission/LRU,
Pin/Evict and reference-aware recovery. e2eeclient.ReceiveMediaCached rechecks
authenticated message context and supports offline hits. No new dependency,
migration, network protocol or plaintext file. Unit race/fault tests and real
MLS/server cache integration passed. Internal API only; SDK integration,
high/low-water, background downloads and gallery remain pending.


## 2026-11-11 — cache API through SendAction

Added local actions 884–887, verified safe CacheSnapshot and FetchMediaCache
without plaintext export. Retained trusted ReceiveMediaCached export path.
Cache hits work without network; Pin requires an explicit boolean, Evict remains
idempotent after message loss. Targeted race tests, real MLS/server cache/receive
tests and C ABI checks passed. No durable background download worker yet.

## 2026-11-11 — managed download tasks

Extended the existing encrypted task journal/worker with domain-separated
download identity, optional kind and completed phase. Added action 888; reused
877–883 controls. Separate task mutex keeps progress and durable controls live
during cache IO; Close waits for both domains before erasing keys. Uses existing
FetchMediaCache/Session, never creates PendingSend. Targeted race tests cover
pause during IO and restart/resume; real MLS/server tests verify cache completion,
cancel, exact progress and no send operation. Whole-object resume only.

## 2026-11-11 — shared logical budget and high/low-water

Added budget.go admission across source reservations, direct preparation and
receive cache; composition uses existing media.budget_bytes. Cache retains its
sublimit and evicts only unpinned LRU entries toward 75% after pressure.
Impossible pinned/protected admission refuses before eviction. Prepared uploads
remain protected; committed source reservations are not doubled.
Race tests, rollback/lost-ACK eviction tests and real MLS transfer regressions
passed. No protocol, dependency, migration or production server changes.

## 2026-11-11 — tombstone reconciliation and receive-cache cleanup

Fixed E2EE Skip to atomically persist an encrypted deleted message with sequence
advancement; repeated/older tombstones do not rewind MLS. Existing Sync now
reconciles deletion for previously processed sequence numbers and evicts receive
cache from saved binding, overriding pins without deleting upload spool.
Current full-feed Sync retries post-commit cleanup after restart/failure.
Tests cover atomic rollback and real server deletion 933 across restart.
Gallery/checkpoint remains pending.

## 2026-11-12 — gallery/checkpoints (stage 3)

- Encrypted rebuildable projection and checkpoint, bounded 100-message indexing
  / 100-row cleanup. Same account Storage transaction reads source and commits
  derived rows/checkpoint. Append continues checkpoint; replacement/late insertion
  invalidates generation. E2EE stores revision atomically with Message, including
  legacy-store high-water bootstrap.
- Action 889, safe logical attachment entries, authenticated scoped keyset cursor,
  stale-cursor error and explicit local-device history scope. Offline operation;
  no keys/descriptors in UI, no network or filesystem IO in projection transaction.
- Tests: rebuild/restart/pagination, binding mismatch/malformed messages, tombstone,
  rollback/unknown commit, privacy, scope/tamper, legacy insertion. Seven mutations
  caught (revision, generation, cursor scope, batch bound, checkpoint, source
  invalidation, legacy high-water). Real MLS album receive, restart and server 933
  deletion tested in ../photon/e2emls/media_gallery_test.go; fixture uses shared DB.
- Targeted Core race tests, C ABI, vet and real MLS media tests passed. Full Core
  suite failed only TestConcurrentPreparationsChooseOneDurableObject, reproduced
  20/30 with this slice's prepare.go change removed. Existing concurrent prepare/GC
  defect remains open; no claim of full stage-3 acceptance. No commits/pushes.

## 2026-11-12 — stage-3 GC/Prepare race and account lifecycle acceptance

Fixed the failure recorded above: runtime GC could unlink another live draft
or an object already durably published but not yet recorded in metadata.
mediafs now registers draft lifetime under a store mutex, keeping protection
through Commit until the caller's deferred Abort after metadata reconciliation.
Walk captures Active before the collector's metadata lookup; RemoveEntry also
honours that snapshot after release, preventing stale collection decisions.
Abort releases protection without removing published bytes. Startup recovery
still requires exclusive ownership and a recreated Store after process restart.

Added deterministic draft/candidate window tests (both ×30 with -race), adapter
stale-snapshot/release coverage, and production Dispatcher account-switch test:
join executor before closing old key/store, remove plaintext staging, isolate
new tasks and prevent late old completion. Updated orphan restart fixture to
reopen mediafs rather than retain a crashed process's live registrations.

Five mutations caught: missing registration, premature release at FS Commit,
ignoring Active snapshot, missing Abort release, and missing worker join.
Full Core go test ./..., build, vet; targeted mediafs/media/E2EE/dispatcher race;
C ABI tests; real MLS Media tests all PASS. git diff --check clean.
The pre-existing concurrent-preparation failure is resolved. No dependency
changes, commits, pushes or new viewer/read-lease API in this slice.

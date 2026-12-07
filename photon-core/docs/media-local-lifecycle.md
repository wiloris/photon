# Media: локальная подготовка ciphertext

Статус 2026-11-11: реализованы Go API `services/media.Preparation`, защищённые
records и файловый `adapters/mediafs`. Это локальная основа этапа 2A
[плана](../../PHOTON_MEDIA_IMPLEMENTATION_PLAN.md), не готовый Media Manager.
Dispatcher подключает её через локальные JSON actions 870–873 существующего
SendAction/C ABI. Работают staging, логические reservations и startup recovery.
Сетевой ciphertext upload и MLS binding подключены срезом 2B:
[media-publication.md](media-publication.md). Scheduler, eviction и PEACE UI ещё не включены. `ports.Storage`, `ports.Crypto` и `ports.Transport` не менялись.

## Композиция

Владелец создаёт namespace `photon.media` через миграцию конкретного Storage,
передаёт тот же state key, который защищает E2EE, аккаунт и отдельный private
object store аккаунта. `NewPreparation` выводит отдельный metadata key через
Crypto.DeriveKey с доменом `photon/media/metadata/v1/<sha256(account)>`.
Никаких ключей в JSON config/SDK ответах. Конструктор проверяет encrypted
key-check record, а при его отсутствии допускает инициализацию только пустого
account scope. Неверный ключ или пропавший marker при существующих records —
отказ, не удаление старых данных и не разрешение создавать записи новым ключом.

Передаваемый Crypto должен реализовывать именно AES-256-GCM profile из
[media-protocol.md](media-protocol.md), как существующий `adapters/aesgcm`.
Произвольный Crypto с иной кодировкой не является совместимым адаптером.
ObjectStore — узкий интерфейс потребителя в services/media, не новый public port.
Прочие реализации могут пользоваться общей логикой без зависимости от OS API.

`mediafs.Open` получает уже созданный private каталог. На Linux проверяются
permissions и отсутствие symlink самого root; доступ ограничен `os.Root`.
Пути и symlinks, выходящие из root, не принимаются. Идентификаторы объектов —
случайные 128-bit hex, не имена исходников. Каталог должен принадлежать одной
композиции; защита от злонамеренного кода того же процесса не обещается.
Требуются hard-link no-replace publication и file/directory Sync. Если FS не
поддерживает их, операция отказывает. Windows ACL и платформенные варианты
power-loss durability ещё не реализованы и не объявляются проверенными.

Порядок закрытия: отменить контексты работы → `Preparation.Close` (дожидается
операций, очищает derived key) → закрыть выданные ciphertext readers → object
store → принадлежащий композиции Storage. Close не закрывает переданные порты.
Значения `Prepared`, уже переданные доверенному Go-потребителю, должны
обрабатываться им как секреты; zeroization копий автоматически не обещается.
Reset E2EE/key-loss hook Dispatcher помечает Media account disabled в той же
Storage.Update, что сбрасывает E2EE. Ошибка hook откатывает всю транзакцию.
Последующие операции отказывают; ciphertext сохраняется для явного восстановления.
Plaintext staging удаляется при закрытии и неудачном открытии композиции.

## Prepare и повтор

`PrepareRequest`: ID, SourceRevision, private Name/MIME, точный Size.
ID и SourceRevision — opaque tokens, 1–128 ASCII letters/digits/underscore/hyphen.
Они не должны быть именем файла или URL. SourceRevision утверждает неизменность
источника: platform adapter обязан сначала получить стабильный snapshot.
Managed source registry описан ниже; platform picker ещё не подключён.

`Prepare(ctx, request, reader)`:

1. Проверяет metadata и вычисляет padded ciphertext budget до создания файла.
2. Ищет прежнюю запись. Тот же request возвращает её после проверки ciphertext,
   без чтения источника; иной request с тем же ID — conflict.
3. Читает не больше Size+1 plaintext bytes, чтобы обнаружить short/oversize
   source. `attach.Seal` работает кусками 64 КиБ, с новым ключом representation.
4. Проверяет полученный Descriptor и размер; синхронизирует временный файл.
5. Публикует immutable object через atomic no-replace hard link, синхронизирует
   directory, удаляет temp link и снова синхронизирует directory.
6. Шифрует Prepared и сохраняет одной Storage.Update. AAD включает namespace,
   версию, account scope и request ID. Запись другой операции нельзя скопировать
   под новый ID и успешно расшифровать.

Prepared содержит schema version 1, request, object ref, profile и Descriptor.
Ни он, ни Application не являются UI DTO: JSON этих внутренних структур
содержит ключ. String/GoString скрывают содержимое, но это не замена отдельной
проекции SDK. Реального plaintext файла Preparation не создаёт.

Повтор после подтверждённой подготовки всегда возвращает прежние ciphertext
bytes и ключ. Повторная передача не вызывает Seal. Если ciphertext повреждён
или утрачен, Prepare возвращает ErrLocalData, не создаёт другой object под
старой операцией. Изменение содержимого требует нового ID/source revision.

Сервис сериализует операции одного экземпляра. Storage.Update выбирает одну
запись и при гонке нескольких экземпляров. Кандидат проигравшего не заменяет
победителя; остаётся ciphertext orphan до отдельного GC. Источники обязаны
поддерживать завершение Read за конечное время: ctx проверяется между чтениями,
но произвольный заблокированный io.Reader невозможно прервать этим интерфейсом.

## Ошибки и окна сбоя

- Ошибка/отмена до Commit: draft Abort, готовой записи нет.
- Crash после publish до DB: возможен orphan, но не ложный ready record.
- Ошибка DB/потеря ACK: published object не удаляется. Повтор сначала читает DB;
  если запись есть — использует её. После definitively absent record новая
  подготовка допустима, так как эта операция ещё не могла начать upload.
- Key-check не расшифровывается: fail closed без автоматического reset.
- `Lookup` проверяет encrypted record, но сам по себе не гарантирует наличие
  bytes. `OpenCiphertext` сверяет size и полный trusted SHA-256 до выдачи reader,
  оставляя его позицию на нуле. Это ciphertext reader, **не plaintext lease**.
- Source errors не включают исходное сообщение с private path в возвращаемый
  ErrSourceRead. Ошибки FS имеют стабильные безопасные коды.

Durability подтверждается вызовами нужных барьеров и fault-oriented проверками;
отдельный физический power-cut тест устройства не выполнялся. Managed recovery удаляет orphan только после проверки authoritative encrypted
Prepared records; отсутствие производного reverse index само по себе не разрешает
удаление. Незавершённые импорты отменяются при старте, готовый ciphertext сохраняется.

## Проверки реализации

Targeted tests используют реальный bbolt и mediafs: повторное открытие DB,
roundtrip attach, отсутствие plaintext/private metadata в records, неверный ключ,
перенос encrypted record под другой ID, missing marker, lost DB ACK, ошибка
object Commit, повреждённый/пропавший ciphertext, short/oversize source,
cancellation и ограниченный размер чтения. Mediafs проверяет collision без
replace, запрет доступа к draft, symlink/path traversal и Abort после publish.
Это не тест server resume, не mobile instrumentation и не platform certification.

## Managed source lifecycle и Dispatcher

Opt-in конфигурация `media: {"enabled": true}` требует E2EE и принадлежащий
Dispatcher файловый Storage с абсолютным `storage_path`. Инъекция стороннего
Storage для этой композиции не поддерживается. Миграция Storage v5 добавляет
namespace, не переписывая существующие данные. Root:
`<storage_path>.media/<sha256(account)>`; эксклюзивный bbolt lock защищает также
этот root. Нельзя открывать его через другую БД/композицию.

- Create резервирует plaintext + padded ciphertext в БД, затем выдаёт private
  staging path. Повтор с тем же ID и metadata не обнуляет файл.
- Доверенный platform adapter записывает ровно заявленный размер и закрывает
  все writable handles **до Commit**; конкурентные записи запрещены контрактом.
- Commit проверяет размер, потоково шифрует, сохраняет Prepared и reverse index
  в одной транзакции, проверяет ciphertext, фиксирует sealed receipt и удаляет
  plaintext. Повтор не шифрует заново. Сбой между этими шагами восстанавливается.
- Cancel удаляет незавершённый импорт и сохраняет cancelled receipt. Готовый
  ciphertext этим действием удалить нельзя. Это отмена acquisition, не передачи.
- При старте незавершённый plaintext не возобновляется: источник отменяется,
  требуется новый request ID. Готовые bytes переживают restart.
- Source lease — один час. Истечение обрабатывается при create/status/commit
  и startup; автономного cleanup timer пока нет. Close удаляет transient files.

Defaults: 1 GiB на account, 16 активных sources, 4096 receipts; параметры
`budget_bytes`, `max_sources`, `max_records`. Текущий ciphertext profile ограничен
100 MiB на representation. Reservation логический: не резервирует свободные
блоки FS и не ограничивает произвольные записи доверенного адаптера по пути.
Терминальные receipts не удаляются, а считаются в лимите; после его достижения
новые импорты отклоняются. Eviction/reset API — последующая работа. Ciphertext
старых accounts после смены identity сохраняется; это не глобальная disk quota.

Синхронные actions используют общий deadline Dispatcher и сериализуются со сменой
identity. Асинхронные progress/pause/resume и прерывание Commit отдельным Cancel
ещё не реализованы. SDK получает только source snapshot; ключи/Descriptor остаются
в Core. Staging path предназначен адаптеру, его нельзя писать в логи или UI.
Проверенный файловый backend — Linux; Windows ACL, mobile no-backup policy,
защита оставшихся открытыми platform handles и физическое secure erase не обещаются.


Дополнение 2B: Prepared хранит encrypted publication ownership. Принятая или
неизвестная операция запрещает использование источника в другом сообщении.
Только authoritative failed receipt позволяет явному Retry с новым client_msg_id
переназначить источник и использовать прежний ciphertext без Seal. Уничтожение
spool и вытеснение опубликованных источников пока не реализованы.

### Общий бюджет (продолжение этапа 3)

media.budget_bytes теперь ограничивает совместно protected upload ciphertext,
резервы staged plaintext+ciphertext и receive cache. Cache имеет дополнительный
sublimit 256 MiB; суммарный default остаётся 1 GiB. Пересечение high-water при
новом admission запускает LRU только unpinned cache с целью 75% заполнения.
Prepared uploads и pin не удаляются. Невозможное размещение отвергается до
eviction/download. Существующий source reservation не учитывается повторно
при CommitSource. Политика не является физической filesystem quota; детали
и условия восстановления — media-cache.md.

### Защита активных ciphertext candidates от GC

Один `mediafs.Store` принадлежит композиции аккаунта. Он регистрирует активный
`ObjectDraft` до появления временного файла в обходе GC. Эта защита действует
после filesystem Commit до завершения записи metadata; вызывающий всегда
исполняет Abort как release, включая успешный Commit и неизвестный исход БД.
Abort не удаляет опубликованный ciphertext. Walk помечает Active до чтения
metadata сборщиком: такой snapshot нельзя удалять даже после завершения Abort.
Следующий обход проверяет уже сохранённые ссылки; неподтверждённые candidates
собираются как orphan. Runtime GC не удаляет чужой активный draft/candidate.

Защита общая для пользователей одного Store, не для независимо открытых roots.
Startup Recover по-прежнему требует эксклюзивного владения. После restart Store
создаётся заново, регистрации погибшего процесса не сохраняются, и бесхозные
файлы собираются. Это не вводит поддержку независимых account compositions,
общих quotas нескольких Preparation или параллельного startup Recover.

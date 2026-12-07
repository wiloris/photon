# Media 2B: E2EE publication

Статус 2026-11-11: реализован внутренний vertical slice Core + Photon Server.
Используется текущий Session, Crypto/attach, Storage и единственный E2EE
PendingSend. Это не release полной Media Platform и не новый sender/outbox.

## Карта реализации

| Компонент | Изменение |
|---|---|
| `services/media/{application,prepare,conversation}.go` | bounded codec; durable source ownership; ciphertext-only UploadPrepared через 703 |
| `services/e2ee/{application,messages,service}.go` | staged/exact PendingSend, terminal failure без rollback ratchet, ReceiveBound, safe Message.View |
| `services/e2eeclient/{application,media_send,media_receive,client}.go` | SendMedia, publication reconciliation в deliver/resend, protected receive context, verified download |
| `services/dispatcher/local_media_publication.go`, `local_e2ee.go` | actions 874/875, безопасная проекция сообщений через 850 |
| `protobuf/photon.proto` | 874/875 и 1314–1318; generated Go; существующий enum-based ResourceFor/ABI validation |
| Server `conversation/{mls,media,media_publication,rules}.go` | intent/holds, atomic ordered binding, Item.Attachments, expiry/Cancel/GC в одном slot |
| Server `gateway/convapi/{mls,media,media_publication}.go` | strict handlers и routing; unknown-safe blob registration |
| Server `blob/blob.go` | file Sync, no-replace publication, directory Sync до регистрации |

Server Router.Exec передаёт Command владельцу conversation slot. Cell выполняет
Apply в Sub внутри Tx с проверкой epoch. Отдельной регистрации типов conversation
commands нет. Проверена настоящая цепочка protobuf → Session → gateway → Cell.

## Отправка и восстановление

1. SourceCreate/Commit из 2A создают готовый immutable ciphertext и encrypted
   Descriptor. Новый local 874 принимает source IDs, роли и category, а не ключи.
2. SendMedia сначала ищет сохранённую операцию/receipt. Совпадение возвращает
   прежний результат или продолжает PendingSend; изменение исходного request —
   конфликт. Поддержка 1318 проверяется до нового upload.
3. Source закрепляется за `(conversation_id, client_msg_id)` до upload. 703
   передаёт проверенные ciphertext bytes с именем `encrypted`, octet-stream,
   ciphertext length/hash. Private name/MIME берутся из encrypted source records.
4. Exact application envelope и ordered refs сохраняются как staged PendingSend
   **до PreparePublication**. Intent ID равен client_msg_id в conversation scope;
   это стабильный opaque ID, не server timestamp/random, требующий нового journal.
5. Повтор Prepare возвращает ту же запись и deadline. Затем EncryptPendingApplication
   одной Storage.Update сохраняет ratchet, exact MLS ciphertext, exact application
   bytes, version=1, intent ID, client_msg_id, ordered refs и исходный request.
6. Send 1314 атомарно проверяет idempotency/principal/ACL/intent/media ownership,
   связывает все refs и записывает Item, seq, mls_seq, key record, accepted receipt
   и event. Ошибка откатывает всё. Старый 1304 сохраняет форму и прежний digest.
7. Accepted receipt/ACK содержит message_hash = SHA-256 exact MLS ciphertext.
   Core сверяет его с PendingSend до Sent; одинаковых refs/intent недостаточно.
   Unknown → Status; pending → тот же ciphertext; accepted → Sent либо Sync при
   sequence gap; cancelled/expired → сохранённый failed PendingSend. Отсутствие
   сообщения в history не используется как доказательство непринятия.

Crash после Prepare, до Encrypt: staged запись повторяет тот же Prepare.
Crash после Encrypt: операция читается целиком из encrypted store. После появления
PendingSend upload/Preparation больше не участвуют в deliver/resend.
Crash после uploads, но до staging: повтор читает durable source и повторяет 703
по стабильному upload_key; MLS generation ещё не расходована. Автономного worker
для этого раннего окна пока нет — вызывающий повторяет 874 с тем же request.

Terminal failure не откатывает MLS. Явный retry — новый client_msg_id и `retry_of`
старой операции. Reassignment источника разрешён только после сохранённого
expired/cancelled receipt; неизвестный/accepted исход не разрешает reuse. При этом
можно повторить те же ciphertext bytes без Seal. Forward принятого вложения в
другое сообщение требует нового источника и нового ключа.

## Серверный lifecycle

1315 Prepare, 1316 Status и 1317 Cancel требуют version=1. В receipt сохраняются
owner, intent ID, ordered refs, deadline и state. Публичный ответ не раскрывает
owner record. Срок hold — 24 часа, максимум 30 refs, 16 активных intents на
account в conversation; bounded index и существующий rate limiter. Accepted и
terminal receipts сохраняются без автоматического удаления, исключая resurrection.
Эксплуатационный срок их хранения/компактация — отдельная последующая политика.

Status/Cancel доступны исходному principal и после утраты conversation ACL;
отзыв самого устройства обрабатывается существующим wire DeviceAuth.Check.
Если аутентификация/сеть не позволяют Status, Core сохраняет unknown operation.
Send повторно проверяет текущие conversation ACL и direct admission.

Send, Cancel и MediaReap сериализованы Tx slot. Принятый Send очищает holds и
записывает Item.Attachments, поэтому существующие delete/visibility/reap учитывают
все representations. Cancel принятого возвращает accepted. Expiry освобождает
holds и сохраняет tombstone. Если expiry обнаружена самим Send, фиксируется только
expired receipt без счётчиков сообщения; gateway возвращает publication_closed
**после** успешного commit этого lifecycle transition. Неизвестный commit не
превращается в definitive failure.

Digest нового send: SHA-256 от JSON фиксированной Go-структуры с полями в порядке
`Domain`, `Version`, `Intent`, `Message`, `Refs`; Domain=`photon-media-send`, Message
кодируется стандартным base64 JSON []byte, Refs — ordered JSON array. Старый digest
1304 не меняется. Digest вычисляет сервер из декодированных полей, не из сырого
request JSON. Поэтому whitespace/порядок полей запроса не меняют идемпотентность.

## Получение

Feed Item передаёт send_version, intent_id и ordered attachments. ReceiveBound
сохраняет этот context **в том же encrypted Message record и Storage.Update**, что
application bytes, seq и ratchet. Сетевых запросов в Receive нет. Чрезмерный context
сохраняется как invalid marker, чтобы серверный мусор не переполнил message store.

Message.View распознаёт только magic `photon-application\0`, проверяет codec и
ordered refs. JSON без magic остаётся обычным текстом. Неизвестная версия —
unsupported; malformed — invalid; разные refs — binding_mismatch без доступных
attachments. Эти состояния не откатывают MLS и не блокируют следующие sequences.
SDK projection содержит текст и safe attachment metadata, но не Descriptor/key.
Если tombstone уже продвинул seq через Skip, reconciliation accepted операции
снимает PendingSend без rewind и сохраняет deleted projection без содержимого.

Внутренний ReceiveMedia использует сохранённое сообщение, отдельный exclusively
owned ciphertext scratch ObjectStore и существующий 704. Размер скачивания
ограничен trusted Descriptor, серверные length/hash сверяются с ним, затем все
AEAD frames проверяются в discard. Только после этого второй проход выдаёт bytes
доверенному sink. Это не публичный plaintext read lease и не player API. Scratch
нельзя совмещать с root, в котором параллельно работает Preparation recovery/GC.

## Проверки и пределы

Целевые тесты проверяют реальные bbolt/MLS/Cell/memstore и серверный wire:
два вложения и исходные bytes; lost ACK; committed-but-unknown server Tx; restart
после Encrypt; автоматический Sync; retry без Preparation/transport; source
ownership; явный terminal retry без Seal; malformed/unsupported application;
подмену порядка refs и accepted ciphertext hash; tombstone-before-reconciliation; rollback после binding при ошибке event; Send/Cancel/GC;
expired receipt при Send; ACL loss; foreign uploader; bound object reuse; delete;
fencing; unknown upload registration и short retry body. Прежние E2EE/MLS tests
также проходят с race detector. C ABI проверяет новые local/network action codes.

Профиль хранения — single-node bytes backend. Наличие нескольких Cell не означает
shared blobs между узлами. Multi-node failover, production power-cut certification,
server-wide disk quotas и retention/compaction receipts не объявляются готовыми.
Нет resumable parts/range, task scheduler, progress/pause, persistent receive cache,
viewer/player, plaintext leases, typed platform SDK helpers или Android UI.
Отправка в смешанный парк старых receivers требует managed upgrade; 1318 подтверждает
возможности сервера, а не каждого устройства получателя.

Функциональные зависимости этапа 2B — atomic binding, exact PendingSend recovery и
Receive context — реализованы. Можно переходить к этапу 3 (durable transfer tasks,
cache/галерея), сохраняя перечисленные release gates. Это не готовность Media
Platform к продуктовому выпуску.

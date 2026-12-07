# Media Protocol и application envelope

Статус 2026-11-11: codec/profile и E2EE publication 2B реализованы в Core и Server.
Точные lifecycle, проверки и ограничения — [media-publication.md](media-publication.md).
Основание: [план реализации](../../PHOTON_MEDIA_IMPLEMENTATION_PLAN.md), §3.

## Независимые версии

- Application envelope: major=1, minor=0; реализация отклоняет другие версии
  отдельной ErrUnsupportedApplication. Никакого fallback к обычному text при
  распознанном magic.
- Crypto profile: `attach-v1-aes256gcm`, сохраняет существующий attach wire.
- Transfer protocol: version 1 negotiated capability, ещё не реализован.
- Local prepared record: version 1, защищён отдельным metadata key.
- C ABI: сигнатуры без изменений; staging 870–873, send/cancel 874/875 через SendAction.
  Binary read API ещё не реализован.

## Application bytes

`photon-application\0` (ASCII bytes с последним NUL) + один UTF-8 JSON object:

```json
{
  "major": 1,
  "minor": 0,
  "text": "caption",
  "attachments": [
    {
      "id": "random-asset-id",
      "category": "image",
      "name": "photo.jpg",
      "mime": "image/jpeg",
      "representations": [
        {"role": "original", "media_id": "opaque-id", "profile": "attach-v1-aes256gcm", "descriptor": {}}
      ]
    }
  ]
}
```

Пустой descriptor в примере — обозначение места полной структуры, не валидный
тестовый вектор. Реальные поля Descriptor: `k` (base64 32-byte key), `n`
(plaintext size), `cs` (65536), `c` (chunks), `h` (base64 SHA-256 ciphertext),
`cn` (ciphertext size). Всё содержимое envelope передаётся только внутри MLS.

Предел общего envelope, включая magic, 32768 bytes. До 10 logical attachments,
до 3 representations каждого, не более 30 физических refs. ID assets/refs
уникальны. В каждом attachment ровно один original, роли не повторяются;
другие известные роли: thumbnail, poster, playback, waveform. Category —
расширяемый opaque token до 32 bytes; неизвестная отображается как файл.
Name — до 255 Unicode code points и 1024 UTF-8 bytes; MIME до 255 bytes;
NUL/CR/LF в этих metadata запрещены. Имена не используются как paths.

`MediaIDs()` — flatten attachments/representations в исходном порядке.
Публичный send должен передать ровно этот список; серверный binding digest
включает ordered refs, exact MLS ciphertext, send version и intent ID.
Не считать hash публичного JSON каноническим digest: его фиксированное кодирование описано в media-publication.md и реализовано в server MLSSend.

Decoder отвергает повторяющиеся JSON keys, case aliases, trailing JSON,
недопустимую вложенность, unknown fields текущего minor, invalid descriptors,
повторы refs/roles и слишком большой envelope. Обычный текст, в том числе
JSON без magic, возвращает ErrNotApplication и остаётся legacy text. Magic
распознан, но parsing не прошёл — безопасный invalid/unsupported placeholder,
не вывод raw string. Safe projection подключена к local E2EE Messages. Новый sender использует
874/1314; старый 848/1304 остаётся совместимым текстовым путём.

Dimension/duration, edit recipe, album presentation, link previews и forward
attribution пока не включены в codec 1.0. Они будут добавляться версионированным
изменением вместе с consumers, а не произвольным JSON полем. Link-preview fetch
не должен раскрывать URL серверу в E2EE: будущий platform fetch требует явной
продуктовой политики network/privacy, защищает preview image как representation.
Базовые photo edits формируют новый immutable representation/revision до Seal;
не редактируют ciphertext опубликованного объекта. Это продолжение того же
lifecycle, не параллельный media pipeline.

## Crypto profile

AES-256-GCM: key 32 bytes, random nonce 12 bytes, tag 16 bytes.
Frame: uint32be(chunk_size+28) || nonce || ciphertext || tag.
AAD: ASCII `photon-attach-v1\0` || uint32be(zero-based index).
SHA-256 покрывает все frame prefixes и ciphertext. Последний plaintext chunk
дополняется нулями; пустой файл имеет один полный padded chunk.
CipherSize = Chunks × (ChunkSize + 32).

`Descriptor.ValidateAES256GCM(budget)` проверяет профиль и caller budget до IO.
`AES256GCMSize` вычисляет reservation без allocation. Общий Descriptor.Validate
также отклоняет CipherSize=0 и значения, небезопасные для int64 + 1 в Open.
Новый profile validator допускает старые допустимые chunk sizes attach; Media
application/preparation 1.0 фиксируют 64 КиБ. Начальный budget — 100 МиБ
**ciphertext**, поэтому plaintext такого размера уже не влезает.

`attach.Open` может вывести prefix до полного успеха. Нельзя подключать его
output непосредственно к viewer/player. Ciphertext integrity и successful
Open обязательны перед plaintext lease v1. Remote progressive playback требует
отдельного согласованного профиля; HTTP/Session range сам его не создаёт.

## Server/client contract 2B

703/704 и 1304 не меняют форму и digest. Новый send action обязателен:
`conversation_id`, `client_msg_id`, `message` (MLS bytes), ordered `media_ids`,
`intent_id`, version. PreparePublication создаёт bounded hold до EncryptPending;
Send/Cancel/expiry в одной conversation Tx сериализуют исход. Status даёт
pending/accepted(seq,mls_seq)/cancelled/expired. Terminal receipt исключает
позднее принятие отменённой операции; отсутствие history не заменяет status.
PendingSend хранит exact version/refs/intent/ciphertext/text в той же Update,
что ratchet. Эти изменения реализованы; перед Prepare сохраняется staged PendingSend.

Resume contract: Capabilities → Begin(immutable size/hash/part size/key) →
PutPart(index,exact length,hash,binary body) → Commit → stable media ID.
Status paginated, Abort terminal, Range перепроверяет MediaGet ACL. ACK части
только после durable bytes + Tx receipt. Unknown registration не удаляет blob.
Parts — диапазоны сохранённого ciphertext, не повторное шифрование chunk.

В `photon.proto` зарегистрированы 1314 SendApplication, 1315 PreparePublication,
1316 PublicationStatus, 1317 CancelPublication, 1318 Capabilities; local 874 SendMedia
и 875 CancelPublication. Core ResourceFor/ABI validation используют этот enum;
Server mlsAction и handlers маршрутизируют все пять новых network actions.

Rollout: server atomic binding → обновление receiving clients → sending.
Старый E2EEGate не умеет безопасно показать envelope; в смешанном deployment
отправка остаётся запрещённой до receiving capability/managed upgrade.

# E2EE PEACE — сравнение реализаций MLS: OpenMLS, MLSpp, mls-rs

Статус: **ИССЛЕДОВАНИЕ, завершено решением** (2026-11-06). Код проекта не менялся; сторонний код не запускался и не
устанавливался. Источники — клоны репозиториев (коммиты в §14), официальные спецификации и документация.

Пометки:
- **[ИСТ]** — первоисточник;
- **[КОД]** — вывод из исходников;
- **[АВТ]** — заявление автора;
- **[ОЦЕНКА]** — инженерная оценка без измерения;
- **[НЕ ПРОВ]** — не проверено.

Предыдущие документы (`e2ee-research.md`, `e2ee-architecture-decision-research.md`) не изменены. Их утверждение о
кодовом номере X-Wing уточняется здесь, в §10.

---

## 1. Краткий вывод

- **OpenMLS остаётся лучшим выбором.** MLSpp заменить его без потери не может: у MLSpp слабее процесс безопасности,
  есть открытые пробелы валидации, ниже активность, а PQ требует OpenSSL ≥ 3.5, который под Android придётся
  кросс-собирать и сопровождать самим. Добавлять C++ в Photon Core ради MLS не стоит.
- **Более подходящего варианта не найдено.**
  - mls-rs — без независимого аудита, PQ только через AWS-LC (C);
  - на C реализаций MLS нет;
  - C#, Kotlin, Java, TypeScript-реализации — незрелые или вне стека.
- **Наименьший долгосрочный риск — вариант A:** Go → cgo → C ABI → OpenMLS (Rust), провайдер `libcrux`.
- **Выявлено:** ни одна библиотека ещё не использует для PQ-наборов номера актуального черновика
  `draft-ietf-mls-pq-ciphersuites-07` (`0x0010`/`0x0011`); у всех трёх — временные или частные номера (§10). KEM X-Wing
  (`0x647a`) при этом совпадает у OpenMLS, MLSpp и черновика.

---

## 2. Сравнительная таблица

| Критерий | OpenMLS | MLSpp | mls-rs |
|---|---|---|---|
| Язык, лицензия | Rust, MIT [ИСТ] | C++17, BSD-2 [ИСТ] | Rust, Apache-2.0/MIT [ИСТ] |
| RFC 9420 | полный; 43 пронумерованных правила семантической валидации (ValSem) в коде [КОД] | полный, включая Light MLS (2024) [КОД]; открытые TODO валидации (§3.4) [КОД] | «100% conformance» [АВТ] |
| Официальные векторы | да [ИСТ] | да, `lib/mls_vectors` [КОД] | да [АВТ] |
| Interop | test-runner mlswg, `interop_client` [КОД] | эталонный cpp-клиент test-runner mlswg [КОД] | test-runner [ИСТ] |
| Независимый аудит библиотеки | **SRLabs (2026)**: 8 находок, 1 High, исправлены [ИСТ] | отдельного нет; в аудите Discord DAVE (Trail of Bits, 2024) — находка в mlspp [ИСТ] | **нет** [ИСТ] |
| Процесс уязвимостей | GHSA с разбором последствий в CHANGELOG [КОД] | нет SECURITY.md, нет advisory [КОД] | SECURITY в README [ИСТ] |
| Активность (с 2025-11) | высокая; 0.9.0 от 2026-08-25 [КОД] | 18 коммитов за год, основной автор — 1 [КОД] | высокая, AWS [КОД] |
| Выпуски и версии | semver 0.x [КОД] | один тег `v0.1.0`, релизов нет [КОД] | semver 0.x [КОД] |
| Криптобэкенд | libcrux (чистый Rust, формально верифицирован) или RustCrypto [КОД] | OpenSSL 1.1.1 / 3.x / BoringSSL (+ liboqs) [КОД] | AWS-LC (C) и OpenSSL — стабильны; RustCrypto — эксперимент [ИСТ] |
| PQ (гибрид ML-KEM-768 + X25519) | `0x004F`/`0x004E`, временные, KEM `0x647a`, за флагом [КОД] | `0x0008`, частный, KEM `0x647a`; только OpenSSL ≥ 3.5 или liboqs [КОД] | `65100` (`0xFE4C`), частный; только AWS-LC [КОД] |
| Android | чистый Rust, без C в нужных крейтах [КОД] | CMake + NDK + **кросс-сборка OpenSSL**; C++ рантайм (§7) | Rust + сборка AWS-LC (cmake) для PQ |
| Ошибки на API | типизированные `Result` [КОД] | исключения C++ [КОД] | типизированные `Result` [КОД] |
| Привязки | — (Wire core-crypto: UniFFI поверх OpenMLS) [ИСТ] | — | `mls-rs-uniffi`, `mls-rs-ffi` [КОД] |
| Продакшен | Wire, XMTP [ИСТ] | Discord DAVE [ИСТ]; Webex — [НЕ ПРОВ] | [НЕ ПРОВ] |

---

## 3. MLSpp — подробно (`cisco/mlspp`, `fc724c3`, 2026-09-21)

### 3.1 Полнота и TreeKEM
- **Структура** [КОД]: `include/mls/{state,treekem,key_schedule,messages,session,credential}.h`, `lib/{hpke,tls_syntax,mls_vectors,mls_ds}`.
  Реализованы:
  - Add, Update, Remove, PSK, ReInit, External Init (внешний Commit), External Senders;
  - TreeKEM с parent hash;
  - Light MLS (2024).
- **PCS** — через UpdatePath в Commit, как требует RFC.
- **Модель API** [КОД]: `State` — значение. Операция возвращает новое `State`, старое остаётся. Удобно для откатов при
  отказе DS.

### 3.2 Наборы шифров [КОД]
- **Классика:** `include/mls/crypto.h` — `0x0001`–`0x0007`, все из RFC 9420.
- **PQ:**
  - `MLKEM768X25519_AES256GCM_SHA384_Ed25519 = 0x0008`;
  - `MLKEM768P256_AES256GCM_SHA384_P256 = 0x0009`;
  - `MLKEM1024P384_AES256GCM_SHA384_P384 = 0x000a`;
  - добавлены в #456 (2025-11-24).
- **HPKE KEM** (`lib/hpke/include/hpke/hpke.h`): `MLKEM768_X25519 = 0x647a`. Гибрид в `hybrid_kem.cpp` — склейка X-Wing:
  - метка `\.//^\`;
  - SHA3-256(ss_pq ‖ ss_t ‖ ct_t ‖ ek_t ‖ метка);
  - ключи через SHAKE256.

### 3.3 Криптобиблиотека и PQ [КОД]
- **Выбор бэкенда** (`lib/hpke/CMakeLists.txt`):
  - OpenSSL ≥ 3.5 → `WITH_PQ` (встроенный ML-KEM);
  - OpenSSL 3.0–3.4 → без PQ;
  - OpenSSL 1.1.1 → PQ через **liboqs**;
  - **BoringSSL → PQ не собирается.**
- **Прочие зависимости:** nlohmann::json (header-only), Catch2 для тестов.

### 3.4 Качество валидации [КОД]
- **`State::validate_tree()`** при неполном дереве возвращает `true` без проверок:
  «TODO(RLB) We can in fact verify that the leaf node signatures are valid» (`src/state.cpp:78`). Это осознанно для
  Light MLS, но ответственность переходит к приложению.
- **«TODO(RLB) Verify the lifetime field»** (`state.cpp:1739`): срок действия LeafNode из Update/Commit не проверяется
  (для KeyPackage проверка есть, `:479`).
- **«TODO(RLB) Verify that Remove is properly formed»** во внешнем Commit (`state.cpp:2187`). RFC требует, чтобы такой
  Remove удалял прежнюю версию самого присоединяющегося.
  - OpenMLS это правило тоже не проверяет сам: ValSem242 — только белый список типов предложений.
  - **В обоих случаях это проверка приложения.** Для сценария PEACE «восстановление устройства внешним Commit» её
    пишем мы.
- **Исправления 2024 года:** неверный parent hash при пустом левом поддереве (#430) и валидация ожидаемых типов
  предложений внешних отправителей (#429). Вторая — по времени совпадает с аудитом DAVE.

### 3.5 Аудит, уязвимости, сопровождение [ИСТ, КОД]
- **Отдельного аудита MLSpp нет.** Аудит Discord DAVE (Trail of Bits, 2024: 11 находок, 4 High) включал High-находку
  «commit leaf nodes not validated by the mlspp library».
- **Нет SECURITY.md и нет GitHub-advisory.** Один тег `v0.1.0`, релизов нет.
- **С 2025-11 — 18 коммитов;** с 2024 основной автор один (Richard Barnes, 13 коммитов).

### 3.6 Android NDK, arm64 и x86_64 [КОД, ОЦЕНКА]
- **В CI MLSpp Android нет.** Сборка возможна: CMake-тулчейн NDK и C++17.
  - Но для PQ нужен **OpenSSL 3.5, кросс-собранный под arm64-v8a и x86_64** (`Configure android-arm64`), закреплённый
    и обновляемый нами.
  - Без PQ — BoringSSL, но тогда PQ нет вовсе.
- **C++ рантайм** — §7.

### 3.7 Стабильная C ABI-обёртка [ОЦЕНКА]
Возможна. Но каждая функция обязана:
- ловить все исключения (`catch (...)`) — исключение через cgo-границу означает аварию;
- сериализовать `State` в байты и обратно — у MLSpp это есть через `tls_syntax`;
- не отдавать C++-объекты наружу.

---

## 4. OpenMLS — подробно (`openmls/openmls`, `28369d5`, 2026-10-28; `openmls` 0.9.0)

- **Полнота** [КОД]: полный жизненный цикл, External Commit, PSK, ReInit. 43 правила ValSem, сверяемые с RFC. Есть
  `fuzz/`, `interop_client/` и пример `delivery-service/`.
- **Наборы шифров** [КОД] (`traits/src/types.rs`):
  - классика `0x0001`–`0x0007`;
  - PQ за флагом `draft-ietf-mls-pq-ciphersuites`:
    - `MLS_128_MLKEM768X25519_AES128GCM_SHA256_Ed25519 = 0x004F` («TBD1 (provisional code point)»);
    - `MLS_128_MLKEM768X25519_AES256GCM_SHA384_Ed25519 = 0x004E` («TBD2»);
    - `MLS_256_XWING_CHACHA20POLY1305_SHA256_Ed25519 = 0x004D` («X-WING KEM draft-01»);
    - `0x0906` (ML-KEM1024 + ML-DSA87);
    - `0xF050`/`0xF051` («custom provisional»);
  - HPKE KEM `XWingKemDraft6 = 0x647a`.
- **Провайдеры** [КОД]:
  - `openmls_libcrux_crypto`: libcrux, hpke-rs — X-Wing есть;
  - `openmls_rust_crypto`: RustCrypto — X-Wing и P-256-гибриды есть;
  - C-зависимостей в этих крейтах нет. `ring` и `aws-lc-sys` в `Cargo.lock` рабочей области — от `sqlx` и тестов.
- **Аудит и уязвимости** [ИСТ, КОД]:
  - SRLabs 2026: 8 находок, 1 High («improper authentication of MACs»);
  - GHSA в CHANGELOG:
    - проверка длины тега, 0.7.2/0.8.0;
    - повтор поколения при неудачной расшифровке;
    - воскрешение удалённого листа во внешнем Commit;
    - рекурсия расширений;
    - out-of-bounds в десериализации;
  - обновления зависимостей по GHSA libcrux и hpke-rs.
- **Хранилище** [КОД]: трейт `StorageProvider` (~50 методов, с версией схемы). GHSA-p276 показывает, что порядок
  записи состояния — место ошибок; для PEACE транзакционность обеспечиваем сами (§11).

---

## 5. mls-rs — подробно (`awslabs/mls-rs`, `6c819ef`, 2026-11-02; `mls-rs` 0.57.0)

- **Аудит:** «has not yet received a full security audit by a 3rd party» [ИСТ].
- **Провайдеры** [КОД]: `mls-rs-crypto-awslc` (AWS-LC: `aws-lc-rs =1.18.1`, `aws-lc-sys`), OpenSSL, RustCrypto
  (эксперимент), CryptoKit, WebCrypto.
- **PQ** [КОД]:
  - `ML_KEM_512/768/1024 = 65001/65002/65003`;
  - `ML_KEM_768_X25519 = 65100` (`mls-rs-core/src/crypto/cipher_suite.rs`) — частные номера;
  - X-Wing (`kem_combiner/xwing.rs`) подключён только в провайдере AWS-LC.
- **Привязки:** `mls-rs-uniffi` (Kotlin/Swift), `mls-rs-ffi` [КОД].
- **Вывод:** технически сильный резерв, но аудита нет, а PQ требует сборки AWS-LC (C) под Android.

---

## 6. Другие найденные реализации MLS

| Реализация | Язык | Почему не в финальном сравнении |
|---|---|---|
| BouncyCastle `bcmls` | Java | только JVM — криптография ушла бы из Core; CVE 2026 (знаковый `leaf_index`, непривязка X.509 к ключу листа) [ИСТ] |
| mls-kotlin | Kotlin | ~20 коммитов; автор перечисляет недостающие части RFC; релизов нет [ИСТ] |
| DotnetMls | C# | 0.1.0-beta, .NET 9 — вне стека [ИСТ] |
| ts-mls | TypeScript | вне стека [ИСТ] |
| Go-реализации | Go | разобраны в `e2ee-architecture-decision-research.md` §4: не готовы |
| Wire core-crypto | Rust | обёртка над OpenMLS, а не отдельная реализация — пример UniFFI-интеграции |
| На чистом C | — | реализаций MLS не найдено |

---

## 7. Android-интеграция

**Факты по текущему APK PEACE** (`readelf`, arm64-v8a) [КОД]:
| Библиотека | Размер | C++ рантайм |
|---|---|---|
| `libjingle_peerconnection_so.so` (WebRTC) | 12,3 МБ | `libc++` статически внутри; `libc++_shared` не нужен; символы `std::` не экспортируются |
| `libphoton_core.so` (Go) | 11,1 МБ | C++ нет |

| | A: OpenMLS | B: MLSpp | C: mls-rs |
|---|---|---|---|
| Тулчейн | cargo + цели `aarch64-linux-android`, `x86_64-linux-android` (+ cargo-ndk) | CMake + NDK + **OpenSSL 3.5 под обе ABI** | cargo + NDK + сборка AWS-LC (cmake, C/asm) для PQ |
| C++ рантайм | не нужен | второй статический `libc++` в процессе (первый — в WebRTC): по NDK статический рантайм допустим только при одной библиотеке с C++; иначе — строгая изоляция символов и никаких C++-объектов и исключений через границу [ИСТ: NDK «Static runtimes», «One STL per app»] | не нужен |
| Прирост `.so` | ~1–2 МБ на ABI [ОЦЕНКА] | ~3–5 МБ на ABI (MLSpp + `libcrypto` 3.5) [ОЦЕНКА] | ~2–4 МБ на ABI (с AWS-LC) [ОЦЕНКА] |
| Время сборки | среднее (Rust release) | высокое (OpenSSL + C++) | высокое (AWS-LC) |

**Альтернатива — отдельный JNI-компонент на Android** (как Wire: OpenMLS + UniFFI в Kotlin). Отклонена:
- E2EE ушло бы из Photon Core;
- iOS и Desktop повторяли бы реализацию;
- граница доверия раздвоилась бы: Core пересылает, Kotlin шифрует.

Допустима только как запасной путь, если cgo + Rust окажется несобираемым.

---

## 8. Go-интеграция (Photon Core)

Все варианты: `services/e2ee` (Go) → cgo → `adapters/openmls|mlspp|mlsrs` (C ABI) → библиотека. Сервер Photon
MLS-библиотеку не подключает: это недоверенный DS, ему нужны только заголовок конверта и порядок. Поэтому выбор
сервер не затрагивает.

| | A: OpenMLS | B: MLSpp | C: mls-rs |
|---|---|---|---|
| Linux (тесты Core) | cargo staticlib → cgo | CMake static + `libcrypto` → cgo | cargo staticlib (+ AWS-LC) |
| Память | Rust владеет состоянием; C ABI — непрозрачные дескрипторы + буферы с явным освобождением | то же; плюс копии `State` на каждую операцию | как A |
| Ошибки | `Result` → числовой код + сообщение без секретов | **исключения** → обязательный `catch (...)` в каждой функции | как A |
| Паника/аварии | `catch_unwind` на границе; Rust ≥ 1.81 прерывает процесс при раскрутке через `extern "C"` [ИСТ: Rust 1.81] | необработанное исключение — аварийное завершение | как A |
| Потоки | группа без `Sync` → мьютекс на группу в Go; хранилище — через обратные вызовы или снимок | `State` — значение; мьютекс на разговор | как A |
| Стабильность ABI | своя C-прослойка; версия OpenMLS закрыта внутри | своя C-прослойка | своя, или готовая `mls-rs-ffi` |
| Отладка | два рантайма (Go + Rust), символы Rust в tombstone | Go + C++ + OpenSSL | Go + Rust + C (AWS-LC) |
| Обновления | `cargo update` в закреплённом `Cargo.lock`; CHANGELOG с GHSA | обновлять MLSpp (без релизов) **и** OpenSSL самим | `cargo update` + AWS-LC |
| Риск на границе языков | средний | **высокий** (исключения, второй STL, OpenSSL) | средний |

---

## 9. Безопасность и зрелость (итог)

1. **OpenMLS:**
   - независимый аудит библиотеки;
   - зрелый процесс GHSA с разбором последствий;
   - систематическая валидация (ValSem);
   - формально верифицированные примитивы (libcrux);
   - фаззинг в репозитории.
2. **MLSpp:**
   - реальная эксплуатация (Discord DAVE; Webex — [НЕ ПРОВ]) и эталонный клиент interop;
   - но нет собственного аудита и процесса уведомлений;
   - открытые TODO валидации;
   - низкая активность и один основной сопровождающий;
   - безопасность PQ зависит от свежего OpenSSL, который сопровождаем мы.
3. **mls-rs:** качественный код и сильный сопровождающий (AWS), но без аудита — ниже OpenMLS.

Соответствие RFC и наличие векторов **не** использовались как доказательство безопасности. Решающие факторы:
аудит, процесс уязвимостей, найденные в коде пробелы, цепочка зависимостей.

---

## 10. Постквантовая поддержка

**Спецификация** [ИСТ]: `draft-ietf-mls-pq-ciphersuites-07` (2026-11-01). Передан в IESG («Publication Requested»),
значения — **запрошенные**, не присвоенные.

| Значение | Набор | KEM |
|---|---|---|
| `0x0010` | MLS_128_MLKEM768X25519_AES128GCM_SHA256_Ed25519 | `0x647a` |
| `0x0011` | MLS_128_MLKEM768X25519_AES256GCM_SHA384_Ed25519 | `0x647a` |
| `0x0012`/`0x0013` | ML-KEM768 + P-256 | `0x0050` |
| `0x0014` | ML-KEM1024 + P-384 | `0x0051` |
| `0x0015`–`0x0017` | чистые ML-KEM, классические подписи | `0x0041`/`0x0042` |
| `0x0020`–`0x0022` | ML-DSA-подписи (`0x0020` — гибрид X25519 + ML-DSA44) | — |

**Фактическая поддержка** [КОД]:
| | Гибрид ML-KEM768 + X25519 (KEM `0x647a`) | Номер набора | Статус |
|---|---|---|---|
| Черновик-07 | AES128/SHA256 и AES256/SHA384 | `0x0010` / `0x0011` | запрошены |
| OpenMLS | оба | `0x004F` / `0x004E` | «provisional», за флагом |
| MLSpp | только AES256/SHA384 | `0x0008` | частный; требует OpenSSL ≥ 3.5 или liboqs |
| mls-rs | — | `65100` | частный; только AWS-LC |

**Разрешение путаницы из прежнего отчёта:**
- `0x004F` — действительно номер OpenMLS для `MLS_128_MLKEM768X25519_AES128GCM_SHA256_Ed25519`, но **временный**;
- актуальный черновик запрашивает для этого набора `0x0010`;
- сам KEM (X-Wing, `0x647a`) у OpenMLS, MLSpp и черновика один и тот же;
- набор `0x004D` в OpenMLS — устаревший X-Wing draft-01, использовать нельзя.

**Тестовые векторы:**
- официальные векторы MLS (`mlswg/mls-implementations`, обновлены 2025-11-30) покрывают **только наборы 1–7** [КОД];
- для PQ-наборов MLS векторов нет — корректность держится на векторах X-Wing и HPKE в провайдерах [НЕ ПРОВ по
  провайдерам].

**Подписи** во всех гибридах с Ed25519 классические: PQ защищает конфиденциальность («собери сейчас — расшифруй
потом»), но не аутентичность.

**Для PEACE:**
- до публикации RFC и выхода OpenMLS с номером `0x0010` — разработка на `0x0001`;
- **решение владельца:** выпускать ли релиз на `0x0001` с плановым ReInit на `0x0010` или дождаться `0x0010`;
- использовать временный `0x004F` в production не рекомендую: после смены номера OpenMLS потребуется миграция групп.

---

## 11. Архитектурные схемы интеграции

```
Вариант A (рекомендован)
Android-peace ─JNI─ libphoton_jni.so ─ libphoton_core.so ┬ Go: dispatcher, services/e2ee (DS-порядок, журнал устройств)
                                                          └ cgo → libopenmls_photon.a (Rust: C-прослойка → OpenMLS + libcrux)
Photon Server (Go): недоверенный DS — KeyPackage, конверты MLS, порядок по seq, GroupInfo; без MLS-библиотеки.

Вариант B
… libphoton_core.so ┬ Go
                    └ cgo → libmlspp_photon.a (C++: catch-all C-прослойка → MLSpp) + libcrypto.a (OpenSSL 3.5) + libc++_static

Вариант C
… libphoton_core.so ┬ Go
                    └ cgo → libmlsrs_photon.a (Rust → mls-rs + mls-rs-crypto-awslc → aws-lc-sys)
```

**Одинаково для всех вариантов** — это обвязка, её пишем мы.
- **Конфликтующие Commit.** DS принимает только Commit для текущей эпохи; остальные отклоняет. Автор применяет свой
  Commit лишь после подтверждения DS: OpenMLS — `merge_pending_commit` / `clear_pending_commit`, MLSpp — сохраняет
  старый `State`.
- **Порядок.** Применять строго по `seq` разговора; сообщения будущей эпохи держать в очереди до её Commit.
- **Повторная доставка.** Дедупликация по `seq` DS до библиотеки; повтор поколения библиотека отвергает (OpenMLS после
  GHSA-p276 — без порчи состояния).
- **Восстановление после перезапуска.** Состояние группы и отметка «применено до `seq` N» — в одной транзакции bbolt,
  значения зашифрованы `ports.Crypto`. Для OpenMLS: `StorageProvider` пишет в буфер транзакции, фиксация — одним
  `Update`.
- **Офлайн.** DS хранит конверты; клиент догоняет по `seq`. Отставший на много эпох — External Commit по GroupInfo,
  с проверкой «Remove — только себя» в приложении (§3.4).
- **Отзыв устройства.** Remove с другого устройства во всех группах. Отозванное не может прочитать новое: новая эпоха
  выводится из UpdatePath, недоступного удалённому листу. Свойство MLS, одинаковое для всех библиотек.

---

## 12. Риски и ограничения

| Риск | A | B | C |
|---|---|---|---|
| Rust-тулчейн в сборке Core | да | — | да |
| C++ рантайм и второй STL в процессе | — | **да** | — |
| Свой OpenSSL под Android | — | **да** (для PQ) | AWS-LC (для PQ) |
| Нет аудита библиотеки | — | да (только косвенно, через DAVE) | да |
| API 0.x, ломающие изменения | да | нет релизов вовсе | да |
| Временные или частные PQ-номера | да (`0x004F`) | да (`0x0008`) | да (`65100`) |
| Своя обвязка (DS, журнал устройств, транзакции, External Commit) | да | да | да |

Не проверено (нужен прототип — §13):
- реальные размеры `.so`;
- кросс-сборка libcrux под NDK;
- поведение `catch_unwind` на cgo-границе;
- совместимость X-Wing OpenMLS и MLSpp на практике.

---

## 13. Окончательная рекомендация

**Вариант A: Photon Core (Go) → cgo → C ABI → OpenMLS (Rust), провайдер `openmls_libcrux_crypto`.** Классический набор
`0x0001` до появления в OpenMLS номера `0x0010`; PQ-переход — решение ADR.

Ответы:
- **Остаётся ли OpenMLS лучшим выбором?** Да. Это единственная из трёх библиотек с независимым аудитом и публичным
  процессом уязвимостей. Её PQ — на чистом Rust и формально верифицированных примитивах. Нативных зависимостей в
  нужных крейтах нет.
- **Может ли MLSpp заменить его без существенной потери безопасности?** Нет:
  - у MLSpp нет собственного аудита и процесса уведомлений;
  - в коде открытые TODO валидации (lifetime, неполное дерево, внешний Remove);
  - один основной сопровождающий и низкая активность;
  - нет релизов;
  - PQ требует OpenSSL ≥ 3.5, который под Android сопровождали бы мы;
  - C++ рантайм рядом с WebRTC противоречит рекомендации NDK.

  Его сильные стороны — эксплуатация в Discord DAVE и удобная модель неизменяемого `State`. Этого недостаточно.
- **Есть ли более подходящий вариант?** Нет. mls-rs — без аудита и с PQ только через AWS-LC; остальные незрелы или
  вне стека.
- **Стоит ли добавлять C++ в Photon Core ради MLS?** Нет. Выигрыш «привычной» сборки C/C++ съедают: исключения на
  границе, второй статический `libc++`, собственный OpenSSL для PQ.
- **Наименьший долгосрочный технический риск?** Вариант A:
  - одна Rust-зависимость с аудитом и предсказуемым обновлением через `Cargo.lock`;
  - стандартный протокол, позволяющий позже заменить реализацию за тем же портом;
  - никаких C++ и OpenSSL в цепочке.

  Главный оставшийся риск — наша обвязка (DS, журнал устройств, транзакционность). Он одинаков для всех вариантов и не
  зависит от выбора библиотеки.

Первая практическая проверка — тот же прототип, что в `e2ee-architecture-decision-research.md` §10 п. 1. Нужны
разрешения на установку Rust-тулчейна и запуск стороннего кода. Прототип проверит то, что здесь помечено [ОЦЕНКА] и
[НЕ ПРОВ].

---

## 14. Ссылки

**Спецификации**
- RFC 9420: https://www.rfc-editor.org/rfc/rfc9420 ; RFC 9750: https://www.rfc-editor.org/rfc/rfc9750
- draft-ietf-mls-pq-ciphersuites-07 (значения §10): https://datatracker.ietf.org/doc/draft-ietf-mls-pq-ciphersuites/
- Официальные векторы, interop и список реализаций: https://github.com/mlswg/mls-implementations (`2034fe7`)

**Исходники (проверенные коммиты)**
- MLSpp: https://github.com/cisco/mlspp (`fc724c3`): `include/mls/crypto.h`, `lib/hpke/include/hpke/hpke.h`,
  `lib/hpke/src/hybrid_kem.cpp`, `lib/hpke/src/mlkem.cpp`, `lib/hpke/CMakeLists.txt`, `src/state.cpp`
- OpenMLS: https://github.com/openmls/openmls (`28369d5`): `traits/src/types.rs`, `openmls/src/group/public_group/validation.rs`,
  `libcrux_crypto`, `openmls_rust_crypto`, `CHANGELOG.md`
- mls-rs: https://github.com/awslabs/mls-rs (`6c819ef`): `mls-rs-core/src/crypto/cipher_suite.rs`,
  `mls-rs-crypto-hpke/src/kem_combiner/xwing.rs`, `mls-rs-crypto-awslc`

**Аудиты и уведомления**
- OpenMLS, SRLabs (анонс 27.05.2026): https://blog.openmls.tech/
- Discord DAVE / MLSpp, Trail of Bits 2024: https://trailofbits.com/library/discord-dave-2024/
- BouncyCastle MLS: https://downloads.bouncycastle.org/java/docs/bcmls-jdk18on-javadoc/org/bouncycastle/mls/package-summary.html ;
  https://www.suse.com/security/cve/CVE-2026-71885.html

**Платформа**
- Android NDK, C++ runtime («Static runtimes», «One STL per app»): https://developer.android.com/ndk/guides/cpp-support

**Прочие реализации**
- mls-kotlin: https://github.com/Traderjoe95/mls-kotlin ; DotnetMls: https://www.nuget.org/packages/DotnetMls/ ;
  Wire core-crypto: https://github.com/wireapp/core-crypto/

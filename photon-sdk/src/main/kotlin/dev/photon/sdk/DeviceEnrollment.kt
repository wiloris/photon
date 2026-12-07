package dev.photon.sdk

import java.time.Duration
import java.time.Instant
import java.util.Base64
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put

/**
 * Вход у IdP — платформенный механизм (Credential Manager, браузер, системный аккаунт), не SDK. Обязан запросить
 * id_token **ровно с этим nonce** (ADR-138): токен без него сервер отвергнет.
 */
public fun interface OidcProvider {
    /** id_token для [nonce]; блокирующий вызов (платформа сама решает, как показать вход). */
    public fun idToken(nonce: String): String
}

/**
 * Отказ входа у IdP — общий для платформенных провайдеров (Android Credential Manager, системный браузер), чтобы
 * приложение различало случаи без знания платформы. [DeviceEnrollment] пропускает их наружу как есть: до отправки
 * 830 ничего не зафиксировано, повтор безопасен.
 */
public sealed class OidcException(message: String, cause: Throwable? = null) : RuntimeException(message, cause) {
    /** Пользователь отменил вход. */
    public class Cancelled(cause: Throwable? = null) : OidcException("вход отменён пользователем", cause)

    /** На устройстве нет подходящего аккаунта. */
    public class NoAccount(cause: Throwable? = null) : OidcException("нет аккаунта для входа", cause)

    /** Платформенный механизм входа недоступен или не настроен (Play Services, браузер). */
    public class Unavailable(message: String, cause: Throwable? = null) : OidcException(message, cause)

    /** Иной отказ: ответ IdP не разбирается, проверка токена не прошла, сбой обмена. */
    public class Failed(message: String, cause: Throwable? = null) : OidcException(message, cause)
}

/** Состояние регистрации ключа инстанса на сервере (ADR-139). */
public data class EnrollmentStatus(
    public val status: String,
    public val photonId: String? = null,
    public val deviceId: String? = null,
    public val pendingId: String? = null,
    public val code: String? = null,
    public val expiresAt: String? = null,
    public val revoked: Int = 0,
    public val recovered: Boolean = false,
    public val recoveryPublic: String? = null,
) {
    public val enrolled: Boolean get() = status == ENROLLED
    public val pending: Boolean get() = status == PENDING

    public companion object {
        public const val ENROLLED: String = "enrolled"
        public const val PENDING: String = "pending"
        public const val NONE: String = "none"
    }
}

/** Устройство аккаунта (1200). */
public data class AccountDevice(val deviceId: String, val name: String, val current: Boolean)

/** Ожидающая регистрация (1200); [code] пользователь сверяет с кодом на новом устройстве. */
/**
 * Ожидающая регистрация. [publicKey] — ключ нового устройства (base64, ADR-148): подтверждающее устройство вносит
 * его в журнал устройств; код ядро вычисляет из него само (действие 842). null — сервер ключа не отдал.
 */
public data class PendingDevice(
    val pendingId: String,
    val name: String,
    val code: String,
    val expiresAt: String,
    val publicKey: String? = null,
)

/** Отказ сервера с его кодом: `challenge_invalid`, `token_used`, `invalid_id_token`, `enroll_limit`, … */
public class EnrollmentRejectedException(public val code: String?) : RuntimeException("сервер отверг регистрацию: $code")

/** Ожидание подтверждения не дождалось результата за отведённое время; [last] — последнее состояние. */
public class EnrollmentTimeoutException(public val last: EnrollmentStatus) : RuntimeException("подтверждение не получено за отведённое время")

/** Ожидание подтверждения отменено вызывающим. */
public class EnrollmentCancelledException : RuntimeException("ожидание подтверждения отменено")

/**
 * Ожидающая регистрация кончилась без подтверждения — отклонена с другого устройства или истекла (сервер
 * отвечает на 832 `none`). Наследник [IllegalStateException]: прежде [DeviceEnrollment.awaitApproval] бросал
 * именно его, и вызывающий, ловящий [IllegalStateException], ловит и этот тип.
 */
public class EnrollmentPendingEndedException : IllegalStateException("ожидающая регистрация отклонена или истекла")

/** id_token выпущен не для этой операции (nonce) или истёк: на сервер не отправлен. */
public class NonceMismatchException : RuntimeException("id_token выпущен не для этой операции (nonce или срок)")

/**
 * Исход регистрации неизвестен (обрыв после отправки), и проверить его не удалось. До успешного [status] ничего
 * не повторять: регистрация могла быть зафиксирована.
 */
public class EnrollmentOutcomeUnknownException(cause: Throwable) :
    RuntimeException("исход регистрации неизвестен — проверьте status() до повтора", cause)

/**
 * Регистрация не зафиксирована (исход был неизвестен, сервер подтвердил `none`). Повтор безопасен, но требует
 * нового входа у IdP — его решает приложение.
 */
public class EnrollmentNotCommittedException(cause: Throwable) :
    RuntimeException("регистрация не зафиксирована — повтор требует нового входа", cause)

/**
 * Жизненный цикл регистрации и восстановления устройства в Photon Server (ADR-136/138/139) поверх локальных
 * действий ядра 830–832 и действий 1200–1203. Та же логика, что `photon-core/services/enrollment` (Go):
 *
 *  1. состояние (832) — уже зарегистрирован или ожидает: без нового входа у IdP;
 *  2. challenge (831) → вход у IdP с nonce ([OidcProvider]) → проверка nonce и exp до отправки → 830;
 *  3. неопределённый исход 830 — разрешается 832, а не повтором вслепую.
 *
 * Операции одного экземпляра сериализуются: параллельные [recover] одного клиента — одно восстановление.
 * Клиент создаётся с [BridgeConfig.device] и [TlsConfig.trust]; ключ — [DeviceKeys.create].
 */
public class DeviceEnrollment(
    private val client: PhotonClient,
    private val oidc: OidcProvider,
    private val deviceName: String,
) {
    private val lock = Any()

    /** Сбой самого вызова (сеть, инстанс) — не ответ сервера: для 830 исход неизвестен. */
    private class CallFailed(cause: Throwable) : RuntimeException(cause)

    private fun call(action: Int, payload: JsonObject): JsonObject {
        val response = try {
            client.sendAction(action, payload.toString())
        } catch (e: RuntimeException) {
            throw CallFailed(e)
        }
        return when (val r = response) {
            is PhotonResponse.Ok -> r.data?.let { d ->
                runCatching { Json.parseToJsonElement(d) as? JsonObject }.getOrNull()
                    ?: throw IllegalStateException("ответ $action: data не объект: $d")
            } ?: JsonObject(emptyMap())
            is PhotonResponse.Rejected -> throw EnrollmentRejectedException(r.error)
            is PhotonResponse.Unrecognized -> throw IllegalStateException("ответ $action не разбирается: ${r.raw}")
        }
    }

    /** Состояние регистрации на сервере (832). */
    public fun status(): EnrollmentStatus = unwrap { parseStatus(call(ACTION_STATUS, JsonObject(emptyMap()))) }

    /** Наружу — исходное исключение вызова (как у [PhotonClient.sendAction]), а не внутренняя обёртка. */
    private inline fun <T> unwrap(f: () -> T): T = try {
        f()
    } catch (e: CallFailed) {
        throw (e.cause as? RuntimeException) ?: e
    }

    /** Регистрация: первое устройство аккаунта — enrolled; иначе pending (подтверждается с существующего). */
    public fun enroll(): EnrollmentStatus = unwrap { run(recover = false) }

    /** Явный вход через IdP, в том числе уже зарегистрированным ключом устройства. */
    public fun enrollWithIdentity(): EnrollmentStatus = unwrap { run(recover = false, requireIdentity = true) }

    /** The chooser may select an account whose device key lives in another local workspace. */
    public fun signIn(lookupOnly: () -> Boolean): EnrollmentStatus = unwrap {
        run(recover = false, requireIdentity = true, lookupOnly = lookupOnly)
    }

    /** Восстановление при потере всех устройств: прежние отзываются. Уже зарегистрированный ключ не восстанавливается. */
    public fun recover(): EnrollmentStatus = unwrap { run(recover = true) }

    /** Явный вход для восстановления. Уже зарегистрированный ключ проходит обычный вход через IdP. */
    public fun recoverWithIdentity(): EnrollmentStatus = unwrap { run(recover = true, requireIdentity = true) }

    private fun run(recover: Boolean, requireIdentity: Boolean = false, lookupOnly: (() -> Boolean)? = null): EnrollmentStatus = synchronized(lock) {
        val st = if (!requireIdentity || recover) status() else null
        if (!requireIdentity) {
            checkNotNull(st)
            if (st.enrolled || (st.pending && !recover)) return st
        }
        val recoverAccount = recover && st?.enrolled != true
        var routed = lookupOnly != null
        val ch = if (routed) {
            try { call(ACTION_CHALLENGE, buildJsonObject { put("sign_in", true) }) }
            catch (e: EnrollmentRejectedException) {
                if (e.code != "invalid_payload" && e.code != "unsupported_action") throw e
                routed = false
                call(ACTION_CHALLENGE, buildJsonObject { put("recover", false) })
            }
        } else call(ACTION_CHALLENGE, buildJsonObject {
            put("recover", recoverAccount)
            if (recoverAccount) put("protected_recovery", true)
        })
        if (recoverAccount && ch.str("recovery_finalize") != "1") {
            throw EnrollmentRejectedException("recovery_unavailable")
        }
        if (recoverAccount && ch.str("recovery_proof") != "1") {
            throw EnrollmentRejectedException("recovery_proof_required")
        }
        val challenge = ch.str("challenge") ?: error("831 без challenge")
        val nonce = ch.str("nonce") ?: error("831 без nonce")
        val token = oidc.idToken(nonce)
        checkToken(token, nonce, Instant.now())
        val lookup = lookupOnly?.invoke() == true
        val supportsRouting = routed && ch.str("account_routing") == "1"
        if (lookup && !supportsRouting) throw EnrollmentRejectedException("account_routing_unavailable")
        val req = buildJsonObject {
            if (recoverAccount) put("protected_recovery", true)
            if (supportsRouting) put("sign_in", true)
            if (lookup) put("lookup_only", true)
            if (lookup && ch.str("lookup_retry") == "1") put("lookup_retry", true)
            put("id_token", token); put("name", deviceName); put("recover", recoverAccount); put("challenge", challenge)
        }
        val out = try {
            call(ACTION_ENROLL, req)
        } catch (e: CallFailed) {
            // 832 не доказывает, что сервер принял только что выбранную личность.
            if (requireIdentity) throw EnrollmentOutcomeUnknownException(e.cause ?: e)
            // Исход неизвестен: не повторять вслепую — спросить сервер.
            val resolved = try { status() } catch (s: Exception) { throw EnrollmentOutcomeUnknownException(e.cause ?: e) }
            if (resolved.status == EnrollmentStatus.NONE) throw EnrollmentNotCommittedException(e.cause ?: e)
            return resolved
        }
        parseStatus(out)
    }

    /**
     * Ждать подтверждения ожидающей регистрации: опрос 832 раз в [every], не дольше [timeout].
     *
     * - enrolled — возвращается состояние (один раз; после него опросов нет);
     * - регистрация отклонена или истекла (none) — [EnrollmentPendingEndedException] (это [IllegalStateException]);
     * - время вышло — [EnrollmentTimeoutException] с последним полученным состоянием; если срок вышел на сбое
     *   опроса, сбой — в `cause`; если не было ни одного ответа — наружу сам сбой;
     * - [isCancelled] вернул true — [EnrollmentCancelledException] (проверяется не реже раза в 50 мс);
     * - поток прерван — [InterruptedException], флаг прерывания восстановлен.
     *
     * Временный сбой опроса ожидание не обрывает (прежде обрывал первый же — 15 минут ожидания кончались
     * на одной потере пакета). Временные: сбой вызова `TIMEOUT` и `NOT_CONNECTED`, отказ сервера `unavailable`;
     * `INTERNAL` — не больше [MAX_INTERNAL_IN_ROW] подряд: в Core это и неклассифицированный сетевой сбой,
     * и дефект развёртывания, который повтором не лечится. Остальное — постоянное, наружу сразу. После сбоя
     * пауза растёт (`every·2^k`, не больше [MAX_BACKOFF]) с джиттером, но не короче [every]; общий
     * [timeout] не продлевается.
     *
     * [every] и [timeout] обязаны быть положительными: нулевой интервал означал бы опрос без пауз.
     */
    @JvmOverloads
    public fun awaitApproval(every: Duration, timeout: Duration, isCancelled: () -> Boolean = { false }): EnrollmentStatus {
        require(!every.isNegative && !every.isZero) { "интервал опроса должен быть положительным: $every" }
        require(!timeout.isNegative && !timeout.isZero) { "таймаут должен быть положительным: $timeout" }
        val deadline = System.nanoTime() + timeout.toNanos()
        var last: EnrollmentStatus? = null
        var failures = 0
        var internalInRow = 0
        while (true) {
            if (isCancelled()) throw EnrollmentCancelledException()
            val st = try {
                status()
            } catch (e: RuntimeException) {
                when (pollFailure(e)) {
                    PollFailure.PERMANENT -> throw e
                    PollFailure.INTERNAL -> if (++internalInRow > MAX_INTERNAL_IN_ROW) throw e
                    PollFailure.TRANSIENT -> internalInRow = 0
                }
                failures++
                pause(backoff(every, failures), deadline, isCancelled)
                if (System.nanoTime() >= deadline) throw timedOut(last, e)
                continue
            }
            failures = 0
            internalInRow = 0
            last = st
            if (st.enrolled) return st
            if (st.status == EnrollmentStatus.NONE) throw EnrollmentPendingEndedException()
            pause(every.toNanos(), deadline, isCancelled)
            if (System.nanoTime() >= deadline) throw EnrollmentTimeoutException(st)
        }
    }

    private enum class PollFailure { TRANSIENT, INTERNAL, PERMANENT }

    private fun pollFailure(e: RuntimeException): PollFailure = when {
        e is EnrollmentRejectedException -> if (e.code == SERVER_UNAVAILABLE) PollFailure.TRANSIENT else PollFailure.PERMANENT
        else -> when (callFailureOf(e)) {
            CallFailure.TRANSIENT -> PollFailure.TRANSIENT
            CallFailure.INTERNAL -> PollFailure.INTERNAL
            CallFailure.OTHER -> PollFailure.PERMANENT
        }
    }

    private fun timedOut(last: EnrollmentStatus?, cause: RuntimeException): RuntimeException =
        if (last == null) cause else EnrollmentTimeoutException(last).apply { initCause(cause) }

    /** Пауза после [failures]-го сбоя подряд, нс: экспоненциально до [MAX_BACKOFF], джиттер 50–100 %, не короче [every]. */
    private fun backoff(every: Duration, failures: Int): Long {
        val base = every.toNanos().toDouble() * (1L shl minOf(failures - 1, 20))
        val capped = minOf(base, MAX_BACKOFF.toNanos().toDouble())
        val jittered = capped * (0.5 + 0.5 * jitter())
        return maxOf(jittered.toLong(), every.toNanos())
    }

    /** Источник джиттера в [0, 1): шов для тестов. */
    internal var jitter: () -> Double = { java.util.concurrent.ThreadLocalRandom.current().nextDouble() }

    /** Ждать [nanos], не дольше [deadline]; отмена — не реже раза в 50 мс; прерывание — наружу с флагом. */
    private fun pause(nanos: Long, deadline: Long, isCancelled: () -> Boolean) {
        val until = minOf(System.nanoTime() + nanos, deadline)
        while (true) {
            val left = until - System.nanoTime()
            if (left <= 0) return
            if (isCancelled()) throw EnrollmentCancelledException()
            try {
                Thread.sleep(minOf(left / 1_000_000 + 1, 50))
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                throw e
            }
        }
    }

    /** Reauthenticate the current login method, then verify the method the user selected to link or unlink. */
    public fun changeLoginMethod(link: Boolean, current: OidcProvider, target: OidcProvider): Unit = unwrap {
        val op = if (link) "link" else "unlink"
        val ch = call(1204, buildJsonObject { put("operation", op) })
        val currentToken = current.idToken(requireNotNull(ch.str("nonce")))
        val targetToken = target.idToken(requireNotNull(ch.str("target_nonce")))
        val request = buildJsonObject {
            put("operation", op)
            put("challenge", requireNotNull(ch.str("challenge")))
            put("current_token", currentToken)
            put("target_token", targetToken)
        }
        try {
            call(1204, request)
        } catch (e: CallFailed) {
            if (ch.str("operation_receipt") != "1") throw EnrollmentOutcomeUnknownException(e.cause ?: e)
            val receipt = buildJsonObject {
                put("operation", op)
                put("challenge", requireNotNull(ch.str("challenge")))
                put("receipt", true)
            }
            val updated = try {
                call(1204, receipt)["updated"]?.jsonPrimitive?.content == "true"
            } catch (_: CallFailed) {
                false
            }
            if (!updated) throw EnrollmentOutcomeUnknownException(e.cause ?: e)
        }
        Unit
    }

    /** Устройства и ожидающие регистрации аккаунта (с зарегистрированного устройства). */
    public fun devices(): Pair<List<AccountDevice>, List<PendingDevice>> = unwrap {
        val o = call(ACTION_LIST, JsonObject(emptyMap()))
        val d = o["devices"]?.jsonArray.orEmpty().map {
            val x = it.jsonObject
            AccountDevice(x.str("device_id").orEmpty(), x.str("name").orEmpty(), x["current"]?.jsonPrimitive?.content == "true")
        }
        val p = o["pending"]?.jsonArray.orEmpty().map {
            val x = it.jsonObject
            PendingDevice(x.str("pending_id").orEmpty(), x.str("name").orEmpty(), x.str("code").orEmpty(), x.str("expires_at").orEmpty(),
                x.str("public_key"))
        }
        d to p
    }

    /** Подтвердить ожидающую регистрацию; возвращает device_id нового устройства. */
    public fun approve(pendingId: String, code: String): String = unwrap {
        call(ACTION_APPROVE, buildJsonObject { put("pending_id", pendingId); put("code", code) }).str("device_id")
            ?.takeIf { it.isNotEmpty() } ?: throw IllegalStateException("ответ 1201 без device_id")
    }

    /** Отклонить ожидающую регистрацию. */
    public fun reject(pendingId: String) {
        unwrap { call(ACTION_REJECT, buildJsonObject { put("pending_id", pendingId) }) }
    }

    /** Отозвать устройство аккаунта. */
    public fun revoke(deviceId: String) {
        unwrap { call(ACTION_REVOKE, buildJsonObject { put("device_id", deviceId) }) }
    }

    public companion object {
        internal const val ACTION_ENROLL: Int = 830
        internal const val ACTION_CHALLENGE: Int = 831
        internal const val ACTION_STATUS: Int = 832
        internal const val ACTION_LIST: Int = 1200
        internal const val ACTION_APPROVE: Int = 1201
        internal const val ACTION_REJECT: Int = 1202
        internal const val ACTION_REVOKE: Int = 1203

        /** Отказ сервера «хранилище недоступно» на 832 (photon `devices.ErrUnavailable`): временный. */
        internal const val SERVER_UNAVAILABLE: String = "unavailable"

        /** Сколько `INTERNAL` подряд терпит [awaitApproval], прежде чем считать сбой постоянным. */
        internal const val MAX_INTERNAL_IN_ROW: Int = 3

        /** Потолок паузы после сбоев опроса в [awaitApproval]. */
        internal val MAX_BACKOFF: Duration = Duration.ofSeconds(30)

        /** device_id отозванного устройства из события `devices_changed`; `null` — другое событие. */
        @JvmStatic
        public fun devicesChanged(event: PhotonEvent): String? {
            if (event !is PhotonEvent.Message || event.event != "devices_changed") return null
            val data = event.data ?: return ""
            return runCatching { Json.parseToJsonElement(data).jsonObject.str("revoked_device_id") }.getOrNull() ?: ""
        }

        private fun JsonObject.str(k: String): String? = (this[k] as? JsonPrimitive)?.takeIf { it.isString }?.content

        /** Ответ 832/830 с проверкой: известный статус, у enrolled — device_id, у pending — pending_id и code. */
        internal fun parseStatus(o: JsonObject): EnrollmentStatus {
            val revoked = (o["revoked"] as? JsonPrimitive)?.intOrNull
            val st = EnrollmentStatus(
                status = o.str("status") ?: throw IllegalStateException("ответ без status"),
                photonId = o.str("photon_id"), deviceId = o.str("device_id"), pendingId = o.str("pending_id"),
                code = o.str("code"), expiresAt = o.str("expires_at"),
                revoked = revoked ?: 0, recovered = revoked != null || o["recovered"]?.jsonPrimitive?.content == "true",
                recoveryPublic = o.str("recovery_public"),
            )
            val valid = when (st.status) {
                EnrollmentStatus.ENROLLED -> !st.deviceId.isNullOrEmpty()
                "recovering" -> !st.photonId.isNullOrEmpty() && !st.deviceId.isNullOrEmpty()
                EnrollmentStatus.PENDING -> !st.pendingId.isNullOrEmpty() && !st.code.isNullOrEmpty()
                "account" -> !st.photonId.isNullOrEmpty()
                "new_account", EnrollmentStatus.NONE -> true
                else -> false
            }
            if (!valid) throw IllegalStateException("неожиданное состояние сервера: $o")
            return st
        }

        /** До отправки: claim nonce равен nonce операции, exp — в будущем (подпись проверяет сервер). */
        internal fun checkToken(token: String, nonce: String, now: Instant) {
            val parts = token.split('.')
            if (parts.size != 3) throw NonceMismatchException()
            val claims = runCatching {
                Json.parseToJsonElement(String(Base64.getUrlDecoder().decode(parts[1]))).jsonObject
            }.getOrNull() ?: throw NonceMismatchException()
            val n = claims.str("nonce")
            val exp = (claims["exp"] as? JsonPrimitive)?.longOrNull ?: 0L
            if (n != nonce || exp == 0L || !Instant.ofEpochSecond(exp).isAfter(now)) throw NonceMismatchException()
        }
    }
}

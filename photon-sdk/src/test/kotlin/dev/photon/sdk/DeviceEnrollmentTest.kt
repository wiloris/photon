package dev.photon.sdk

import dev.photon.core.PhotonException
import dev.photon.core.PhotonNative
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermission
import java.time.Instant
import java.util.Base64
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * DeviceEnrollment поверх модели сервера: одноразовый challenge, nonce, исход 830 теряется. Сквозная проверка с
 * настоящим сервером — photon-server/e2e/client_flow_test.go (тот же поток в Go: photon-core/services/enrollment).
 */
class DeviceEnrollmentTest {

    private fun jwt(nonce: String, exp: Long = Instant.now().epochSecond + 3600): String {
        val p = """{"sub":"s","nonce":"$nonce","exp":$exp}"""
        return "h." + Base64.getUrlEncoder().withoutPadding().encodeToString(p.toByteArray()) + ".s"
    }

    /** Модель сервера и ядра: 830–832 и 1200–1203. */
    private class Server : NativeSession {
        var status = "none"
        var challenges = mutableSetOf<String>()
        val calls = mutableMapOf<Int, AtomicInteger>()
        @Volatile var lose830 = false
        private var n = 0

        override fun sendAction(action: Int, payloadJson: String): String = synchronized(this) {
            calls.getOrPut(action) { AtomicInteger() }.incrementAndGet()
            when (action) {
                832 -> if (status == "enrolled") """{"ok":true,"data":{"status":"enrolled","photon_id":"1","device_id":"d"}}"""
                       else """{"ok":true,"data":{"status":"$status"}}"""
                831 -> { n++; challenges += "c$n"; """{"ok":true,"data":{"challenge":"c$n","nonce":"N$n","recovery_proof":"1","recovery_finalize":"1"}}""" }
                830 -> {
                    val ch = Regex("\"challenge\":\"([^\"]+)\"").find(payloadJson)!!.groupValues[1]
                    if (!challenges.remove(ch)) return """{"ok":false,"error":"challenge_invalid"}"""
                    status = "enrolled"
                    if (lose830) throw PhotonException(PhotonNative.PHOTON_ERR_NOT_CONNECTED, "connection lost")
                    """{"ok":true,"data":{"status":"enrolled","photon_id":"1","device_id":"d"}}"""
                }
                else -> """{"ok":false,"error":"unsupported"}"""
            }
        }

        override fun setEventListener(listener: dev.photon.core.PhotonEventListener?) {}
        override fun close() {}
    }

    private fun client(s: Server) = PhotonClient.createWith(PhotonConfig()) { s }

    @Test
    fun `регистрация — challenge, nonce, 830`() {
        val s = Server()
        val e = DeviceEnrollment(client(s), { nonce -> jwt(nonce) }, "phone")
        val st = e.enroll()
        assertTrue(st.enrolled)
        assertEquals(1, s.calls[830]!!.get())
        // Повтор: уже зарегистрирован — ни challenge, ни IdP.
        e.enroll(); e.recover()
        assertEquals(1, s.calls[831]!!.get())
    }

    @Test
    fun `явный вход запрашивает новую личность для зарегистрированного устройства`() {
        val s = Server().apply { status = "enrolled" }
        val requested = mutableListOf<String>()
        val e = DeviceEnrollment(client(s), { nonce -> requested += nonce; jwt(nonce) }, "phone")

        assertTrue(e.enrollWithIdentity().enrolled)
        assertEquals(listOf("N1"), requested)
        assertEquals(1, s.calls[830]?.get())
        assertEquals(null, s.calls[832])
    }

    @Test
    fun `поиск аккаунта на прежнем сервере не отправляет регистрацию`() {
        val s = Server().apply { status = "enrolled" }
        val e = DeviceEnrollment(client(s), { nonce -> jwt(nonce) }, "phone")

        val refusal = assertFailsWith<EnrollmentRejectedException> { e.signIn { true } }
        assertEquals("account_routing_unavailable", refusal.code)
        assertEquals(null, s.calls[830])
    }

    @Test
    fun `сбой явного входа не открывает прежнюю сессию по состоянию ключа`() {
        val s = Server().apply { status = "enrolled"; lose830 = true }
        val e = DeviceEnrollment(client(s), { nonce -> jwt(nonce) }, "phone")

        assertFailsWith<EnrollmentOutcomeUnknownException> { e.enrollWithIdentity() }
        assertEquals(1, s.calls[830]?.get())
        assertEquals(null, s.calls[832])
    }

    @Test
    fun `отклонённая личность не открывает прежнюю сессию`() {
        val s = Server().apply { status = "enrolled" }
        val client = PhotonClient.createWith(PhotonConfig()) {
            object : NativeSession by s {
                override fun sendAction(action: Int, payloadJson: String): String =
                    if (action == 830) """{"ok":false,"error":"device_already_registered"}"""
                    else s.sendAction(action, payloadJson)
            }
        }
        val e = DeviceEnrollment(client, { nonce -> jwt(nonce) }, "phone")

        val refusal = assertFailsWith<EnrollmentRejectedException> { e.enrollWithIdentity() }
        assertEquals("device_already_registered", refusal.code)
        assertEquals(null, s.calls[832])
    }

    @Test
    fun `чужой nonce от платформы не отправляется`() {
        val s = Server()
        val e = DeviceEnrollment(client(s), { _ -> jwt("чужой") }, "phone")
        assertFailsWith<NonceMismatchException> { e.enroll() }
        assertEquals(null, s.calls[830])
        val exp = DeviceEnrollment(client(Server()), { n -> jwt(n, exp = 1) }, "phone")
        assertFailsWith<NonceMismatchException> { exp.enroll() }
    }

    @Test
    fun `потерянный ответ 830 разрешается состоянием без повтора`() {
        val s = Server().apply { lose830 = true }
        val idp = AtomicInteger()
        val e = DeviceEnrollment(client(s), { n -> idp.incrementAndGet(); jwt(n) }, "phone")
        assertTrue(e.enroll().enrolled)
        assertEquals(1, s.calls[830]!!.get())
        assertEquals(1, idp.get())
    }

    @Test
    fun `параллельные восстановления одного клиента — одно`() {
        val s = Server()
        val idp = AtomicInteger()
        val e = DeviceEnrollment(client(s), { n -> idp.incrementAndGet(); jwt(n) }, "phone")
        val start = CountDownLatch(1)
        val ts = (1..6).map { thread { start.await(); e.recover() } }
        start.countDown(); ts.forEach { it.join() }
        assertEquals(1, s.calls[830]!!.get())
        assertEquals(1, idp.get())
    }

    @Test
    fun `отказ сервера — исключение с кодом`() {
        val s = Server()
        s.challenges.clear()
        val e = DeviceEnrollment(PhotonClient.createWith(PhotonConfig()) {
            object : NativeSession by s {
                override fun sendAction(action: Int, payloadJson: String): String =
                    if (action == 830) """{"ok":false,"error":"token_used"}""" else s.sendAction(action, payloadJson)
            }
        }, { n -> jwt(n) }, "phone")
        val ex = assertFailsWith<EnrollmentRejectedException> { e.enroll() }
        assertEquals("token_used", ex.code)
    }

    @Test
    fun `devices_changed из события`() {
        val ev = PhotonEvent.Message("devices_changed", null, """{"revoked_device_id":"d7"}""", "{}")
        assertEquals("d7", DeviceEnrollment.devicesChanged(ev))
        assertEquals(null, DeviceEnrollment.devicesChanged(PhotonEvent.Message("posted", null, "{}", "{}")))
    }

    @Test
    fun `ключ устройства — формат ядра, 0600, без перезаписи`() {
        val path = Files.createTempDirectory("dk").resolve("device.key")
        val pub = DeviceKeys.create(path)
        val raw = Base64.getDecoder().decode(Files.readString(path).trim())
        assertEquals(64, raw.size)
        assertTrue(raw.copyOfRange(32, 64).contentEquals(pub), "в ключе последние 32 байта — открытый ключ")
        assertEquals(setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE), Files.getPosixFilePermissions(path))
        val before = Files.readAllBytes(path)
        assertFailsWith<DeviceKeyExistsException> { DeviceKeys.create(path) }
        assertTrue(before.contentEquals(Files.readAllBytes(path)))
    }

    @Test
    fun `конфигурация Photon Server`() {
        val cfg = PhotonConfig(
            bridge = BridgeConfig(
                endpoint = "203.0.113.10:4443", addresses = listOf("203.0.113.10"), tcpPort = 4443,
                device = DeviceConfig("/data/device.key"),
                tls = TlsConfig(trust = TrustConfig(listOf("A", "B"), "1.3.6.1.4.1.32473.1.3", point = "server", statePath = "/data/trust.json")),
            ),
        ).toJson()
        for (s in listOf("\"device\":{\"key_path\":\"/data/device.key\"}", "\"point\":\"server\"", "\"tcp_port\":4443",
            "\"addresses\":[\"203.0.113.10\"]", "\"roots_pem\":[\"A\",\"B\"]")) {
            assertTrue(cfg.contains(s), "нет $s в $cfg")
        }
    }
}

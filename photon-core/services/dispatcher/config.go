package dispatcher

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/wiloris/photon/photon-core/ports"
	"github.com/wiloris/photon/photon-core/services/diag"
	"github.com/wiloris/photon/photon-core/services/session"
)

// Значения по умолчанию.
//
// Ноль в конфиге означает «по умолчанию», а НЕ «без предела»: вызов ABI без
// предела времени — это зависание клиента без способа его прервать, потому что
// отменить Photon_SendAction снаружи нечем (в сигнатуре нет ни ctx, ни
// таймаута). См. action-routing.md §3.5.
const (
	DefaultConnectTimeout = 15 * time.Second
	DefaultCallTimeout    = 30 * time.Second

	// DefaultRouteTimeout — предел одной ступени лестницы: четыре ступени
	// укладываются в DefaultConnectTimeout, и чёрная дыра на IPv6 QUIC не
	// съедает весь бюджет до TCP (transport-trust.md §2).
	DefaultRouteTimeout = 3 * time.Second

	// DefaultKeepAlive — период keep-alive клиента (PING QUIC и кадр PING TCP). Было 15 с — половина срока
	// простоя quic-go (30 с), после находки Phase 12.5: subscribe-соединение умирало через 30 с простоя, потому
	// что keep-alive не слала ни одна сторона (bridge-session.md §9 п. 3). 5 с — чтобы мёртвое соединение
	// подписки обнаруживалось за DefaultLiveness, а не за 25–40 с (замер 2026-11-19: TCP 24,6–28,3 с, QUIC
	// 38,5–40,1 с с момента тихого зависания).
	DefaultKeepAlive = 5 * time.Second

	// DefaultLiveness — срок, после которого соединение без подтверждений от сервера считается мёртвым: QUIC —
	// объявленный клиентом max_idle_timeout (действует меньший из двух сторон; PING клиента подтверждает стек
	// сервера), TCP — TCP_USER_TIMEOUT (отправленный PING не подтверждён ядром сервера). Протокол не меняется:
	// оба механизма — транспортные подтверждения, сервер не отвечает на уровне приложения.
	DefaultLiveness = 15 * time.Second

	// Backoff восстановления подписки (event-delivery.md §6.3, §11).
	//
	// Число попыток НЕ ограничено — у подписки нет вызывающего, который решил
	// бы, что пора прекратить; исчерпание попыток означало бы тихо
	// переставший работать канал событий, неотличимый для клиента от
	// «событий нет». Ограничен только интервал.
	DefaultEventBackoffMin = 500 * time.Millisecond
	DefaultEventBackoffMax = 30 * time.Second
)

// TLSOptions — то немногое из TLS, что имеет смысл выставлять из config_json.
type TLSOptions struct {
	// InsecureSkipVerify отключает проверку сертификата. Осознанно
	// присутствует: без него нельзя проверить работу против стенда с
	// самоподписанным сертификатом. Осознанно не имеет значения по
	// умолчанию — adapters/quic не включает его сам, и это правило здесь не
	// ослабляется.
	InsecureSkipVerify bool
	ServerName         string

	// Trust — проверка доверия к серверу по ADR «Доверие к серверу» (секция bridge.tls.trust, trust.go,
	// transport_factory.go). nil — стандартная проверка Go. Вместе с InsecureSkipVerify — ошибка конфигурации.
	Trust *TrustOptions
}

// Config — параметры маршрутизации действий.
type Config struct {
	// Endpoint — адрес Bridge. Пустой означает «инстанс без адресата»: это
	// законное состояние, а не ошибка конфигурации (action-routing.md §4.2).
	// SendAction на таком инстансе возвращает ErrNoEndpoint, а проверка
	// action-кода происходит РАНЬШЕ и от наличия адресата не зависит.
	Endpoint ports.Endpoint

	// SessionToken — Session ID Mattermost, а НЕ токен из /users/login: имя
	// поля на проводе историческое (bridge-session.md §2.1). Значения
	// различаются, и перепутать их стоит часа.
	SessionToken string

	ConnectTimeout time.Duration
	CallTimeout    time.Duration
	KeepAlive      time.Duration
	// Liveness — DefaultLiveness, если ноль.
	Liveness time.Duration

	// Addresses — IP-адреса точки bridge.endpoint (IPv6 и IPv4): лестница
	// пробует их вместо DNS (transport-trust.md §2). С trust хост endpoint
	// обязан быть IP-литералом, либо Addresses обязан быть задан.
	Addresses []net.IP
	// TCPPort — порт TCP-ступени; пусто — порт endpoint.
	TCPPort string
	// RouteTimeout — предел одной попытки лестницы; общий предел — по-прежнему
	// ConnectTimeout. 0 — DefaultRouteTimeout.
	RouteTimeout time.Duration

	// EventBackoffMin/Max — пауза между попытками восстановить подписку.
	// Растёт удвоением от Min до Max и сбрасывается после успешного
	// подключения. Пауза обязана быть отменяемой: неотменяемая заставила бы
	// Photon_Destroy ждать её длину (event-delivery.md §6.3).
	EventBackoffMin time.Duration
	EventBackoffMax time.Duration

	TLS TLSOptions

	// Transport — nil означает adapters/quic с параметрами выше. Тот же
	// приём, что у session.Config.Codec (nil → JSONCodec), и по той же
	// причине: тесты подставляют фиктивный транспорт, а config_json его
	// выразить не может и не должен.
	//
	// Это же поле — точка, куда однажды встанет autodial.Dialer: он
	// реализует ports.Transport, и подключение автоматического выбора
	// маршрута не потребует правок ни здесь, ни в bindings.
	Transport ports.Transport

	// TrustRefresh — период получения статуса доверия (trust.go). 0 — DefaultTrustRefresh. Только Go:
	// config_json его не выражает (как Transport).
	TrustRefresh time.Duration

	// StoragePath — путь к локальному хранилищу инстанса (ADR-064 п. 1.2).
	// Пустая строка означает «локального backend нет»: инстанс законен,
	// сетевые действия работают, локальные отвечают ErrNoStorage.
	StoragePath string

	// Device — ключ устройства для входа в Photon Server (bridge.device, ADR-136); nil — вход токеном
	// (Bridge). С Device обязателен trust, SessionToken пуст.
	Device session.DeviceSigner

	// Storage — шов для подстановки хранилища, ровно как Transport выше.
	// nil при непустом StoragePath означает «открой adapters/bbolt сам».
	// Тесты подставляют своё и не трогают файловую систему.
	Storage ports.Storage

	// Diagnostics — встроенная диагностика инстанса (ADR-130 §2.9).
	// Нулевое значение — включена с умолчаниями.
	Diagnostics DiagnosticsConfig

	// P2P — секция P2P-исполнителя (ADR-116 §3.3). Пустой DeviceKeyPath —
	// исполнителя нет, действия 860–868 отвечают p2p_not_configured.
	P2P P2PConfig

	// E2EE — клиент E2EE PEACE (секция e2ee, ADR-148). Пустой KeyPath — выключен.
	E2EE  E2EEConfig
	Media LocalMediaConfig
}

// P2PConfig — секция p2p config_json (ADR-116 §3.3).
type P2PConfig struct {
	// DeviceKeyPath — существующий device.key (ADR-086). Core его только
	// читает и никогда не создаёт (ADR-069 §4–§5).
	DeviceKeyPath    string
	PeerLossTimeout  time.Duration
	EstablishTimeout time.Duration
}

func parseP2P(wc wireConfig) (P2PConfig, error) {
	if wc.P2P == nil {
		return P2PConfig{}, nil
	}
	if wc.P2P.PeerLossTimeoutMS < 0 || wc.P2P.EstablishTimeoutMS < 0 {
		return P2PConfig{}, fmt.Errorf("dispatcher: config_json: p2p timeouts must not be negative")
	}
	return P2PConfig{
		DeviceKeyPath:    wc.P2P.DeviceKeyPath,
		PeerLossTimeout:  time.Duration(wc.P2P.PeerLossTimeoutMS) * time.Millisecond,
		EstablishTimeout: time.Duration(wc.P2P.EstablishTimeoutMS) * time.Millisecond,
	}, nil
}

// DiagnosticsConfig — секция diagnostics config_json (ADR-130 §2.9).
//
// Disabled, а не Enabled: диагностика включена по умолчанию, и нулевое
// значение Config обязано это выражать — тесты и встраивающие собирают
// Config литералом, не через ParseConfig.
type DiagnosticsConfig struct {
	Disabled bool
	Capacity int           // 0 — diag.DefaultCapacity; иначе 64…8192
	SlowTx   time.Duration // 0 — diag.DefaultSlowTx
	SlowCall time.Duration // 0 — diag.DefaultSlowCall
}

// withDefaults подставляет значения по умолчанию. Идемпотентна.
func (c Config) withDefaults() Config {
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = DefaultConnectTimeout
	}
	if c.RouteTimeout <= 0 {
		c.RouteTimeout = DefaultRouteTimeout
	}
	if c.CallTimeout <= 0 {
		c.CallTimeout = DefaultCallTimeout
	}
	if c.KeepAlive <= 0 {
		c.KeepAlive = DefaultKeepAlive
	}
	if c.Liveness <= 0 {
		c.Liveness = DefaultLiveness
	}
	if c.EventBackoffMin <= 0 {
		c.EventBackoffMin = DefaultEventBackoffMin
	}
	if c.EventBackoffMax < c.EventBackoffMin {
		c.EventBackoffMax = DefaultEventBackoffMax
	}
	if c.EventBackoffMax < c.EventBackoffMin {
		c.EventBackoffMax = c.EventBackoffMin
	}
	if c.TrustRefresh <= 0 {
		c.TrustRefresh = DefaultTrustRefresh
	}
	return c
}

// wireConfig — форма config_json. Отдельный тип, а не Config: у Config есть
// поля, которые JSON выразить не может и не должен (Transport), и единицы
// времени на границе ABI — миллисекунды, а не time.Duration.
type wireConfig struct {
	Media  *LocalMediaConfig `json:"media"`
	Bridge *struct {
		Endpoint         string `json:"endpoint"`
		SessionToken     string `json:"session_token"`
		ConnectTimeoutMS int64  `json:"connect_timeout_ms"`
		CallTimeoutMS    int64  `json:"call_timeout_ms"`
		KeepAliveMS      int64  `json:"keepalive_ms"`
		RouteTimeoutMS   int64  `json:"route_timeout_ms"`
		// Addresses — IP-литералы точки; TCPPort — порт TCP-ступени.
		Addresses []string `json:"addresses"`
		TCPPort   int      `json:"tcp_port"`
		// Device — вход устройства в Photon Server (ADR-136): путь к файлу ключа.
		Device *struct {
			KeyPath string `json:"key_path"`
		} `json:"device"`
		// Восстановление подписки. Ноль означает «по умолчанию», как и у
		// таймаутов выше: инстанс, созданный минимальным config_json, обязан
		// получать события без дополнительной настройки.
		EventBackoffMinMS int64 `json:"event_backoff_min_ms"`
		EventBackoffMaxMS int64 `json:"event_backoff_max_ms"`
		TLS               *struct {
			InsecureSkipVerify bool       `json:"insecure_skip_verify"`
			ServerName         string     `json:"server_name"`
			Trust              *wireTrust `json:"trust"`
		} `json:"tls"`
	} `json:"bridge"`

	// Storage — ОТДЕЛЬНАЯ секция, а не поле внутри bridge (ADR-064 п. 1.2):
	// локальное хранилище к Bridge отношения не имеет, и класть его в чужую
	// секцию значило бы связать локальную работу с сетевой.
	Storage *struct {
		Path string `json:"path"`
	} `json:"storage"`

	// P2P — исполнитель P2P для хоста (ADR-116 §3.3). Отдельная секция по
	// той же причине, что storage: к Bridge отношения не имеет.
	P2P *struct {
		DeviceKeyPath      string `json:"device_key_path"`
		PeerLossTimeoutMS  int64  `json:"peer_loss_timeout_ms"`
		EstablishTimeoutMS int64  `json:"establish_timeout_ms"`
	} `json:"p2p"`

	// E2EE — клиент E2EE (ADR-148 §3): ключ хранилища E2EE (файл или канал, как ключ устройства) и свои
	// photon_id/device_id. Движок MLS подставляет bindings.
	E2EE *struct {
		KeyPath         string `json:"key_path"`
		RecoveryKeyPath string `json:"recovery_key_path"`
		KTPublicKey     string `json:"kt_public_key"` // base64 32 байт
		PhotonID        string `json:"photon_id"`
		DeviceID        string `json:"device_id"`
	} `json:"e2ee"`

	// Diagnostics — встроенная диагностика (ADR-130 §2.9). Отсутствие
	// секции и отсутствие enabled — включена.
	Diagnostics *struct {
		Enabled    *bool `json:"enabled"`
		Capacity   int   `json:"capacity"`
		SlowTxMS   int64 `json:"slow_tx_ms"`
		SlowCallMS int64 `json:"slow_call_ms"`
	} `json:"diagnostics"`
}

// ParseConfig разбирает config_json границы ABI.
//
// Разбор живёт здесь, а не в bindings, по той же причине, по какой там не
// живёт валидация action-кода: bindings отвечает за гигиену ABI, схема
// конфигурации — доменное знание. Оставить её в bindings значит переписать её
// заново в каждом биндинге (JNI, Desktop, будущие Rust/Swift).
//
// Два правила, каждое из которых легко нарушить «улучшением»:
//
//  1. Неизвестные поля ИГНОРИРУЮТСЯ. Иначе конфиг перестанет быть
//     расширяемым: добавление секции для будущей подсистемы ломало бы старое
//     ядро. Поэтому здесь нет DisallowUnknownFields.
//  2. Секция "bridge" НЕОБЯЗАТЕЛЬНА. Инстанс без адреса Bridge законен —
//     `{}` и `{"storage_path":"/tmp/photon"}` уже принимаются Photon_Create,
//     и сделать endpoint обязательным значило бы изменить поведение
//     замороженной функции, то есть завести ADR (ADR-008).
//
// parseDiagnostics разбирает секцию diagnostics. Ёмкость вне 64…8192 и
// отрицательные пороги — ошибка конфигурации, а не молчаливая подгонка:
// подогнанная ёмкость дала бы журнал не того размера, который просили.
func parseDiagnostics(wc wireConfig) (DiagnosticsConfig, error) {
	w := wc.Diagnostics
	if w == nil {
		return DiagnosticsConfig{}, nil
	}
	if w.Capacity != 0 && (w.Capacity < diag.MinCapacity || w.Capacity > diag.MaxCapacity) {
		return DiagnosticsConfig{}, fmt.Errorf("dispatcher: config_json: diagnostics.capacity %d is outside %d…%d",
			w.Capacity, diag.MinCapacity, diag.MaxCapacity)
	}
	for _, f := range []struct {
		name string
		ms   int64
	}{{"slow_tx_ms", w.SlowTxMS}, {"slow_call_ms", w.SlowCallMS}} {
		if f.ms < 0 {
			return DiagnosticsConfig{}, fmt.Errorf("dispatcher: config_json: diagnostics.%s is negative: %d", f.name, f.ms)
		}
	}
	return DiagnosticsConfig{
		Disabled: w.Enabled != nil && !*w.Enabled,
		Capacity: w.Capacity,
		SlowTx:   time.Duration(w.SlowTxMS) * time.Millisecond,
		SlowCall: time.Duration(w.SlowCallMS) * time.Millisecond,
	}, nil
}

func ParseConfig(raw []byte) (Config, error) {
	var wc wireConfig
	if err := json.Unmarshal(raw, &wc); err != nil {
		return Config{}, fmt.Errorf("dispatcher: config_json: %w", err)
	}
	storagePath := ""
	if wc.Storage != nil {
		storagePath = wc.Storage.Path
	}

	dc, err := parseDiagnostics(wc)
	if err != nil {
		return Config{}, err
	}
	p2p, err := parseP2P(wc)
	if err != nil {
		return Config{}, err
	}
	var mc LocalMediaConfig
	if wc.Media != nil {
		mc = *wc.Media
	}
	var ec E2EEConfig
	if wc.E2EE != nil {
		ec = E2EEConfig{KeyPath: wc.E2EE.KeyPath, RecoveryKeyPath: wc.E2EE.RecoveryKeyPath, Account: wc.E2EE.PhotonID, DeviceID: wc.E2EE.DeviceID}
		if wc.E2EE.KTPublicKey != "" {
			k, err := base64.StdEncoding.Strict().DecodeString(wc.E2EE.KTPublicKey)
			if err != nil || len(k) != ed25519.PublicKeySize {
				return Config{}, errors.New("dispatcher: config_json: e2ee.kt_public_key: ожидается base64 32-байтного ключа Ed25519")
			}
			ec.KTPublicKey = ed25519.PublicKey(k)
		}
	}

	if wc.Bridge == nil {
		// Инстанс без Bridge законен и может иметь только локальный backend.
		cfg := Config{StoragePath: storagePath, Diagnostics: dc, P2P: p2p, E2EE: ec, Media: mc}.withDefaults()
		if err := cfg.Media.validate(cfg); err != nil {
			return Config{}, err
		}
		return cfg, nil
	}

	for _, f := range []struct {
		name string
		ms   int64
	}{
		{"connect_timeout_ms", wc.Bridge.ConnectTimeoutMS},
		{"call_timeout_ms", wc.Bridge.CallTimeoutMS},
		{"keepalive_ms", wc.Bridge.KeepAliveMS},
		{"route_timeout_ms", wc.Bridge.RouteTimeoutMS},
		{"event_backoff_min_ms", wc.Bridge.EventBackoffMinMS},
		{"event_backoff_max_ms", wc.Bridge.EventBackoffMaxMS},
	} {
		if f.ms < 0 {
			return Config{}, fmt.Errorf("dispatcher: config_json: bridge.%s is negative: %d", f.name, f.ms)
		}
	}

	cfg := Config{
		StoragePath:    storagePath,
		Diagnostics:    dc,
		P2P:            p2p,
		E2EE:           ec,
		Media:          mc,
		Endpoint:       ports.Endpoint(wc.Bridge.Endpoint),
		SessionToken:   wc.Bridge.SessionToken,
		ConnectTimeout: time.Duration(wc.Bridge.ConnectTimeoutMS) * time.Millisecond,
		CallTimeout:    time.Duration(wc.Bridge.CallTimeoutMS) * time.Millisecond,
		KeepAlive:      time.Duration(wc.Bridge.KeepAliveMS) * time.Millisecond,
		RouteTimeout:   time.Duration(wc.Bridge.RouteTimeoutMS) * time.Millisecond,

		EventBackoffMin: time.Duration(wc.Bridge.EventBackoffMinMS) * time.Millisecond,
		EventBackoffMax: time.Duration(wc.Bridge.EventBackoffMaxMS) * time.Millisecond,
	}
	for _, a := range wc.Bridge.Addresses {
		ip := net.ParseIP(a)
		if ip == nil {
			return Config{}, fmt.Errorf("dispatcher: config_json: bridge.addresses: %q не IP-литерал", a)
		}
		cfg.Addresses = append(cfg.Addresses, ip)
	}
	if len(cfg.Addresses) > 0 && cfg.Endpoint == "" {
		return Config{}, errors.New("dispatcher: config_json: bridge.addresses без bridge.endpoint")
	}
	if p := wc.Bridge.TCPPort; p != 0 {
		if p < 0 || p > 65535 {
			return Config{}, fmt.Errorf("dispatcher: config_json: bridge.tcp_port вне диапазона: %d", p)
		}
		cfg.TCPPort = strconv.Itoa(p)
	}
	if wc.Bridge.TLS != nil {
		cfg.TLS = TLSOptions{
			InsecureSkipVerify: wc.Bridge.TLS.InsecureSkipVerify,
			ServerName:         wc.Bridge.TLS.ServerName,
		}
		if wc.Bridge.TLS.Trust != nil {
			// ADR §11.2: trust вместе с insecure_skip_verify — ошибка, а не «победа» одного из них.
			if wc.Bridge.TLS.InsecureSkipVerify {
				return Config{}, errors.New("dispatcher: config_json: bridge.tls.trust несовместим с insecure_skip_verify: true")
			}
			opts, err := parseTrust(wc.Bridge.TLS.Trust)
			if err != nil {
				return Config{}, err
			}
			// Адрес доверенной точки задаёт конфигурация, не DNS (ADR §10.4): литерал в endpoint либо
			// список addresses.
			if cfg.Endpoint != "" && len(cfg.Addresses) == 0 {
				if _, err := endpointIP(string(cfg.Endpoint)); err != nil {
					return Config{}, err
				}
			}
			// ADR §4.7: состоянию доверия нужно постоянное место; оба сразу — неоднозначно.
			switch {
			case storagePath == "" && opts.StatePath == "":
				return Config{}, errors.New("dispatcher: config_json: bridge.tls.trust: состояние доверия негде хранить — нужна секция storage или trust.state_path (ADR §4.7)")
			case storagePath != "" && opts.StatePath != "":
				return Config{}, errors.New("dispatcher: config_json: bridge.tls.trust.state_path вместе с секцией storage — неоднозначно: состояние хранится в storage")
			}
			cfg.TLS.Trust = opts
		}
	}
	if wc.Bridge.Device != nil {
		k, err := loadDeviceKey(wc.Bridge.Device.KeyPath)
		if err != nil {
			return Config{}, err
		}
		if cfg.SessionToken != "" {
			return Config{}, errors.New("dispatcher: config_json: bridge.device вместе с session_token — неоднозначно (ADR-136 п. 3)")
		}
		cfg.Device = k
	}
	if err := checkSecurity(cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.Media.validate(cfg); err != nil {
		return Config{}, err
	}
	return cfg.withDefaults(), nil
}

// checkSecurity — ADR-137 п. 1: вход устройства, адреса лестницы и TCP-ступень — только с ServerTrust;
// insecure_skip_verify — только в непроизводственной сборке; ключ устройства и токен вместе — неоднозначно.
// Применяется и в ParseConfig, и в New (Config, собранный кодом).
func checkSecurity(cfg Config) error {
	if cfg.TLS.Trust == nil {
		switch {
		case cfg.Device != nil:
			return errors.New("dispatcher: bridge.device без bridge.tls.trust — вход в Photon Server только с ServerTrust (ADR-137 п. 1)")
		case len(cfg.Addresses) > 0:
			return errors.New("dispatcher: bridge.addresses без bridge.tls.trust (ADR-137 п. 1)")
		case cfg.TCPPort != "":
			return errors.New("dispatcher: bridge.tcp_port без bridge.tls.trust (ADR-137 п. 1)")
		}
	}
	if cfg.TLS.InsecureSkipVerify && !insecureAllowed() {
		return errors.New("dispatcher: bridge.tls.insecure_skip_verify — только в непроизводственной сборке (ADR-137 п. 1)")
	}
	if cfg.TLS.InsecureSkipVerify && cfg.TLS.Trust != nil {
		return errors.New("dispatcher: bridge.tls.trust несовместим с insecure_skip_verify (ADR-133 §11.2)")
	}
	if cfg.Device != nil && cfg.SessionToken != "" {
		return errors.New("dispatcher: bridge.device вместе с session_token — неоднозначно (ADR-136 п. 3)")
	}
	return nil
}

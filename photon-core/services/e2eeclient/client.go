// Package e2eeclient — клиент E2EE PEACE в Core (ADR-148): журнал своего аккаунта, передача журналов в поток
// группы, Commit и их решение по потоку, Welcome, контрольные точки, синхронизация, отправка.
//
// Механизмы — в services/e2ee (ADR-146/147); здесь только последовательность вызовов сервера (1300–1311, 931) и
// политика согласования состава (ADR-148 §5). Платформенного кода нет: Android вызывает это локальными
// действиями 840–850 через диспетчер.
package e2eeclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/e2ee/devlog"
	"github.com/wiloris/photon/photon-core/services/e2ee/kt"
	"github.com/wiloris/photon/photon-core/services/eventdelivery"
	"github.com/wiloris/photon/photon-core/services/internal/ktstorage"
	"github.com/wiloris/photon/photon-core/services/media"
)

// Действия сервера (ADR-146 §6, ADR-147 §7, разговоры ADR-099).
const (
	actKPPublish  = 1300
	actKPClaim    = 1301
	actGroupInit  = 1302
	actCommit     = 1303
	actSend       = 1304
	actWelcome    = 1305
	actWelcomePut = 1307
	actDirRelay   = 1308
	actCheckpoint = 1309
	actDevlogPut  = 1310
	actDevlogGet  = 1311
	actKTHead     = 1312
	actKTLeaves   = 1313
	actSync       = 931
	syncPage      = 200
)

// KeyPackageTarget — сколько неизрасходованных KeyPackage держать на сервере.
const KeyPackageTarget = 8

// Caller — вызов действия сервера сессией инстанса. errCode — код отказа сервера (ok=false); err — сбой
// вызова (сеть, сессия): операцию можно повторить.
type Caller interface {
	Call(ctx context.Context, action int32, payload []byte) (ok bool, errCode string, data json.RawMessage, err error)
}

// ServerError — отказ сервера с кодом.
type ServerError struct {
	Action int32
	Code   string
}

func (e *ServerError) Error() string { return fmt.Sprintf("e2eeclient: %d: %s", e.Action, e.Code) }

// Client — клиент E2EE одного устройства. Операции последовательны.
type Client struct {
	mediaTasks     *media.Preparation
	svc            *e2ee.Service
	call           Caller
	account, devID string
	mu             sync.Mutex
	// feeds — где остановилось чтение 931 каждого разговора (под mu, только в памяти процесса): курсор после
	// последней полностью применённой страницы и номер MLS, до которого состояние тогда было применено.
	feeds        map[string]feedMark
	durableRealm string
}

// feedMark — отметка инкрементального чтения ленты.
type feedMark struct {
	cursor string
	seq    uint64
}

// New — клиент поверх сервиса и сессии. account и device — свои photon_id и device_id: те же, что у
// e2ee.Config.Device.
func New(svc *e2ee.Service, call Caller, account, device string) (*Client, error) {
	if svc == nil || call == nil || account == "" || device == "" {
		return nil, errors.New("e2eeclient: service, caller, account and device are required")
	}
	return &Client{svc: svc, call: call, account: account, devID: device, durableRealm: svc.DeliveryRealm()}, nil
}

// Service — сервис E2EE клиента (для чтения состояния).
func (c *Client) Service() *e2ee.Service { return c.svc }

func (c *Client) do(ctx context.Context, action int32, req, out any) error {
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	ok, code, data, err := c.call.Call(ctx, action, b)
	if err != nil {
		return err
	}
	if !ok {
		return &ServerError{Action: action, Code: code}
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("e2eeclient: %d: bad response", action)
		}
	}
	return nil
}

// IsCode — отказ сервера с этим кодом.
func IsCode(err error, code string) bool {
	var se *ServerError
	return errors.As(err, &se) && se.Code == code
}

// ── журнал устройств ───────────────────────────────────────────────────

// Fetch — журнал аккаунта с сервера, проверенный своим клиентом. Раздвоение — e2ee.ErrDirectoryConflict
// (доказательство сохранено).
func (c *Client) Fetch(ctx context.Context, pid string) error {
	var out struct {
		Entries []json.RawMessage `json:"entries"`
		History []json.RawMessage `json:"history"`
	}
	if err := c.do(ctx, actDevlogGet, map[string]any{"photon_id": pid}, &out); err != nil {
		return err
	}
	// Сначала genesis прежних поколений: цепочку связей поколений клиент проверяет сам (ADR-149 §2).
	es := make([]devlog.Entry, 0, len(out.History)+len(out.Entries))
	for _, raw := range append(out.History, out.Entries...) {
		e, err := devlog.Unmarshal(raw)
		if err != nil {
			return fmt.Errorf("e2eeclient: journal of %s: %w", pid, err)
		}
		es = append(es, e)
	}
	return c.svc.IngestJournal(ctx, es)
}

// ── журнал прозрачности (ADR-149 §3) ───────────────────────────────────

// ktRefresh — подписанная голова сервера и листья до неё; затем головы других участников из контрольных точек;
// журналы аккаунтов accts, ещё не доказанные журналом прозрачности, — заново с сервера (выдача журнала вносит
// его записи в журнал прозрачности) и ещё одна синхронизация. Противоречие — e2ee.ErrTransparency.
func (c *Client) ktRefresh(ctx context.Context, accts []string) error {
	if !c.svc.KTEnabled() {
		return nil
	}
	if err := c.ktSync(ctx); err != nil {
		return err
	}
	hs, err := c.svc.KTPendingHeads(ctx)
	if err != nil {
		return err
	}
	for _, h := range hs {
		if err := c.svc.KTSync(ctx, h, c.ktLeaves); err != nil && !errors.Is(err, kt.ErrHead) {
			return err
		}
	}
	if len(hs) > 0 {
		if err := c.svc.KTHeadsChecked(ctx, len(hs)); err != nil {
			return err
		}
	}
	un, err := c.svc.KTUnproven(ctx, accts)
	if err != nil || len(un) == 0 {
		return err
	}
	for _, a := range un {
		// Отказ сервера по одному журналу (аккаунт удалён, журнал невалиден) синхронизацию не останавливает:
		// недоказанный журнал и так удерживает отправку. Обрыв связи — останавливает.
		var se *ServerError
		if err := c.Fetch(ctx, a); err != nil && !errors.Is(err, e2ee.ErrDirectoryConflict) && !errors.As(err, &se) {
			return err
		}
	}
	return c.ktSync(ctx)
}

// journalCurrent — журнал аккаунта можно не получать заново: журнал прозрачности включён, локальный журнал есть и
// текущее дерево его доказывает — каждая запись на своём месте и записи этого аккаунта новее последней локальной в
// дереве нет (та же проверка, на которой стоит доверие, KTUnproven). Сервер выдаёт журнал только из записей, чьи
// листья уже в журнале прозрачности (photon 897dbc7): значит, запись, которой нет в локальном журнале, — новый
// лист дерева, и аккаунт тогда не доказан и получается заново. Без журнала прозрачности — получать всегда.
func (c *Client) journalCurrent(ctx context.Context, acct string) (bool, error) {
	if !c.svc.KTEnabled() {
		return false, nil
	}
	un, err := c.svc.KTUnproven(ctx, []string{acct})
	if err != nil {
		return false, err
	}
	return len(un) == 0, nil
}

// ktRecheck — повторная сверка с журналом прозрачности в той же синхронизации, после применения ленты и
// согласования состава: только если они дали что-то, ещё не сверенное, — головы других участников из применённых
// точек или журналы, не доказанные текущим деревом. Иначе повтор лишь снова запросил бы голову сервера,
// полученную в начале этой синхронизации; следующая синхронизация запрашивает её всё равно.
func (c *Client) ktRecheck(ctx context.Context, accts []string) error {
	if !c.svc.KTEnabled() {
		return nil
	}
	hs, err := c.svc.KTPendingHeads(ctx)
	if err != nil {
		return err
	}
	un, err := c.svc.KTUnproven(ctx, accts)
	if err != nil {
		return err
	}
	if len(hs) == 0 && len(un) == 0 {
		return nil
	}
	return c.ktRefresh(ctx, accts)
}

func (c *Client) ktSync(ctx context.Context) error {
	var h kt.Head
	if err := c.do(ctx, actKTHead, map[string]any{}, &h); err != nil {
		return err
	}
	return c.svc.KTSync(ctx, h, c.ktLeaves)
}

func (c *Client) ktLeaves(ctx context.Context, from uint64, limit int) ([][]byte, error) {
	var out struct {
		Leaves [][]byte `json:"leaves"`
	}
	err := c.do(ctx, actKTLeaves, map[string]any{"from": from, "limit": limit}, &out)
	return out.Leaves, err
}

// ktAccounts — аккаунты разговора, журналы которых должны быть доказаны: участники группы, собеседники, свой.
func (c *Client) ktAccounts(ctx context.Context, conv string, peers []string) []string {
	seen := map[string]bool{c.account: true}
	out := []string{c.account}
	add := func(a string) {
		if !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	for _, p := range peers {
		add(p)
	}
	if ms, err := c.svc.Members(ctx, conv); err == nil {
		for _, m := range ms {
			if a, _, ok := e2ee.ParseIdentity(m); ok {
				add(a)
			}
		}
	}
	return out
}

// post — своя запись журнала; принятая сервером становится частью своего журнала. Повтор записи сервер
// принимает без изменений (идемпотентность ADR-147 §2).
func (c *Client) post(ctx context.Context, e devlog.Entry) error {
	if err := c.do(ctx, actDevlogPut, map[string]any{"entry": e.Marshal()}, nil); err != nil {
		return err
	}
	return c.svc.IngestJournal(ctx, []devlog.Entry{e})
}

// SetupState — состояние своего устройства в журнале.
type SetupState string

const (
	StateReady   SetupState = "ready"            // устройство в журнале, ключ MLS привязан, KeyPackage на сервере
	StatePending SetupState = "pending_approval" // журнал аккаунта есть, этого устройства в нём нет
)

// Setup — первое устройство создаёт журнал (genesis); устройство в журнале привязывает свой ключ MLS; запас
// KeyPackage пополняется. Идемпотентно: повтор после обрыва или перезапуска ничего не дублирует.
func (c *Client) Setup(ctx context.Context) (SetupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setupLocked(ctx)
}

func (c *Client) setupLocked(ctx context.Context) (SetupState, error) {
	if err := c.Fetch(ctx, c.account); err != nil {
		return "", err
	}
	st, _, err := c.svc.Journal(ctx, c.account)
	if err != nil {
		return "", err
	}
	if st.Empty() {
		g, err := c.svc.NewJournal(ctx, 1)
		if err != nil {
			return "", err
		}
		if err := c.post(ctx, g); err != nil {
			return "", err
		}
		st, _, _ = c.svc.Journal(ctx, c.account)
	}
	d, ok := st.Active(c.devID)
	if !ok {
		return StatePending, nil
	}
	if len(d.MLS) == 0 {
		e, err := c.svc.BindMLSKey(ctx)
		if err != nil {
			return "", err
		}
		if err := c.post(ctx, e); err != nil {
			return "", err
		}
	} else {
		cur, err := c.svc.MLSKey(ctx)
		if err != nil {
			return "", err
		}
		if !bytes.Equal(d.MLS, cur) {
			return "", e2ee.ErrMLSIdentityMismatch
		}
	}
	if err := c.replenish(ctx); err != nil {
		return "", err
	}
	return StateReady, nil
}

func (c *Client) replenish(ctx context.Context) error {
	for i := 0; i < KeyPackageTarget; i++ {
		kp, err := c.svc.KeyPackage(ctx)
		if err != nil {
			return err
		}
		var out struct {
			Available int `json:"available"`
		}
		err = c.do(ctx, actKPPublish, map[string]any{"key_packages": [][]byte{kp}}, &out)
		if IsCode(err, "mls_key_package_limit") {
			return nil
		}
		if err != nil {
			return err
		}
		if out.Available >= KeyPackageTarget {
			return nil
		}
	}
	return nil
}

// Approve — запись add для нового устройства своего аккаунта. Вызывать после того, как пользователь сверил
// код подтверждения регистрации (ADR-140): он выводится из этого ключа. Уже добавленное с тем же ключом — без
// новой записи.
// ErrDeviceUsed — идентификатор устройства уже был в журнале этого поколения (с другим ключом или отозван).
var ErrDeviceUsed = errors.New("e2eeclient: device id already used in the journal")

func (c *Client) Approve(ctx context.Context, device string, key []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Fetch(ctx, c.account); err != nil {
		return err
	}
	st, _, err := c.svc.Journal(ctx, c.account)
	if err != nil {
		return err
	}
	if d, seen := st.Devices[device]; seen {
		if string(d.Key) == string(key) && d.Active {
			return nil
		}
		return ErrDeviceUsed
	}
	for _, d := range st.Devices {
		if bytes.Equal(d.Key, key) {
			return ErrDeviceUsed // ключ отозванного устройства в этом поколении снова не доверяется
		}
	}
	e, err := c.svc.ApproveDevice(ctx, device, key)
	if err != nil {
		return err
	}
	return c.post(ctx, e)
}

// Revoke — запись revoke. Из групп устройство удаляет следующая синхронизация каждого разговора (Sync).
func (c *Client) Revoke(ctx context.Context, device string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Fetch(ctx, c.account); err != nil {
		return err
	}
	st, _, err := c.svc.Journal(ctx, c.account)
	if err != nil {
		return err
	}
	if _, active := st.Active(device); !active {
		return nil
	}
	e, err := c.svc.RevokeDevice(ctx, device)
	if err != nil {
		return err
	}
	return c.post(ctx, e)
}

// Recover — новое поколение журнала с этого устройства после восстановления аккаунта (вход с recover, все
// прежние устройства отозваны в реестре). Собеседники должны подтвердить новый код (ADR-148 §4, §6).
func (c *Client) Recover(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Fetch(ctx, c.account); err != nil {
		return err
	}
	st, _, err := c.svc.Journal(ctx, c.account)
	if err != nil {
		return err
	}
	if _, active := st.Active(c.devID); !active {
		g, err := c.svc.NewJournal(ctx, st.Gen+1)
		if err != nil {
			return err
		}
		if err := c.post(ctx, g); err != nil {
			return err
		}
	}
	state, err := c.setupLocked(ctx)
	if err != nil {
		return err
	}
	if state != StateReady {
		return errors.New("e2eeclient: recovered device is not ready")
	}
	return nil
}

// Trust — код безопасности аккаунта и состояние его проверки (журнал — свежий с сервера).
func (c *Client) Trust(ctx context.Context, pid string) (e2ee.AccountTrust, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Fetch(ctx, pid); err != nil && !errors.Is(err, e2ee.ErrDirectoryConflict) {
		return e2ee.AccountTrust{}, err
	}
	// При сбое сети Trust может использовать состояние локального журнала.
	// Ошибка чтения локальных данных завершает проверку.
	if err := c.ktRefresh(ctx, []string{pid}); errors.Is(err, ktstorage.ErrRead) {
		return e2ee.AccountTrust{}, err
	}
	return c.svc.Trust(ctx, pid)
}

// AcceptChange — пользователь принял новые ключи аккаунта (восстановление) без сверки кода.
func (c *Client) AcceptChange(ctx context.Context, pid string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.svc.AcceptChange(ctx, pid)
}

// Verify — пользователь подтвердил код безопасности аккаунта.
func (c *Client) Verify(ctx context.Context, pid, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.svc.VerifyAccount(ctx, pid, code)
}

// ── разговор ───────────────────────────────────────────────────────────

// OpenState — состояние группы разговора у клиента.
type OpenState string

const (
	OpenReady   OpenState = "ready"           // группа есть
	OpenWaiting OpenState = "waiting_welcome" // группу создал другой участник; Welcome ещё нет
)

// Open — группа разговора: есть — ничего; есть Welcome — вступить; группы у разговора нет — создать (1302) и
// добавить устройства собеседников. Вызывать для разговора с E2EE.
func (c *Client) Open(ctx context.Context, conv string, peers []string) (OpenState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(peers) > 0 {
		if err := c.svc.SetPeers(ctx, conv, peers); err != nil {
			return "", err
		}
	}
	if _, err := c.svc.State(ctx, conv); err == nil {
		return OpenReady, c.syncLocked(ctx, conv, peers)
	} else if !errors.Is(err, e2ee.ErrNoGroup) {
		return "", err
	}
	if joined, err := c.tryJoin(ctx, conv); err != nil || joined {
		if err != nil {
			return "", err
		}
		return OpenReady, c.syncLocked(ctx, conv, peers)
	}
	gid, err := c.svc.CreateGroup(ctx, conv)
	if err != nil {
		return "", err
	}
	err = c.do(ctx, actGroupInit, map[string]any{"conversation_id": conv, "group_id": gid}, nil)
	if IsCode(err, "mls_group_exists") {
		if derr := c.svc.DropGroup(ctx, conv); derr != nil {
			return "", derr
		}
		return OpenWaiting, nil
	}
	if err != nil {
		return "", err
	}
	return OpenReady, c.syncLocked(ctx, conv, peers)
}

// tryJoin — вступить по своему Welcome, если он есть.
func (c *Client) tryJoin(ctx context.Context, conv string) (bool, error) {
	w, seq, found, err := c.welcome(ctx, conv)
	if err != nil || !found {
		return false, err
	}
	dir, err := c.dirBefore(ctx, conv, seq)
	if err != nil {
		return false, err
	}
	if err := c.svc.Join(ctx, conv, w, seq, dir); err != nil {
		return false, err
	}
	return true, nil
}

func (c *Client) welcome(ctx context.Context, conv string) ([]byte, uint64, bool, error) {
	var w struct {
		MLSSeq  uint64 `json:"mls_seq"`
		Welcome []byte `json:"welcome"`
	}
	err := c.do(ctx, actWelcome, map[string]any{"conversation_id": conv}, &w)
	if IsCode(err, "mls_welcome_not_found") {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, err
	}
	return w.Welcome, w.MLSSeq, true, nil
}

// item — запись ленты 931 (только поля MLS).
type item struct {
	SendVersion uint32 `json:"send_version"`
	IntentID    string `json:"intent_id"`
	Attachments []struct {
		MediaID string `json:"media_id"`
	} `json:"attachments"`
	Deleted         bool   `json:"deleted"`
	DurableDelivery bool   `json:"durable_delivery"`
	MLS             string `json:"mls"`
	MLSType         string `json:"mls_type"`
	MLSSeq          uint64 `json:"mls_seq"`
	Kind            string `json:"kind"`
	Event           string `json:"event"`
}

func (it item) binding() e2ee.BindingContext {
	binding := e2ee.BindingContext{Version: it.SendVersion, IntentID: it.IntentID}
	for _, attachment := range it.Attachments {
		binding.MediaIDs = append(binding.MediaIDs, attachment.MediaID)
	}
	return binding
}

// feed — вся лента разговора, записи MLS по mls_seq.
func (c *Client) feed(ctx context.Context, conv string) ([]item, error) {
	items, _, _, err := c.feedFrom(ctx, conv, nil)
	return items, err
}

// feedFrom — записи MLS по mls_seq после курсора (nil — всё окно первичной 931), курсор после последней страницы и
// было ли среди новых записей событие удаления.
func (c *Client) feedFrom(ctx context.Context, conv string, cursor *string) ([]item, string, bool, error) {
	bySeq := map[uint64]item{}
	seenCursors := map[string]bool{}
	var last string
	deleted := false
	for {
		req := map[string]any{"conversation_id": conv, "limit": syncPage, "features": []string{eventdelivery.Feature}}
		if cursor != nil {
			req["cursor"] = *cursor
			seenCursors[*cursor] = true
		}
		var pg struct {
			Items           []item `json:"items"`
			Next            string `json:"next_cursor"`
			AtEnd           bool   `json:"at_end"`
			DeliveryVersion int    `json:"delivery_version"`
			DeliveryRealm   string `json:"delivery_realm"`
			DeliveryMode    string `json:"delivery_mode"`
		}
		if err := c.do(ctx, actSync, req, &pg); err != nil {
			if IsCode(err, "delivery_capability_required") {
				return nil, "", false, e2ee.ErrDeliveryCapability
			}
			return nil, "", false, err
		}
		if err := c.checkDeliveryCapability(ctx, pg.DeliveryVersion, pg.DeliveryRealm, pg.DeliveryMode); err != nil {
			return nil, "", false, err
		}
		for _, it := range pg.Items {
			if it.DurableDelivery && pg.DeliveryVersion != eventdelivery.Version {
				return nil, "", false, e2ee.ErrDeliveryCapability
			}
			if it.MLSSeq != 0 {
				if prev, ok := bySeq[it.MLSSeq]; ok {
					if prev.Kind != it.Kind || prev.MLSType != it.MLSType || prev.DurableDelivery != it.DurableDelivery ||
						(!prev.Deleted && !it.Deleted && (prev.MLS != it.MLS || prev.SendVersion != it.SendVersion ||
							prev.IntentID != it.IntentID || !slices.Equal(prev.Attachments, it.Attachments))) {
						return nil, "", false, e2ee.ErrEventConflict
					}
					if prev.Deleted {
						continue
					}
				}
				bySeq[it.MLSSeq] = it
			}
			if it.Kind == "event" && it.Event == "message_deleted" {
				deleted = true
			}
		}
		if pg.Next != "" {
			last = pg.Next
		}
		if pg.AtEnd {
			break
		}
		if pg.Next == "" {
			return nil, "", false, errors.New("e2eeclient: incomplete MLS feed without continuation cursor")
		}
		if seenCursors[pg.Next] {
			return nil, "", false, errors.New("e2eeclient: repeated cursor in MLS feed")
		}
		next := pg.Next
		cursor = &next
	}
	out := make([]item, 0, len(bySeq))
	for _, it := range bySeq {
		out = append(out, it)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MLSSeq < out[j].MLSSeq })
	return out, last, deleted, nil
}

// newFeed — записи для apply. После отметки — только новые записи ленты (931 после курсора). Всё окно читается, если
// отметки нет (первая синхронизация разговора в этом процессе), курсор отвергнут сервером, состояние MLS ушло назад
// от отметки (повторное вступление по Welcome, восстановление: записи после него нужно применить заново) или среди
// новых записей есть событие удаления — надгробие могло лечь на уже применённую запись, а 931 после курсора
// перезаписанную на месте запись не покажет. Окно — то же, что читалось при каждой синхронизации до отметок.
func (c *Client) newFeed(ctx context.Context, conv string, seq uint64) ([]item, string, error) {
	if m, ok := c.feeds[conv]; ok && seq >= m.seq {
		cur := m.cursor
		items, last, deleted, err := c.feedFrom(ctx, conv, &cur)
		switch {
		case err == nil && !deleted:
			if last == "" {
				last = m.cursor
			}
			return items, last, nil
		case err != nil && !IsCode(err, "invalid_cursor"):
			return nil, "", err
		}
	}
	items, last, _, err := c.feedFrom(ctx, conv, nil)
	return items, last, err
}

func (c *Client) dirBefore(ctx context.Context, conv string, seq uint64) ([][]byte, error) {
	items, err := c.feed(ctx, conv)
	if err != nil {
		return nil, err
	}
	var dir [][]byte
	for _, it := range items {
		if it.MLSType == "dir" && it.MLSSeq < seq {
			b, err := base64.StdEncoding.DecodeString(it.MLS)
			if err != nil {
				return nil, errors.New("e2eeclient: bad journal entry in feed")
			}
			dir = append(dir, b)
		}
	}
	return dir, nil
}

// ErrPeerNotInGroup — у собеседника нет ни одного устройства в группе (код не подтверждён, устройства ещё не
// добавлены или ни одно не вступило): сообщение до него не дошло бы.
var ErrPeerNotInGroup = errors.New("e2eeclient: peer has no device in the group")

// SendResult — место своего сообщения и запись ленты, как её вернул сервер (1304, без текста).
type SendResult struct {
	MessageHash string          `json:"message_hash,omitempty"`
	MLSSeq      uint64          `json:"mls_seq"`
	Item        json.RawMessage `json:"item,omitempty"`
}

// Send — зашифровать и отправить. peers — собеседники разговора: у каждого закреплённый журнал (без раздвоения и
// без непринятой смены ключей проверенной личности) и устройство в группе, иначе сообщение не дошло бы до него
// (ErrAccountChanged, ErrDirectoryConflict, ErrPeerNotInGroup). Независимая проверка личности не требуется.
// Повтор с тем же key после обрыва отправляет те же байты (сервер отвечает прежним местом). Прочие отказы
// политики — ошибки e2ee: ErrUnconfirmed, ErrIsolated, ErrMemberRevoked, ErrDirectoryBehind, ErrDirectoryConflict.
func (c *Client) Send(ctx context.Context, conv string, peers []string, key string, text []byte) (SendResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(peers) == 0 {
		var err error
		if peers, err = c.svc.Peers(ctx, conv); err != nil {
			return SendResult{}, err
		}
	}
	if err := c.syncLocked(ctx, conv, peers); err != nil {
		return SendResult{}, err
	}
	if err := c.peersReady(ctx, conv, peers); err != nil {
		return SendResult{}, err
	}
	ct, err := c.svc.EncryptPending(ctx, conv, key, text)
	var already *e2ee.AlreadySent
	if errors.As(err, &already) {
		return SendResult{MLSSeq: already.Seq}, nil
	}
	if err != nil {
		return SendResult{}, err
	}
	return c.deliver(ctx, conv, e2ee.PendingSend{Key: key, Ciphertext: ct})
}

func (c *Client) peersReady(ctx context.Context, conv string, peers []string) error {
	members, err := c.svc.Members(ctx, conv)
	if err != nil {
		return err
	}
	for _, p := range peers {
		if p == c.account {
			continue
		}
		tr, err := c.svc.Trust(ctx, p)
		if err != nil {
			return err
		}
		if tr.Conflict {
			return e2ee.ErrDirectoryConflict
		}
		if tr.Code == "" {
			return e2ee.ErrDirectoryBehind // журнал собеседника ещё не получен
		}
		if tr.Pending {
			return e2ee.ErrNotTransparent // журнал собеседника ещё не доказан журналом прозрачности
		}
		if !tr.Trusted {
			return e2ee.ErrAccountChanged // проверенная личность сменила ключи: ждёт решения пользователя
		}
		in := false
		for _, m := range members {
			if a, _, ok := e2ee.ParseIdentity(m); ok && a == p {
				in = true
			}
		}
		if !in {
			return ErrPeerNotInGroup
		}
	}
	return nil
}

func (c *Client) probeDelivery(ctx context.Context, conv string) error {
	var capability struct {
		Version int    `json:"delivery_version"`
		Realm   string `json:"delivery_realm"`
		Mode    string `json:"delivery_mode"`
	}
	if err := c.do(ctx, actSync, map[string]any{
		"conversation_id": conv, "limit": 1, "features": []string{eventdelivery.Feature},
	}, &capability); err != nil {
		return err
	}
	return c.checkDeliveryCapability(ctx, capability.Version, capability.Realm, capability.Mode)
}

func (c *Client) sendOrdinary(ctx context.Context, conv string, p e2ee.PendingSend, out any) error {
	request := map[string]any{"conversation_id": conv, "client_msg_id": p.Key, "message": p.Ciphertext}
	realm := c.svc.DeliveryRealm()
	if realm == "" {
		// Resend can run before applyFeed on cold start. Authorize the
		// legacy path explicitly before writing a pending ordinary intent.
		if err := c.probeDelivery(ctx, conv); err != nil {
			return err
		}
		realm = c.svc.DeliveryRealm()
	}
	if realm != "" {
		request["delivery_realm"] = realm
	}
	err := c.do(ctx, actSend, request, out)
	if !IsCode(err, "delivery_capability_required") || realm != "" {
		return err
	}

	// Activation took place after the probe. Retry exactly the same intent
	// only if a current response can bind it to an authenticated realm.
	if err := c.probeDelivery(ctx, conv); err != nil {
		return err
	}
	realm = c.svc.DeliveryRealm()
	if realm == "" {
		return e2ee.ErrDeliveryCapability
	}
	request["delivery_realm"] = realm
	return c.do(ctx, actSend, request, out)
}

func (c *Client) deliver(ctx context.Context, conv string, p e2ee.PendingSend) (SendResult, error) {
	if p.Version != 0 {
		if p.Version != 1 {
			return SendResult{}, errors.New("e2eeclient: unsupported pending version")
		}
		return c.deliverApplication(ctx, conv, p)
	}
	var res SendResult
	if err := c.sendOrdinary(ctx, conv, p, &res); err != nil {
		return SendResult{}, err
	}
	var sent item
	if len(res.Item) > 0 {
		if err := json.Unmarshal(res.Item, &sent); err != nil {
			return SendResult{}, err
		}
	}
	if c.svc.DeliveryRealm() != "" && !sent.DurableDelivery && !sent.Deleted {
		return SendResult{}, e2ee.ErrDeliveryUnverified
	}
	if sent.DurableDelivery || sent.Deleted {
		return res, c.apply(ctx, conv)
	}
	// Своё место отмечается сразу, если оно следующее; иначе — синхронизацией (свой шифротекст в потоке).
	if err := c.svc.Sent(ctx, conv, p.Key, res.MLSSeq); err != nil && !errors.Is(err, e2ee.ErrSequenceGap) && !errors.Is(err, e2ee.ErrDuplicate) && !errors.Is(err, e2ee.ErrNotFound) {
		return SendResult{}, err
	}
	return res, nil
}

// Sync — применить поток разговора, вступить по Welcome при необходимости, согласовать состав, отправить
// Welcome, точки и отложенное. peers — собеседники (photon_id), если известны вызывающему.
func (c *Client) Sync(ctx context.Context, conv string, peers []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if peers != nil {
		// Состав разговора с сервера (участники группы): по нему же удаляются выбывшие (reconcile).
		// Пустой список означает, что остался только вызывающий. nil — состав неизвестен.
		if err := c.svc.SetPeers(ctx, conv, peers); err != nil {
			return err
		}
	} else {
		var err error
		if peers, err = c.svc.Peers(ctx, conv); err != nil {
			return err
		}
	}
	return c.syncLocked(ctx, conv, peers)
}

func (c *Client) syncLocked(ctx context.Context, conv string, peers []string) error {
	// Доказанное противоречие журнала прозрачности не останавливает синхронизацию: поток применяется, а свои
	// контрольные точки — с доказательством — уходят другим участникам (распространение, ADR-149 §3). Отправку
	// сообщений и изменение состава останавливает политика; ошибка возвращается в конце.
	kterr := c.ktRefresh(ctx, c.ktAccounts(ctx, conv, peers))
	if kterr != nil && !errors.Is(kterr, e2ee.ErrTransparency) {
		return kterr
	}
	if _, err := c.svc.State(ctx, conv); errors.Is(err, e2ee.ErrNoGroup) {
		if joined, err := c.tryJoin(ctx, conv); err != nil || !joined {
			return err
		}
	} else if err != nil {
		return err
	}
	if err := c.resend(ctx, conv); err != nil {
		return err
	}
	if err := c.apply(ctx, conv); err != nil {
		return err
	}
	// Изоляция доказана подписанными точками — повторное вступление по более позднему Welcome (ADR-147 §5).
	if h, err := c.svc.Health(ctx, conv); err == nil && h.Isolated {
		w, seq, found, err := c.welcome(ctx, conv)
		if err != nil {
			return err
		}
		st, _ := c.svc.State(ctx, conv)
		if found && seq > st.JoinSeq {
			dir, err := c.dirBefore(ctx, conv, seq)
			if err != nil {
				return err
			}
			if err := c.svc.Rejoin(ctx, conv, w, seq, dir); err != nil && !errors.Is(err, e2ee.ErrNotIsolated) {
				return err
			}
			if err := c.apply(ctx, conv); err != nil {
				return err
			}
		}
	}
	if err := c.reconcile(ctx, conv, peers); err != nil {
		return err
	}
	// Журналы, полученные согласованием состава, и головы из только что применённых точек.
	if err := c.ktRecheck(ctx, c.ktAccounts(ctx, conv, peers)); err != nil && !errors.Is(err, e2ee.ErrTransparency) {
		return err
	} else if kterr == nil {
		kterr = err
	}
	if err := c.flush(ctx, conv); err != nil {
		return err
	}
	return kterr
}

// resend — отложенные Commit и сообщения после обрыва или перезапуска: те же байты, те же ключи.
func (c *Client) resend(ctx context.Context, conv string) error {
	if op, found, err := c.svc.Pending(ctx, conv); err != nil {
		return err
	} else if found {
		if err := c.do(ctx, actCommit, map[string]any{"conversation_id": conv, "op_id": op.ID, "commit": op.Commit}, nil); err != nil && !IsCode(err, "rate_limited") {
			return err
		}
	}
	ps, err := c.svc.PendingSends(ctx, conv)
	if err != nil {
		return err
	}
	for _, p := range ps {
		if p.Version != 0 {
			if c.mediaTasks != nil || p.TaskID != "" {
				allowed, err := c.taskMaySend(ctx, conv, p)
				if err != nil {
					return err
				}
				if !allowed {
					c.reconcileTaskPending(ctx, conv, p)
					continue
				}
			}
			if _, err := c.deliver(ctx, conv, p); err != nil && !errors.Is(err, e2ee.ErrPublicationTerminal) {
				return err
			}
			continue
		}
		if err := c.sendOrdinary(ctx, conv, p, nil); err != nil {
			return err
		}
	}
	return nil
}

// apply — всё новое в потоке по порядку mls_seq. Отвергнутое занимает место; пропуск останавливает.
func (c *Client) apply(ctx context.Context, conv string) error {
	for attempt := 0; ; attempt++ {
		err := c.applyFeed(ctx, conv)
		if !IsCode(err, "generation_stale") || attempt == 2 {
			return err
		}
	}
}

func (c *Client) applyFeed(ctx context.Context, conv string) error {
	st, err := c.svc.State(ctx, conv)
	if err != nil {
		return err
	}
	items, cursor, err := c.newFeed(ctx, conv, st.Seq)
	if err != nil {
		return err
	}
	var scope eventdelivery.Scope
	offers := map[uint64]eventdelivery.Offer{}
	if c.durableRealm != "" {
		scope, err = c.svc.DeliveryScope(ctx, c.durableRealm, conv, st.GroupID)
		if err != nil {
			return err
		}
		if err := c.flushDeliveryAcks(ctx, scope); err != nil && !IsCode(err, "generation_stale") {
			return err
		}
		offers, err = c.pullDelivery(ctx, scope)
		if err != nil {
			return err
		}
	}
	next := st.Seq + 1
	for _, it := range items {
		if offer, ok := offers[it.MLSSeq]; ok && !it.Deleted {
			if !it.DurableDelivery || it.Kind != "message" || it.MLSType != "application" || it.SendVersion != 0 ||
				it.MLS != base64.StdEncoding.EncodeToString(offer.Ciphertext) {
				return e2ee.ErrDeliveryUnverified
			}
			if it.MLSSeq > next {
				return e2ee.ErrSequenceGap
			}
			if it.MLSSeq == next {
				if err := c.svc.ReceiveDeliveredMessage(ctx, offer.Assignment, it.MLSSeq, offer.Ciphertext); err != nil {
					return err
				}
				next++
			} else if err := c.svc.RebindDeliveryAck(ctx, offer.Assignment, it.MLSSeq, offer.Ciphertext); err != nil {
				return err
			}
			delete(offers, it.MLSSeq)
			continue
		}
		if it.DurableDelivery && !it.Deleted && it.MLSSeq >= next {
			return e2ee.ErrDeliveryUnverified
		}
		if it.Deleted {
			delete(offers, it.MLSSeq)
		}

		if it.MLSSeq < next {
			switch {
			case it.Deleted:
				if err := c.applyTombstone(ctx, conv, it.MLSSeq); err != nil {
					return err
				}
			default:
				msg, err := base64.StdEncoding.DecodeString(it.MLS)
				if err != nil {
					return errors.New("e2eeclient: bad replay envelope in feed")
				}
				kind, binding := "", it.binding()
				if it.MLSType == "dir" || it.MLSType == "cp" {
					kind, binding = it.MLSType, e2ee.BindingContext{}
				}
				err = c.svc.CheckFeedReplay(ctx, conv, it.MLSSeq, kind, msg, binding)
				if it.Kind == "message" && errors.Is(err, e2ee.ErrEventTombstoned) {
					continue // an older copy of the message cannot override its tombstone
				}
				if err != nil && !errors.Is(err, e2ee.ErrLegacyEventReceipt) {
					return err
				}
			}
			continue
		}
		if it.MLSSeq != next {
			return e2ee.ErrSequenceGap
		}
		if it.Deleted {
			err = c.applyTombstone(ctx, conv, it.MLSSeq)
		} else {
			msg, derr := base64.StdEncoding.DecodeString(it.MLS)
			if derr != nil {
				return errors.New("e2eeclient: bad envelope in feed")
			}
			switch it.MLSType {
			case "dir":
				err = c.svc.ReceiveDir(ctx, conv, it.MLSSeq, msg)
			case "cp":
				err = c.svc.ReceiveCheckpoint(ctx, conv, it.MLSSeq, msg)
			default:
				_, err = c.svc.ReceiveBound(ctx, conv, it.MLSSeq, msg, it.binding())
			}
		}
		if err != nil && !errors.Is(err, e2ee.ErrRejected) && !errors.Is(err, e2ee.ErrDuplicate) {
			return err
		}
		next++
	}
	if c.durableRealm != "" {
		// The presentation cursor may be ahead of a renewed assignment.
		for seq, offer := range offers {
			if seq < next {
				if err := c.svc.RebindDeliveryAck(ctx, offer.Assignment, seq, offer.Ciphertext); err != nil {
					return err
				}
			}
		}
	}
	// Всё прочитанное применено: следующее чтение — только новое после курсора.
	if cursor != "" {
		after, err := c.svc.State(ctx, conv)
		if err != nil {
			return err
		}
		if c.feeds == nil {
			c.feeds = map[string]feedMark{}
		}
		c.feeds[conv] = feedMark{cursor: cursor, seq: after.Seq}
	}
	if c.durableRealm != "" {
		return c.flushDeliveryAcks(ctx, scope)
	}
	return nil
}

// flush — свои Welcome (1307) и контрольные точки (1309).
func (c *Client) flush(ctx context.Context, conv string) error {
	if w, found, err := c.svc.PendingWelcome(ctx, conv); err != nil {
		return err
	} else if found {
		ws := make([]map[string]any, 0, len(w.To))
		for _, r := range w.To {
			ws = append(ws, map[string]any{"photon_id": r.PhotonID, "device_id": r.DeviceID, "welcome": w.Welcome})
		}
		if len(ws) > 0 {
			if err := c.do(ctx, actWelcomePut, map[string]any{"conversation_id": conv, "op_id": w.OpID, "welcomes": ws}, nil); err != nil {
				return err
			}
		}
		if err := c.svc.WelcomeSent(ctx, conv, w.OpID); err != nil {
			return err
		}
	}
	cps, err := c.svc.PendingCheckpoints(ctx, conv)
	if err != nil {
		return err
	}
	for _, cp := range cps {
		var res struct {
			MLSSeq uint64 `json:"mls_seq"`
		}
		if err := c.do(ctx, actCheckpoint, map[string]any{"conversation_id": conv, "checkpoint": cp}, &res); err != nil {
			return err
		}
		if st, err := c.svc.State(ctx, conv); err == nil && st.Seq+1 == res.MLSSeq {
			if err := c.svc.ReceiveCheckpoint(ctx, conv, res.MLSSeq, cp); err != nil {
				return err
			}
		}
	}
	if len(cps) > 0 {
		return c.svc.CheckpointsSent(ctx, conv, len(cps))
	}
	return nil
}

// reconcile — состав группы к целевому (ADR-148 §5): журналы участников в поток; отозванные — удалить;
// действующие устройства с ключом MLS подтверждённых аккаунтов — добавить. Состав меняется только из
// подтверждённого и неизолированного состояния; при отказе политики — без ошибки (повторит следующая
// синхронизация, когда пользователь подтвердит код).
func (c *Client) reconcile(ctx context.Context, conv string, peers []string) error {
	h, err := c.svc.Health(ctx, conv)
	if err != nil || !h.Confirmed || h.Isolated {
		return err
	}
	if _, pending, err := c.svc.Pending(ctx, conv); err != nil || pending {
		return err
	}
	mkeys, err := c.svc.MemberKeys(ctx, conv)
	if err != nil {
		return err
	}
	members := make([][]byte, 0, len(mkeys))
	for _, m := range mkeys {
		members = append(members, m.Identity)
	}
	accts := map[string]bool{c.account: true}
	for _, p := range peers {
		accts[p] = true
	}
	inGroup := map[string]bool{}
	for _, m := range members {
		inGroup[string(m)] = true
		if a, _, ok := e2ee.ParseIdentity(m); ok {
			accts[a] = true
		}
	}
	names := make([]string, 0, len(accts))
	for a := range accts {
		names = append(names, a)
	}
	sort.Strings(names)
	for _, a := range names {
		if current, err := c.journalCurrent(ctx, a); err != nil {
			return err
		} else if current {
			continue
		}
		if err := c.Fetch(ctx, a); err != nil && !errors.Is(err, e2ee.ErrDirectoryConflict) {
			return err
		}
	}
	if err := c.relay(ctx, conv, names); err != nil {
		return err
	}
	set, err := c.svc.Directory(ctx, conv)
	if err != nil {
		return err
	}
	// Удаляются отозванные устройства, листья с ключом, которого больше нет в журнале (устройство утратило
	// состояние MLS и привязало новый ключ): такой лист никто не прочтёт, — и устройства аккаунтов, выбывших из
	// разговора (состав — с сервера; удалить по нему можно, добавить сверх него — нельзя). Добавление заново —
	// следующим Commit, когда устройства уже нет в группе.
	wanted := map[string]bool{c.account: true}
	for _, p := range peers {
		wanted[p] = true
	}
	var remove [][]byte
	for _, m := range mkeys {
		a, d, _ := e2ee.ParseIdentity(m.Identity)
		dev, active := set[a].Active(d)
		if !active || (len(dev.MLS) > 0 && !bytes.Equal(dev.MLS, m.Key)) || (peers != nil && !wanted[a]) {
			remove = append(remove, m.Identity)
		}
	}
	var add []e2ee.NewMember
	for _, a := range names {
		if peers != nil && !wanted[a] {
			continue // выбыл из разговора: его устройства не добавляются
		}
		tr, err := c.svc.Trust(ctx, a)
		if errors.Is(err, ktstorage.ErrRead) {
			return err
		}
		if err != nil || !tr.Trusted {
			continue // журнал раздвоен или проверенная личность сменила ключи — устройства не добавляются
		}
		missing := false
		for d, dev := range set[a].Devices {
			if dev.Active && len(dev.MLS) > 0 && !inGroup[string(e2ee.Identity(a, d))] && !(a == c.account && d == c.devID) {
				missing = true
			}
		}
		if !missing {
			continue
		}
		kps, err := c.claim(ctx, conv, a)
		if err != nil {
			return err
		}
		for _, kp := range kps {
			id := string(e2ee.Identity(a, kp.DeviceID))
			if dev, ok := set[a].Active(kp.DeviceID); ok && len(dev.MLS) > 0 && !inGroup[id] && !(a == c.account && kp.DeviceID == c.devID) {
				add = append(add, e2ee.NewMember{Recipient: e2ee.Recipient{PhotonID: a, DeviceID: kp.DeviceID}, KeyPackage: kp.KeyPackage})
			}
		}
	}
	if len(add) == 0 && len(remove) == 0 {
		return nil
	}
	op, err := c.svc.PrepareChange(ctx, conv, add, remove)
	if isPolicy(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := c.do(ctx, actCommit, map[string]any{"conversation_id": conv, "op_id": op.ID, "commit": op.Commit}, nil); err != nil {
		return err
	}
	return c.apply(ctx, conv) // решение — по потоку: свой Commit на своём месте или чужой раньше
}

func isPolicy(err error) bool {
	for _, e := range []error{e2ee.ErrAccountUnverified, e2ee.ErrAccountChanged, e2ee.ErrUnconfirmed, e2ee.ErrIsolated, e2ee.ErrDirectoryBehind,
		e2ee.ErrDirectoryConflict, e2ee.ErrMemberRevoked, e2ee.ErrPendingCommit} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

type claimedKP struct {
	DeviceID   string `json:"device_id"`
	KeyPackage []byte `json:"key_package"`
}

// claim — KeyPackage действующих устройств аккаунта (1301). Ключ идемпотентности — на разговор, аккаунт и
// место потока: повтор после обрыва получает ту же выдачу, следующее изменение — новую.
func (c *Client) claim(ctx context.Context, conv, acct string) ([]claimedKP, error) {
	st, err := c.svc.State(ctx, conv)
	if err != nil {
		return nil, err
	}
	var out struct {
		KeyPackages []claimedKP `json:"key_packages"`
	}
	id := fmt.Sprintf("%s:%s:%d", conv, acct, st.Seq)
	if len(id) > 64 {
		id = id[len(id)-64:]
	}
	if err := c.do(ctx, actKPClaim, map[string]any{"photon_id": acct, "claim_id": id}, &out); err != nil {
		return nil, err
	}
	return out.KeyPackages, nil
}

// relay — записи журналов, которых нет в справочнике группы, в поток (1308).
func (c *Client) relay(ctx context.Context, conv string, accts []string) error {
	es, err := c.svc.RelayNeeded(ctx, conv, accts...)
	if err != nil {
		return err
	}
	if len(es) == 0 {
		return nil
	}
	for _, e := range es {
		if err := c.do(ctx, actDirRelay, map[string]any{"conversation_id": conv, "entry": e.Marshal()}, nil); err != nil {
			return err
		}
	}
	return c.apply(ctx, conv)
}

// Messages — расшифрованные сообщения разговора после места after.
func (c *Client) Messages(ctx context.Context, conv string, after uint64, limit int) ([]e2ee.Message, error) {
	return c.svc.Messages(ctx, conv, after, limit)
}

// ExportHistory snapshots only the application content already readable on this device.
func (c *Client) ExportHistory(ctx context.Context) (json.RawMessage, error) {
	return c.svc.ExportHistory(ctx)
}

// EnrollmentCode — код подтверждения регистрации устройства (docs/device-auth.md §3, devices.Code сервера): от
// pending_id и ключа устройства. Обе стороны вычисляют его сами — из своего ключа (новое устройство) и из ключа,
// который вносят в журнал (подтверждающее): сервер, подменивший ключ, дал бы разные коды на двух экранах.
func EnrollmentCode(pendingID string, pub []byte) string {
	h := sha256.New()
	h.Write([]byte("photon-device-code:"))
	h.Write([]byte(pendingID))
	h.Write([]byte{0})
	h.Write(pub)
	sum := h.Sum(nil)
	return fmt.Sprintf("%06d", binary.BigEndian.Uint64(sum[:8])%1_000_000)
}

// ErrCodeMismatch — код, который пользователь сверил, не выводится из ключа, который вносится в журнал.
var ErrCodeMismatch = errors.New("e2eeclient: enrollment code does not match the device key")

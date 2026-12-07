// Package mlsgo — движок services/e2ee на github.com/thomas-vilte/mls-go.
//
// Свой MLS здесь не реализуется: всё криптографическое делает mls-go. Адаптер
// выбирает его режимы и закрывает два места, где удобный API библиотеки
// небезопасен для Photon:
//
//   - Ключ подписи. Client с базовой учётной записью на каждом NewClient
//     генерирует новый ключ, и после перезапуска подписывал бы ключом, которого
//     нет в листе группы. Поэтому учётная запись — X.509 (WithX509Credential) с
//     ключом P-256 устройства, который хранится в Store; набор шифров 0x0002.
//   - Закрытые ключи KeyPackage Client держит только в памяти (pendingKPs):
//     опубликованный KeyPackage после перезапуска был бы бесполезен. Поэтому
//     KeyPackage выпускается и принимается (JoinFromWelcomeWithContext) здесь,
//     с закрытой частью в Store и той же проверкой участников, что в
//     Client.JoinGroup.
//
// Commit — только поэтапный (CommitPendingProposalsStaged → ConfirmPendingCommit в буфер операции, CommitAdd):
// InviteMember/RemoveMember/SelfUpdate применяют Commit до решения сервера и
// здесь не используются. Кэш группы выключен (CacheNone): состояние читается и
// пишется через Store операции, которую services/e2ee фиксирует вместе с seq.
package mlsgo

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"time"

	mls "github.com/thomas-vilte/mls-go"
	"github.com/thomas-vilte/mls-go/ciphersuite"
	"github.com/thomas-vilte/mls-go/credentials"
	"github.com/thomas-vilte/mls-go/framing"
	"github.com/thomas-vilte/mls-go/group"
	"github.com/thomas-vilte/mls-go/keypackages"
	"github.com/wiloris/photon/photon-core/services/e2ee"
)

// Suite — набор шифров групп: MLS_128_DHKEMP256_AES128GCM_SHA256_P256 (0x0002).
const Suite = ciphersuite.MLS128DHKEMP256

// Ключи Store движка.
const (
	keySigning = "id/signing" // PKCS#8 ключа подписи P-256
	keyCert    = "id/cert"    // самоподписанный сертификат с этим ключом
	keyKPIndex = "kp/index"   // JSON: отпечатки неиспользованных KeyPackage
	kpPrefix   = "kp/"        // kp/<отпечаток> — KeyPackage и его закрытые ключи
	grpPrefix  = "g/"         // g/<hex id группы> — состояние группы mls-go
)

// certValidity — срок самоподписанного сертификата устройства. mls-go
// проверяет срок у каждого листа; ключ устройства меняется заменой листа.
const certValidity = 10 * 365 * 24 * time.Hour

// Directory решает, может ли участник быть в группе: идентичность Photon и
// ключ подписи (PKIX DER). Это проверка учётной записи MLS (AS, RFC 9420 §5.3):
// без неё сервер мог бы добавить в группу любой ключ.
type Directory interface {
	Authorize(ctx context.Context, identity, signatureKey []byte) error
}

// Config — параметры движка.
type Config struct {
	// Identity — идентичность этого устройства в Photon (как в Directory).
	Identity []byte
	// Directory обязателен: движок без проверки участников не создаётся.
	Directory Directory
	// Padding — размер выравнивания прикладных сообщений (байт). 0 — 256:
	// без выравнивания длина открытого текста видна серверу точно.
	Padding int
}

// Engine реализует e2ee.Engine. Операции последовательны.
type Engine struct {
	cfg Config

	mu     sync.Mutex
	cur    e2ee.Store // Store текущей операции
	client *mls.Client
	cred   *credentials.CredentialWithKey
	sig    *ecdsa.PrivateKey
	cert   []byte
}

var (
	_ e2ee.Engine              = (*Engine)(nil)
	_ e2ee.IdentityProvisioner = (*Engine)(nil)
)

// New checks configuration. Normal MLS operations require an existing identity.
func New(cfg Config) (*Engine, error) {
	if len(cfg.Identity) == 0 || cfg.Directory == nil {
		return nil, errors.New("mlsgo: identity and directory are required")
	}
	if cfg.Padding == 0 {
		cfg.Padding = 256
	}
	return &Engine{cfg: cfg}, nil
}

func (e *Engine) String() string   { return "mlsgo.Engine" }
func (e *Engine) GoString() string { return "mlsgo.Engine" }

// with выполняет fn с Store операции st, подняв Client при необходимости.
func (e *Engine) with(ctx context.Context, st e2ee.Store, fn func() error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cur = st
	defer func() { e.cur = nil }()
	if err := e.ensure(); err != nil {
		return err
	}
	return fn()
}

func (e *Engine) ensure() error {
	priv, certDER, err := e.loadIdentity()
	if err != nil {
		return err
	}
	if e.client != nil && priv.Equal(e.sig) && bytes.Equal(certDER, e.cert) {
		return nil
	}
	cred, err := credentials.GenerateX509CredentialWithKey(certDER, priv)
	if err != nil {
		return errors.New("mlsgo: device credential is invalid")
	}
	client, err := mls.NewClient(e.cfg.Identity, Suite,
		mls.WithX509Credential(certDER, priv),
		mls.WithStorage(groupStorage{e}, keyStore{}),
		mls.WithCredentialValidator(validator{e}),
		mls.WithPaddingSize(e.cfg.Padding),
		mls.WithCacheStrategy(mls.CacheNone),
		mls.WithLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		return errors.New("mlsgo: creating MLS client failed")
	}
	e.client, e.cred, e.sig, e.cert = client, cred, priv, certDER
	return nil
}

// ProvisionIdentity creates a pair only in a verified enrollment transaction.
func (e *Engine) ProvisionIdentity(st e2ee.Store) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cur = st
	defer func() { e.cur = nil }()
	_, _, err := e.loadIdentity()
	if !errors.Is(err, e2ee.ErrNotFound) {
		return err
	}
	_, _, err = e.createIdentity()
	return err
}

func (e *Engine) loadIdentity() (*ecdsa.PrivateKey, []byte, error) {
	der, keyErr := e.cur.Get(keySigning)
	if keyErr != nil && !errors.Is(keyErr, e2ee.ErrNotFound) {
		return nil, nil, keyErr
	}
	certDER, certErr := e.cur.Get(keyCert)
	if certErr != nil && !errors.Is(certErr, e2ee.ErrNotFound) {
		return nil, nil, certErr
	}
	switch {
	case keyErr != nil && certErr != nil:
		return nil, nil, e2ee.ErrNotFound
	case keyErr != nil:
		return nil, nil, errors.New("mlsgo: signing key missing from existing identity")
	case certErr != nil:
		return nil, nil, errors.New("mlsgo: certificate missing from existing identity")
	}
	k, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, nil, errors.New("mlsgo: stored signing key is corrupt")
	}
	priv, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, nil, errors.New("mlsgo: stored signing key has wrong type")
	}
	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		return nil, nil, errors.New("mlsgo: stored certificate is corrupt")
	}
	public, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || !priv.PublicKey.Equal(public) || cert.Subject.CommonName != hex.EncodeToString(e.cfg.Identity) {
		return nil, nil, errors.New("mlsgo: certificate does not match the stored identity")
	}
	return priv, certDER, nil
}

func (e *Engine) createIdentity() (*ecdsa.PrivateKey, []byte, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: hex.EncodeToString(e.cfg.Identity)},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(certValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, errors.New("mlsgo: creating device certificate failed")
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, nil, err
	}
	if err := e.cur.Put(keySigning, der); err != nil {
		return nil, nil, err
	}
	if err := e.cur.Put(keyCert, certDER); err != nil {
		return nil, nil, err
	}
	return priv, certDER, nil
}

// ── хранилище для mls-go ───────────────────────────────────────────────

// storeError — сбой Store: локальная ошибка, не отказ по содержимому сообщения.
type storeError struct{ err error }

func (s storeError) Error() string { return "mlsgo: store: " + s.err.Error() }
func (s storeError) Unwrap() error { return s.err }

type groupStorage struct{ e *Engine }

func grpKey(id *group.ID) string { return grpPrefix + hex.EncodeToString(id.AsSlice()) }

func (g groupStorage) SaveGroupState(_ context.Context, id *group.ID, state []byte) error {
	if err := g.e.cur.Put(grpKey(id), state); err != nil {
		return storeError{err}
	}
	return nil
}

func (g groupStorage) LoadGroupState(_ context.Context, id *group.ID) ([]byte, error) {
	b, err := g.e.cur.Get(grpKey(id))
	if errors.Is(err, e2ee.ErrNotFound) {
		return nil, mls.ErrGroupNotFound
	}
	if err != nil {
		return nil, storeError{err}
	}
	return b, nil
}

func (g groupStorage) DeleteGroupState(_ context.Context, id *group.ID) error {
	if err := g.e.cur.Delete(grpKey(id)); err != nil {
		return storeError{err}
	}
	return nil
}

// keyStore — ничего не хранит намеренно. mls-go пишет сюда копии ключа подписи
// и ключа листа, но не читает их: ключ листа и ключи пути входят в состояние
// группы (group/state.go: my_leaf_encryption_key), ключ подписи — в Store
// движка. Вторая копия секретов была бы лишней.
type keyStore struct{}

func (keyStore) StoreSignatureKey(context.Context, *group.ID, *ciphersuite.SignaturePrivateKey) error {
	return nil
}
func (keyStore) LoadSignatureKey(context.Context, *group.ID) (*ciphersuite.SignaturePrivateKey, error) {
	return nil, errors.New("mlsgo: signature key is not kept in key store")
}
func (keyStore) StoreLeafEncryptionKey(context.Context, *group.ID, group.LeafNodeIndex, []byte) error {
	return nil
}
func (keyStore) LoadLeafEncryptionKey(context.Context, *group.ID, group.LeafNodeIndex) ([]byte, error) {
	return nil, errors.New("mlsgo: leaf key is not kept in key store")
}

// ── проверка участников ────────────────────────────────────────────────

type validator struct{ e *Engine }

// ValidateCredential: сертификат самоподписан ключом P-256, идентичность — из
// CommonName, решение — за Directory. Привязку ключа сертификата к ключу
// подписи листа проверяет сама mls-go (treesync/validation.go,
// ValidateWithSignatureKey), срок сертификата — Credential.Validate.
func (v validator) ValidateCredential(ctx context.Context, cred *credentials.Credential) error {
	id, pub, err := memberOf(cred)
	if err != nil {
		return err
	}
	if err := v.e.cfg.Directory.Authorize(ctx, id, pub); err != nil {
		return errUnauthorized
	}
	return nil
}

var errUnauthorized = errors.New("mlsgo: member not authorized")

// memberOf извлекает идентичность и ключ подписи (PKIX DER) участника.
func memberOf(cred *credentials.Credential) (identity, pub []byte, err error) {
	if cred == nil || cred.Type() != credentials.X509Credential || len(cred.Certificates) != 1 {
		return nil, nil, errUnauthorized
	}
	cert, err := x509.ParseCertificate(cred.Certificates[0])
	if err != nil {
		return nil, nil, errUnauthorized
	}
	k, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || k.Curve != elliptic.P256() {
		return nil, nil, errUnauthorized
	}
	// Самоподпись: ключом из самого сертификата. CheckSignatureFrom здесь не
	// годится — он требует от подписанта признака CA, а сертификат устройства не CA.
	if err := cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature); err != nil {
		return nil, nil, errUnauthorized
	}
	id, err := hex.DecodeString(cert.Subject.CommonName)
	if err != nil || len(id) == 0 {
		return nil, nil, errUnauthorized
	}
	pub, err = x509.MarshalPKIXPublicKey(k)
	if err != nil {
		return nil, nil, errUnauthorized
	}
	return id, pub, nil
}

// identityOfCert — идентичность по DER сертификата (ReceivedMessage и
// MemberInfo отдают сертификат как идентичность X.509-участника).
func identityOfCert(der []byte) []byte {
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil
	}
	id, err := hex.DecodeString(cert.Subject.CommonName)
	if err != nil {
		return nil
	}
	return id
}

// ── KeyPackage ─────────────────────────────────────────────────────────

type kpRecord struct {
	KP   []byte `json:"kp"`
	Init []byte `json:"init"` // закрытый ключ HPKE для Welcome
	Enc  []byte `json:"enc"`  // закрытый ключ листа
}

func kpFingerprint(kp []byte) string {
	h := sha256.Sum256(kp)
	return hex.EncodeToString(h[:])
}

func (e *Engine) kpIndex() ([]string, error) {
	b, err := e.cur.Get(keyKPIndex)
	if errors.Is(err, e2ee.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var idx []string
	if err := json.Unmarshal(b, &idx); err != nil {
		return nil, errors.New("mlsgo: key package index is corrupt")
	}
	return idx, nil
}

func (e *Engine) putKPIndex(idx []string) error {
	b, _ := json.Marshal(idx)
	return e.cur.Put(keyKPIndex, b)
}

func (e *Engine) NewKeyPackage(ctx context.Context, st e2ee.Store) ([]byte, error) {
	var out []byte
	err := e.with(ctx, st, func() error {
		kp, priv, err := keypackages.Generate(e.cred, Suite)
		if err != nil {
			return errors.New("mlsgo: generating key package failed")
		}
		kpBytes := kp.Marshal()
		rec, _ := json.Marshal(kpRecord{KP: kpBytes, Init: priv.InitKey.Bytes(), Enc: priv.EncryptionKey.Bytes()})
		fp := kpFingerprint(kpBytes)
		if err := e.cur.Put(kpPrefix+fp, rec); err != nil {
			return err
		}
		idx, err := e.kpIndex()
		if err != nil {
			return err
		}
		if err := e.putKPIndex(append(idx, fp)); err != nil {
			return err
		}
		out = kpBytes
		return nil
	})
	return out, err
}

// ── группа ─────────────────────────────────────────────────────────────

func (e *Engine) CreateGroup(ctx context.Context, st e2ee.Store) ([]byte, error) {
	var gid []byte
	err := e.with(ctx, st, func() error {
		var err error
		gid, err = e.client.CreateGroup(ctx)
		return local(err, "creating group failed")
	})
	return gid, err
}

// CommitAdd — Commit добавления по KeyPackage и Welcome для добавленных.
// Поэтапный путь mls-go (CommitPendingProposalsStaged → ConfirmPendingCommit)
// выполняется целиком внутри Store операции: состояние после Commit уходит в
// буфер, а services/e2ee держит его отложенной операцией до решения сервера
// (ADR-146 §4). Дескриптор mls-go в памяти не переживает вызов — переживать
// перезапуск ему и не нужно. Отказ сервера — просто отброшенный буфер; отмена
// предложений не нужна: они тоже были только в буфере.
func (e *Engine) CommitAdd(ctx context.Context, st e2ee.Store, groupID []byte, kps [][]byte) (commit, welcome []byte, err error) {
	return e.CommitChange(ctx, st, groupID, kps, nil)
}

// CommitChange — CommitAdd с удалением участников (идентичности Photon): тот же поэтапный путь в буфере.
func (e *Engine) CommitChange(ctx context.Context, st e2ee.Store, groupID []byte, kps [][]byte, remove [][]byte) (commit, welcome []byte, err error) {
	if len(kps) == 0 && len(remove) == 0 {
		return nil, nil, errors.New("mlsgo: empty commit")
	}
	err = e.with(ctx, st, func() error {
		if len(remove) > 0 {
			ms, err := e.client.ListMembers(ctx, groupID)
			if err != nil {
				return local(err, "listing members failed")
			}
			for _, id := range remove {
				var cert []byte
				for _, m := range ms {
					if bytes.Equal(identityOfCert(m.Identity), id) {
						cert = m.Identity
					}
				}
				if cert == nil {
					return fmt.Errorf("%w: no such member", e2ee.ErrInvalidMessage)
				}
				if _, err := e.client.ProposeRemoveMember(ctx, groupID, cert); err != nil {
					return local(err, "proposing remove failed")
				}
			}
		}
		for _, kp := range kps {
			if _, err := e.client.ProposeAddMember(ctx, groupID, kp); err != nil {
				if errors.Is(err, errUnauthorized) {
					return fmt.Errorf("%w: %w", e2ee.ErrInvalidMessage, e2ee.ErrUnauthorizedMember)
				}
				return local(err, "proposing add failed")
			}
		}
		h, err := e.client.CommitPendingProposalsStaged(ctx, groupID)
		if err != nil {
			if errors.Is(err, errUnauthorized) {
				return fmt.Errorf("%w: %w", e2ee.ErrInvalidMessage, e2ee.ErrUnauthorizedMember)
			}
			return local(err, "staging commit failed")
		}
		commit = append([]byte(nil), h.CommitBytes()...)
		w, err := e.client.ConfirmPendingCommit(ctx, h)
		if err != nil {
			return local(err, "confirming commit failed")
		}
		welcome = w
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return commit, welcome, nil
}

func (e *Engine) Join(ctx context.Context, st e2ee.Store, welcomeBytes []byte) ([]byte, error) {
	var gid []byte
	err := e.with(ctx, st, func() error {
		msg, err := framing.UnmarshalMLSMessage(welcomeBytes)
		if err != nil || len(msg.Welcome) == 0 {
			return fmt.Errorf("%w: welcome", e2ee.ErrInvalidMessage)
		}
		welcome, err := group.UnmarshalWelcome(msg.Welcome)
		if err != nil {
			return fmt.Errorf("%w: welcome", e2ee.ErrInvalidMessage)
		}
		idx, err := e.kpIndex()
		if err != nil {
			return err
		}
		for i, fp := range idx {
			g, ok, err := e.tryJoin(ctx, welcome, fp)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			// Та же проверка, что в Client.JoinGroup: все участники — через Directory.
			for _, m := range g.GetMembers() {
				if err := (validator{e}).ValidateCredential(ctx, m.Credential); err != nil {
					return fmt.Errorf("%w: %w", e2ee.ErrInvalidMessage, e2ee.ErrUnauthorizedMember)
				}
			}
			g.SetPaddingSize(e.cfg.Padding)
			state, err := g.MarshalState()
			if err != nil {
				return errors.New("mlsgo: serializing joined group failed")
			}
			if err := (groupStorage{e}).SaveGroupState(ctx, g.ID(), state); err != nil {
				return err
			}
			// KeyPackage одноразовый: закрытая часть удаляется вместе со вступлением.
			if err := e.cur.Delete(kpPrefix + fp); err != nil {
				return err
			}
			if err := e.putKPIndex(append(idx[:i:i], idx[i+1:]...)); err != nil {
				return err
			}
			gid = g.ID().AsSlice()
			return nil
		}
		return fmt.Errorf("%w: no key package matches welcome", e2ee.ErrInvalidMessage)
	})
	return gid, err
}

func (e *Engine) tryJoin(ctx context.Context, welcome *group.Welcome, fp string) (*group.Group, bool, error) {
	b, err := e.cur.Get(kpPrefix + fp)
	if err != nil {
		return nil, false, err
	}
	var rec kpRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, false, errors.New("mlsgo: stored key package is corrupt")
	}
	kp, err := keypackages.UnmarshalKeyPackage(rec.KP)
	if err != nil {
		return nil, false, errors.New("mlsgo: stored key package is corrupt")
	}
	initKey, err1 := ecdh.P256().NewPrivateKey(rec.Init)
	encKey, err2 := ecdh.P256().NewPrivateKey(rec.Enc)
	if err1 != nil || err2 != nil {
		return nil, false, errors.New("mlsgo: stored key package keys are corrupt")
	}
	priv := &keypackages.KeyPackagePrivateKeys{InitKey: initKey, EncryptionKey: encKey, SignatureKey: e.sig}
	g, err := group.JoinFromWelcomeWithContext(ctx, welcome, kp, priv, nil)
	if err != nil {
		return nil, false, nil // Welcome не для этого KeyPackage
	}
	return g, true, nil
}

// ── сообщения ──────────────────────────────────────────────────────────

func (e *Engine) Encrypt(ctx context.Context, st e2ee.Store, groupID, plaintext []byte) ([]byte, error) {
	var out []byte
	err := e.with(ctx, st, func() error {
		var err error
		out, err = e.client.SendMessage(ctx, groupID, plaintext)
		return local(err, "encrypting failed")
	})
	return out, err
}

func (e *Engine) Process(ctx context.Context, st e2ee.Store, groupID, message []byte) (e2ee.Processed, error) {
	var res e2ee.Processed
	err := e.with(ctx, st, func() error {
		msg, err := framing.UnmarshalMLSMessage(message)
		if err != nil {
			return fmt.Errorf("%w: format", e2ee.ErrInvalidMessage)
		}
		// Сообщение из эпохи, которой у нас ещё нет: при строгом порядке сервера это не задержка, а другая ветка
		// группы (отправитель принял Commit, который мы отвергли). Отказ — без обращения к состоянию группы.
		var msgEpoch uint64
		if pm, ok := msg.AsPrivate(); ok {
			msgEpoch = pm.Epoch
		} else if pub, ok := msg.AsPublic(); ok {
			msgEpoch = pub.Content.Epoch
		}
		cur, err := e.client.Epoch(ctx, groupID)
		if err != nil {
			return local(err, "reading epoch failed")
		}
		if msgEpoch > cur {
			return fmt.Errorf("%w: %w: %w", e2ee.ErrInvalidMessage, e2ee.ErrWrongEpoch, e2ee.ErrFutureEpoch)
		}
		if _, ok := msg.AsPrivate(); ok {
			r, err := e.client.ReceiveMessage(ctx, groupID, message)
			if err != nil {
				return classify(err)
			}
			res = e2ee.Processed{Kind: e2ee.KindApplication, Plaintext: r.Plaintext, Sender: identityOfCert(r.SenderIdentity)}
		} else if pub, ok := msg.AsPublic(); ok && pub.Content.ContentType() == framing.ContentTypeCommit {
			if err := e.client.ProcessCommit(ctx, groupID, message); err != nil {
				return classify(err)
			}
			res = e2ee.Processed{Kind: e2ee.KindCommit}
		} else {
			// Отдельные Proposal и прочее — не на этом этапе: отказ, а не молчаливое игнорирование.
			return fmt.Errorf("%w: unsupported message type", e2ee.ErrInvalidMessage)
		}
		epoch, err := e.client.Epoch(ctx, groupID)
		if err != nil {
			return local(err, "reading epoch failed")
		}
		res.Epoch = epoch
		return nil
	})
	return res, err
}

func (e *Engine) Epoch(ctx context.Context, st e2ee.Store, groupID []byte) (uint64, error) {
	var ep uint64
	err := e.with(ctx, st, func() error {
		var err error
		ep, err = e.client.Epoch(ctx, groupID)
		return local(err, "reading epoch failed")
	})
	return ep, err
}

// MemberKeys — участники с ключами подписи: ключ берётся из сертификата листа (его совпадение с ключом листа
// проверяет mls-go).
func (e *Engine) MemberKeys(ctx context.Context, st e2ee.Store, groupID []byte) ([]e2ee.Member, error) {
	var out []e2ee.Member
	err := e.with(ctx, st, func() error {
		ms, err := e.client.ListMembers(ctx, groupID)
		if err != nil {
			return local(err, "listing members failed")
		}
		for _, m := range ms {
			id, pub, err := memberOf(credentials.NewX509Credential([][]byte{m.Identity}))
			if err != nil {
				return errors.New("mlsgo: member credential is not readable")
			}
			out = append(out, e2ee.Member{Identity: id, Key: pub})
		}
		return nil
	})
	return out, err
}

// authenticatorDomain — домен значения контрольной точки: сам epoch_authenticator не публикуется.
const authenticatorDomain = "photon-mls-epoch-authenticator-v1\x00"

func (e *Engine) Authenticator(ctx context.Context, st e2ee.Store, groupID []byte) (uint64, []byte, error) {
	var ep uint64
	var dg []byte
	err := e.with(ctx, st, func() error {
		var err error
		if ep, err = e.client.Epoch(ctx, groupID); err != nil {
			return local(err, "reading epoch failed")
		}
		a, err := e.client.EpochAuthenticator(ctx, groupID)
		if err != nil || len(a) == 0 {
			return local(err, "reading epoch authenticator failed")
		}
		h := sha256.New()
		h.Write([]byte(authenticatorDomain))
		h.Write(a)
		dg = h.Sum(nil)
		return nil
	})
	return ep, dg, err
}

func (e *Engine) SigningKey(ctx context.Context, st e2ee.Store) ([]byte, error) {
	var der []byte
	err := e.with(ctx, st, func() error {
		var err error
		der, err = x509.MarshalPKIXPublicKey(&e.sig.PublicKey)
		return err
	})
	return der, err
}

func (e *Engine) Sign(ctx context.Context, st e2ee.Store, data []byte) ([]byte, error) {
	var sig []byte
	err := e.with(ctx, st, func() error {
		d := sha256.Sum256(data)
		var err error
		sig, err = ecdsa.SignASN1(rand.Reader, e.sig, d[:])
		return err
	})
	return sig, err
}

func (e *Engine) Members(ctx context.Context, st e2ee.Store, groupID []byte) ([][]byte, error) {
	var out [][]byte
	err := e.with(ctx, st, func() error {
		ms, err := e.client.ListMembers(ctx, groupID)
		if err != nil {
			return local(err, "listing members failed")
		}
		for _, m := range ms {
			out = append(out, identityOfCert(m.Identity))
		}
		return nil
	})
	return out, err
}

// ── ошибки ─────────────────────────────────────────────────────────────

// classify переводит ошибку mls-go по входящему сообщению в код. Сбой Store —
// локальный (seq не сдвигается); всё остальное — отказ по содержимому.
// Текст ошибок mls-go не передаётся дальше: только коды.
func classify(err error) error {
	var se storeError
	switch {
	case errors.As(err, &se):
		return se
	case errors.Is(err, mls.ErrGroupNotFound):
		return errors.New("mlsgo: group state missing")
	case mls.IsEpochMismatch(err), errors.Is(err, group.ErrUnknownEpoch):
		return fmt.Errorf("%w: %w", e2ee.ErrInvalidMessage, e2ee.ErrWrongEpoch)
	case errors.Is(err, errUnauthorized):
		return fmt.Errorf("%w: %w", e2ee.ErrInvalidMessage, e2ee.ErrUnauthorizedMember)
	case mls.IsInvalidSignature(err):
		return fmt.Errorf("%w: signature", e2ee.ErrInvalidMessage)
	case mls.IsDecryptionFailed(err):
		return fmt.Errorf("%w: decryption", e2ee.ErrInvalidMessage)
	default:
		return fmt.Errorf("%w: rejected by MLS", e2ee.ErrInvalidMessage)
	}
}

// local — ошибка операции, не связанной с входящим сообщением: сбой Store
// проходит как есть, прочее — фиксированный текст без данных mls-go.
func local(err error, what string) error {
	if err == nil {
		return nil
	}
	var se storeError
	if errors.As(err, &se) {
		return se
	}
	if errors.Is(err, mls.ErrGroupNotFound) {
		return errors.New("mlsgo: group state missing")
	}
	return errors.New("mlsgo: " + what)
}

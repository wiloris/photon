// photon-trustops — выпуск документов свежести статуса доверия (ADR-135, docs/server-trust-freshness.md §7).
//
//	keygen     — ключ свежести F (ECDSA P-256, PEM, 0600) и его key_id;
//	delegation — делегирование ключей F; подписывают ≥ 2 корня (церемония): ротация — несколько -key,
//	             отзыв — -revoke; пустой набор -key приостанавливает свежесть;
//	freshness  — утверждение свежести о файле статуса (онлайн, trust-ops; рекомендуется раз в сутки);
//	publish    — снимок статуса, делегирования и утверждения одним файлом, записанным атомарно (D-5): узел
//	             никогда не отдаёт частично опубликованное состояние.
//
// Каждый выпущенный документ перед записью проверяется тем же servertrust, что у клиента (-roots): инструмент не
// пишет того, что клиент отвергнет.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wiloris/photon/photon-core/servertrust"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(s string) error { *m = append(*m, s); return nil }

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "использование: photon-trustops keygen|delegation|freshness [флаги]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "keygen":
		err = keygen(os.Args[2:])
	case "delegation":
		err = delegation(os.Args[2:], time.Now())
	case "freshness":
		err = freshness(os.Args[2:], time.Now())
	case "publish":
		err = publish(os.Args[2:], time.Now())
	default:
		err = fmt.Errorf("неизвестная команда %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "photon-trustops:", err)
		os.Exit(1)
	}
}

func readKey(path string) (*ecdsa.PrivateKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	blk, _ := pem.Decode(b)
	if blk == nil {
		return nil, fmt.Errorf("%s: не PEM", path)
	}
	k, err := x509.ParseECPrivateKey(blk.Bytes)
	if err != nil {
		if pk, perr := x509.ParsePKCS8PrivateKey(blk.Bytes); perr == nil {
			if ek, ok := pk.(*ecdsa.PrivateKey); ok {
				return ek, nil
			}
		}
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return k, nil
}

func readRoots(path string) (*servertrust.Verifier, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var roots []*x509.Certificate
	for rest := b; ; {
		var blk *pem.Block
		if blk, rest = pem.Decode(rest); blk == nil {
			break
		}
		c, err := x509.ParseCertificate(blk.Bytes)
		if err != nil {
			return nil, err
		}
		roots = append(roots, c)
	}
	return servertrust.NewVerifier(roots)
}

func writeNew(path string, b []byte, mode os.FileMode) error {
	if path == "" {
		return errors.New("нужен -out")
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, mode); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func keygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	out := fs.String("out", "", "файл закрытого ключа F (PEM)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if _, err := os.Stat(*out); err == nil {
		return fmt.Errorf("%s уже существует: ключ не заменяется", *out)
	}
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	der, err := x509.MarshalECPrivateKey(k)
	if err != nil {
		return err
	}
	if err := writeNew(*out, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		return err
	}
	pub, _ := x509.MarshalPKIXPublicKey(&k.PublicKey)
	if err := writeNew(*out+".pub", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pub}), 0o644); err != nil {
		return err
	}
	id, _, _ := servertrust.PublicKeyID(&k.PublicKey)
	fmt.Println(id)
	return nil
}

func readPub(path string) (*ecdsa.PublicKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	blk, _ := pem.Decode(b)
	if blk == nil {
		return nil, fmt.Errorf("%s: не PEM", path)
	}
	p, err := x509.ParsePKIXPublicKey(blk.Bytes)
	if err != nil {
		return nil, err
	}
	ek, ok := p.(*ecdsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("%s: не ECDSA", path)
	}
	return ek, nil
}

func delegation(args []string, now time.Time) error {
	fs := flag.NewFlagSet("delegation", flag.ContinueOnError)
	version := fs.Uint64("version", 0, "версия делегирования (больше действующей)")
	var keys, revoke, rootKeys multi
	fs.Var(&keys, "key", "открытый ключ F (PEM); можно несколько — ротация с перекрытием")
	fs.Var(&revoke, "revoke", "key_id отзываемого ключа F; можно несколько")
	fs.Var(&rootKeys, "root-key", "закрытый ключ корня (PEM); нужно ≥ 2")
	validity := fs.Duration("validity", 365*24*time.Hour, "срок ключей F (≤ 400 сут)")
	roots := fs.String("roots", "", "корни сборки (PEM) для проверки результата")
	out := fs.String("out", "", "файл делегирования")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(rootKeys) < 2 || *roots == "" {
		return errors.New("нужно ≥ 2 -root-key и -roots")
	}
	d := servertrust.Delegation{Version: *version, IssuedAt: now.UTC().Truncate(time.Second), RevokedKeys: revoke}
	for _, p := range keys {
		pub, err := readPub(p)
		if err != nil {
			return err
		}
		fk, err := servertrust.NewFreshKey(pub, now.Add(-time.Hour), now.Add(*validity))
		if err != nil {
			return err
		}
		d.Keys = append(d.Keys, fk)
	}
	var signers []*ecdsa.PrivateKey
	for _, p := range rootKeys {
		k, err := readKey(p)
		if err != nil {
			return err
		}
		signers = append(signers, k)
	}
	env, err := servertrust.SignEnvelope(servertrust.DelegationType, servertrust.EncodeDelegation(d), signers...)
	if err != nil {
		return err
	}
	v, err := readRoots(*roots)
	if err != nil {
		return err
	}
	if res, _ := v.ApplyDelegation(servertrust.State{}, servertrust.FreshState{}, env, now); res.Outcome != servertrust.Applied {
		return fmt.Errorf("клиент отвергнет делегирование: %s (%v)", res.Outcome, res.Err)
	}
	return writeNew(*out, env, 0o644)
}

func freshness(args []string, now time.Time) error {
	fs := flag.NewFlagSet("freshness", flag.ContinueOnError)
	keyPath := fs.String("key", "", "закрытый ключ F (PEM)")
	statusPath := fs.String("status", "", "файл статуса, о котором утверждение")
	delegationPath := fs.String("delegation", "", "действующее делегирование")
	ttl := fs.Duration("ttl", 48*time.Hour, "срок утверждения (≤ 15 сут)")
	roots := fs.String("roots", "", "корни сборки (PEM) для проверки результата")
	out := fs.String("out", "", "файл утверждения")
	if err := fs.Parse(args); err != nil {
		return err
	}
	k, err := readKey(*keyPath)
	if err != nil {
		return err
	}
	status, err := os.ReadFile(*statusPath)
	if err != nil {
		return err
	}
	del, err := os.ReadFile(*delegationPath)
	if err != nil {
		return err
	}
	sv, sh, err := servertrust.StatusOf(status)
	if err != nil {
		return fmt.Errorf("статус: %w", err)
	}
	dv, err := servertrust.DelegationVersionOf(del)
	if err != nil {
		return fmt.Errorf("делегирование: %w", err)
	}
	issued := now.UTC().Truncate(time.Second)
	f := servertrust.Freshness{StatusVersion: sv, StatusSHA256: sh, DelegationVersion: dv, IssuedAt: issued, ExpiresAt: issued.Add(*ttl)}
	env, err := servertrust.SignEnvelope(servertrust.FreshnessType, servertrust.EncodeFreshness(f), k)
	if err != nil {
		return err
	}
	if *roots == "" {
		return errors.New("нужен -roots")
	}
	v, err := readRoots(*roots)
	if err != nil {
		return err
	}
	res, st := v.ApplyBaseline(servertrust.State{}, status, now)
	if res.Outcome != servertrust.Applied {
		return fmt.Errorf("статус не проходит проверку клиента: %s (%v)", res.Outcome, res.Err)
	}
	dr, fsd := v.ApplyDelegation(st, servertrust.FreshState{}, del, now)
	if dr.Outcome != servertrust.Applied {
		return fmt.Errorf("делегирование не проходит проверку клиента: %s (%v)", dr.Outcome, dr.Err)
	}
	if fr, _ := v.ApplyFreshness(st, fsd, env, now); fr.Outcome != servertrust.Accepted {
		return fmt.Errorf("клиент отвергнет утверждение: %s (%v)", fr.Outcome, fr.Err)
	}
	return writeNew(*out, env, 0o644)
}

func publish(args []string, now time.Time) error {
	fs := flag.NewFlagSet("publish", flag.ContinueOnError)
	statusPath := fs.String("status", "", "файл статуса")
	delegationPath := fs.String("delegation", "", "файл делегирования")
	freshnessPath := fs.String("freshness", "", "файл утверждения свежести")
	roots := fs.String("roots", "", "корни сборки (PEM) для проверки снимка")
	out := fs.String("out", "", "файл снимка (заменяется атомарно)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var b servertrust.Bundle
	for _, x := range []struct {
		path string
		dst  *[]byte
	}{{*statusPath, &b.Status}, {*delegationPath, &b.Delegation}, {*freshnessPath, &b.Freshness}} {
		v, err := os.ReadFile(x.path)
		if err != nil {
			return err
		}
		*x.dst = v
	}
	if *roots == "" {
		return errors.New("нужен -roots")
	}
	v, err := readRoots(*roots)
	if err != nil {
		return err
	}
	if err := v.VerifyBundle(b, now); err != nil {
		return fmt.Errorf("клиент отвергнет снимок: %w", err)
	}
	if pt, _ := servertrust.EnvelopeType(b.Status); pt == servertrust.LegacyPayloadType {
		// ADR-141: подписанный до перехода статус ещё действителен и публикуется, но следующий статус
		// подписывается только типом Photon.
		fmt.Fprintln(os.Stderr, "photon-trustops: статус подписан прежним типом "+pt+
			" (ADR-141, переходный этап); следующий статус подписывайте типом "+servertrust.PayloadType)
	}
	if *out == "" {
		return errors.New("нужен -out")
	}
	return atomicWrite(*out, servertrust.EncodeBundle(b))
}

// atomicWrite — временный файл в каталоге назначения, fsync, rename, fsync каталога.
func atomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}

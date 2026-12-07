package account

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/wiloris/photon/photon-core/ports"
	"strings"
)

var (
	ErrMethodConflict = errors.New("account: login method belongs to another account")
	ErrLastMethod     = errors.New("account: last login method")
	ErrMethodMismatch = errors.New("account: verified method does not belong to caller")
)

// ChangeLoginMethod updates the canonical account and unique provider/subject index together.
// Both identities have been freshly verified with role-specific nonces by the device service.
func (s *Service) ChangeLoginMethod(ctx context.Context, pid PhotonID, deviceID string, pub []byte,
	current, target ports.ExternalIdentity, link bool, guard func(ports.WriteTx) error) error {
	if current.Provider == "" || current.Subject == "" || target.Provider == "" || target.Subject == "" ||
		strings.Contains(current.Provider, "|") || strings.Contains(target.Provider, "|") {
		return ErrMethodMismatch
	}
	return s.storage.Update(ctx, func(tx ports.WriteTx) error {
		if err := guard(tx); err != nil {
			return err
		}
		raw, err := tx.Get(nsDevices, deviceKey(pid, pub))
		if errors.Is(err, ports.ErrNotFound) {
			return ErrApproverNotRegistered
		}
		if err != nil {
			return err
		}
		var actor Device
		if err = json.Unmarshal(raw, &actor); err != nil {
			return err
		}
		if actor.DeviceID != deviceID || actor.PhotonID != pid || !bytes.Equal(actor.PublicKey, pub) {
			return ErrApproverNotRegistered
		}
		owner, err := tx.Get(nsAccountsByExternal, externalKey(current.Provider, current.Subject))
		if errors.Is(err, ports.ErrNotFound) || (err == nil && PhotonID(owner) != pid) {
			return ErrMethodMismatch
		}
		if err != nil {
			return err
		}
		a, err := GetAccountIn(tx, pid)
		if err != nil {
			return err
		}
		method := LoginMethod{target.Provider, target.Subject}
		k := externalKey(target.Provider, target.Subject)
		owner, err = tx.Get(nsAccountsByExternal, k)
		if err != nil && !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if err == nil && PhotonID(owner) != pid {
			return ErrMethodConflict
		}
		if link {
			if err == nil {
				return nil
			}
			a.Additional = append(a.Additional, method)
			if err = tx.Put(nsAccountsByExternal, k, []byte(pid)); err != nil {
				return err
			}
		} else {
			if err != nil {
				return ErrMethodMismatch
			}
			methods := append([]LoginMethod{{a.Provider, a.Subject}}, a.Additional...)
			kept := make([]LoginMethod, 0, len(methods))
			for _, m := range methods {
				if m != method {
					kept = append(kept, m)
				}
			}
			if len(kept) == 0 {
				return ErrLastMethod
			}
			if len(kept) == len(methods) {
				return ErrMethodMismatch
			}
			a.Provider, a.Subject, a.Additional = kept[0].Provider, kept[0].Subject, kept[1:]
			if err = tx.Delete(nsAccountsByExternal, k); err != nil {
				return err
			}
		}
		raw, err = json.Marshal(a)
		if err != nil {
			return err
		}
		return tx.Put(nsAccounts, []byte(pid), raw)
	})
}

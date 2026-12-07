package servertrust

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"errors"
	"fmt"
	"time"
)

// Коды отказа цепочки (спецификация §8).
const (
	CodeUntrusted        = "untrusted"
	CodeValidity         = "validity"
	CodeEKU              = "eku"
	CodeAddr             = "addr"
	CodeLeaf             = "leaf"
	CodeIntermediate     = "intermediate"
	CodePolicy           = "policy"
	CodeRevoked          = "revoked"
	CodeMinLeafNotBefore = "min_leaf_not_before"
)

// ChainError — отказ проверки цепочки с кодом §8.
type ChainError struct {
	Code string
	Err  error
}

func (e *ChainError) Error() string {
	return "servertrust: цепочка: " + e.Code + ": " + e.Err.Error()
}
func (e *ChainError) Unwrap() error         { return e.Err }
func (e *ChainError) SecurityFailure() bool { return true }

// Endpoint — точка (bridge или enstor) и OID её политики в десятичной записи («1.3.6.1.4.1.<PEN>.1.1», ADR §4.2).
// Строка, а не asn1.ObjectIdentifier: сравнение по Certificate.Policies не зависит от длины дуг (до ред. 10
// ADR дуга была 128-битной 2.25.<UUID>, которая в int не помещается).
type Endpoint struct {
	Name   string
	Policy string
}

// Verifier держит корни сборки. Создаётся один раз; безопасен для параллельного использования.
type Verifier struct {
	roots   []*x509.Certificate
	rootIDs []string
}

// NewVerifier принимает корни сборки: ECDSA P-256, без повторов ключа.
func NewVerifier(roots []*x509.Certificate) (*Verifier, error) {
	if len(roots) == 0 {
		return nil, errors.New("servertrust: нет корней")
	}
	v := &Verifier{}
	seen := map[string]bool{}
	for i, r := range roots {
		pub, ok := r.PublicKey.(*ecdsa.PublicKey)
		if !ok || pub.Curve != elliptic.P256() {
			return nil, fmt.Errorf("servertrust: корень %d: ключ не ECDSA P-256", i)
		}
		if !r.IsCA {
			return nil, fmt.Errorf("servertrust: корень %d: не CA", i)
		}
		id := KeyID(r)
		if seen[id] {
			return nil, fmt.Errorf("servertrust: корень %d: повтор ключа %s", i, id)
		}
		seen[id] = true
		v.roots = append(v.roots, r)
		v.rootIDs = append(v.rootIDs, id)
	}
	return v, nil
}

// VerifyChain — спецификация §4. chain — сертификаты в порядке сервера, лист первым. При успехе
// возвращает новое состояние (t_floor поднят до notBefore листа) и notBefore листа — из него
// вызывающий получает U = notBefore + 24 ч для статуса, пришедшего по этому соединению.
func (v *Verifier) VerifyChain(st State, chain []*x509.Certificate, ep Endpoint, addr string, clock time.Time) (State, time.Time, error) {
	if len(chain) == 0 {
		return st, time.Time{}, &ChainError{CodeUntrusted, errors.New("пустая цепочка")}
	}
	t := st.clockT(clock)
	leaf := chain[0]

	// Шаг 1: якоря без недоверенных.
	pool := x509.NewCertPool()
	for i, r := range v.roots {
		if !st.Distrusted[v.rootIDs[i]] {
			pool.AddCert(r)
		}
	}
	inter := x509.NewCertPool()
	for _, c := range chain[1:] {
		inter.AddCert(c)
	}
	// Шаги 2–4: путь, сроки всех звеньев и якоря по T, EKU, адрес.
	paths, err := leaf.Verify(x509.VerifyOptions{
		Roots:         pool,
		Intermediates: inter,
		DNSName:       addr,
		CurrentTime:   t,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return st, time.Time{}, &ChainError{mapVerifyError(err), err}
	}

	// Шаги 5–8 на каждом пути; достаточно одного прошедшего.
	var first *ChainError
	for _, p := range paths {
		if ce := v.checkPath(st, p, ep); ce == nil {
			out := st.Clone()
			out.TFloor = maxTime(out.TFloor, leaf.NotBefore)
			return out, leaf.NotBefore, nil
		} else if first == nil {
			first = ce
		}
	}
	return st, time.Time{}, first
}

func (v *Verifier) checkPath(st State, p []*x509.Certificate, ep Endpoint) *ChainError {
	leaf := p[0]
	// Шаг 3 (PC-1), лист. x509.Verify с KeyUsages пропускает лист без расширения EKU и лист только с
	// anyExtendedKeyUsage (crypto/x509 checkChainForKeyUsage), а спецификация требует serverAuth явно.
	// Правило шага 3 для CA (EKU есть → serverAuth или anyEKU) x509.Verify выполняет сам — вектор c19;
	// отдельная проверка CA здесь была бы недостижимым кодом (мутация MP6 выживает).
	if !hasEKU(leaf, x509.ExtKeyUsageServerAuth) {
		return &ChainError{CodeEKU, errors.New("у листа нет serverAuth")}
	}
	// Шаг 5.
	if leaf.BasicConstraintsValid && leaf.IsCA {
		return &ChainError{CodeLeaf, errors.New("лист — CA")}
	}
	if pub, ok := leaf.PublicKey.(*ecdsa.PublicKey); !ok || pub.Curve != elliptic.P256() {
		return &ChainError{CodeLeaf, errors.New("ключ листа не ECDSA P-256")}
	}
	if len(p) < 2 {
		return &ChainError{CodeUntrusted, errors.New("лист сам по себе якорь")}
	}
	// Шаг 6.
	iss := p[1]
	if !iss.BasicConstraintsValid || !iss.IsCA || iss.MaxPathLen != 0 || !iss.MaxPathLenZero {
		return &ChainError{CodeIntermediate, fmt.Errorf("выпускающий лист: CA=%v pathLen=%d", iss.IsCA, iss.MaxPathLen)}
	}
	// Шаг 7.
	if !hasPolicy(leaf, ep.Policy) || !hasPolicy(iss, ep.Policy) {
		return &ChainError{CodePolicy, fmt.Errorf("нет политики точки %s (%s)", ep.Name, ep.Policy)}
	}
	// Шаг 8.
	for _, c := range p[1:] {
		id := KeyID(c)
		if st.Revoked[id] || st.Distrusted[id] {
			return &ChainError{CodeRevoked, fmt.Errorf("ключ %s отозван", id)}
		}
	}
	if !st.MinLeafNotBefore.IsZero() && leaf.NotBefore.Before(st.MinLeafNotBefore) {
		return &ChainError{CodeMinLeafNotBefore, fmt.Errorf("лист выпущен до %s", st.MinLeafNotBefore.UTC().Format(time.RFC3339))}
	}
	return nil
}

func hasEKU(c *x509.Certificate, u x509.ExtKeyUsage) bool {
	for _, x := range c.ExtKeyUsage {
		if x == u {
			return true
		}
	}
	return false
}

func hasPolicy(c *x509.Certificate, oid string) bool {
	for _, p := range c.Policies {
		if p.String() == oid {
			return true
		}
	}
	return false
}

func mapVerifyError(err error) string {
	var inv x509.CertificateInvalidError
	if errors.As(err, &inv) {
		switch inv.Reason {
		case x509.Expired:
			return CodeValidity
		case x509.IncompatibleUsage:
			return CodeEKU
		}
		return CodeUntrusted
	}
	var host x509.HostnameError
	if errors.As(err, &host) {
		return CodeAddr
	}
	return CodeUntrusted
}

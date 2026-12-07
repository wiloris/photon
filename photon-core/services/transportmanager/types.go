package transportmanager

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/netip"
	"time"
)

type Transport string

const (
	TCP  Transport = "tcp"
	QUIC Transport = "quic"
)

type Family uint8

const (
	NativeTCP Family = 0 // one hostname dial using Go's internal family race
	IPv4      Family = 4
	IPv6      Family = 6
)

type Route struct {
	Transport    Transport
	Family       Family
	AddressIndex int
}

func (r Route) sockets() int {
	if r.Family == NativeTCP {
		return 2
	}
	return 1
}

type Scope struct {
	Role      string
	Partition string // opaque equality key; never emitted in diagnostics
}

type NetworkSnapshot struct {
	Generation                    uint64
	Handle                        uint64
	Complete, Blocked, IPv4, IPv6 bool
	// Resolve and Bind must refer to Handle's network. A nonzero Handle
	// requires both hooks. Bind runs before connect or the first datagram.
	Resolve func(context.Context, string) ([]netip.Addr, error)
	Bind    func(networkHandle uint64, fd uintptr) error
}

type Phase uint8

const (
	DNS Phase = iota
	Connect
	TLS
	Trust
	Probe
	Activation
	phaseCount
)

func (p Phase) String() string {
	return [...]string{"dns", "connect", "tls", "trust", "probe", "activation"}[p]
}

type Config struct {
	Overall, Stagger                                          time.Duration
	Budgets                                                   [phaseCount]time.Duration
	MaxSockets, MaxWaiters, AddressesPerFamily, TraceCapacity int
}

// DefaultConfig is a starting profile for controlled tests. Measure operational
// budgets on each supported network before enabling a real role.
func DefaultConfig() Config {
	return Config{
		Overall: 5 * time.Second, Stagger: 200 * time.Millisecond,
		Budgets:    [phaseCount]time.Duration{800 * time.Millisecond, 1500 * time.Millisecond, 1400 * time.Millisecond, 450 * time.Millisecond, 650 * time.Millisecond, 450 * time.Millisecond},
		MaxSockets: 8, MaxWaiters: 64, AddressesPerFamily: 2, TraceCapacity: 1024,
	}
}

var (
	ErrChannelLost      = errors.New("transport channel is unusable")
	ErrUnconfirmedClose = errors.New("transport resource closure unconfirmed")
	ErrClosed           = errors.New("transport manager closed")
	ErrNetwork          = errors.New("network snapshot changed or unavailable")
	ErrTrustChanged     = errors.New("trust policy changed")
	ErrTrustScope       = errors.New("trust policy rejected endpoint scope")
	ErrCapacity         = errors.New("transport manager capacity")
	ErrCandidates       = errors.New("no usable transport candidate")
	ErrNotReady         = errors.New("photon role is unavailable")
	ErrProtocol         = errors.New("invalid synthetic photon response")
)

// Target contains data for the driver only. It never appears in diagnostics.
type Target struct {
	Address netip.Addr
}

type Driver interface {
	Resolve(context.Context, NetworkSnapshot, Route) (Target, error)
	// Open returns ownership of every partially-opened channel in its result,
	// including on error. Until it returns the driver's reservation stays held.
	Open(context.Context, NetworkSnapshot, Route, Target) (Channel, error)
}

type Channel interface {
	Secure(context.Context) (tls.ConnectionState, error)
	// Done can return nil for transports without passive loss detection.
	Done() <-chan struct{}
	// Close returns nil only after owned sockets have closed. A failure to
	// confirm release returns an error and quarantines the reservation.
	Close() error
}

// ControlChannel offers one context-bounded exchange on the already secured
// connection. It reports ErrChannelLost only for a terminal channel failure.
type ControlChannel interface {
	Channel
	ExchangeControl(context.Context, func(io.ReadWriter) error) error
}

type VerifyTrust func(context.Context, uint64, tls.ConnectionState) error

const WireVersion = 2

type Challenge struct {
	Nonce   uint64 // synthetic correlation only, not a cryptographic proof
	Role    string
	Version int
}

type Reply struct {
	Challenge
	Accepted bool
}

// Implementations use only synthetic, side-effect-free roles at this stage.
// Both calls receive the exact Channel that passed Secure and VerifyTrust.
type Protocol interface {
	Probe(context.Context, Channel, Challenge) (Reply, error)
	Activate(context.Context, Channel, Challenge) (Reply, error)
}

type Event struct {
	At                            time.Time
	RequestID, RunID, CandidateID uint64
	Generation, TrustGeneration   uint64
	Route                         Route
	PeerFamily                    Family
	Phase                         string
	State                         string
	Reason                        string
	Deadline                      time.Time
	Duration                      time.Duration
	// Socket reservations are an upper bound, not process-wide actual FD.
	SocketReservations, CandidateWorkers, SchedulerWorkers int
}

type Quality struct {
	Success, Timeout            float64
	Latency, Recovery, Lifetime time.Duration
	PhaseLatency                [phaseCount]time.Duration
	Samples                     int
}

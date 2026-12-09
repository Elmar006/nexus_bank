package grpctransport

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"math/big"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

const (
	serviceTokenHeader = "x-nexus-service-token"

	maxJWTBytes = 8192

	peerCount = 5
)

var errJWTKey = errors.New("untrusted JWT signing key")

type AuthConfig struct {
	Issuer   string
	Audience string

	// Immutable allowlist of trusted RSA public keys.
	// The map key is the JWT kid.
	PublicKeys map[string]*rsa.PublicKey

	// Explicitly supported only in insecure development mode.
	DevServiceTokens map[service.Peer]string

	// Zero selects the CPU-aware default.
	VerificationConcurrency int

	// Zero entries disables the verification cache.
	// Otherwise the capacity must be a power of two.
	JWTCacheEntries int
	JWTCacheTTL     time.Duration
}

type userClaims struct {
	Role string `json:"role"`

	jwt.RegisteredClaims
}

type userIdentity struct {
	actor     domain.PrincipalID
	role      service.Role
	expiresAt time.Time
}

type cachedIdentity struct {
	digest [sha256.Size]byte

	identity userIdentity

	verifiedAt time.Time
	validUntil time.Time
}

// Each slot contains an immutable object.
//
// A collision replaces the previous entry.
// Every lookup compares the full SHA-256 digest.
type verificationCache struct {
	slots []atomic.Pointer[cachedIdentity]
	ttl   time.Duration
}

func newVerificationCache(
	entries int,
	ttl time.Duration,
) (verificationCache, error) {
	if entries == 0 {
		if ttl != 0 {
			return verificationCache{}, errors.New(
				"JWT cache TTL requires cache capacity",
			)
		}

		return verificationCache{}, nil
	}

	if entries < 256 ||
		entries > 16384 ||
		entries&(entries-1) != 0 {
		return verificationCache{}, errors.New(
			"JWT cache capacity must be a bounded power of two",
		)
	}

	if ttl <= 0 || ttl > 15*time.Second {
		return verificationCache{}, errors.New(
			"invalid JWT cache TTL",
		)
	}

	return verificationCache{
		slots: make(
			[]atomic.Pointer[cachedIdentity],
			entries,
		),
		ttl: ttl,
	}, nil
}

func (c *verificationCache) index(
	digest [sha256.Size]byte,
) int {
	value := binary.LittleEndian.Uint64(digest[:8])

	return int(
		value & uint64(len(c.slots)-1),
	)
}

func (c *verificationCache) get(
	digest [sha256.Size]byte,
	now time.Time,
) (userIdentity, bool) {
	if len(c.slots) == 0 {
		return userIdentity{}, false
	}

	entry := c.slots[c.index(digest)].Load()

	if entry == nil ||
		entry.digest != digest ||
		now.Before(entry.verifiedAt) ||
		!now.Before(entry.validUntil) {
		return userIdentity{}, false
	}

	return entry.identity, true
}

func (c *verificationCache) put(
	digest [sha256.Size]byte,
	identity userIdentity,
	now time.Time,
) {
	if len(c.slots) == 0 {
		return
	}

	until := now.Add(c.ttl)

	// A cache entry must never extend JWT validity.
	if identity.expiresAt.Before(until) {
		until = identity.expiresAt
	}

	if !until.After(now) {
		return
	}

	entry := &cachedIdentity{
		digest:   digest,
		identity: identity,

		verifiedAt: now,
		validUntil: until,
	}

	c.slots[c.index(digest)].Store(entry)
}

type authenticator struct {
	dev bool

	parser *jwt.Parser
	keys   map[string]*rsa.PublicKey

	// Available only when exactly one key is configured.
	defaultKey *rsa.PublicKey

	serviceDigests [peerCount + 1][sha256.Size]byte
	serviceEnabled [peerCount + 1]int

	verifySlots chan struct{}
	cache       verificationCache
}

func knownPeer(value service.Peer) bool {
	switch value {
	case service.PeerGateway,
		service.PeerTransfer,
		service.PeerStatement,
		service.PeerNotification,
		service.PeerMaintenance:
		return true

	default:
		return false
	}
}

func validDevToken(value string) bool {
	if len(value) < 32 || len(value) > 128 {
		return false
	}

	for i := 0; i < len(value); i++ {
		if value[i] < 0x21 || value[i] > 0x7e {
			return false
		}
	}

	return true
}

func newAuthenticator(
	cfg AuthConfig,
	dev bool,
) (*authenticator, error) {
	if cfg.Issuer == "" ||
		cfg.Audience == "" {
		return nil, errors.New(
			"JWT issuer and audience are required",
		)
	}

	if len(cfg.PublicKeys) < 1 ||
		len(cfg.PublicKeys) > 16 {
		return nil, errors.New(
			"invalid RSA public key allowlist",
		)
	}

	if !dev && len(cfg.DevServiceTokens) != 0 {
		return nil, errors.New(
			"development credentials are forbidden in mTLS mode",
		)
	}

	concurrency := cfg.VerificationConcurrency

	if concurrency == 0 {
		concurrency = min(
			runtime.GOMAXPROCS(0),
			32,
		)
	}

	if concurrency < 1 || concurrency > 256 {
		return nil, errors.New(
			"invalid JWT verification concurrency",
		)
	}

	cache, err := newVerificationCache(
		cfg.JWTCacheEntries,
		cfg.JWTCacheTTL,
	)

	if err != nil {
		return nil, err
	}

	a := &authenticator{
		dev: dev,

		parser: jwt.NewParser(
			jwt.WithValidMethods(
				[]string{"RS256"},
			),
			jwt.WithIssuer(cfg.Issuer),
			jwt.WithAudience(cfg.Audience),
			jwt.WithExpirationRequired(),
			jwt.WithNotBeforeRequired(),
			jwt.WithIssuedAt(),
			jwt.WithStrictDecoding(),
		),

		keys: make(
			map[string]*rsa.PublicKey,
			len(cfg.PublicKeys),
		),

		verifySlots: make(
			chan struct{},
			concurrency,
		),

		cache: cache,
	}

	// Copy the key allowlist at construction time.
	// No runtime mutation of trusted key configuration.
	for kid, key := range cfg.PublicKeys {
		if kid == "" ||
			len(kid) > 64 ||
			key == nil ||
			key.N == nil ||
			key.N.BitLen() < 2048 ||
			key.N.BitLen() > 4096 ||
			key.N.Sign() <= 0 ||
			key.E < 3 ||
			key.E%2 == 0 {
			return nil, errors.New(
				"invalid RSA public key",
			)
		}

		a.keys[kid] = &rsa.PublicKey{
			N: new(big.Int).Set(key.N),
			E: key.E,
		}
	}

	if len(a.keys) == 1 {
		for _, key := range a.keys {
			a.defaultKey = key
		}
	}

	if dev {
		if len(cfg.DevServiceTokens) == 0 {
			return nil, errors.New(
				"development service credentials are required",
			)
		}

		for identity, token := range cfg.DevServiceTokens {
			if !knownPeer(identity) ||
				!validDevToken(token) {
				return nil, errors.New(
					"invalid development service credential",
				)
			}

			digest := sha256.Sum256([]byte(token))

			// Every service must have a separate credential.
			for i := 1; i <= peerCount; i++ {
				if a.serviceEnabled[i] == 1 &&
					a.serviceDigests[i] == digest {
					return nil, errors.New(
						"duplicate service credential",
					)
				}
			}

			index := int(identity)

			a.serviceDigests[index] = digest
			a.serviceEnabled[index] = 1
		}
	}

	return a, nil
}

func (a *authenticator) jwtKey(
	token *jwt.Token,
) (any, error) {
	// An explicit method identity check supplements
	// the parser-level algorithm allowlist.
	if token.Method != jwt.SigningMethodRS256 {
		return nil, errJWTKey
	}

	// Unsupported critical JOSE extensions are rejected.
	if _, exists := token.Header["crit"]; exists {
		return nil, errJWTKey
	}

	value, exists := token.Header["kid"]

	if !exists {
		if a.defaultKey == nil {
			return nil, errJWTKey
		}

		return a.defaultKey, nil
	}

	kid, ok := value.(string)

	if !ok || kid == "" || len(kid) > 64 {
		return nil, errJWTKey
	}

	key, ok := a.keys[kid]

	if !ok {
		return nil, errJWTKey
	}

	// Never fetch keys from jku, jwk, x5u or remote URLs.
	return key, nil
}

func extractBearer(ctx context.Context) (string, error) {
	values := metadata.ValueFromIncomingContext(
		ctx,
		"authorization",
	)

	if len(values) != 1 {
		return "", service.ErrUnauthenticated
	}

	value := values[0]

	if len(value) <= 7 ||
		len(value) > maxJWTBytes+7 ||
		!strings.EqualFold(value[:7], "Bearer ") {
		return "", service.ErrUnauthenticated
	}

	raw := value[7:]

	// Compact JWTs contain no whitespace.
	if strings.IndexAny(raw, " \t\r\n") >= 0 {
		return "", service.ErrUnauthenticated
	}

	return raw, nil
}

func (a *authenticator) verifyUser(
	ctx context.Context,
) (userIdentity, error) {
	raw, err := extractBearer(ctx)
	if err != nil {
		return userIdentity{}, err
	}

	if err := ctx.Err(); err != nil {
		return userIdentity{}, err
	}

	var digest [sha256.Size]byte

	if len(a.cache.slots) != 0 {
		digest = sha256.Sum256([]byte(raw))

		identity, ok := a.cache.get(
			digest,
			time.Now().UTC(),
		)

		if ok {
			return identity, nil
		}
	}

	// Bounded cryptographic admission.
	//
	// Do not create an unbounded queue of expensive RSA checks.
	select {
	case a.verifySlots <- struct{}{}:
		defer func() {
			<-a.verifySlots
		}()

	case <-ctx.Done():
		return userIdentity{}, ctx.Err()

	default:
		return userIdentity{}, service.ErrOverloaded
	}

	var claims userClaims

	token, err := a.parser.ParseWithClaims(
		raw,
		&claims,
		a.jwtKey,
	)

	if err != nil ||
		token == nil ||
		!token.Valid ||
		claims.ExpiresAt == nil ||
		claims.NotBefore == nil {
		return userIdentity{}, service.ErrUnauthenticated
	}

	actor, err := decodeUUID[domain.PrincipalID](
		claims.Subject,
	)

	if err != nil {
		return userIdentity{}, service.ErrUnauthenticated
	}

	var role service.Role

	switch claims.Role {
	case "CUSTOMER":
		role = service.RoleCustomer

	case "OPERATOR":
		role = service.RoleOperator

	default:
		return userIdentity{}, service.ErrPermissionDenied
	}

	now := time.Now().UTC()

	// Recheck temporal claims before admitting the verified identity.
	if now.Before(claims.NotBefore.Time) ||
		!now.Before(claims.ExpiresAt.Time) {
		return userIdentity{}, service.ErrUnauthenticated
	}

	if err := ctx.Err(); err != nil {
		return userIdentity{}, err
	}

	identity := userIdentity{
		actor:     actor,
		role:      role,
		expiresAt: claims.ExpiresAt.Time.UTC(),
	}

	a.cache.put(digest, identity, now)

	return identity, nil
}

// peerFromURI accepts exact identities from our internal PKI.
//
// An arbitrary DNS name, CN or client-provided metadata
// is never interpreted as a service identity.
func peerFromURI(uri string) (service.Peer, bool) {
	switch uri {
	case "spiffe://nexus.internal/service/gateway":
		return service.PeerGateway, true

	case "spiffe://nexus.internal/service/transfer":
		return service.PeerTransfer, true

	case "spiffe://nexus.internal/service/statement":
		return service.PeerStatement, true

	case "spiffe://nexus.internal/service/notification":
		return service.PeerNotification, true

	case "spiffe://nexus.internal/service/maintenance":
		return service.PeerMaintenance, true

	default:
		return 0, false
	}
}

func (a *authenticator) authenticateMTLS(
	ctx context.Context,
) (service.Peer, error) {
	p, ok := peer.FromContext(ctx)

	if !ok || p.AuthInfo == nil {
		return 0, service.ErrUnauthenticated
	}

	info, ok := p.AuthInfo.(credentials.TLSInfo)

	if !ok ||
		len(info.State.VerifiedChains) == 0 ||
		len(info.State.VerifiedChains[0]) == 0 {
		return 0, service.ErrUnauthenticated
	}

	cert := info.State.VerifiedChains[0][0]

	// Reject ambiguous certificate identities.
	if len(cert.URIs) != 1 {
		return 0, service.ErrUnauthenticated
	}

	// Long-lived HTTP/2 connections must not keep using
	// a certificate after its expiration.
	now := time.Now()

	if now.Before(cert.NotBefore) ||
		!now.Before(cert.NotAfter) {
		return 0, service.ErrUnauthenticated
	}

	identity, ok := peerFromURI(
		cert.URIs[0].String(),
	)

	if !ok {
		return 0, service.ErrPermissionDenied
	}

	return identity, nil
}

func (a *authenticator) authenticateDev(
	ctx context.Context,
) (service.Peer, error) {
	values := metadata.ValueFromIncomingContext(
		ctx,
		serviceTokenHeader,
	)

	if len(values) != 1 ||
		!validDevToken(values[0]) {
		return 0, service.ErrUnauthenticated
	}

	digest := sha256.Sum256([]byte(values[0]))

	selected := 0

	// Fixed-size credential scan.
	//
	// All slots are compared. Comparison does not stop
	// after finding the first matching service token.
	for i := 1; i <= peerCount; i++ {
		match := subtle.ConstantTimeCompare(
			digest[:],
			a.serviceDigests[i][:],
		)

		match &= a.serviceEnabled[i]

		selected = subtle.ConstantTimeSelect(
			match,
			i,
			selected,
		)
	}

	if selected == 0 {
		return 0, service.ErrUnauthenticated
	}

	return service.Peer(selected), nil
}

type authMode uint8

const (
	authDenied authMode = iota
	authServiceOnly
	authUser
)

func methodAuthMode(
	method string,
	identity service.Peer,
) authMode {
	switch method {
	case ledgerv1.LedgerService_CreateAccount_FullMethodName,
		ledgerv1.LedgerService_GetAccount_FullMethodName,
		ledgerv1.LedgerService_GetBalance_FullMethodName,
		ledgerv1.LedgerService_SetAccountStatus_FullMethodName,
		ledgerv1.LedgerService_Deposit_FullMethodName:

		if identity == service.PeerGateway {
			return authUser
		}

	case ledgerv1.LedgerService_ExecuteTransfer_FullMethodName:
		if identity == service.PeerTransfer {
			return authServiceOnly
		}

	case ledgerv1.LedgerService_GetOperation_FullMethodName:
		switch identity {
		case service.PeerGateway:
			return authUser

		case service.PeerTransfer:
			return authServiceOnly
		}

	case ledgerv1.LedgerService_CheckAccountAccess_FullMethodName:
		if identity == service.PeerStatement {
			return authUser
		}

	case ledgerv1.LedgerService_AckEvent_FullMethodName:
		if identity == service.PeerStatement ||
			identity == service.PeerNotification {
			return authServiceOnly
		}

	case ledgerv1.LedgerService_ReadEventArchive_FullMethodName:
		if identity == service.PeerMaintenance {
			return authUser
		}
	}

	// New RPC methods are denied until explicitly configured.
	return authDenied
}

func (a *authenticator) authenticate(
	ctx context.Context,
	method string,
) (service.Caller, error) {
	var (
		identity service.Peer
		err      error
	)

	if a.dev {
		identity, err = a.authenticateDev(ctx)
	} else {
		// Do not mix plaintext service credentials
		// with certificate-based authentication.
		if len(metadata.ValueFromIncomingContext(
			ctx,
			serviceTokenHeader,
		)) != 0 {
			return service.Caller{},
				service.ErrUnauthenticated
		}

		identity, err = a.authenticateMTLS(ctx)
	}

	if err != nil {
		return service.Caller{}, err
	}

	switch methodAuthMode(method, identity) {
	case authServiceOnly:
		// Service-only methods cannot be given an
		// ambiguous delegated user identity.
		if len(metadata.ValueFromIncomingContext(
			ctx,
			"authorization",
		)) != 0 {
			return service.Caller{},
				service.ErrPermissionDenied
		}

		return service.NewServiceCaller(identity)

	case authUser:
		user, err := a.verifyUser(ctx)

		if err != nil {
			return service.Caller{}, err
		}

		// Recalculate peer-specific capabilities even on a cache hit.
		return service.NewUserCaller(
			identity,
			user.actor,
			user.role,
		)

	default:
		return service.Caller{},
			service.ErrPermissionDenied
	}
}

type callerContextKey struct{}

func contextWithCaller(
	ctx context.Context,
	caller service.Caller,
) context.Context {
	return context.WithValue(
		ctx,
		callerContextKey{},
		caller,
	)
}

func callerFromContext(
	ctx context.Context,
) (service.Caller, error) {
	caller, ok := ctx.Value(
		callerContextKey{},
	).(service.Caller)

	if !ok || caller.Peer() == 0 {
		return service.Caller{},
			rpcError(service.ErrUnauthenticated)
	}

	return caller, nil
}

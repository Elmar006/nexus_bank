package service

import (
	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

type Peer uint8

const (
	PeerGateway Peer = iota + 1
	PeerTransfer
	PeerStatement
	PeerNotification
	PeerMaintenance
)

type Role uint8

const (
	RoleCustomer Role = iota + 1
	RoleOperator
)

type capability uint16

const (
	capCreateAccount capability = 1 << iota
	capReadOwnAccount
	capReadCustomerAccount
	capReadOwnOperation

	capSetAccountStatus
	capDeposit

	capExecuteTransfer
	capReadTransferOperation

	capCheckAccountAccess

	capAckStatement
	capAckNotification

	capReadEventArchive
)

// Caller represents a previously authenticated identity.
//
// Fields are private: request DTOs cannot directly assign
// roles, permissions or authenticated actor identifiers.
//
// Constructors MUST only be called by trusted transport code
// after credential and peer identity verification.
type Caller struct {
	peer    Peer
	actorID domain.PrincipalID
	caps    capability
}

func NewUserCaller(
	peer Peer,
	actorID domain.PrincipalID,
	role Role,
) (Caller, error) {
	if actorID.IsZero() {
		return Caller{}, ErrUnauthenticated
	}

	var caps capability

	switch peer {
	case PeerGateway:
		switch role {
		case RoleCustomer:
			caps = capCreateAccount |
				capReadOwnAccount |
				capReadOwnOperation

		case RoleOperator:
			caps = capReadCustomerAccount |
				capReadOwnOperation |
				capSetAccountStatus |
				capDeposit

		default:
			return Caller{}, ErrPermissionDenied
		}

	case PeerStatement:
		// Statement can verify ownership for a delegated user.
		// It cannot read balances through this identity.
		if role != RoleCustomer {
			return Caller{}, ErrPermissionDenied
		}

		caps = capCheckAccountAccess

	case PeerMaintenance:
		if role != RoleOperator {
			return Caller{}, ErrPermissionDenied
		}

		caps = capReadEventArchive

	default:
		return Caller{}, ErrPermissionDenied
	}

	return Caller{
		peer:    peer,
		actorID: actorID,
		caps:    caps,
	}, nil
}

// NewServiceCaller constructs a service-only principal.
//
// No user role or arbitrary actor identity is accepted here.
func NewServiceCaller(peer Peer) (Caller, error) {
	var caps capability

	switch peer {
	case PeerTransfer:
		caps = capExecuteTransfer |
			capReadTransferOperation

	case PeerStatement:
		caps = capAckStatement

	case PeerNotification:
		caps = capAckNotification

	default:
		return Caller{}, ErrPermissionDenied
	}

	return Caller{
		peer: peer,
		caps: caps,
	}, nil
}

func (c Caller) hasAny(required capability) bool {
	return c.caps&required != 0
}

func (c Caller) requireAny(required capability) error {
	if c.peer == 0 || c.caps == 0 {
		return ErrUnauthenticated
	}

	if !c.hasAny(required) {
		return ErrPermissionDenied
	}

	return nil
}

func (c Caller) ActorID() domain.PrincipalID {
	return c.actorID
}

func (c Caller) Peer() Peer {
	return c.peer
}

func canReadAccount(
	caller Caller,
	account domain.Account,
) bool {
	// Issuance accounts must never be exposed
	// as ordinary customer resources.
	if account.Kind() != domain.AccountCustomer {
		return false
	}

	if caller.hasAny(capReadCustomerAccount) {
		return true
	}

	return caller.hasAny(capReadOwnAccount) &&
		account.OwnerID() == caller.actorID
}

func consumerForCaller(
	caller Caller,
) (Consumer, error) {
	if err := caller.requireAny(
		capAckStatement | capAckNotification,
	); err != nil {
		return "", err
	}

	switch caller.peer {
	case PeerStatement:
		return ConsumerStatement, nil

	case PeerNotification:
		return ConsumerNotification, nil

	default:
		return "", ErrPermissionDenied
	}
}

package domain

import "errors"

// Stable sentinel errors. Application/transport layers map these to durable
// outcome codes and gRPC status; their messages are not protocol contracts.
var (
	ErrMoneyOverflow          = errors.New("money arithmetic overflow")
	ErrInvalidAmount          = errors.New("invalid operation amount")
	ErrInvalidID              = errors.New("invalid identifier")
	ErrInvalidCurrency        = errors.New("unsupported currency")
	ErrInvalidTimestamp       = errors.New("invalid timestamp")
	ErrInvalidAccount         = errors.New("invalid account")
	ErrInvalidAccountKind     = errors.New("invalid account kind")
	ErrInvalidAccountStatus   = errors.New("invalid account status")
	ErrAccountBlocked         = errors.New("account is blocked")
	ErrAccountMismatch        = errors.New("account does not match command")
	ErrAccountOwnership       = errors.New("actor does not own source account")
	ErrInsufficientFunds      = errors.New("insufficient funds")
	ErrBalanceLimit           = errors.New("account balance limit exceeded")
	ErrInvalidVersion         = errors.New("invalid account version")
	ErrVersionOverflow        = errors.New("account version overflow")
	ErrStaleAccountStatus     = errors.New("stale account status version")
	ErrSameAccount            = errors.New("source and target must differ")
	ErrInvalidTransactionKind = errors.New("invalid transaction kind")
	ErrInvalidTransaction     = errors.New("invalid transaction")
	ErrInvalidEntry           = errors.New("invalid ledger entry")
	ErrUnbalancedTransaction  = errors.New("unbalanced transaction")
)

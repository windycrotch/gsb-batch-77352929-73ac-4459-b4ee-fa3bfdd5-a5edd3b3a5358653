// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package stun

import (
	"errors"
	"sync"
	"time"
)

// NoopHandler just discards any event.
func NoopHandler() Handler {
	return func(Event) {}
}

// NewAgent initializes and returns new Agent with provided handler.
// If h is nil, the NoopHandler will be used.
func NewAgent(h Handler) *Agent {
	if h == nil {
		h = NoopHandler()
	}
	a := &Agent{
		transactions: make(map[transactionID]agentTransaction),
		handler:      h,
	}

	return a
}

// Agent is low-level abstraction over transaction list that
// handles concurrency (all calls are goroutine-safe) and
// time outs (via Collect call).
//
// Every registered transaction reaches exactly one terminal state and is
// reported to the Handler exactly once, through one of the four mutually
// exclusive paths:
//
//   - a matching incoming message is processed by Process (normal response);
//   - StopWithError/Stop cancels it explicitly;
//   - Collect reaps it when its deadline is reached;
//   - Close terminates every transaction still registered.
//
// The terminal claim (removal from transactions plus the closed check) is
// performed atomically under mux, so concurrent callers can never both win
// the claim and notify the same transaction twice. Handler invocations always
// happen without holding mux, therefore a Handler may safely call back into
// the Agent (for example from a Close notification) without deadlocking.
// Once a transaction has been claimed it is no longer present in the registry
// and any late event for its id is ignored.
//
// Handler may be invoked concurrently for different transactions when Agent
// methods are used from multiple goroutines; implementations must be safe for
// concurrent use.
type Agent struct {
	// transactions is map of transactions that are currently
	// in progress. A transaction is removed from the map atomically with
	// its terminal claim, before its Handler is called, minimizing the
	// mux hold time and ensuring that each transaction is notified at most
	// once.
	transactions map[transactionID]agentTransaction
	closed       bool       // all calls are invalid if true
	mux          sync.Mutex // protects transactions, closed and handler
	handler      Handler    // handles transactions
}

// Handler handles state changes of transaction.
//
// Handler is called on transaction state change.
// Usage of e is valid only during call, user must
// copy needed fields explicitly.
type Handler func(e Event)

// Event is passed to Handler describing the transaction event.
// Do not reuse outside Handler.
type Event struct {
	TransactionID [TransactionIDSize]byte
	Message       *Message
	Error         error
}

// agentTransaction represents transaction in progress.
// Concurrent access is invalid; the Agent mux must be held.
type agentTransaction struct {
	id       transactionID
	deadline time.Time
}

var (
	// ErrTransactionStopped indicates that transaction was manually stopped.
	ErrTransactionStopped = errors.New("transaction is stopped")
	// ErrTransactionNotExists indicates that agent failed to find transaction.
	ErrTransactionNotExists = errors.New("transaction not exists")
	// ErrTransactionExists indicates that transaction with same id is already
	// registered.
	ErrTransactionExists = errors.New("transaction exists with same id")
	// ErrAgentClosed indicates that agent is in closed state and is unable
	// to handle transactions.
	ErrAgentClosed = errors.New("agent is closed")
	// ErrTransactionTimeOut indicates that transaction has reached deadline.
	ErrTransactionTimeOut = errors.New("transaction is timed out")
)

// StopWithError removes transaction from list and calls handler with
// provided error. Can return ErrTransactionNotExists and ErrAgentClosed.
//
// If the transaction was already terminated by another path (response,
// timeout or Close), ErrTransactionNotExists is returned and the Handler is
// not invoked again. The Handler call happens without the Agent lock.
func (a *Agent) StopWithError(id [TransactionIDSize]byte, err error) error {
	a.mux.Lock()
	if a.closed {
		a.mux.Unlock()

		return ErrAgentClosed
	}
	t, exists := a.transactions[id]
	if !exists {
		a.mux.Unlock()

		return ErrTransactionNotExists
	}
	// Claim the transaction: removal under the lock is the terminal
	// transition, so no other path can notify it.
	delete(a.transactions, id)
	h := a.handler
	a.mux.Unlock()

	h(Event{
		TransactionID: t.id,
		Error:         err,
	})

	return nil
}

// Stop stops transaction by id with ErrTransactionStopped, blocking
// until handler returns.
func (a *Agent) Stop(id [TransactionIDSize]byte) error {
	return a.StopWithError(id, ErrTransactionStopped)
}

// Start registers transaction with provided id and deadline.
// Could return ErrAgentClosed, ErrTransactionExists.
//
// Concurrent registrations of the same id are serialized: exactly one call
// succeeds and every other call receives ErrTransactionExists.
//
// Agent handler is guaranteed to be eventually called exactly once for the
// registered transaction.
func (a *Agent) Start(id [TransactionIDSize]byte, deadline time.Time) error {
	a.mux.Lock()
	defer a.mux.Unlock()
	if a.closed {
		return ErrAgentClosed
	}
	if _, exists := a.transactions[id]; exists {
		return ErrTransactionExists
	}
	a.transactions[id] = agentTransaction{
		id:       id,
		deadline: deadline,
	}

	return nil
}

// agentCollectCap is initial capacity for Agent.Collect slices,
// sufficient to make function zero-alloc in most cases.
const agentCollectCap = 100

// Collect terminates all transactions that have deadline less than or equal
// to provided time (a deadline exactly equal to gcTime is reaped), blocking
// until all handlers will process ErrTransactionTimeOut.
// Will return ErrAgentClosed if agent is already closed.
//
// Every reaped transaction is claimed in a single locked sweep and reported
// exactly once; transactions not yet due stay registered. The Handler calls
// are performed outside the lock, in batch.
//
// It is safe to call Collect concurrently but makes no sense.
func (a *Agent) Collect(gcTime time.Time) error {
	toRemove := make([]transactionID, 0, agentCollectCap)
	a.mux.Lock()
	if a.closed {
		// Doing nothing if agent is closed.
		// All transactions should be already closed
		// during Close() call.
		a.mux.Unlock()

		return ErrAgentClosed
	}
	// Collecting all transactions with deadline at or before gcTime.
	// The inclusive comparison makes a deadline equal to gcTime eligible
	// for reclamation.
	for id, t := range a.transactions {
		if !t.deadline.After(gcTime) {
			toRemove = append(toRemove, id)
		}
	}
	// Un-registering timed out transactions (the terminal claim).
	for _, id := range toRemove {
		delete(a.transactions, id)
	}
	// Calling handler does not require locked mutex,
	// reducing lock time and allowing re-entrant Agent calls.
	h := a.handler
	a.mux.Unlock()
	// Sending ErrTransactionTimeOut to handler for all transactions,
	// blocking until last one.
	event := Event{
		Error: ErrTransactionTimeOut,
	}
	for _, id := range toRemove {
		event.TransactionID = id
		h(event)
	}

	return nil
}

// Process incoming message, synchronously passing it to handler.
//
// Only a message whose transaction id is currently registered is claimed
// and reported: the matching registered transaction reaches its normal
// terminal state and the Handler receives the message exactly once. A
// message for an id that was never registered, or for a transaction that has
// already been stopped, timed out or closed, is ignored (returns nil) so
// that late responses can never trigger a second notification.
//
// Process returns ErrAgentClosed if the Agent is closed.
func (a *Agent) Process(m *Message) error {
	id := m.TransactionID
	event := Event{
		TransactionID: id,
		Message:       m,
	}
	a.mux.Lock()
	if a.closed {
		a.mux.Unlock()

		return ErrAgentClosed
	}
	t, exists := a.transactions[id]
	if !exists {
		// No active registration: the transaction never existed or already
		// reached a terminal state through another path. Do not notify.
		a.mux.Unlock()

		return nil
	}
	// Claim the transaction as the normal-response terminal path.
	delete(a.transactions, id)
	h := a.handler
	a.mux.Unlock()

	event.TransactionID = t.id
	h(event)

	return nil
}

// SetHandler sets agent handler to h. If h is nil, the NoopHandler is
// installed. Returns ErrAgentClosed if the agent is closed.
func (a *Agent) SetHandler(h Handler) error {
	if h == nil {
		h = NoopHandler()
	}
	a.mux.Lock()
	if a.closed {
		a.mux.Unlock()

		return ErrAgentClosed
	}
	a.handler = h
	a.mux.Unlock()

	return nil
}

// Close terminates all transactions still registered with ErrAgentClosed and
// renders Agent to closed state. It blocks until every close notification
// has been delivered to the Handler; no Close-generated callback runs after
// Close returns.
//
// The closed flag and the snapshot of registered transactions are established
// under the lock; the Handler calls run outside the lock, so a Handler that
// re-enters the Agent (for example by calling Close again or registering a
// new transaction) cannot deadlock. Subsequent calls to Start, Process,
// Collect, StopWithError and SetHandler return ErrAgentClosed; calling Close
// again also returns ErrAgentClosed without panicking.
func (a *Agent) Close() error {
	a.mux.Lock()
	if a.closed {
		a.mux.Unlock()

		return ErrAgentClosed
	}
	// Establish the terminal shutdown state and claim every transaction that
	// is still registered. Any concurrent path that was waiting on the lock
	// will observe closed and bail out without notifying.
	ids := make([]transactionID, 0, len(a.transactions))
	for _, t := range a.transactions {
		ids = append(ids, t.id)
	}
	a.transactions = nil
	a.closed = true
	h := a.handler
	a.handler = nil
	a.mux.Unlock()

	// Notifications happen outside the lock. Each id in ids is owned by
	// Close: no other terminal path can claim it after the closed transition.
	event := Event{
		Error: ErrAgentClosed,
	}
	for _, id := range ids {
		event.TransactionID = id
		h(event)
	}

	return nil
}

type transactionID [TransactionIDSize]byte

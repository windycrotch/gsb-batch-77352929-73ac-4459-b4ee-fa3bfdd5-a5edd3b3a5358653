package lmtp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"raven/internal/delivery/config"
	"raven/internal/delivery/groupresolver"
	"raven/internal/delivery/parser"
	"raven/internal/delivery/storage"
)

// maxDeliveryWorkers bounds how many mailbox deliveries run concurrently for
// one message. Each worker opens its own per-user database connection, so the
// cap protects file handles and disk write amplification even when a message
// fans out to hundreds of recipients.
const maxDeliveryWorkers = 8

// noStorageQuotaLimit tells the storage layer to skip in-transaction quota
// enforcement when quota checking is disabled in configuration.
const noStorageQuotaLimit int64 = -1

// mailboxOutcome is the delivery decision for one unique mailbox target. A
// zero statusCode means the mailbox passed every gate and should receive the
// message; any other code is the LMTP reply returned to every envelope
// recipient mapped to that mailbox.
type mailboxOutcome struct {
	statusCode int
	message    string
}

// recipientEntry holds one envelope recipient together with the mailbox
// identity it maps to. One message can contain several envelope recipients
// (including group expansions) that resolve to the same mailbox identity; the
// delivery pass operates on unique mailbox identities while every envelope
// recipient still gets its own LMTP response.
type recipientEntry struct {
	// address is the envelope recipient as given in RCPT TO and as it must
	// appear in the per-recipient response.
	address string
	// mailbox is the actual storage target returned by the identity service.
	// It equals address when no mapping is configured or the mapping is the
	// identity itself.
	mailbox string
}

// Session represents an LMTP session
type Session struct {
	conn          net.Conn
	reader        *bufio.Reader
	writer        *bufio.Writer
	storage       *storage.Storage
	config        *config.Config
	groupResolver *groupresolver.GroupResolver
	identityRes   identityResolver
	mailFrom      string
	recipients    []*recipientEntry
	helo          string
}

// NewSession creates a new LMTP session
func NewSession(conn net.Conn, stor *storage.Storage, cfg *config.Config, gr *groupresolver.GroupResolver) *Session {
	return &Session{
		conn:          conn,
		reader:        bufio.NewReader(conn),
		writer:        bufio.NewWriter(conn),
		storage:       stor,
		config:        cfg,
		groupResolver: gr,
		identityRes:   newIdentityResolver(cfg),
		recipients:    make([]*recipientEntry, 0),
	}
}

// Handle handles the LMTP session
func (s *Session) Handle() error {
	if s.identityRes != nil {
		defer func() { _ = s.identityRes.Close() }()
	}

	// Set connection timeout
	if s.config.LMTP.Timeout > 0 {
		timeout := time.Duration(s.config.LMTP.Timeout) * time.Second
		_ = s.conn.SetDeadline(time.Now().Add(timeout))
	}

	// Send greeting
	log.Printf("Sending greeting to %s", s.conn.RemoteAddr())
	if err := s.sendResponse(220, "%s LMTP Service ready", s.config.LMTP.Hostname); err != nil {
		log.Printf("Failed to send greeting to %s: %v", s.conn.RemoteAddr(), err)
		return err
	}
	log.Printf("Greeting sent successfully to %s, waiting for client command...", s.conn.RemoteAddr())

	// Process commands
	for {
		log.Printf("Waiting to read from %s...", s.conn.RemoteAddr())
		line, err := s.reader.ReadString('\n')
		if err != nil {
			log.Printf("Read failed from %s: %v (connection likely closed by client)", s.conn.RemoteAddr(), err)
			return fmt.Errorf("read error: %w", err)
		}

		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		// Sanitize line for logging to prevent log injection
		sanitizedLine := strings.ReplaceAll(strings.ReplaceAll(line, "\n", "\\n"), "\r", "\\r")
		// #nosec G706 -- Input is sanitized above to prevent log injection
		log.Printf("C: %s", sanitizedLine)

		// Parse command
		parts := strings.SplitN(line, " ", 2)
		cmd := strings.ToUpper(parts[0])
		args := ""
		if len(parts) > 1 {
			args = parts[1]
		}

		// Handle command
		if err := s.handleCommand(cmd, args); err != nil {
			log.Printf("Command error: %v", err)
			if strings.Contains(err.Error(), "QUIT") {
				return nil
			}
		}

		// Reset timeout after each command
		if s.config.LMTP.Timeout > 0 {
			timeout := time.Duration(s.config.LMTP.Timeout) * time.Second
			_ = s.conn.SetDeadline(time.Now().Add(timeout))
		}
	}
}

// handleCommand handles a single LMTP command
func (s *Session) handleCommand(cmd, args string) error {
	switch cmd {
	case "LHLO":
		return s.handleLHLO(args)
	case "MAIL":
		return s.handleMAIL(args)
	case "RCPT":
		return s.handleRCPT(args)
	case "DATA":
		return s.handleDATA()
	case "RSET":
		return s.handleRSET()
	case "NOOP":
		return s.handleNOOP()
	case "QUIT":
		return s.handleQUIT()
	case "VRFY":
		return s.handleVRFY(args)
	case "HELP":
		return s.handleHELP()
	default:
		return s.sendResponse(500, "Command not recognized")
	}
}

// handleLHLO handles the LHLO command
func (s *Session) handleLHLO(args string) error {
	if args == "" {
		return s.sendResponse(501, "LHLO requires domain address")
	}

	s.helo = args

	// Send multiline response with capabilities
	responses := []string{
		fmt.Sprintf("250-%s", s.config.LMTP.Hostname),
		"250-PIPELINING",
		"250-ENHANCEDSTATUSCODES",
		fmt.Sprintf("250-SIZE %d", s.config.LMTP.MaxSize),
		"250 8BITMIME",
	}

	for _, resp := range responses {
		if err := s.sendRawResponse(resp); err != nil {
			return err
		}
	}

	return nil
}

// handleMAIL handles the MAIL FROM command
func (s *Session) handleMAIL(args string) error {
	if s.helo == "" {
		return s.sendResponse(503, "Please send LHLO first")
	}

	if s.mailFrom != "" {
		return s.sendResponse(503, "Sender already specified")
	}

	// Parse MAIL FROM:<address>
	from, err := s.parseMailFrom(args)
	if err != nil {
		return s.sendResponse(501, "Invalid MAIL FROM syntax: %v", err)
	}

	s.mailFrom = from
	return s.sendResponse(250, "2.1.0 Sender OK")
}

// handleRCPT handles the RCPT TO command
func (s *Session) handleRCPT(args string) error {
	if s.mailFrom == "" {
		return s.sendResponse(503, "Please send MAIL FROM first")
	}

	if len(s.recipients) >= s.config.LMTP.MaxRecipients {
		return s.sendResponse(452, "Too many recipients")
	}

	// Parse RCPT TO:<address>
	to, err := s.parseRcptTo(args)
	if err != nil {
		return s.sendResponse(501, "Invalid RCPT TO syntax: %v", err)
	}

	// Validate recipient domain if configured
	if len(s.config.Delivery.AllowedDomains) > 0 {
		domain, err := parser.ExtractDomain(to)
		if err != nil {
			return s.sendResponse(550, "5.1.1 Invalid recipient address")
		}

		allowed := false
		for _, allowedDomain := range s.config.Delivery.AllowedDomains {
			if domain == allowedDomain {
				allowed = true
				break
			}
		}

		if !allowed {
			return s.sendResponse(550, "5.7.1 Relay not permitted")
		}
	}

	// Check if this is a group email and resolve members
	resolvedRecipients, err := s.resolveGroupIfNeeded(to)
	if err != nil {
		log.Printf("Failed to resolve group email %s: %v", to, err)
		return s.sendResponse(451, "4.3.0 Temporary failure resolving recipient <%s>: %v", to, err)
	}

	// Resolve every member's mailbox identity before appending anything so a
	// single failure rejects the whole RCPT command atomically: a partially
	// expanded group must never leave orphaned recipients in the transaction.
	entries := make([]*recipientEntry, 0, len(resolvedRecipients))
	for _, recipient := range resolvedRecipients {
		if len(s.recipients)+len(entries) >= s.config.LMTP.MaxRecipients {
			return s.sendResponse(452, "4.5.3 Too many recipients")
		}

		mailboxIdentity, resolveErr := s.resolveMailboxIdentity(recipient)
		if resolveErr != nil {
			// Fail closed: never fall back to the raw envelope address, which
			// could deliver mail to the wrong mailbox. A 4xx reply asks the
			// sending MTA to retry later; the session itself stays alive and
			// subsequent recipients resolve independently once the service
			// recovers. Nothing was appended, so transaction state is intact.
			log.Printf("Identity resolution failed for %s: %v", recipient, resolveErr)
			return s.sendResponse(451, "4.3.0 Temporary failure resolving recipient <%s>", recipient)
		}

		entries = append(entries, &recipientEntry{
			address: recipient,
			mailbox: mailboxIdentity,
		})
	}
	s.recipients = append(s.recipients, entries...)

	return s.sendResponse(250, "2.1.5 Recipient OK")
}

// resolveGroupIfNeeded checks if the recipient is a group email and resolves members
// Returns the list of recipients to deliver to (either original or resolved group members)
func (s *Session) resolveGroupIfNeeded(recipient string) ([]string, error) {
	// Check if this looks like a group email (ends with -group@domain)
	if !isGroupEmail(recipient) {
		// Not a group, return the original recipient
		return []string{recipient}, nil
	}

	// It's a group email, resolve members
	if s.groupResolver == nil {
		// Group resolver not configured, return error
		return nil, fmt.Errorf("group resolver not configured for group email resolution")
	}

	groupName, err := parseGroupEmail(recipient)
	if err != nil {
		return nil, fmt.Errorf("failed to parse group email: %w", err)
	}
	_, groupDomain, err := parseEmail(recipient)
	if err != nil {
		return nil, fmt.Errorf("failed to parse group email: %w", err)
	}

	log.Printf("Resolving group email: %s (group=%s)", recipient, groupName)

	members, err := s.groupResolver.ResolveGroupMembers(groupName, groupDomain)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve group members: %w", err)
	}

	if len(members) == 0 {
		return nil, fmt.Errorf("group '%s' has no members", groupName)
	}

	log.Printf("Group email %s resolved to %d members: %v", recipient, len(members), members)
	return members, nil
}

// isGroupEmail checks if an email address is a group email (ends with -group@domain)
func isGroupEmail(email string) bool {
	// Group email format: <group_name>-group@<domain>
	localPart, _, err := parseEmail(email)
	if err != nil {
		return false
	}
	return strings.HasSuffix(localPart, "-group")
}

// parseGroupEmail parses a group email address and returns the group name.
func parseGroupEmail(email string) (groupName string, err error) {
	localPart, _, err := parseEmail(email)
	if err != nil {
		return "", err
	}

	if !strings.HasSuffix(localPart, "-group") {
		return "", fmt.Errorf("not a group email address: %s", email)
	}

	// Remove the "-group" suffix to get the actual group name
	groupName = strings.TrimSuffix(localPart, "-group")
	if groupName == "" {
		return "", fmt.Errorf("empty group name in address: %s", email)
	}

	return groupName, nil
}

// parseEmail parses an email address into local and domain parts
func parseEmail(email string) (localPart, domain string, err error) {
	parts := strings.SplitN(email, "@", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("invalid email address: %s", email)
	}
	return parts[0], parts[1], nil
}

// handleDATA handles the DATA command
func (s *Session) handleDATA() error {
	if s.mailFrom == "" {
		return s.sendResponse(503, "Please send MAIL FROM first")
	}

	if len(s.recipients) == 0 {
		return s.sendResponse(503, "Please send RCPT TO first")
	}

	// Send intermediate response
	if err := s.sendResponse(354, "Start mail input; end with <CRLF>.<CRLF>"); err != nil {
		return err
	}

	// Read message data
	data, err := parser.ReadDataCommand(s.reader, s.config.LMTP.MaxSize)
	if err != nil {
		log.Printf("Error reading message data: %v", err)
		// Reset the transaction regardless of what happens next so the
		// connection can immediately serve the next message.
		s.resetTransaction()
		return s.sendResponse(554, "Error reading message: %v", err)
	}

	// Parse message
	msg, err := parser.ParseMessage(bytes.NewReader(data))
	if err != nil {
		log.Printf("Error parsing message: %v", err)
		s.resetTransaction()
		return s.sendResponse(554, "Error parsing message: %v", err)
	}

	// Validate message
	if err := parser.ValidateMessage(msg, s.config.LMTP.MaxSize); err != nil {
		log.Printf("Message validation failed: %v", err)
		s.resetTransaction()
		return s.sendResponse(554, "Message validation failed: %v", err)
	}

	// Evaluate every unique mailbox target exactly once. Envelope recipients
	// that map to the same mailbox share the outcome, which is what makes their
	// per-recipient responses consistent: a mailbox cannot simultaneously be
	// over quota for one alias and accepted for another.
	outcomes := make(map[string]*mailboxOutcome)
	// Preserve first-seen order of mailbox targets for deterministic logging.
	mailboxOrder := make([]string, 0, len(s.recipients))
	for _, entry := range s.recipients {
		if _, seen := outcomes[entry.mailbox]; seen {
			continue
		}
		mailboxOrder = append(mailboxOrder, entry.mailbox)
		outcomes[entry.mailbox] = s.evaluateMailbox(entry.mailbox, msg)
	}

	// Deliver once per unique mailbox that passed evaluation. Independent
	// mailboxes are delivered concurrently through a bounded worker pool, while
	// the storage layer itself serializes concurrent writes to the *same*
	// mailbox. Each delivery is transactional, so the stored message count
	// always matches the number of successful responses. When quota is enabled
	// the limit is also enforced inside the transaction, closing the
	// check-then-act race between this preliminary evaluation and the write.
	folder := s.config.Delivery.DefaultFolder
	quotaLimit := noStorageQuotaLimit
	if s.config.Delivery.QuotaEnabled {
		quotaLimit = s.config.Delivery.QuotaLimit
	}

	pending := make([]string, 0, len(mailboxOrder))
	for _, mailbox := range mailboxOrder {
		if outcomes[mailbox].statusCode == 0 {
			pending = append(pending, mailbox)
		}
	}

	// Parse the MIME structure once and share it across all mailbox
	// deliveries: the bytes are identical for every recipient, so per-mailbox
	// re-parsing would only burn CPU while holding workers. Each mailbox still
	// gets its own independent transaction.
	parsed, parseErr := parser.ParseMIMEMessage(msg.RawMessage)
	if parseErr != nil {
		// Parsing failure applies to every remaining recipient uniformly.
		log.Printf("Failed to parse message for delivery: %v", parseErr)
		for _, mailbox := range pending {
			outcome := outcomes[mailbox]
			outcome.statusCode = 554
			outcome.message = "5.5.2 Message parsing failed"
		}
	} else {
		s.deliverParallel(pending, outcomes, msg, parsed, folder, quotaLimit)
	}

	// Send one response per envelope recipient, in RCPT order. Recipients
	// sharing a mailbox identity report the identical outcome.
	for _, entry := range s.recipients {
		outcome := outcomes[entry.mailbox]
		if outcome.statusCode == 0 {
			_ = s.sendResponse(250, "2.0.0 Message accepted for delivery to <%s>", entry.address)
		} else {
			_ = s.sendResponse(outcome.statusCode, "%s: %s", entry.address, outcome.message)
		}
	}

	// Every transaction ends in the same clean state as RSET: a new MAIL FROM
	// can start immediately on this connection.
	s.resetTransaction()
	return nil
}

// deliverParallel delivers to each mailbox in pending using a bounded worker
// pool. Every mailbox appears at most once (deduplication happens before this
// call), and each mailbox database has a single-connection pool, so workers
// never write to the same database concurrently.
//
// Workers never touch the outcomes map: Go maps are unsafe for concurrent
// writes even at distinct keys, so each worker records its result in a
// pre-sized slice at its job index. The caller merges the slice back into the
// map after the WaitGroup barrier, which supplies the happens-before edge.
func (s *Session) deliverParallel(pending []string, outcomes map[string]*mailboxOutcome,
	msg *parser.Message, parsed *parser.ParsedMessage, folder string, quotaLimit int64,
) {
	if len(pending) == 0 {
		return
	}

	type jobResult struct {
		statusCode int
		message    string
	}
	results := make([]jobResult, len(pending))

	workers := maxDeliveryWorkers
	if len(pending) < workers {
		workers = len(pending)
	}

	type job struct {
		index   int
		mailbox string
	}
	jobs := make(chan job)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				deliverErr := s.storage.DeliverParsedWithQuota(j.mailbox, msg, parsed, folder, quotaLimit)
				if deliverErr == nil {
					log.Printf("Message delivered successfully to mailbox %s", j.mailbox)
					continue
				}

				log.Printf("Delivery failed for mailbox %s: %v", j.mailbox, deliverErr)
				if errors.Is(deliverErr, storage.ErrQuotaExceeded) {
					// In-transaction quota backstop: another concurrent
					// delivery consumed the remaining room between the
					// preliminary check and this write.
					results[j.index] = jobResult{
						statusCode: 552,
						message:    fmt.Sprintf("5.2.2 Mailbox quota exceeded for <%s>", j.mailbox),
					}
				} else {
					results[j.index] = jobResult{
						statusCode: 550,
						message:    fmt.Sprintf("5.3.0 Delivery failed for mailbox <%s>", j.mailbox),
					}
				}
			}
		}()
	}

	for i, mailbox := range pending {
		jobs <- job{index: i, mailbox: mailbox}
	}
	close(jobs)
	wg.Wait()

	// Merge on the session goroutine after all workers have stopped.
	for i, mailbox := range pending {
		if results[i].statusCode != 0 {
			outcomes[mailbox].statusCode = results[i].statusCode
			outcomes[mailbox].message = results[i].message
		}
	}
}

// evaluateMailbox runs the delivery gates for one unique mailbox target. A
// nil/zero-code outcome means the mailbox may receive the message; otherwise
// the returned code/message is the LMTP reply every envelope recipient mapped
// to this mailbox must receive.
func (s *Session) evaluateMailbox(mailbox string, msg *parser.Message) *mailboxOutcome {
	outcome := &mailboxOutcome{}

	if s.config.Delivery.QuotaEnabled {
		err := s.storage.CheckMailboxQuota(mailbox, msg.Size, s.config.Delivery.QuotaLimit)
		if err != nil {
			if errors.Is(err, storage.ErrQuotaExceeded) {
				// Hard gate: this mailbox must not receive the message and no
				// row may be written for it.
				log.Printf("Quota exceeded for mailbox %s: %v", mailbox, err)
				outcome.statusCode = 552
				outcome.message = fmt.Sprintf("5.2.2 Mailbox quota exceeded for <%s>", mailbox)
			} else {
				// Quota could not be evaluated (I/O/lock error). Refuse
				// temporarily rather than bypassing the gate.
				log.Printf("Quota check failed for mailbox %s: %v", mailbox, err)
				outcome.statusCode = 452
				outcome.message = fmt.Sprintf("4.3.0 Temporary quota check failure for <%s>", mailbox)
			}
			return outcome
		}
	}

	return outcome
}

// resetTransaction clears all per-message state. RSET and the end of a DATA
// transaction share this helper so their observable behavior is identical and
// the session is always ready for the next message.
func (s *Session) resetTransaction() {
	s.mailFrom = ""
	s.recipients = make([]*recipientEntry, 0)
}

// handleRSET handles the RSET command
func (s *Session) handleRSET() error {
	s.resetTransaction()
	return s.sendResponse(250, "2.0.0 Reset state")
}

func (s *Session) resolveMailboxIdentity(recipient string) (string, error) {
	if s.identityRes == nil {
		return recipient, nil
	}

	identity, err := s.identityRes.Resolve(recipient)
	if err != nil {
		return "", err
	}
	if identity == "" {
		return recipient, nil
	}

	return identity, nil
}

// handleNOOP handles the NOOP command
func (s *Session) handleNOOP() error {
	return s.sendResponse(250, "OK")
}

// handleQUIT handles the QUIT command
func (s *Session) handleQUIT() error {
	_ = s.sendResponse(221, "Bye")
	return fmt.Errorf("QUIT")
}

// handleVRFY handles the VRFY command
func (s *Session) handleVRFY(args string) error {
	// VRFY is typically disabled for security reasons
	return s.sendResponse(252, "Cannot VRFY user, but will accept message")
}

// handleHELP handles the HELP command
func (s *Session) handleHELP() error {
	return s.sendResponse(214, "Commands: LHLO MAIL RCPT DATA RSET NOOP QUIT")
}

// parseMailFrom parses the MAIL FROM command arguments
func (s *Session) parseMailFrom(args string) (string, error) {
	// Expected format: FROM:<address> or FROM: <address>
	args = strings.TrimSpace(args)

	if !strings.HasPrefix(strings.ToUpper(args), "FROM:") {
		return "", fmt.Errorf("expected FROM")
	}

	args = strings.TrimPrefix(args, "FROM:")
	args = strings.TrimPrefix(args, "from:")
	args = strings.TrimSpace(args)

	// Remove angle brackets if present
	args = strings.TrimPrefix(args, "<")
	args = strings.TrimSuffix(args, ">")

	// Handle SIZE parameter and other ESMTP parameters
	parts := strings.Fields(args)
	if len(parts) > 0 {
		return parts[0], nil
	}

	return args, nil
}

// parseRcptTo parses the RCPT TO command arguments
func (s *Session) parseRcptTo(args string) (string, error) {
	// Expected format: TO:<address> or TO: <address>
	args = strings.TrimSpace(args)

	if !strings.HasPrefix(strings.ToUpper(args), "TO:") {
		return "", fmt.Errorf("expected TO")
	}

	args = strings.TrimPrefix(args, "TO:")
	args = strings.TrimPrefix(args, "to:")
	args = strings.TrimSpace(args)

	// Remove angle brackets if present
	args = strings.TrimPrefix(args, "<")
	args = strings.TrimSuffix(args, ">")

	return args, nil
}

// sendResponse sends a formatted response
func (s *Session) sendResponse(code int, format string, args ...interface{}) error {
	message := fmt.Sprintf(format, args...)
	response := fmt.Sprintf("%d %s\r\n", code, message)
	return s.sendRawResponse(response)
}

// sendRawResponse sends a raw response
func (s *Session) sendRawResponse(response string) error {
	if !strings.HasSuffix(response, "\r\n") {
		response += "\r\n"
	}

	log.Printf("S: %s", strings.TrimSpace(response))

	_, err := s.writer.WriteString(response)
	if err != nil {
		return err
	}

	return s.writer.Flush()
}

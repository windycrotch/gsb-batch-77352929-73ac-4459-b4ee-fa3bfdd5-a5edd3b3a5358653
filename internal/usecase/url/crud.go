package url

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otelmetric "go.opentelemetry.io/otel/metric"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
	intLogger "github.com/majidgolshadi/url-shortner/internal/infrastructure/logger"
	"github.com/majidgolshadi/url-shortner/internal/infrastructure/telemetry"
	"github.com/majidgolshadi/url-shortner/internal/storage"
	"github.com/majidgolshadi/url-shortner/internal/token"
	"github.com/pkg/errors"
)

// maxGeneratedTokenConflictRetry: sequential IDs should never collide, but concurrent
// nodes racing on the same range boundary could produce the same token; retry defensively.
const maxGeneratedTokenConflictRetry = 3

// ogJobTimeout is the hard backstop for a detached preview fetch job; the
// HTTP client itself carries the configured fetch timeout.
const ogJobTimeout = 30 * time.Second

// OgFetcher abstracts Open Graph metadata fetching.
type OgFetcher interface {
	FetchOgHTML(ctx context.Context, targetURL string) string
}

// IDProvider abstracts ID generation for testability.
type IDProvider interface {
	GetNextID(ctx context.Context) (uint, error)
}

// Service handles URL shortening business logic.
type Service struct {
	idProvider     IDProvider
	tokenGenerator token.Generator
	repository     storage.Repository
	ogFetcher      OgFetcher
	budget         int
	logger         *logrus.Entry

	// lc converges per-customer quota serialization and per-token lifecycle
	// (delete tombstones + OG write ordering + shutdown drain).
	lc *Lifecycle

	// metrics
	addCounter    otelmetric.Int64Counter
	addErrCounter otelmetric.Int64Counter
	addDuration   otelmetric.Float64Histogram

	fetchCounter    otelmetric.Int64Counter
	fetchErrCounter otelmetric.Int64Counter
	fetchDuration   otelmetric.Float64Histogram

	deleteCounter    otelmetric.Int64Counter
	deleteErrCounter otelmetric.Int64Counter
	deleteDuration   otelmetric.Float64Histogram
}

// NewService creates a new URL service.
func NewService(idProvider IDProvider, tokenGenerator token.Generator, repository storage.Repository, ogFetcher OgFetcher, budget int, logger *logrus.Entry) *Service {
	meter := telemetry.Meter("url-shortener/usecase/url")

	addCounter, _ := meter.Int64Counter("url.add.total",
		otelmetric.WithDescription("Total number of URL shorten operations"))
	addErrCounter, _ := meter.Int64Counter("url.add.errors",
		otelmetric.WithDescription("Total number of URL shorten errors"))
	addDuration, _ := meter.Float64Histogram("url.add.duration_ms",
		otelmetric.WithDescription("Duration of URL shorten operations in milliseconds"),
		otelmetric.WithUnit("ms"))

	fetchCounter, _ := meter.Int64Counter("url.fetch.total",
		otelmetric.WithDescription("Total number of URL fetch operations"))
	fetchErrCounter, _ := meter.Int64Counter("url.fetch.errors",
		otelmetric.WithDescription("Total number of URL fetch errors"))
	fetchDuration, _ := meter.Float64Histogram("url.fetch.duration_ms",
		otelmetric.WithDescription("Duration of URL fetch operations in milliseconds"),
		otelmetric.WithUnit("ms"))

	deleteCounter, _ := meter.Int64Counter("url.delete.total",
		otelmetric.WithDescription("Total number of URL delete operations"))
	deleteErrCounter, _ := meter.Int64Counter("url.delete.errors",
		otelmetric.WithDescription("Total number of URL delete errors"))
	deleteDuration, _ := meter.Float64Histogram("url.delete.duration_ms",
		otelmetric.WithDescription("Duration of URL delete operations in milliseconds"),
		otelmetric.WithUnit("ms"))

	return &Service{
		idProvider:       idProvider,
		tokenGenerator:   tokenGenerator,
		repository:       repository,
		ogFetcher:        ogFetcher,
		budget:           budget,
		logger:           logger,
		lc:               NewLifecycle(budget),
		addCounter:       addCounter,
		addErrCounter:    addErrCounter,
		addDuration:      addDuration,
		fetchCounter:     fetchCounter,
		fetchErrCounter:  fetchErrCounter,
		fetchDuration:    fetchDuration,
		deleteCounter:    deleteCounter,
		deleteErrCounter: deleteErrCounter,
		deleteDuration:   deleteDuration,
	}
}

// BeginShutdown stops admission of new create/refresh requests. The HTTP
// layer calls this as soon as a shutdown signal is received.
func (s *Service) BeginShutdown() {
	s.lc.BeginShutdown()
}

// DrainBackground waits for detached post-create preview jobs to finish within
// ctx. It returns ctx.Err() when the budget expires with jobs still running.
func (s *Service) DrainBackground(ctx context.Context) error {
	return s.lc.WaitBackground(ctx)
}

// FinishShutdown closes the write cutoff and cancels background job contexts,
// guaranteeing no new persistence writes start after the drain budget.
func (s *Service) FinishShutdown() {
	s.lc.CloseWrites()
}

// Add creates a shortened URL with optional custom headers for the given customer.
//
// Quota admission is serialized per customer through the Lifecycle gate: the
// ledger is seeded from the database once, then the budget check and slot
// reservation (used++) happen under the same per-customer lock. The gate is
// released before ID generation and Save so admitted inserts run concurrently;
// the reserved slot is released if the create never commits, and becomes the
// durable row on success. The serialized reservation is the linearization
// point that keeps the customer's committed URL count at or below the budget.
// A rejected (over-budget) request returns BudgetExceededErr before any ID is
// consumed. It retries on token conflicts up to maxGeneratedTokenConflictRetry
// times while keeping its reserved slot.
func (s *Service) Add(ctx context.Context, url string, headers map[string]string, customerID string) (string, error) {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.Add")
	defer span.End()

	start := time.Now()
	s.addCounter.Add(ctx, 1)

	log := intLogger.WithContext(ctx, s.logger).WithField("url", url)
	log.Info("shortening URL")

	span.SetAttributes(attribute.String("url.original", url))

	// Once shutdown has begun, new creates are rejected immediately.
	if !s.lc.Accepting() {
		s.addErrCounter.Add(ctx, 1)
		span.SetStatus(codes.Error, "service shutting down")
		log.Warn("rejecting create because service is shutting down")
		s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return "", intErr.ShuttingDownErr
	}

	// Serialize the quota decision per customer and reserve one slot. The
	// check-and-reserve under the per-customer gate is the linearization
	// point that bounds committed rows by the budget; the gate is released
	// before ID generation and persistence so the admitted inserts run
	// concurrently instead of queueing on one lock. The slot is released if
	// this create never commits.
	releaseSlot, reserveErr := s.lc.ReserveCustomerSlot(ctx, customerID, s.repository, s.budget)
	if reserveErr != nil {
		s.addErrCounter.Add(ctx, 1)
		if errors.Is(reserveErr, intErr.BudgetExceededErr) {
			span.SetStatus(codes.Error, "budget exceeded")
			log.Warn("customer has reached URL budget limit")
		} else {
			span.RecordError(reserveErr)
			span.SetStatus(codes.Error, "quota admission failed")
			log.WithError(reserveErr).Error("failed to reserve customer quota slot")
		}
		s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return "", reserveErr
	}

	committed := false
	defer func() {
		if !committed {
			releaseSlot()
		}
	}()

	var lastErr error
	for i := 0; i < maxGeneratedTokenConflictRetry; i++ {
		identifier, err := s.idProvider.GetNextID(ctx)
		if err != nil {
			s.addErrCounter.Add(ctx, 1)
			span.RecordError(err)
			span.SetStatus(codes.Error, "failed to generate ID")
			log.WithError(err).Error("failed to generate next ID")
			s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
			return "", fmt.Errorf("generating next ID: %w", err)
		}

		tok := s.tokenGenerator.GetToken(identifier)
		span.SetAttributes(attribute.String("url.token", tok))

		lastErr = s.repository.Save(ctx, &domain.URL{
			Path:       url,
			Token:      tok,
			Headers:    headers,
			CustomerID: customerID,
		})

		if lastErr == nil {
			// The reserved slot is now backed by a durable row; keep it and
			// record the token->owner binding for quota release on delete.
			committed = true
			s.lc.BindOwner(tok, customerID)

			span.SetStatus(codes.Ok, "URL shortened successfully")
			log.WithField("token", tok).Info("URL shortened successfully")
			s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))

			// OG fetch is async so URL creation latency is not bound by external HTTP calls.
			s.fetchAndStoreOgAsync(url, tok)

			return tok, nil
		}

		if !errors.Is(lastErr, intErr.RepositoryDuplicateTokenErr) {
			s.addErrCounter.Add(ctx, 1)
			span.RecordError(lastErr)
			span.SetStatus(codes.Error, "failed to save URL")
			log.WithError(lastErr).Error("failed to save URL")
			s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
			return "", lastErr
		}

		// duplicate token — retry with a new ID while keeping the reserved slot.
		log.WithField("retry", i+1).Warn("duplicate token conflict, retrying")
	}

	s.addErrCounter.Add(ctx, 1)
	span.RecordError(lastErr)
	span.SetStatus(codes.Error, "max retries exceeded")
	log.WithError(lastErr).Error("failed to add URL after max retries")
	s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
	return "", fmt.Errorf("failed to add URL after %d retries: %w", maxGeneratedTokenConflictRetry, lastErr)
}

// Delete removes a shortened URL by token. The delete transition is
// linearized per token against in-flight preview writes via the lifecycle
// tombstone: once Delete returns nil the token is permanently unavailable
// and no late OG write can resurrect it. The customer's quota ledger is
// released after a successful delete.
func (s *Service) Delete(ctx context.Context, token string) error {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.Delete")
	defer span.End()

	start := time.Now()
	s.deleteCounter.Add(ctx, 1)

	log := intLogger.WithContext(ctx, s.logger).WithField("token", token)
	log.Info("deleting URL")

	span.SetAttributes(attribute.String("url.token", token))

	// Resolve the owner for quota release. The create path caches the binding
	// in-process; otherwise read the row (the HTTP handler has already done
	// an ownership-verifying fetch, so this is normally a cache hit).
	customerID, bound := s.lc.Owner(token)
	if !bound {
		if existing, fetchErr := s.repository.Fetch(ctx, token); fetchErr == nil && existing != nil {
			customerID = existing.CustomerID
			s.lc.BindOwner(token, customerID)
		} else if fetchErr != nil {
			log.WithError(fetchErr).Debug("owner lookup before delete failed; continuing with delete")
		}
	}

	err := s.lc.DeleteToken(ctx, token, func(ctx context.Context) error {
		return s.repository.Delete(ctx, token)
	})
	if err != nil {
		s.deleteErrCounter.Add(ctx, 1)
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to delete URL")
		log.WithError(err).Error("failed to delete URL")
		s.deleteDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return err
	}

	if customerID != "" {
		s.lc.ReleaseCustomer(customerID)
	}

	span.SetStatus(codes.Ok, "URL deleted successfully")
	log.Info("URL deleted successfully")
	s.deleteDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
	return nil
}

// RefreshOG re-fetches Open Graph metadata from the original URL and updates the stored data.
// The write is serialized per token against the post-create automatic fetch and
// against delete/shutdown transitions, so concurrent refreshes produce a single
// coherent column value and never write for a deleted token.
func (s *Service) RefreshOG(ctx context.Context, token string) error {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.RefreshOG")
	defer span.End()

	log := intLogger.WithContext(ctx, s.logger).WithField("token", token)
	log.Info("refreshing OG metadata")

	span.SetAttributes(attribute.String("url.token", token))

	if !s.lc.Accepting() {
		span.SetStatus(codes.Error, "service shutting down")
		return intErr.ShuttingDownErr
	}

	urlData, err := s.repository.Fetch(ctx, token)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to fetch URL for OG refresh")
		log.WithError(err).Error("failed to fetch URL for OG refresh")
		return err
	}

	ogHTML := s.ogFetcher.FetchOgHTML(ctx, urlData.Path)

	if err := s.storeOGHTML(ctx, token, ogHTML); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to update OG HTML")
		log.WithError(err).Error("failed to update OG HTML")
		return err
	}

	span.SetStatus(codes.Ok, "OG metadata refreshed successfully")
	log.Info("OG metadata refreshed successfully")
	return nil
}

// storeOGHTML performs the guarded per-token OG write.
func (s *Service) storeOGHTML(ctx context.Context, token string, ogHTML string) error {
	return s.lc.StoreOGWrite(ctx, token, func(ctx context.Context) error {
		return s.repository.UpdateOgHTML(ctx, token, ogHTML)
	})
}

// fetchAndStoreOgAsync fetches OG metadata in a tracked background goroutine
// and stores it through the lifecycle-guarded write path. The job is tracked
// for shutdown draining and inherits the lifecycle background context so the
// shutdown cutoff can cancel an in-flight fetch/write.
func (s *Service) fetchAndStoreOgAsync(originalURL string, tok string) {
	s.lc.AddBackground()
	go func() {
		defer s.lc.DoneBackground()

		ctx, cancel := context.WithTimeout(s.lc.BackgroundContext(), ogJobTimeout)
		defer cancel()

		log := s.logger.WithFields(logrus.Fields{
			"token": tok,
			"url":   originalURL,
		})

		log.Debug("fetching OG metadata asynchronously")

		ogHTML := s.ogFetcher.FetchOgHTML(ctx, originalURL)
		if ogHTML == "" {
			log.Debug("no OG metadata found for URL")
			return
		}

		if err := s.storeOGHTML(ctx, tok, ogHTML); err != nil {
			if errors.Is(err, intErr.TokenDeletedErr) || errors.Is(err, intErr.ShuttingDownErr) {
				log.WithError(err).Debug("skipping OG metadata write for inactive token")
				return
			}
			log.WithError(err).Error("failed to store OG metadata asynchronously")
			return
		}

		log.Debug("OG metadata stored successfully")
	}()
}

// Fetch retrieves a shortened URL by token. A tombstoned (deleted) token is
// reported as NotFound even if a stale write racing the delete existed.
func (s *Service) Fetch(ctx context.Context, token string) (*domain.URL, error) {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.Fetch")
	defer span.End()

	start := time.Now()
	s.fetchCounter.Add(ctx, 1)

	log := intLogger.WithContext(ctx, s.logger).WithField("token", token)
	log.Debug("fetching URL")

	span.SetAttributes(attribute.String("url.token", token))

	if s.lc.IsDeleted(token) {
		s.fetchErrCounter.Add(ctx, 1)
		span.SetStatus(codes.Error, "URL deleted")
		log.Debug("fetch rejected: token is deleted")
		s.fetchDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return nil, intErr.NotFoundErr
	}

	result, err := s.repository.Fetch(ctx, token)
	if err != nil {
		s.fetchErrCounter.Add(ctx, 1)
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to fetch URL")
		log.WithError(err).Error("failed to fetch URL")
		s.fetchDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return nil, err
	}

	span.SetStatus(codes.Ok, "URL fetched successfully")
	span.SetAttributes(attribute.String("url.original", result.Path))
	log.WithField("url", result.Path).Debug("URL fetched successfully")
	s.fetchDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
	return result, nil
}

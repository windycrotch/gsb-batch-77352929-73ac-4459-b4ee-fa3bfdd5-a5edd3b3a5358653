package org.aerobook.book.internal;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Locale;
import java.util.UUID;

@Service
class BookingService {
    private final BookingRepository repo;

    BookingService(BookingRepository repo) {
        this.repo = repo;
    }

    @Transactional
    BookingResponse book(BookingRequest req) {
        // Normalize once: case- and whitespace-insensitive seat identity.
        String seat = normalizeSeat(req.seatNumber());

        // Fast-fail check (the partial unique index is the real guard).
        if (repo.existsActiveByFlightIdAndSeatNumber(req.flightId(), seat)) {
            throw new SeatAlreadyBookedException(req.flightId(), seat);
        }

        try {
            var booking = new Booking(
                req.flightId(),
                req.passengerName(),
                req.passengerEmail(),
                seat
            );
            return BookingResponse.from(repo.saveAndFlush(booking));
        } catch (DataIntegrityViolationException e) {
            // Catches races: two threads passing the fast-fail check at the
            // same time, or a booking created after our check. The partial
            // unique index on active bookings guarantees at most one winner.
            throw new SeatAlreadyBookedException(req.flightId(), seat);
        }
    }

    @Transactional
    BookingResponse cancel(UUID id) {
        var booking = repo.findByIdForUpdate(id)
            .orElseThrow(() -> new BookingNotFoundException(id));

        // Idempotent: re-cancelling a cancelled booking returns the same
        // terminal state without error and without writing anything new.
        if (!booking.isCancelled()) {
            booking.cancel();
            booking = repo.saveAndFlush(booking);
        }
        return BookingResponse.from(booking);
    }

    @Transactional(readOnly = true)
    BookingResponse get(UUID id) {
        return repo.findById(id)
            .map(BookingResponse::from)
            .orElseThrow(() -> new BookingNotFoundException(id));
    }

    static String normalizeSeat(String seatNumber) {
        return seatNumber.trim().toUpperCase(Locale.ROOT);
    }
}

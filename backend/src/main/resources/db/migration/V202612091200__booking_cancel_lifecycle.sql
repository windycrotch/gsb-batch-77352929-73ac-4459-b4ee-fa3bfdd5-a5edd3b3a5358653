-- Booking cancellation lifecycle:
-- 1. A cancelled booking must free its seat, so the old blanket UNIQUE(flight_id, seat_number)
--    is replaced by a partial unique index covering only active (CONFIRMED) bookings.
--    This guarantees: at most one ACTIVE occupancy per (flight, seat) at any time,
--    while any number of CANCELLED rows may coexist for the same seat.
-- 2. Track when the booking was cancelled.

ALTER TABLE booking DROP CONSTRAINT uq_flight_seat;

CREATE UNIQUE INDEX uq_flight_seat_active
    ON booking (flight_id, seat_number)
    WHERE status = 'CONFIRMED';

ALTER TABLE booking ADD COLUMN cancelled_at TIMESTAMPTZ;

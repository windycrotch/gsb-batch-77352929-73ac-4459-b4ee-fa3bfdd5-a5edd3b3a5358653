package org.aerobook.book.internal;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

interface BookingRepository extends JpaRepository<Booking, UUID> {
    List<Booking> findByFlightId(UUID flightId);

    // Only an ACTIVE (CONFIRMED) booking occupies a seat; cancelled ones don't.
    @Query("select case when count(b) > 0 then true else false end from Booking b "
        + "where b.flightId = :flightId and b.seatNumber = :seatNumber and b.status = 'CONFIRMED'")
    boolean existsActiveByFlightIdAndSeatNumber(@Param("flightId") UUID flightId,
                                                @Param("seatNumber") String seatNumber);

    // Row lock so concurrent cancels of the same booking serialize:
    // exactly one transition to CANCELLED happens, the seat is released once.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select b from Booking b where b.id = :id")
    Optional<Booking> findByIdForUpdate(@Param("id") UUID id);
}

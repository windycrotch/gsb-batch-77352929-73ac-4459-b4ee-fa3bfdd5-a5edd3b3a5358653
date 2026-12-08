package org.aerobook.book.internal;

import java.util.UUID;

class BookingNotFoundException extends RuntimeException {
    BookingNotFoundException(UUID id) { super("Booking not found: " + id); }
}

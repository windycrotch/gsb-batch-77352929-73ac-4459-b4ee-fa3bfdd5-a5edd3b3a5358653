> All of these endpoints are live and running on `http://localhost:8080`

### flight search
- **Returns the complete flight catalog**
  - `GET /api/v1/flights`

- **Returns all departures from Hyderabad**
  - `GET /api/v1/flights?origin=HYD`

- **Returns direct flights between Bangalore and Delhi**
  - `GET /api/v1/flights?origin=BLR&destination=DEL`

- **Returns single flight details (or RFC 7807 404 Not Found)**
  - `GET /api/v1/flights/{id}`

### flight book
- **Reserve a seat (concur-protected)**
  - `POST /api/v1/bookings`
  - *Status:* `201 Created` on success, or `409 Conflict` if the seat is already taken.
  - Seat numbers are normalized (trimmed, upper-cased) — `" 12a "` and `"12A"` are the same seat.
  - *Payload:*
    ```json
    {
      "flightId": "c4766e3f-6b43-4347-9b58-6bd30931dce9",
      "passengerName": "Navneet Singh",
      "passengerEmail": "navneet@example.com",
      "seatNumber": "12A"
    }
    ```

- **Get booking details by ID (cancelled bookings remain queryable)**
  - `GET /api/v1/bookings/{id}`
  - *Status:* `200 OK`, or RFC 7807 `404 Not Found` if the booking does not exist.

- **Cancel a booking**
  - `DELETE /api/v1/bookings/{id}`
  - *Status:* `200 OK` with the booking in terminal `CANCELLED` state, or RFC 7807 `404 Not Found` if the booking does not exist.
  - Idempotent: cancelling an already-cancelled booking returns the same `CANCELLED` result, no error, no new record.
  - The seat immediately returns to the sellable pool and can be booked again.

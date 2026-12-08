package org.aerobook;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class BookingApiTests {

    @Autowired MockMvc mvc;

    private String flightId;

    @BeforeEach
    void loadFlightId() throws Exception {
        MvcResult res = mvc.perform(get("/api/v1/flights")).andExpect(status().isOk()).andReturn();
        List<String> ids = JsonPath.read(res.getResponse().getContentAsString(), "$[*].id");
        assertThat(ids).isNotEmpty();
        flightId = ids.get(0);
    }

    private String bookJson(String seatNumber) {
        return """
            {"flightId":"%s","passengerName":"Test Passenger","passengerEmail":"t@example.com","seatNumber":"%s"}
            """.formatted(flightId, seatNumber);
    }

    private MvcResult book(String seatNumber) throws Exception {
        return mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bookJson(seatNumber)))
                .andReturn();
    }

    @Test
    void cancelLifecycleFreesSeatForRebooking() throws Exception {
        // Book with messy seat input -> stored normalized
        MvcResult created = mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bookJson(" 41a ")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.seatNumber").value("41A"))
                .andExpect(jsonPath("$.status").value("CONFIRMED"))
                .andReturn();
        String id = JsonPath.read(created.getResponse().getContentAsString(), "$.id");

        // Same seat (normalized) is taken -> 409
        mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bookJson("41A")))
                .andExpect(status().isConflict());

        // Cancel -> terminal CANCELLED state
        mvc.perform(delete("/api/v1/bookings/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.cancelledAt").isNotEmpty());

        // Re-cancel: idempotent, same result, no error
        mvc.perform(delete("/api/v1/bookings/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        // Cancelled booking remains queryable in its terminal state
        mvc.perform(get("/api/v1/bookings/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        // Seat is back in the pool: another passenger can book it
        mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bookJson("41A")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CONFIRMED"));
    }

    @Test
    void cancelUnknownBookingReturns404() throws Exception {
        mvc.perform(delete("/api/v1/bookings/" + UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Booking Not Found"));
    }

    @Test
    void getUnknownBookingReturns404() throws Exception {
        mvc.perform(get("/api/v1/bookings/" + UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Booking Not Found"));
    }

    @Test
    void seatNumbersAreNormalizedForConflictDetection() throws Exception {
        mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bookJson("7c")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.seatNumber").value("7C"));

        mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bookJson("  7C ")))
                .andExpect(status().isConflict());
    }

    @Test
    void concurrentBookingsOnSameSeatExactlyOneWins() throws Exception {
        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger created = new AtomicInteger();
        AtomicInteger conflict = new AtomicInteger();
        ConcurrentLinkedQueue<Integer> other = new ConcurrentLinkedQueue<>();

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                    int status = book("55A").getResponse().getStatus();
                    if (status == 201) created.incrementAndGet();
                    else if (status == 409) conflict.incrementAndGet();
                    else other.add(status);
                } catch (Exception e) {
                    other.add(-1);
                }
            });
        }
        ready.await();
        go.countDown();
        pool.shutdown();
        assertThat(pool.awaitTermination(60, TimeUnit.SECONDS)).isTrue();

        assertThat(other).isEmpty();
        assertThat(created.get()).isEqualTo(1);
        assertThat(conflict.get()).isEqualTo(threads - 1);
    }

    @Test
    void concurrentCancelsReleaseSeatExactlyOnce() throws Exception {
        MvcResult created = book("55B");
        assertThat(created.getResponse().getStatus()).isEqualTo(201);
        String id = JsonPath.read(created.getResponse().getContentAsString(), "$.id");

        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        ConcurrentLinkedQueue<Integer> other = new ConcurrentLinkedQueue<>();

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                    MvcResult res = mvc.perform(delete("/api/v1/bookings/" + id)).andReturn();
                    int status = res.getResponse().getStatus();
                    if (status == 200) {
                        ok.incrementAndGet();
                        assertThat(JsonPath.<String>read(res.getResponse().getContentAsString(), "$.status"))
                                .isEqualTo("CANCELLED");
                    } else {
                        other.add(status);
                    }
                } catch (Exception e) {
                    other.add(-1);
                }
            });
        }
        ready.await();
        go.countDown();
        pool.shutdown();
        assertThat(pool.awaitTermination(60, TimeUnit.SECONDS)).isTrue();

        // Every concurrent cancel converges on the same terminal result
        assertThat(other).isEmpty();
        assertThat(ok.get()).isEqualTo(threads);

        // The released seat can be booked again exactly once
        assertThat(book("55B").getResponse().getStatus()).isEqualTo(201);
        assertThat(book("55B").getResponse().getStatus()).isEqualTo(409);
    }
}

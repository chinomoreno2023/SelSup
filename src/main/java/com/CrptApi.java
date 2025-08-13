package com;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static net.logstash.logback.argument.StructuredArguments.keyValue;

@Slf4j
public class CrptApi {
    private static final String DEFAULT_BASE_URL = "https://crpt.ru/api/documents";
    private final HttpClient httpClient;
    private final String baseUrl;
    private final AsyncSlidingWindowRateLimiter rateLimiter;
    private final ObjectMapper objectMapper;

    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        this(timeUnit, requestLimit, DEFAULT_BASE_URL);
    }

    public CrptApi(TimeUnit timeUnit, int requestLimit, String baseUrl) {
        if (requestLimit <= 0) {
            throw new IllegalArgumentException("requestLimit must be positive");
        }
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        this.baseUrl = Objects.requireNonNull(baseUrl, "baseUrl must not be null");
        this.rateLimiter = new AsyncSlidingWindowRateLimiter(timeUnit, requestLimit);
        this.objectMapper = new ObjectMapper();
        this.objectMapper.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    public CompletableFuture<HttpResponse<String>> createDocumentAsync(Document document, String signature) {
        Objects.requireNonNull(document, "document must not be null");
        Objects.requireNonNull(signature, "signature must not be null");

        return rateLimiter.acquireAsync()
                .thenCompose(v -> {
                    try {
                        String jsonBody = objectMapper.writeValueAsString(document);
                        HttpRequest request = HttpRequest.newBuilder()
                                .uri(URI.create(baseUrl))
                                .header("Content-Type", "application/json")
                                .header("Signature", signature)
                                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                                .build();
                        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString());
                    } catch (IOException e) {
                        return CompletableFuture.failedFuture(e);
                    }
                });
    }

    public HttpResponse<String> createDocument(Document document, String signature)
            throws InterruptedException, ExecutionException {
        return createDocumentAsync(document, signature).get();
    }

    private static class AsyncSlidingWindowRateLimiter {
        private final AtomicBoolean grantTaskScheduled = new AtomicBoolean(false);
        private final long windowDurationMillis;
        private final int requestsLimit;
        private final Deque<Long> timestamps = new ArrayDeque<>();
        private final Queue<CompletableFuture<Void>> waiters = new ArrayDeque<>();
        private final ScheduledExecutorService scheduler;
        private final Object lock = new Object();

        private AsyncSlidingWindowRateLimiter(TimeUnit timeUnit, int requestsLimit) {
            this.requestsLimit = requestsLimit;
            this.windowDurationMillis = timeUnit.toMillis(1);
            if (this.windowDurationMillis <= 0) {
                throw new IllegalArgumentException("timeUnit must have positive duration");
            }
            this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "RateLimiterScheduler");
                thread.setDaemon(true);
                return thread;
            });
        }

        CompletableFuture<Void> acquireAsync() {
            CompletableFuture<Void> requestSlotFuture  = new CompletableFuture<>();
            long currentTimestampMillis = System.currentTimeMillis();
            synchronized (lock) {
                discardExpired(currentTimestampMillis);
                if (timestamps.size() < requestsLimit) {
                    timestamps.addLast(currentTimestampMillis);
                    requestSlotFuture.complete(null);
                } else {
                    long oldestRequestTimestamp = timestamps.peekFirst();
                    long waitTimeUntilSlotAvailableMillis =
                            Math.max(1, (oldestRequestTimestamp + windowDurationMillis) - currentTimestampMillis);
                    waiters.add(requestSlotFuture);

                    if (grantTaskScheduled.compareAndSet(false, true)) {
                        scheduler.schedule(this::tryGrant, waitTimeUntilSlotAvailableMillis, TimeUnit.MILLISECONDS);
                    }
                }
            }
            return requestSlotFuture;
        }

        private void tryGrant() {
            synchronized (lock) {
                grantTaskScheduled.set(false);
                long currentTimestampMillis = System.currentTimeMillis();
                discardExpired(currentTimestampMillis);
                while (!waiters.isEmpty() && timestamps.size() < requestsLimit) {
                    CompletableFuture<Void> nextWaitingRequest = waiters.poll();
                    timestamps.addLast(System.currentTimeMillis());
                    nextWaitingRequest.complete(null);
                }
                if (!waiters.isEmpty() && grantTaskScheduled.compareAndSet(false, true)) {
                    long oldestRequestTimestamp = timestamps.peekFirst();
                    long waitTimeUntilSlotAvailableMillis =
                            Math.max(1, (oldestRequestTimestamp + windowDurationMillis) - System.currentTimeMillis());

                    scheduler.schedule(this::tryGrant, waitTimeUntilSlotAvailableMillis, TimeUnit.MILLISECONDS);
                }
            }
        }

        private void discardExpired(long currentTimestampMillis) {
            long windowStartThresholdMillis = currentTimestampMillis - windowDurationMillis;

            while (!timestamps.isEmpty()) {
                Long oldestTimestampInWindow = timestamps.peekFirst();
                if (oldestTimestampInWindow < windowStartThresholdMillis) {
                    timestamps.removeFirst();
                } else {
                    break;
                }
            }
        }
    }

    @Getter
    @Setter
    @Builder
    public static class Document {
        private Description description;
        private String docId;
        private String docStatus;
        private String docType;
        private Boolean importRequest;
        private String ownerInn;
        private String participantInn;
        private String producerInn;
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
        private LocalDate productionDate;
        private String productionType;
        private List<Product> products;
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
        private LocalDate regDate;
        private String regNumber;

        @Getter
        @Setter
        @Builder
        public static class Description {
            private String participantInn;
        }

        @Getter
        @Setter
        @Builder
        public static class Product {
            private String certificateDocument;
            @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
            private LocalDate certificateDocumentDate;
            private String certificateDocumentNumber;
            private String ownerInn;
            private String producerInn;
            @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
            private LocalDate productionDate;
            private String tnvedCode;
            private String uitCode;
            private String uituCode;
        }
    }

    public static void main(String[] args) {
        CrptApi api = new CrptApi(TimeUnit.SECONDS, 3);

        Document document = Document
                .builder()
                .docId("doc-123")
                .docType("INCOMING")
                .docStatus("NEW")
                .ownerInn("1234567890")
                .participantInn("1234567890")
                .producerInn("1234567890")
                .productionDate(LocalDate.now())
                .productionType("OWN_PRODUCTION")
                .build();

        Document.Product product = Document.Product
                .builder()
                .uitCode("UIT-1")
                .tnvedCode("1234567890")
                .ownerInn(document.getOwnerInn())
                .producerInn(document.getProducerInn())
                .build();

        document.setProducts(new ArrayList<>());
        document.getProducts().add(product);

        String signature = "SIGNATURE_VALUE";

        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            int finalI = i;
            CompletableFuture<Void> future = api.createDocumentAsync(document, signature)
                    .thenAccept(response -> {
                        log.info("Request completed",
                                keyValue("request", finalI),
                                keyValue("status", response.statusCode())
                        );
                    })
                    .exceptionally(e -> {
                        log.error("Request failed",
                                keyValue("request", finalI),
                                keyValue("error", e.getMessage()),
                                e
                        );
                        return null;
                    });
            futures.add(future);
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    }
}

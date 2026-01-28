# building robust clients

How to build robust clients in Kafka, covering resilient production and consumption, error handling, monitoring, and best practices.

### 1. Robust Client Principles

- Characteristics of a Robust Client:

   - Resilient to failures: Recovers from temporary errors

   - Observable: Metrics, logs, and traces

   - Scalable: Handles increased load

   - Consistent: Ensures desired delivery semantics

   - Monitorable: Health checks and metrics

### 2. Robust Producer

A. Reliability Settings

```java

Properties props = new Properties();

// Maximum reliability (exactly-once)
props.put("acks", "all");                    // Expect all replicas
props.put("enable.idempotence", true);       // Avoid duplicates
props.put("max.in.flight.requests.per.connection", 5);
props.put("retries", Integer.MAX_VALUE);     // Try again indefinitely
props.put("retry.backoff.ms", 100);          // Backoff exponencial

// Durabilidade
props.put("compression.type", "snappy");     // Performance + rede
props.put("linger.ms", 5);                   // Balance latência/throughput
props.put("batch.size", 32768);              // 32KB batches

// Timeouts robustos
props.put("request.timeout.ms", 30000);      // 30 segundos
props.put("delivery.timeout.ms", 120000);    // 2 minutos total
props.put("max.block.ms", 60000);            // Buffer cheio

```

B. Advanced Error Handling

```java

public class RobustProducer {
    private final KafkaProducer<String, String> producer;
    private final DeadLetterQueue dlq;
    private final MetricsCollector metrics;
    
    public void sendWithRetry(ProducerRecord<String, String> record) {
        int attempt = 0;
        while (attempt < MAX_ATTEMPTS) {
            try {
                Future<RecordMetadata> future = producer.send(record);
                RecordMetadata metadata = future.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
                
                metrics.recordSuccess(record.topic());
                return;
                
            } catch (TimeoutException e) {
                attempt++;
                metrics.recordTimeout(record.topic());
                
                if (attempt == MAX_ATTEMPTS) {
                    sendToDLQ(record, "TIMEOUT_AFTER_RETRIES");
                } else {
                    exponentialBackoff(attempt);
                }
                
            } catch (SerializationException e) {
                // Erro não recuperável
                sendToDLQ(record, "SERIALIZATION_ERROR: " + e.getMessage());
                break;
                
            } catch (AuthenticationException | AuthorizationException e) {
                // Erros de segurança - requer intervenção
                metrics.recordSecurityError();
                throw new FatalProducerException(e);
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ProducerInterruptedException(e);
                
            } catch (ExecutionException e) {
                // Outros erros
                handleExecutionException(e, record, attempt);
            }
        }
    }
    
    private void handleExecutionException(ExecutionException e, 
                                          ProducerRecord record, 
                                          int attempt) {
        Throwable cause = e.getCause();
        
        if (cause instanceof RetriableException) {
            metrics.recordRetriableError();
            if (attempt < MAX_ATTEMPTS) {
                exponentialBackoff(attempt);
            } else {
                sendToDLQ(record, "MAX_RETRIES_EXCEEDED: " + cause.getMessage());
            }
        } else if (cause instanceof InvalidTopicException) {
            sendToDLQ(record, "INVALID_TOPIC: " + record.topic());
        } else {
            // Erro desconhecido
            metrics.recordUnknownError();
            sendToDLQ(record, "UNKNOWN_ERROR: " + cause.getMessage());
        }
    }
}

```


C. Pattern: Producer with Circuit Breaker

```java

public class CircuitBreakerProducer {
    private enum State { CLOSED, OPEN, HALF_OPEN }
    private State state = State.CLOSED;
    private long lastFailureTime = 0;
    private int failureCount = 0;
    
    public void send(ProducerRecord record) {
        if (state == State.OPEN) {
            if (System.currentTimeMillis() - lastFailureTime > RECOVERY_TIMEOUT) {
                state = State.HALF_OPEN;
            } else {
                throw new CircuitBreakerOpenException();
            }
        }
        
        try {
            producer.send(record).get();
            
            if (state == State.HALF_OPEN) {
                state = State.CLOSED;
                failureCount = 0;
            }
            
        } catch (Exception e) {
            failureCount++;
            
            if (failureCount >= FAILURE_THRESHOLD) {
                state = State.OPEN;
                lastFailureTime = System.currentTimeMillis();
            } else if (state == State.HALF_OPEN) {
                state = State.OPEN;
            }
            
            throw new ProducerException(e);
        }
    }
}

```


D. Producer with Rate Limiting

```java

public class RateLimitedProducer {
    private final RateLimiter rateLimiter;
    private final KafkaProducer<String, String> producer;
    
    public RateLimitedProducer(double permitsPerSecond) {
        this.rateLimiter = RateLimiter.create(permitsPerSecond);
        this.producer = new KafkaProducer<>(props);
    }
    
    public CompletableFuture<RecordMetadata> send(ProducerRecord record) {
        // Aguarda permissão (pode bloquear)
        rateLimiter.acquire();
        
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                future.completeExceptionally(exception);
            } else {
                future.complete(metadata);
            }
        });
        
        return future;
    }
    
    // Para batch processing
    public List<CompletableFuture<RecordMetadata>> sendAll(List<ProducerRecord> records) {
        List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>();
        
        for (ProducerRecord record : records) {
            // Distribui permissões ao longo do tempo
            double delay = 1.0 / rateLimiter.getRate();
            CompletableFuture.delayedExecutor((long)(delay * 1000), TimeUnit.MILLISECONDS)
                .execute(() -> futures.add(send(record)));
        }
        
        return futures;
    }
}

```

E. Robust Transactional Producer

```java

public class TransactionalProducer {
    private final KafkaProducer<String, String> producer;
    
    public void executeTransactionally(List<ProducerRecord> records) {
        producer.initTransactions();
        
        try {
            producer.beginTransaction();
            
            // Enviar todos os registros
            List<Future<RecordMetadata>> futures = new ArrayList<>();
            for (ProducerRecord record : records) {
                futures.add(producer.send(record));
            }
            
            // Verificar se todos foram enviados com sucesso
            for (Future<RecordMetadata> future : futures) {
                future.get(); // Lança exceção se falhar
            }
            
            // Commit da transação
            producer.commitTransaction();
            
        } catch (Exception e) {
            logger.error("Transaction failed, aborting", e);
            
            try {
                producer.abortTransaction();
            } catch (Exception abortException) {
                logger.error("Failed to abort transaction", abortException);
            }
            
            // Retry logic ou DLQ
            handleFailedTransaction(records, e);
            
            throw new TransactionException(e);
        }
    }
    
    private void handleFailedTransaction(List<ProducerRecord> records, Exception cause) {
        // 1. Tentar identificar quais mensagens foram realmente enviadas
        // 2. Enviar para DLQ para reprocessamento manual
        // 3. Log detalhado para debugging
        // 4. Alertar operadores
        
        for (ProducerRecord record : records) {
            DeadLetterMessage dlqMsg = new DeadLetterMessage(
                record,
                cause.getMessage(),
                System.currentTimeMillis(),
                "TRANSACTION_FAILED"
            );
            dlqProducer.send(dlqMsg);
        }
        
        metrics.recordTransactionFailure();
    }
}

```

### 3. Consumer Robustos

**A. Reliability Settings**

```java

Properties props = new Properties();

// Confiabilidade no consumo
props.put("enable.auto.commit", false);           // Commit manual
props.put("isolation.level", "read_committed");   // Só mensagens committed
props.put("auto.offset.reset", "earliest");       // Começar do início se não há offset

// Performance e robustez
props.put("fetch.min.bytes", 1024);               // Menos requisições
props.put("fetch.max.wait.ms", 500);              // Balance latência/throughput
props.put("max.poll.records", 500);               // Controlar memória
props.put("max.partition.fetch.bytes", 1048576);  // 1MB por partição

// Heartbeats e timeouts
props.put("session.timeout.ms", 30000);           // 30 segundos
props.put("heartbeat.interval.ms", 3000);         // Heartbeat a cada 3s
props.put("max.poll.interval.ms", 300000);        // 5 minutos para processamento

```

**B. Consumer with Resilient Processing**

```java

public class RobustConsumer {
    private final KafkaConsumer<String, String> consumer;
    private final ExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(true);
    
    public void start() {
        consumer.subscribe(Collections.singletonList("my-topic"));
        
        while (running.get()) {
            try {
                ConsumerRecords<String, String> records = 
                    consumer.poll(Duration.ofMillis(100));
                
                if (!records.isEmpty()) {
                    processRecordsWithRetry(records);
                }
                
            } catch (WakeupException e) {
                // Shutdown normal
                if (!running.get()) break;
                
            } catch (Exception e) {
                logger.error("Unexpected error in poll loop", e);
                metrics.recordPollError();
                
                // Pausa antes de retry
                Thread.sleep(BACKOFF_MS);
            }
        }
    }
    
    private void processRecordsWithRetry(ConsumerRecords<String, String> records) {
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();
        List<FailedRecord> failedRecords = new ArrayList<>();
        
        for (ConsumerRecord<String, String> record : records) {
            boolean processed = false;
            int attempt = 0;
            
            while (!processed && attempt < MAX_RETRIES) {
                try {
                    processSingleRecord(record);
                    processed = true;
                    
                    // Marcar offset para commit
                    offsetsToCommit.put(
                        new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1)
                    );
                    
                } catch (RetriableException e) {
                    attempt++;
                    metrics.recordRetriableError();
                    
                    if (attempt == MAX_RETRIES) {
                        failedRecords.add(new FailedRecord(record, e));
                    } else {
                        exponentialBackoff(attempt);
                    }
                    
                } catch (NonRetriableException e) {
                    // Erro não recuperável
                    failedRecords.add(new FailedRecord(record, e));
                    break;
                }
            }
        }
        
        // Commit dos offsets bem-sucedidos
        if (!offsetsToCommit.isEmpty()) {
            commitOffsets(offsetsToCommit);
        }
        
        // Tratar registros falhos
        if (!failedRecords.isEmpty()) {
            handleFailedRecords(failedRecords);
        }
    }
    
    private void commitOffsets(Map<TopicPartition, OffsetAndMetadata> offsets) {
        int commitAttempts = 0;
        boolean committed = false;
        
        while (!committed && commitAttempts < MAX_COMMIT_ATTEMPTS) {
            try {
                consumer.commitSync(offsets);
                committed = true;
                metrics.recordSuccessfulCommit();
                
            } catch (CommitFailedException e) {
                commitAttempts++;
                metrics.recordCommitFailure();
                
                if (commitAttempts == MAX_COMMIT_ATTEMPTS) {
                    logger.error("Failed to commit offsets after retries", e);
                    // Aqui poderia salvar offsets em storage alternativo
                    saveOffsetsToExternalStorage(offsets);
                } else {
                    Thread.sleep(COMMIT_BACKOFF_MS);
                }
            }
        }
    }
}

```


**C. Consumer with Parallel Processing**

```java

public class ParallelConsumer {
    private final KafkaConsumer<String, String> consumer;
    private final ExecutorService workerPool;
    private final Map<TopicPartition, Worker> assignedWorkers = new ConcurrentHashMap<>();
    
    public void start() {
        consumer.subscribe(Arrays.asList("topic1", "topic2"), 
            new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    partitions.forEach(partition -> {
                        Worker worker = assignedWorkers.remove(partition);
                        if (worker != null) {
                            worker.shutdown();
                        }
                    });
                }
                
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    partitions.forEach(partition -> {
                        Worker worker = new Worker(partition);
                        assignedWorkers.put(partition, worker);
                        workerPool.submit(worker);
                    });
                }
            });
        
        // Thread principal apenas faz polling
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
            
            // Distribui registros para workers baseado na partição
            for (ConsumerRecord<String, String> record : records) {
                TopicPartition partition = 
                    new TopicPartition(record.topic(), record.partition());
                
                Worker worker = assignedWorkers.get(partition);
                if (worker != null) {
                    worker.submitRecord(record);
                }
            }
        }
    }
    
    private class Worker implements Runnable {
        private final BlockingQueue<ConsumerRecord<String, String>> queue = 
            new LinkedBlockingQueue<>(1000);
        private final TopicPartition partition;
        private volatile boolean running = true;
        private long lastCommittedOffset = -1;
        
        public Worker(TopicPartition partition) {
            this.partition = partition;
        }
        
        @Override
        public void run() {
            List<ConsumerRecord<String, String>> batch = new ArrayList<>(BATCH_SIZE);
            
            while (running) {
                try {
                    // Coleta batch de registros
                    ConsumerRecord<String, String> record = 
                        queue.poll(100, TimeUnit.MILLISECONDS);
                    
                    if (record != null) {
                        batch.add(record);
                        
                        // Processa quando batch está cheio ou timeout
                        if (batch.size() >= BATCH_SIZE || 
                            (System.currentTimeMillis() - lastProcessTime > BATCH_TIMEOUT_MS)) {
                            
                            processBatch(batch);
                            commitOffset(record.offset());
                            batch.clear();
                        }
                    }
                    
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    logger.error("Worker error for partition " + partition, e);
                    handleWorkerError(e, batch);
                }
            }
        }
        
        public void submitRecord(ConsumerRecord<String, String> record) {
            try {
                if (!queue.offer(record, 100, TimeUnit.MILLISECONDS)) {
                    logger.warn("Worker queue full for partition " + partition);
                    // Backpressure strategy
                    Thread.sleep(50);
                    submitRecord(record); // Retry
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}

```









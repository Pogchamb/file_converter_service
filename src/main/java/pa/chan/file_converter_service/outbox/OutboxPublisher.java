package pa.chan.file_converter_service.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import pa.chan.file_converter_service.config.OutboxProperties;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxProperties outboxProperties;

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay-ms:1000}")
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEventEntity> batch = outboxEventRepository.findNewBatchForUpdate(outboxProperties.batchSize());

        if (batch.isEmpty()) {
            return;
        }

        for (OutboxEventEntity outboxEvent : batch) {
            try {
                kafkaTemplate.send(outboxEvent.getTopic(), outboxEvent.getMessageKey(), outboxEvent.getPayload())
                        .get(outboxProperties.sendTimeoutMs(), TimeUnit.MILLISECONDS);

                outboxEvent.markSent(Instant.now());
                log.info("Событие из Outbox отправлено в Kafka: id={}, topic={}, key={}",
                        outboxEvent.getId(), outboxEvent.getTopic(), outboxEvent.getMessageKey());

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Поток OutboxPublisher прерван при отправке id={}", outboxEvent.getId());
                break;
            } catch (Exception e) {
                if (outboxEvent.getRetryCount() + 1 >= outboxProperties.maxRetries()) {
                    outboxEvent.markFailed();
                    log.error("Исчерпан лимит попыток отправки Outbox id={}, переведено в FAILED",
                            outboxEvent.getId(), e);
                } else {
                    outboxEvent.incrementRetry();
                    log.warn("Не удалось отправить Outbox id={} в Kafka (попытка {}/{}): {}",
                            outboxEvent.getId(), outboxEvent.getRetryCount(), outboxProperties.maxRetries(), e.getMessage());
                }
                break;
            }
        }
    }

}

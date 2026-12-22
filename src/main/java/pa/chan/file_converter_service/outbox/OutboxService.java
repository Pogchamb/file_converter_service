package pa.chan.file_converter_service.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import pa.chan.file_converter_service.config.KafkaTopicProperties;
import pa.chan.file_converter_service.config.OutboxProperties;
import pa.chan.file_converter_service.messaging.ConversionResultEvent;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxService {

    private final OutboxEventRepository outboxEventRepository;
    private final OutboxProperties outboxProperties;
    private final KafkaTopicProperties kafkaTopicProperties;
    private final JsonMapper jsonMapper;

    @Transactional
    public OutboxEventEntity createResultEvent(ConversionResultEvent resultEvent, Instant now) {
        OutboxEventEntity eventEntity = OutboxEventEntity.builder()
                .id(UUID.randomUUID())
                .topic(kafkaTopicProperties.conversionResults())
                .messageKey(resultEvent.eventId().toString())
                .payload(jsonMapper.writeValueAsString(resultEvent))
                .status(OutboxStatus.NEW)
                .retryCount(0)
                .createdAt(now)
                .build();

        return outboxEventRepository.save(eventEntity);
    }

    @Transactional(readOnly = true)
    public List<OutboxEventEntity> findPendingBatch() {
        return outboxEventRepository.findNewBatch(outboxProperties.batchSize());
    }

    @Transactional
    public void markSent(UUID outboxId) {
        OutboxEventEntity eventEntity = outboxEventRepository.findEventByIdOrThrow(outboxId);
        eventEntity.setStatus(OutboxStatus.SENT);
        eventEntity.setSentAt(Instant.now());
    }

    @Transactional
    public void recordFailure(UUID outboxId, Exception cause) {
        OutboxEventEntity eventEntity = outboxEventRepository.findEventByIdOrThrow(outboxId);

        int nextAttempt = eventEntity.getRetryCount() + 1;
        eventEntity.setRetryCount(nextAttempt);
        if (nextAttempt >= outboxProperties.maxRetries()) {
            eventEntity.setStatus(OutboxStatus.FAILED);
            log.error("Исчерпан лимит попыток ({}) отправки Outbox id={}, переведено в FAILED",
                    outboxProperties.maxRetries(), outboxId, cause);
        } else {
            log.warn("Не удалось отправить Outbox id={} в Kafka (попытка {}/{}): {}",
                    outboxId, nextAttempt, outboxProperties.maxRetries(), cause.getMessage());
        }
    }
}

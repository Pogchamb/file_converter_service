package pa.chan.file_converter_service.worker;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import pa.chan.file_converter_service.config.KafkaTopicProperties;
import pa.chan.file_converter_service.config.WorkerProperties;
import pa.chan.file_converter_service.inbox.InboxEventEntity;
import pa.chan.file_converter_service.inbox.InboxEventRepository;
import pa.chan.file_converter_service.messaging.ConversionResultEvent;
import pa.chan.file_converter_service.outbox.OutboxEventEntity;
import pa.chan.file_converter_service.outbox.OutboxEventRepository;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class InboxTransactionHelper {

    private static final int MAX_ERROR_LENGTH = 1000;

    private final InboxEventRepository inboxEventRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTopicProperties kafkaTopicProperties;
    private final WorkerProperties workerProperties;
    private final JsonMapper jsonMapper;

    @Transactional
    public List<InboxEventEntity> claimBatch() {
        List<InboxEventEntity> batch = inboxEventRepository.findNewBunchForUpdate(workerProperties.butchSize());

        Instant now = Instant.now();

        for (InboxEventEntity event : batch) {
            event.markProcessing(now);
        }

        return batch;
    }

    @Transactional
    public void completeSuccess(UUID eventId, String resultBucket, String resultPath) {
        Instant now = Instant.now();
        InboxEventEntity inboxEvent = inboxEventRepository.findEventByIdOrThrow(eventId);

        inboxEvent.markProcessing(now);

        ConversionResultEvent resultEvent = ConversionResultEvent.success(eventId, resultBucket, resultPath, now);
        saveOutboxEvent(eventId, resultEvent, now);
    }

    @Transactional
    public void completeBusinessFailure(UUID eventId, String errorMessage) {
        Instant now = Instant.now();
        String truncatedError = truncate(errorMessage);

        InboxEventEntity inboxEvent = inboxEventRepository.findEventByIdOrThrow(eventId);

        inboxEvent.markFailed(truncatedError, now);

        ConversionResultEvent resultEvent = ConversionResultEvent.failed(eventId, truncatedError, now);
        saveOutboxEvent(eventId, resultEvent, now);
    }

    @Transactional
    public void handleInfrastructureFailure(UUID eventId, String errorMessage) {
        Instant now = Instant.now();
        String truncatedError = truncate(errorMessage);

        InboxEventEntity inboxEvent = inboxEventRepository.findEventByIdOrThrow(eventId);

        int nextAttempt = inboxEvent.getRetryCount() + 1;
        if (nextAttempt >= workerProperties.maxRetries()) {
            inboxEvent.markFailedAfterRetries(truncatedError, now);
            ConversionResultEvent resultEvent = ConversionResultEvent.failed(eventId, truncatedError, now);
            saveOutboxEvent(eventId, resultEvent, now);
            log.error("Исчерпан лимит попыток ({}) для eventId={}, задача переведена в FAILED",
                    workerProperties.maxRetries(), eventId);
        } else {
            inboxEvent.scheduleRetry(truncatedError, now);
            log.warn("Инфраструктурный сбой для eventId={} (попытка {}/{}), возвращаем в NEW",
                    eventId, nextAttempt, workerProperties.maxRetries());
        }
    }

    @Transactional
    public int releaseStackEvents() {
        Instant now = Instant.now();
        Instant threshold = now.minus(workerProperties.processingTimeout());
        return inboxEventRepository.releaseStuckEvents(threshold, now);
    }

    private void saveOutboxEvent(UUID eventId, ConversionResultEvent resultEvent, Instant now) {
        String payload = jsonMapper.writeValueAsString(resultEvent);
        OutboxEventEntity outboxEvent = OutboxEventEntity.createNew(
                kafkaTopicProperties.conversionResults(),
                eventId.toString(),
                payload,
                now
        );
        outboxEventRepository.save(outboxEvent);
    }

    private String truncate(String message) {
        if (message == null || message.isBlank()) {
            return "Неизвестная ошибка обработки";
        }
        return message.length() <= MAX_ERROR_LENGTH ? message : message.substring(0, MAX_ERROR_LENGTH);
    }

}

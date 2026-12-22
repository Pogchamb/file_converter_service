package pa.chan.file_converter_service.inbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import pa.chan.file_converter_service.config.WorkerProperties;
import pa.chan.file_converter_service.messaging.ConversionRequestEvent;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class InboxService {

    private static final int MAX_ERROR_LENGTH = 1000;

    private final WorkerProperties workerProperties;
    private final InboxEventRepository inboxEventRepository;
    private final JsonMapper jsonMapper;


    @Transactional
    public void saveIfAbsent(ConversionRequestEvent event) {
        validateEvent(event);

        String payload = jsonMapper.writeValueAsString(event);
        Instant now = Instant.now();

        int inserted = inboxEventRepository.insertIfAbsent(
                event.eventId(),
                payload,
                InboxStatus.NEW.name(),
                now
        );

        if (inserted == 0) {
            log.info("Дубликат события пропущен на уровне Inbox: eventId={}", event.eventId());
            return;
        }

        log.info("Новое событие сохранено в Inbox: eventId={}, bucket={}, filePath={}",
                event.eventId(), event.bucket(), event.filePath());
    }

    @Transactional
    public List<InboxEventEntity> claimBatch() {
        List<InboxEventEntity> batch = inboxEventRepository.findNewBatch(workerProperties.batchSize());

        Instant now = Instant.now();

        for (InboxEventEntity event : batch) {
            event.setStatus(InboxStatus.PROCESSING);
            event.setUpdatedAt(now);
        }
        return batch;
    }

    @Transactional
    public boolean markProcessed(UUID eventId, Instant now) {
        InboxEventEntity inboxEvent = inboxEventRepository.findEventByIdOrThrow(eventId);
        if (inboxEvent.getStatus() != InboxStatus.PROCESSING) {
            log.warn("Событие eventId={} уже в статусе {}, пропускаем",
                    eventId, inboxEvent.getStatus());
            return false;
        }

        inboxEvent.setStatus(InboxStatus.PROCESSED);
        inboxEvent.setErrorMessage(null);
        inboxEvent.setUpdatedAt(now);
        return true;
    }

    @Transactional
    public Optional<String> markFailed(UUID eventId, String errorMessage, Instant now) {
        InboxEventEntity inboxEvent = inboxEventRepository.findEventByIdOrThrow(eventId);
        if (inboxEvent.getStatus() != InboxStatus.PROCESSING) {
            return Optional.empty();
        }
        String truncateError = truncate(errorMessage);
        inboxEvent.setErrorMessage(truncateError);
        inboxEvent.setStatus(InboxStatus.FAILED);
        inboxEvent.setUpdatedAt(now);
        return Optional.of(truncateError);
    }

    @Transactional
    public Optional<String> handleRetryableFailure(UUID eventId, String errorMessage, Instant now) {
        InboxEventEntity inboxEvent = inboxEventRepository.findEventByIdOrThrow(eventId);
        if (inboxEvent.getStatus() != InboxStatus.PROCESSING) {
            log.warn("Событие eventId={} уже находится в статусе {}, пропускаем обработку сбоя",
                    eventId, inboxEvent.getStatus());
            return Optional.empty();
        }

        String truncatedError = truncate(errorMessage);
        int nextAttempt = inboxEvent.getRetryCount() + 1;

        inboxEvent.setRetryCount(nextAttempt);
        inboxEvent.setErrorMessage(truncatedError);
        inboxEvent.setUpdatedAt(now);

        if (nextAttempt >= workerProperties.maxRetries()) {
            inboxEvent.setStatus(InboxStatus.FAILED);
            log.error("Исчерпан лимит попыток ({}) для eventId={}, задача переведена в FAILED",
                    workerProperties.maxRetries(), eventId);
            return Optional.of(truncatedError);
        }

        inboxEvent.setStatus(InboxStatus.NEW);
        log.warn("Инфраструктурный сбой для eventId={} (попытка {}/{}), возвращаем в NEW",
                eventId, nextAttempt, workerProperties.maxRetries());
        return Optional.empty();
    }

    @Transactional
    public List<InboxEventEntity> releaseStuckEvents(Instant now) {
        Instant threshold = now.minus(workerProperties.processingTimeout());
        List<InboxEventEntity> stuckEvents = inboxEventRepository.findStuckProcessing(threshold);
        List<InboxEventEntity> permanentFailed = new ArrayList<>();

        for (InboxEventEntity event : stuckEvents) {
            int nextAttempt = event.getRetryCount() + 1;
            event.setRetryCount(nextAttempt);
            event.setUpdatedAt(now);

            if (event.getRetryCount() >= workerProperties.maxRetries()) {
                event.setStatus(InboxStatus.FAILED);
                event.setErrorMessage("Превышен таймаут обработки после " + nextAttempt + " попыток");
                permanentFailed.add(event);
            } else {
                event.setStatus(InboxStatus.NEW);

            }
        }

        return permanentFailed;
    }

    private void validateEvent(ConversionRequestEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("Входящее событие не может быть null");
        }

        if (event.eventId() == null) {
            throw new IllegalArgumentException("Поле eventId обязательно");
        }

        if (event.bucket() == null || event.bucket().isBlank()) {
            throw new IllegalArgumentException("Поле bucket обязательно для eventId=" + event.eventId());
        }

        if (event.filePath() == null || event.filePath().isBlank()) {
            throw new IllegalArgumentException("Поле filePath обязательно для eventId=" + event.eventId());
        }
    }

    private String truncate(String message) {
        if (message == null || message.isBlank()) {
            return "Неизвестная ошибка обработки";
        }
        return message.length() <= MAX_ERROR_LENGTH ? message : message.substring(0, MAX_ERROR_LENGTH);
    }

}

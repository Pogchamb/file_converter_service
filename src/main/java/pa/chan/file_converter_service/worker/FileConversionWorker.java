package pa.chan.file_converter_service.worker;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import pa.chan.file_converter_service.converter.ConversionDispatcher;
import pa.chan.file_converter_service.exception.NonRetryableConversionException;
import pa.chan.file_converter_service.exception.RetryableInfrastructureException;
import pa.chan.file_converter_service.inbox.InboxEventEntity;
import pa.chan.file_converter_service.inbox.InboxService;
import pa.chan.file_converter_service.messaging.ConversionRequestEvent;
import pa.chan.file_converter_service.messaging.ConversionResultEvent;
import pa.chan.file_converter_service.outbox.OutboxService;
import pa.chan.file_converter_service.storage.FileStorageService;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class FileConversionWorker {

    private final InboxService inboxService;
    private final FileStorageService fileStorageService;
    private final ConversionDispatcher conversionDispatcher;
    private final JsonMapper jsonMapper;
    private final TransactionTemplate transactionTemplate;
    private final OutboxService outboxService;

    @Scheduled(fixedDelayString = "${app.worker.poll-delay-ms:1000}")
    @SchedulerLock(name = "fileConversionWorker", lockAtMostFor = "PT10M")
    public void processPendingEvents() {
        List<InboxEventEntity> batch = inboxService.claimBatch();

        for (InboxEventEntity inboxEvent : batch) {
            processSingleEvent(inboxEvent);
        }
    }

    @Scheduled(fixedDelayString = "${app.worker.stuck-check-delay-ms:60000}")
    @SchedulerLock(name = "inboxRecoverStuck", lockAtMostFor = "PT2M")
    public void recoverStuckEvents() {
        transactionTemplate.executeWithoutResult(_ -> {
                    Instant now = Instant.now();
                    List<InboxEventEntity> failedEvents = inboxService.releaseStuckEvents(now);
                    for (InboxEventEntity failed : failedEvents) {
                        outboxService.createResultEvent(
                                ConversionResultEvent.failed(failed.getEventId(), failed.getErrorMessage(), now),
                                now
                        );
                    }
                }
        );
    }

    private void processSingleEvent(InboxEventEntity inboxEvent) {
        UUID eventId = inboxEvent.getEventId();

        try {
            ConversionRequestEvent requestEvent = jsonMapper.readValue(
                    inboxEvent.getPayload(), ConversionRequestEvent.class
            );

            byte[] sourceBytes = fileStorageService.download(requestEvent.bucket(), requestEvent.filePath());
            byte[] pdfBytes = conversionDispatcher.convert(sourceBytes, requestEvent.filePath());
            String resultPath = fileStorageService.buildResultPath(eventId, requestEvent.filePath());
            fileStorageService.uploadPdf(requestEvent.bucket(), resultPath, pdfBytes);

            completeSuccess(eventId, requestEvent.bucket(), resultPath);
            log.info("Успешно сконвертирован файл для eventId={}: {}/{}",
                    eventId, requestEvent.bucket(), resultPath);
        } catch (NonRetryableConversionException | JacksonException | IllegalArgumentException e) {
            log.warn("Бизнес-ошибка обработки eventId={}: {}", eventId, e.getMessage());
            completeBusinessFailure(eventId, e.getMessage());
        } catch (RetryableInfrastructureException e) {
            log.warn("Инфраструктурная ошибка при обработке eventId={}: {}", eventId, e.getMessage());
            handleInfrastructureFailure(eventId, e.getMessage());
        } catch (Exception e) {
            log.error("Непредвиденная ошибка при обработке eventId={}", eventId, e);
            handleInfrastructureFailure(eventId, "Внутренняя ошибка: " + e.getMessage());
        }
    }

    private void completeSuccess(UUID eventId, String resultBucket, String resultPath) {
        transactionTemplate.executeWithoutResult(_ -> {
            Instant now = Instant.now();
            if (inboxService.markProcessed(eventId, now)) {
                outboxService.createResultEvent(
                        ConversionResultEvent.success(eventId, resultBucket, resultPath, now),
                        now
                );
            }
        });
    }

    private void completeBusinessFailure(UUID eventId, String errorMessage) {
        transactionTemplate.executeWithoutResult(_ -> {
            Instant now = Instant.now();
            inboxService.markFailed(eventId, errorMessage, now)
                    .ifPresent(error -> outboxService.createResultEvent(
                            ConversionResultEvent.failed(eventId, error, now),
                            now
                    ));
        });
    }

    private void handleInfrastructureFailure(UUID eventId, String errorMessage) {
        transactionTemplate.executeWithoutResult(_ -> {
            Instant now = Instant.now();
            inboxService.handleRetryableFailure(eventId, errorMessage, now)
                    .ifPresent(error -> outboxService.createResultEvent(
                            ConversionResultEvent.failed(eventId, error, now),
                            now
                    ));
        });
    }

}

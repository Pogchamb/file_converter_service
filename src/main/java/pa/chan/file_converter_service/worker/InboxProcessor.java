package pa.chan.file_converter_service.worker;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.converter.ConversionDispatcher;
import pa.chan.file_converter_service.exception.NonRetryableConversionException;
import pa.chan.file_converter_service.exception.RetryableInfrastructureException;
import pa.chan.file_converter_service.inbox.InboxEventEntity;
import pa.chan.file_converter_service.messaging.ConversionRequestEvent;
import pa.chan.file_converter_service.storage.FileStorageService;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class InboxProcessor {

    private final InboxTransactionHelper transactionHelper;
    private final FileStorageService fileStorageService;
    private final ConversionDispatcher conversionDispatcher;
    private final JsonMapper jsonMapper;

    @Scheduled(fixedDelayString = "${app.worker.poll-delay-ms:1000}")
    public void processPendingEvents() {
        List<InboxEventEntity> batch = transactionHelper.claimBatch();
        if (batch.isEmpty()) {
            return;
        }

        for (InboxEventEntity inboxEvent : batch) {
            processSingleEvent(inboxEvent);
        }
    }

    @Scheduled(fixedDelayString = "${app.worker.stuck-check-delay-ms:60000}")
    public void recoverStuckEvents() {
        int released = transactionHelper.releaseStackEvents();
        if (released > 0) {
            log.warn("Возвращено зависших задач из PROCESSING в NEW: {}", released);
        }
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

            transactionHelper.completeSuccess(eventId, requestEvent.bucket(), resultPath);
            log.info("Успешно сконвертирован файл для eventId={}: {}/{}",
                    eventId, requestEvent.bucket(), resultPath);
        } catch (NonRetryableConversionException | JacksonException | IllegalArgumentException e) {
            log.warn("Бизнес-ошибка обработки eventId={}: {}", eventId, e.getMessage());
            transactionHelper.completeBusinessFailure(eventId, e.getMessage());
        } catch (RetryableInfrastructureException e) {
            log.warn("Инфраструктурная ошибка при обработке eventId={}: {}", eventId, e.getMessage());
            transactionHelper.handleInfrastructureFailure(eventId, e.getMessage());
        } catch (Exception e) {
            log.error("Непредвиденная ошибка при обработке eventId={}", eventId, e);
            transactionHelper.handleInfrastructureFailure(eventId, "Внутренняя ошибка: " + e.getMessage());
        }
    }

}

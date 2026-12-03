package pa.chan.file_converter_service.inbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import pa.chan.file_converter_service.messaging.ConversionRequestEvent;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

@Slf4j
@Service
@RequiredArgsConstructor
public class InboxService {

    private final InboxEventRepository inboxEventRepository;
    private final JsonMapper jsonMapper;


    @Transactional
    public boolean saveIfAbsent(ConversionRequestEvent event) {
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
            return false;
        }

        log.info("Новое событие сохранено в Inbox: eventId={}, bucket={}, filePath={}",
                event.eventId(), event.bucket(), event.filePath());
        return true;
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

}

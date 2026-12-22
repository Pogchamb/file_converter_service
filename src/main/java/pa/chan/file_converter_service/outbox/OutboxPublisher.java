package pa.chan.file_converter_service.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.config.OutboxProperties;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxService outboxService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxProperties outboxProperties;

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay-ms:1000}")
    @SchedulerLock(name = "outboxPublisher", lockAtMostFor = "PT2M")
    public void publishPendingEvents() {
        List<OutboxEventEntity> batch = outboxService.findPendingBatch();

        if (batch.isEmpty()) {
            return;
        }

        for (OutboxEventEntity outboxEvent : batch) {
            try {
                kafkaTemplate.send(outboxEvent.getTopic(), outboxEvent.getMessageKey(), outboxEvent.getPayload())
                        .get(outboxProperties.sendTimeoutMs(), TimeUnit.MILLISECONDS);

                outboxService.markSent(outboxEvent.getId());
                log.info("Событие из Outbox отправлено в Kafka: id={}, topic={}, key={}",
                        outboxEvent.getId(), outboxEvent.getTopic(), outboxEvent.getMessageKey());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Поток OutboxPublisher прерван при отправке id={}", outboxEvent.getId());
                break;
            } catch (Exception e) {
                outboxService.recordFailure(outboxEvent.getId(), e);
            }
        }
    }

}

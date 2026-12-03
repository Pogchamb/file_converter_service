package pa.chan.file_converter_service.messaging;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.inbox.InboxService;

@Slf4j
@Component
@RequiredArgsConstructor
public class ConversionRequestListener {

    private final InboxService inboxService;

    @KafkaListener(
            topics = "${app.kafka.topics.conversion-requests}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void onMessage(ConversionRequestEvent event, Acknowledgment acknowledgement) {
        inboxService.saveIfAbsent(event);

        acknowledgement.acknowledge();
    }

}

package pa.chan.file_converter_service.config;

import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "app.outbox")
public record OutboxProperties(
        @Positive int batchSize,
        @Positive long sendTimeoutMs,
        @Positive int maxRetries
) {
}

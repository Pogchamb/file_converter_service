package pa.chan.file_converter_service.config;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "app.worker")
public record WorkerProperties(
        @Positive int batchSize,
        @Positive int maxRetries,
        @NotNull Duration processingTimeout
) {
}

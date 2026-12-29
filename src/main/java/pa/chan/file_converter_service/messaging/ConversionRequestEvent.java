package pa.chan.file_converter_service.messaging;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

public record ConversionRequestEvent(
        @NotNull UUID eventId,
        @NotBlank String bucket,
        @NotBlank String filePath
) {
}

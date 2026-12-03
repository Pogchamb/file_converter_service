package pa.chan.file_converter_service.messaging;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ConversionResultEvent(
        UUID eventId,
        ConversionStatus status,
        String resultBucket,
        String resultPath,
        String errorMessage,
        Instant processedAt
) {

    public static ConversionResultEvent success(UUID eventId, String resultBucket, String resultPath, Instant processedAt) {
        return new ConversionResultEvent(eventId, ConversionStatus.SUCCESS, resultBucket, resultPath, null, processedAt);
    }

    public static ConversionResultEvent failed(UUID eventId, String errorMessage, Instant processedAt) {
        return new ConversionResultEvent(eventId, ConversionStatus.FAILED, null, null, errorMessage, processedAt);
    }

}

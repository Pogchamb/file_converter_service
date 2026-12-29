package pa.chan.file_converter_service.exception;

public class NonRetryableConversionException extends RuntimeException {

    public NonRetryableConversionException(String message) {
        super(message);
    }

    public NonRetryableConversionException(String message, Throwable cause) {
        super(message, cause);
    }

}

package pa.chan.file_converter_service.exception;

public class InvalidFileContentException extends NonRetryableConversionException {

    public InvalidFileContentException(String message) {
        super(message);
    }

    public InvalidFileContentException(String message, Throwable cause) {
        super(message, cause);
    }

}

package pa.chan.file_converter_service.exception;

public class UnsupportedFileFormatException extends NonRetryableConversionException {
    public UnsupportedFileFormatException(String message) {
        super(message);
    }
}

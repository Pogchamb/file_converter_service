package pa.chan.file_converter_service.exception;

public class FileNotFoundInStorageException extends NonRetryableConversionException {
    public FileNotFoundInStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}

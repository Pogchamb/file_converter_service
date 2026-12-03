package pa.chan.file_converter_service.exception;

public class RetryableInfrastructureException extends RuntimeException {

    public RetryableInfrastructureException(String message, Throwable cause) {
        super(message, cause);
    }

}

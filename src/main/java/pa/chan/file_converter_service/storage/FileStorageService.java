package pa.chan.file_converter_service.storage;

import io.minio.GetObjectArgs;
import io.minio.GetObjectResponse;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import io.minio.errors.ErrorResponseException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import pa.chan.file_converter_service.exception.FileNotFoundInStorageException;
import pa.chan.file_converter_service.exception.RetryableInfrastructureException;

import java.io.ByteArrayInputStream;
import java.util.Set;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class FileStorageService {

    private static final String PDF_CONTENT_TYPE = "application/pdf";
    private static final Set<String> NON_RETRYABLE_ERROR_CODES = Set.of(
            "NoSuchKey",
            "NoSuchBucket",
            "InvalidObjectName",
            "InvalidBucketName"
    );

    private final MinioClient minioClient;

    public byte[] download(String bucket, String objectPath) {
        try (GetObjectResponse response = minioClient.getObject(
                GetObjectArgs.builder()
                        .bucket(bucket)
                        .object(objectPath)
                        .build()
        )
        ) {
            return response.readAllBytes();
        } catch (ErrorResponseException e) {
            String code = e.errorResponse() != null ? e.errorResponse().code() : "UNKNOWN";
            if (NON_RETRYABLE_ERROR_CODES.contains(code)) {
                throw new FileNotFoundInStorageException(
                        "Файл не найден в MinIO (code=%s): bucket=%s, path=%s".formatted(code, bucket, objectPath), e);
            }
            throw new RetryableInfrastructureException(
                    "Ошибка MinIO при скачивании (code=%s): bucket=%s, path=%s".formatted(code, bucket, objectPath), e);
        } catch (Exception e) {
            throw new RetryableInfrastructureException(
                    "Инфраструктурная ошибка при скачивании из MinIO: bucket=%s, path=%s".formatted(bucket, objectPath), e);
        }
    }

    public void uploadPdf(String bucket, String objectPath, byte[] pdfContent) {
        try (
                ByteArrayInputStream inputStream = new ByteArrayInputStream(pdfContent)
        ) {
            minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket(bucket)
                            .object(objectPath)
                            .stream(inputStream, (long) pdfContent.length, (long) -1)
                            .contentType(PDF_CONTENT_TYPE)
                            .build()
            );

        } catch (ErrorResponseException e) {
            String code = e.errorResponse() != null ? e.errorResponse().code() : "UNKNOWN";
            if (NON_RETRYABLE_ERROR_CODES.contains(code)) {
                throw new FileNotFoundInStorageException(
                        "Целевой бакет или путь недопустим в MinIO (code=%s): bucket=%s, path=%s"
                                .formatted(code, bucket, objectPath), e);
            }
            throw new RetryableInfrastructureException(
                    "Ошибка MinIO при загрузке PDF (code=%s): bucket=%s, path=%s".formatted(code, bucket, objectPath), e);
        } catch (Exception e) {
            throw new RetryableInfrastructureException(
                    "Инфраструктурная ошибка при загрузке PDF в MinIO: bucket=%s, path=%s".formatted(bucket, objectPath), e);
        }
    }


    public String buildResultPath(UUID eventId, String originalFilePath) {
        int slashIndex = Math.max(originalFilePath.lastIndexOf('/'), originalFilePath.lastIndexOf('\\'));
        String fileName = slashIndex >= 0 ? originalFilePath.substring(slashIndex + 1) : originalFilePath;
        int dotIndex = fileName.lastIndexOf('.');
        String baseName = dotIndex > 0 ? fileName.substring(0, dotIndex) : fileName;
        return "converted/" + eventId + "/" + baseName + ".pdf";
    }


}

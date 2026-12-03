package pa.chan.file_converter_service.converter;

import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.exception.UnsupportedFileFormatException;

import java.util.Locale;

@Component
public class FileTypeDetector {

    public FileType detect(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            throw new UnsupportedFileFormatException("Имя файла пустое");
        }

        int dotIndex = fileName.lastIndexOf('.');
        if (dotIndex < 0 || dotIndex == fileName.length() - 1) {
            throw new UnsupportedFileFormatException("Не удалось определить расширение");
        }

        String extension = fileName.substring(dotIndex + 1).toLowerCase(Locale.ROOT);
        return switch (extension) {
            case "txt" -> FileType.TXT;
            case "png" -> FileType.PNG;
            case "jpg", "jpeg" -> FileType.JPG;
            case "zip" -> FileType.ZIP;
            default -> throw new UnsupportedFileFormatException("Неподдерживаемый формат файла: " + extension);
        };
    }
}

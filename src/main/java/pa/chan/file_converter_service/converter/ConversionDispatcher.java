package pa.chan.file_converter_service.converter;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.exception.UnsupportedFileFormatException;

import java.util.List;

@Component
@RequiredArgsConstructor
public class ConversionDispatcher {

    private final FileTypeDetector fileTypeDetector;
    private final List<FileConverter> converters;

    public byte[] convert(byte[] content, String fileName) {
        FileType fileType = fileTypeDetector.detect(fileName);
        return converters.stream()
                .filter(fileConverter -> fileConverter.supports(fileType))
                .findFirst()
                .orElseThrow(() -> new UnsupportedFileFormatException("Нет конвертера для формата: " + fileType))
                .convert(content, fileName);
    }

}

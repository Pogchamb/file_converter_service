package pa.chan.file_converter_service.converter;

import lombok.RequiredArgsConstructor;
import org.apache.pdfbox.io.RandomAccessReadBuffer;
import org.apache.pdfbox.multipdf.PDFMergerUtility;
import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.exception.InvalidFileContentException;
import pa.chan.file_converter_service.exception.UnsupportedFileFormatException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

@Component
@RequiredArgsConstructor
public class ZipFileConverter implements FileConverter {

    private static final int MAX_ENTRIES = 100;
    private static final long MAX_TOTAL_UNCOMPRESSED_BYTES = 50L * 1024 * 1024; // 50 MB
    private static final int BUFFER_SIZE = 8192;

    private final FileTypeDetector fileTypeDetector;
    private final List<BaseFileConverter> baseConverters;

    @Override
    public boolean supports(FileType fileType) {
        return fileType == FileType.ZIP;
    }

    @Override
    public byte[] convert(byte[] content, String fileName) {
        List<byte[]> convertedPdfs = new ArrayList<>();
        int processedEntries = 0;
        long totalByteRead = 0;

        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(content))) {

            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                if (shouldIgnore(entry)) {
                    zis.closeEntry();
                    continue;
                }

                processedEntries++;
                if (processedEntries > MAX_ENTRIES) {
                    throw new InvalidFileContentException("Превышен лимит файлов в ZIP-архиве: " + MAX_ENTRIES);
                }

                byte[] entryBytes = readEntryWithLimit(zis, totalByteRead);
                totalByteRead += entryBytes.length;

                String entryName = extractSimpleName(entry.getName());
                FileType entryType = fileTypeDetector.detect(entryName);

                BaseFileConverter converter = baseConverters.stream()
                        .filter(c -> c.supports(entryType))
                        .findFirst()
                        .orElseThrow(() -> new UnsupportedFileFormatException("Формат " + entryType + " не поддерживается внутри Zip: " + entryName));

                convertedPdfs.add(converter.convert(entryBytes, entryName));
                zis.closeEntry();
            }
        } catch (IOException e) {
            throw new InvalidFileContentException("Не удалось прочитать Zip-архив: " + fileName, e);
        }

        if (convertedPdfs.isEmpty()) {
            throw new InvalidFileContentException("Zip-архив не содержит файлов для конвертации: " + fileName);
        }

        return mergePdfs(convertedPdfs, fileName);

    }

    private boolean shouldIgnore(ZipEntry entry) {
        if (entry.isDirectory()) {
            return true;
        }

        String name = entry.getName();
        String simpleName = extractSimpleName(name);

        return name.startsWith("__MACOSX/")
                || name.contains("/__MACOSX/")
                || simpleName.startsWith("._")
                || ".DS_Store".equals(simpleName)
                || "Thumbs.db".equalsIgnoreCase(simpleName);
    }

    private String extractSimpleName(String entryPath) {
        int slash = Math.max(entryPath.lastIndexOf('/'), entryPath.lastIndexOf('\\'));
        return slash >= 0 ? entryPath.substring(slash + 1) : entryPath;
    }

    private byte[] readEntryWithLimit(ZipInputStream zis, long alreadyReadBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[BUFFER_SIZE];
        long total = alreadyReadBytes;
        int read;
        while ((read = zis.read(buffer)) != -1) {
            total += read;
            if (total > MAX_TOTAL_UNCOMPRESSED_BYTES) {
                throw new InvalidFileContentException("Превышен максимальный распакованный объём Zip-архива");
            }
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    private byte[] mergePdfs(List<byte[]> pdfs, String fileName) {
        if (pdfs.size() == 1) {
            return pdfs.getFirst();
        }
        try (ByteArrayOutputStream mergedOut = new ByteArrayOutputStream()) {
            PDFMergerUtility merger = new PDFMergerUtility();
            merger.setDestinationStream(mergedOut);
            for (byte[] pdf : pdfs) {
                merger.addSource(new RandomAccessReadBuffer(pdf));
            }
            merger.mergeDocuments(null);
            return mergedOut.toByteArray();
        } catch (IOException e) {
            throw new InvalidFileContentException("Ошибка объединения PDF из архива: " + fileName, e);
        }
    }
}

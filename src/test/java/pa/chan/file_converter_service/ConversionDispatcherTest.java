package pa.chan.file_converter_service;

import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import pa.chan.file_converter_service.converter.*;
import pa.chan.file_converter_service.exception.InvalidFileContentException;
import pa.chan.file_converter_service.exception.UnsupportedFileFormatException;

import javax.imageio.ImageIO;
import java.awt.*;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ConversionDispatcherTest {

    private static final Path OUTPUT_DIR = Path.of("target/test-pdfs");

    private ConversionDispatcher dispatcher;

    @BeforeEach
    void setUp() throws IOException {
        Files.createDirectories(OUTPUT_DIR);

        FileTypeDetector detector = new FileTypeDetector();
        BaseFileConverter txt = new TxtFileConverter();
        BaseFileConverter png = new PngFileConverter();
        BaseFileConverter jpg = new JpgFileConverter();
        ZipFileConverter zip = new ZipFileConverter(detector, List.of(txt, png, jpg));

        dispatcher = new ConversionDispatcher(detector, List.of(txt, png, jpg, zip));
    }

    @Test
    void shouldConvertCyrillicLongTxtToMultiPagePdf() throws IOException {
        String longCyrillic = ("Проверка кириллицы, переноса длинных строк и автоматического создания новых страниц. "
                .repeat(12) + "\n").repeat(20);

        byte[] pdf = dispatcher.convert(longCyrillic.getBytes(StandardCharsets.UTF_8), "cyrillic.txt");
        Files.write(OUTPUT_DIR.resolve("cyrillic.pdf"), pdf);

        try (PDDocument doc = Loader.loadPDF(pdf)) {
            assertThat(doc.getNumberOfPages()).isBetween(2, 10);
            String extracted = new PDFTextStripper().getText(doc);
            assertThat(extracted).contains("Проверка кириллицы");
        }
    }

    @Test
    void shouldConvertPngAndJpgToSinglePagePdf() throws IOException {
        byte[] pngBytes = createTestImage("png", 1200, 800, Color.BLUE);
        byte[] jpgBytes = createTestImage("jpg", 800, 1400, Color.ORANGE);

        byte[] pngPdf = dispatcher.convert(pngBytes, "photo.png");
        byte[] jpgPdf = dispatcher.convert(jpgBytes, "scan.jpeg");

        Files.write(OUTPUT_DIR.resolve("photo.pdf"), pngPdf);
        Files.write(OUTPUT_DIR.resolve("scan.pdf"), jpgPdf);

        try (PDDocument doc1 = Loader.loadPDF(pngPdf);
             PDDocument doc2 = Loader.loadPDF(jpgPdf)) {
            assertThat(doc1.getNumberOfPages()).isEqualTo(1);
            assertThat(doc2.getNumberOfPages()).isEqualTo(1);
        }
    }

    @Test
    void shouldConvertMixedZipAndIgnoreSystemTrash() throws IOException {
        byte[] zipBytes = createZip(
                new ZipEntryData("__MACOSX/._hidden.txt", "trash".getBytes(StandardCharsets.UTF_8)),
                new ZipEntryData(".DS_Store", "trash".getBytes(StandardCharsets.UTF_8)),
                new ZipEntryData("docs/note.txt", "Это txt из zip".getBytes(StandardCharsets.UTF_8)),
                new ZipEntryData("images/pic.png", createTestImage("png", 400, 300, Color.GREEN)),
                new ZipEntryData("images/pic.jpg", createTestImage("jpg", 600, 400, Color.RED))
        );

        byte[] mergedPdf = dispatcher.convert(zipBytes, "bundle.zip");
        Files.write(OUTPUT_DIR.resolve("bundle.pdf"), mergedPdf);

        try (PDDocument doc = Loader.loadPDF(mergedPdf)) {
            assertThat(doc.getNumberOfPages()).isEqualTo(3);
            String text = new PDFTextStripper().getText(doc);
            assertThat(text).contains("Это txt из zip");
        }
    }

    @Test
    void shouldFailOnUnsupportedFormatAndEmptyZip() throws IOException {
        assertThatThrownBy(() -> dispatcher.convert("data".getBytes(), "video.mp4"))
                .isInstanceOf(UnsupportedFileFormatException.class);

        byte[] emptyZip = createZip(new ZipEntryData("__MACOSX/._only_trash", "x".getBytes()));
        assertThatThrownBy(() -> dispatcher.convert(emptyZip, "empty.zip"))
                .isInstanceOf(InvalidFileContentException.class);
    }

    @Test
    void shouldFailWithInvalidFileContentExceptionOnCorruptedImage() {
        assertThatThrownBy(() -> dispatcher.convert("not-an-image".getBytes(StandardCharsets.UTF_8), "broken.png"))
                .isInstanceOf(InvalidFileContentException.class);
    }

    private byte[] createTestImage(String format, int width, int height, Color color) throws IOException {
        BufferedImage img = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = img.createGraphics();
        g.setColor(color);
        g.fillRect(0, 0, width, height);
        g.setColor(Color.WHITE);
        g.drawRect(20, 20, width - 40, height - 40);
        g.dispose();

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ImageIO.write(img, format, out);
        return out.toByteArray();
    }

    private byte[] createZip(ZipEntryData... entries) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zos = new ZipOutputStream(out)) {
            for (ZipEntryData data : entries) {
                zos.putNextEntry(new ZipEntry(data.name()));
                zos.write(data.content());
                zos.closeEntry();
            }
        }
        return out.toByteArray();
    }

    private record ZipEntryData(String name, byte[] content) {
    }
}

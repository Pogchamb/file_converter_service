package pa.chan.file_converter_service.converter;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.font.PDFont;
import org.apache.pdfbox.pdmodel.font.PDType0Font;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import pa.chan.file_converter_service.exception.InvalidFileContentException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

@Component
public class TxtFileConverter implements BaseFileConverter {

    private static final String FONT_PATH = "fonts/DejaVuSans.ttf";
    private static final float FONT_SIZE = 11f;
    private static final float LINE_HEIGHT = 15f;
    private static final float MARGIN = 50f;

    private final byte[] fontBytes;

    public TxtFileConverter() {
        this.fontBytes = loadFontBytes();
    }


    @Override
    public boolean supports(FileType fileType) {
        return fileType == FileType.TXT;
    }

    @Override
    public byte[] convert(byte[] content, String fileName) {
        String text = new String(content, StandardCharsets.UTF_8)
                .replace("\r\n", "\n")
                .replace("\r", "\n")
                .replace("\t", "    ");

        try (PDDocument document = new PDDocument();
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {

            PDFont font = PDType0Font.load(document, new ByteArrayInputStream(fontBytes), true);
            float pageWidth = PDRectangle.A4.getWidth();
            float pageHeight = PDRectangle.A4.getHeight();
            float maxLineWidth = pageWidth - 2 * MARGIN;

            List<String> wrappedLines = wrapText(text, font, maxLineWidth);
            int linesPerPage = Math.min(1, (int) ((pageHeight - 2 * MARGIN) / LINE_HEIGHT));

            for (int start = 0; start < wrappedLines.size(); start += linesPerPage) {
                int end = Math.min(start + linesPerPage, wrappedLines.size());
                PDPage pdPage = new PDPage(PDRectangle.A4);
                document.addPage(pdPage);

                try (PDPageContentStream stream = new PDPageContentStream(document, pdPage)) {
                    stream.beginText();
                    stream.setFont(font, FONT_SIZE);
                    stream.setLeading(LINE_HEIGHT);
                    stream.newLineAtOffset(MARGIN, pageHeight - MARGIN - FONT_SIZE);

                    for (int i = start; i < end; i++) {
                        stream.showText(wrappedLines.get(i));
                        stream.newLine();
                    }
                    stream.endText();
                }
            }
            document.save(out);
            return out.toByteArray();
        } catch (IOException e) {
            throw new InvalidFileContentException("Ошибка конвертации TXT файла: " + fileName, e);
        }

    }

    private List<String> wrapText(String text, PDFont font, float maxWidth) throws IOException {
        List<String> result = new ArrayList<>();
        String[] paragraphs = text.split("\n", -1);

        for (String rawParagraph : paragraphs) {
            String paragraph = stripUnsupportedControlChars(rawParagraph);
            if (paragraph.isEmpty()) {
                result.add("");
                continue;
            }

            String[] words = paragraph.split(" ", -1);
            StringBuilder currentLine = new StringBuilder();

            for (String word : words) {
                String candidate = currentLine.isEmpty() ? word : currentLine + " " + word;
                if (stringWidth(font, candidate) <= maxWidth) {
                    currentLine.setLength(0);
                    currentLine.append(candidate);
                } else {
                    if (!currentLine.isEmpty()) {
                        result.add(currentLine.toString());
                        currentLine.setLength(0);
                    }

                    if (stringWidth(font, word) > maxWidth) {
                        for (char ch : word.toCharArray()) {
                            String next = currentLine.toString() + ch;
                            if (!currentLine.isEmpty() && stringWidth(font, next) > maxWidth) {
                                result.add(currentLine.toString());
                                currentLine.setLength(0);
                            }
                            currentLine.append(ch);
                        }
                    } else {
                        currentLine.append(word);
                    }
                }
            }

            if (!currentLine.isEmpty()) {
                result.add(currentLine.toString());
            }
        }

        return result;
    }

    private float stringWidth(PDFont font, String value) throws IOException {
        return font.getStringWidth(value) / 1000f * FONT_SIZE;
    }

    private String stripUnsupportedControlChars(String line) {
        StringBuilder sb = new StringBuilder(line.length());
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c >= 0x20 && c != 0x7F) {
                sb.append(c);
            }
        }

        return sb.toString();
    }

    private byte[] loadFontBytes() {
        ClassPathResource resource = new ClassPathResource(FONT_PATH);
        try (InputStream is = resource.getInputStream()) {
            return is.readAllBytes();
        } catch (IOException e) {
            throw new IllegalStateException("Не найден шрифт в ресурсах: " + FONT_PATH, e);
        }
    }
}

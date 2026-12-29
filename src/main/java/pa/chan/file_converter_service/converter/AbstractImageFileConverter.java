package pa.chan.file_converter_service.converter;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.graphics.image.PDImageXObject;
import pa.chan.file_converter_service.exception.InvalidFileContentException;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

public abstract class AbstractImageFileConverter implements BaseFileConverter {

    private static final float MARGIN = 36f;

    @Override
    public byte[] convert(byte[] content, String fileName) {
        try (PDDocument document = new PDDocument();
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {

            PDImageXObject image = PDImageXObject.createFromByteArray(document, content, fileName);
            PDPage page = new PDPage(PDRectangle.A4);
            document.addPage(page);

            float pageWidth = PDRectangle.A4.getWidth();
            float pageHeight = PDRectangle.A4.getHeight();
            float maxWidth = pageWidth - 2 * MARGIN;
            float maxHeight = pageHeight - 2 * MARGIN;

            float scale = Math.min(maxWidth / image.getWidth(), maxHeight / image.getHeight());
            float drawWidth = image.getWidth() * scale;
            float drawHeight = image.getHeight() * scale;

            float x = (pageWidth - drawWidth) / 2f;
            float y = (pageHeight - drawHeight) / 2f;

            try (PDPageContentStream stream = new PDPageContentStream(document, page)) {
                stream.drawImage(image, x, y, drawWidth, drawHeight);
            }

            document.save(out);
            return out.toByteArray();
        } catch (IOException | IllegalArgumentException e) {
            throw new InvalidFileContentException("Ошибка конвертации изображения: " + fileName, e);
        }
    }
}

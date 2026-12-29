package pa.chan.file_converter_service.converter;

import org.springframework.stereotype.Component;

@Component
public class PngFileConverter extends AbstractImageFileConverter{

    @Override
    public boolean supports(FileType fileType) {
        return fileType == FileType.PNG;
    }
}

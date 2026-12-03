package pa.chan.file_converter_service.converter;

import org.springframework.stereotype.Component;

@Component
public class JpgFileConverter extends AbstractImageFileConverter {

    @Override
    public boolean supports(FileType fileType) {
        return fileType == FileType.JPG;
    }

}

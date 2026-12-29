package pa.chan.file_converter_service.converter;

public interface FileConverter {

    boolean supports(FileType fileType);

    byte[] convert(byte[] content, String fileName);
}

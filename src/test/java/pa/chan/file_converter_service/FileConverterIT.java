package pa.chan.file_converter_service;

import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import pa.chan.file_converter_service.inbox.InboxEventEntity;
import pa.chan.file_converter_service.inbox.InboxEventRepository;
import pa.chan.file_converter_service.inbox.InboxStatus;
import pa.chan.file_converter_service.messaging.ConversionRequestEvent;
import pa.chan.file_converter_service.messaging.ConversionResultEvent;
import pa.chan.file_converter_service.messaging.ConversionStatus;
import pa.chan.file_converter_service.outbox.OutboxEventEntity;
import pa.chan.file_converter_service.outbox.OutboxEventRepository;
import pa.chan.file_converter_service.outbox.OutboxStatus;
import pa.chan.file_converter_service.storage.FileStorageService;
import tools.jackson.databind.json.JsonMapper;

import javax.imageio.ImageIO;
import java.awt.*;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testcontainers.shaded.org.awaitility.Awaitility.await;

@SpringBootTest
class FileConverterIT {
    private static final String BUCKET = "files";
    private static final String REQUEST_TOPIC = "file-conversion-requests";
    private static final String RESULT_TOPIC = "file-conversion-results";

    @Container
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine")
            .withDatabaseName("file_converter")
            .withUsername("converter")
            .withPassword("converter_pass");

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:latest");

    @Container
    static final GenericContainer<?> minio = new GenericContainer<>("cgr.dev/chainguard/minio:latest")
            .withExposedPorts(9000)
            .withEnv("MINIO_ROOT_USER", "minioadmin")
            .withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
            .withCommand("server", "/data")
            .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));

    static {
        postgres.start();
        kafka.start();
        minio.start();
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);

        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.producer.properties.request.timeout.ms", () -> "1500");
        registry.add("spring.kafka.producer.properties.delivery.timeout.ms", () -> "2500");
        registry.add("spring.kafka.producer.properties.max.block.ms", () -> "1500");

        registry.add("app.minio.endpoint", () -> "http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
        registry.add("app.worker.poll-delay-ms", () -> "200");
        registry.add("app.outbox.poll-delay-ms", () -> "200");
        registry.add("app.outbox.send-timeout-ms", () -> "2000");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private MinioClient minioClient;

    @Autowired
    private FileStorageService fileStorageService;

    @Autowired
    private InboxEventRepository inboxEventRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private JsonMapper jsonMapper;

    @BeforeAll
    static void createKafkaTopics() throws Exception {
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(REQUEST_TOPIC, 1, (short) 1),
                    new NewTopic(RESULT_TOPIC, 1, (short) 1)
            )).all().get(10, TimeUnit.SECONDS);
        }
    }

    @BeforeEach
    void ensureBucketExist() throws Exception {
        boolean exists = minioClient.bucketExists(BucketExistsArgs.builder().bucket(BUCKET).build());
        if (!exists) {
            minioClient.makeBucket(MakeBucketArgs.builder().bucket(BUCKET).build());
        }
    }

    @Test
    void shouldConvertTxtPngJpg() throws Exception {
        String longCyrillic = ("Кириллица + перенос строк в PDF. ".repeat(15) + "\n").repeat(18);
        uploadToMinio("docs/report.txt", longCyrillic.getBytes(StandardCharsets.UTF_8), "text/plain");
        uploadToMinio("img/photo.png", createTestImage("png", 1000, 700, Color.BLUE), "image/png");
        uploadToMinio("img/scan.jpg", createTestImage("jpg", 700, 1200, Color.ORANGE), "image/jpeg");

        UUID txtId = sendConversionRequest("docs/report.txt");
        UUID pngId = sendConversionRequest("img/photo.png");
        UUID jpgId = sendConversionRequest("img/scan.jpg");

        Map<UUID, ConversionResultEvent> results = awaitResults(List.of(txtId, pngId, jpgId));

        ConversionResultEvent txtResult = results.get(txtId);
        assertThat(txtResult.status()).isEqualTo(ConversionStatus.SUCCESS);
        byte[] txtPdf = fileStorageService.download(txtResult.resultBucket(), txtResult.resultPath());
        try (PDDocument doc = Loader.loadPDF(txtPdf)) {
            assertThat(doc.getNumberOfPages()).isGreaterThan(1);
            assertThat(new PDFTextStripper().getText(doc)).contains("Кириллица + перенос");
        }

        for (UUID imgId : List.of(pngId, jpgId)) {
            ConversionResultEvent res = results.get(imgId);
            assertThat(res.status()).isEqualTo(ConversionStatus.SUCCESS);
            byte[] imgPdf = fileStorageService.download(res.resultBucket(), res.resultPath());
            try (PDDocument doc = Loader.loadPDF(imgPdf)) {
                assertThat(doc.getNumberOfPages()).isEqualTo(1);
            }
        }
    }

    @Test
    void shouldConvertZipAndIgnoreSystemTrash() throws Exception {
        byte[] zipBytes = createZip(
                Map.entry("__MACOSX/._trash.txt", "ignored".getBytes(StandardCharsets.UTF_8)),
                Map.entry(".DS_Store", "ignored".getBytes(StandardCharsets.UTF_8)),
                Map.entry("notes/testZip.txt", "test ZIP".getBytes(StandardCharsets.UTF_8)),
                Map.entry("pics/one.png", createTestImage("png", 400, 300, Color.GREEN)),
                Map.entry("pics/two.jpg", createTestImage("jpg", 500, 400, Color.RED))
        );
        uploadToMinio("archives/bundle.zip", zipBytes, "application/zip");

        UUID eventId = sendConversionRequest("archives/bundle.zip");
        ConversionResultEvent result = awaitResults(List.of(eventId)).get(eventId);

        assertThat(result.status()).isEqualTo(ConversionStatus.SUCCESS);
        byte[] mergedPdf = fileStorageService.download(result.resultBucket(), result.resultPath());
        try (PDDocument doc = Loader.loadPDF(mergedPdf)) {
            assertThat(doc.getNumberOfPages()).isEqualTo(3);
            assertThat(new PDFTextStripper().getText(doc)).contains("test ZIP");
        }
    }

    @Test
    void shouldDeduplicateRepeatedEventIdInbox() throws Exception {
        uploadToMinio("dup/file.txt", "проверка идемпотентности".getBytes(StandardCharsets.UTF_8), "text/plain");
        UUID eventId = UUID.randomUUID();
        String payload = jsonMapper.writeValueAsString(new ConversionRequestEvent(eventId, BUCKET, "dup/file.txt"));

        kafkaTemplate.send(REQUEST_TOPIC, eventId.toString(), payload).get(5, TimeUnit.SECONDS);
        kafkaTemplate.send(REQUEST_TOPIC, eventId.toString(), payload).get(5, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            InboxEventEntity inbox = inboxEventRepository.findEventByIdOrThrow(eventId);
            assertThat(inbox.getStatus()).isEqualTo(InboxStatus.PROCESSED);
        });

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            long outboxCount = outboxEventRepository.findAll().stream()
                    .filter(e -> eventId.toString().equals(e.getMessageKey()))
                    .count();
            assertThat(outboxCount).isEqualTo(1);
        });
    }

    @Test
    void shouldEmitFailedEventForMissingFileAndUnsupportedFormat() throws Exception {
        uploadToMinio("media/broke.mp4", "broke-video".getBytes(StandardCharsets.UTF_8), "video/mp4");

        UUID missingId = sendConversionRequest("does-not-exist.txt");
        UUID mp4Id = sendConversionRequest("media/broke.mp4");

        Map<UUID, ConversionResultEvent> results = awaitResults(List.of(missingId, mp4Id));

        assertThat(results.get(missingId).status()).isEqualTo(ConversionStatus.FAILED);
        assertThat(results.get(missingId).errorMessage()).contains("NoSuchKey");

        assertThat(results.get(mp4Id).status()).isEqualTo(ConversionStatus.FAILED);
        assertThat(results.get(mp4Id).errorMessage()).contains("mp4");

        assertThat(inboxEventRepository.findById(missingId).orElseThrow().getRetryCount()).isZero();
        assertThat(inboxEventRepository.findById(mp4Id).orElseThrow().getRetryCount()).isZero();
    }

    @Test
    void shouldDeliverOutboxAfterKafkaRecovery() {
        UUID eventId = UUID.randomUUID();
        ConversionResultEvent event = ConversionResultEvent.success(
                eventId, BUCKET, "converted/" + eventId + "/resilient.pdf", Instant.now());
        String payload = jsonMapper.writeValueAsString(event);

        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        OutboxEventEntity savedOutbox;
        try {
            savedOutbox = outboxEventRepository.save(
                    OutboxEventEntity.createNew(RESULT_TOPIC, eventId.toString(), payload, Instant.now()));

            UUID outboxId = savedOutbox.getId();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                OutboxEventEntity current = outboxEventRepository.findById(outboxId).orElseThrow();
                assertThat(current.getStatus()).isEqualTo(OutboxStatus.NEW);
                assertThat(current.getRetryCount()).isGreaterThanOrEqualTo(1);
            });
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        UUID outboxId = savedOutbox.getId();
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            OutboxEventEntity current = outboxEventRepository.findById(outboxId).orElseThrow();
            assertThat(current.getStatus()).isEqualTo(OutboxStatus.SENT);
            assertThat(current.getSentAt()).isNotNull();
        });

        ConversionResultEvent received = awaitResults(List.of(eventId)).get(eventId);
        assertThat(received.status()).isEqualTo(ConversionStatus.SUCCESS);
        assertThat(received.resultPath()).isEqualTo("converted/" + eventId + "/resilient.pdf");
    }

    private UUID sendConversionRequest(String filePath) throws Exception {
        UUID eventId = UUID.randomUUID();
        String payload = jsonMapper.writeValueAsString(new ConversionRequestEvent(eventId, BUCKET, filePath));
        kafkaTemplate.send(REQUEST_TOPIC, eventId.toString(), payload).get(5, TimeUnit.SECONDS);
        return eventId;
    }

    private void uploadToMinio(String path, byte[] data, String contentType) throws Exception {
        try (ByteArrayInputStream is = new ByteArrayInputStream(data)) {
            minioClient.putObject(PutObjectArgs.builder()
                    .bucket(BUCKET)
                    .object(path)
                    .stream(is, (long) data.length, (long) -1)
                    .contentType(contentType)
                    .build());
        }
    }

    private Map<UUID, ConversionResultEvent> awaitResults(List<UUID> expectedIds) {
        Map<UUID, ConversionResultEvent> collected = new java.util.concurrent.ConcurrentHashMap<>();
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-verifier-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(RESULT_TOPIC));
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> record : records) {
                    ConversionResultEvent evt = jsonMapper.readValue(record.value(), ConversionResultEvent.class);
                    if (expectedIds.contains(evt.eventId())) {
                        collected.put(evt.eventId(), evt);
                    }
                }
                assertThat(collected.keySet()).containsAll(expectedIds);
            });
        }
        return collected;
    }

    private byte[] createTestImage(String format, int width, int height, Color color) throws IOException {
        BufferedImage img = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = img.createGraphics();
        g.setColor(color);
        g.fillRect(0, 0, width, height);
        g.dispose();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ImageIO.write(img, format, out);
        return out.toByteArray();
    }

    @SafeVarargs
    private byte[] createZip(Map.Entry<String, byte[]>... entries) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zos = new ZipOutputStream(out)) {
            for (Map.Entry<String, byte[]> entry : entries) {
                zos.putNextEntry(new ZipEntry(entry.getKey()));
                zos.write(entry.getValue());
                zos.closeEntry();
            }
        }
        return out.toByteArray();
    }

}

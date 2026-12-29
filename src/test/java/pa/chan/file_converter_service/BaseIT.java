package pa.chan.file_converter_service;

import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import pa.chan.file_converter_service.inbox.InboxEventRepository;
import pa.chan.file_converter_service.outbox.OutboxEventRepository;
import pa.chan.file_converter_service.outbox.OutboxService;
import pa.chan.file_converter_service.storage.FileStorageService;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@SpringBootTest
public abstract class BaseIT {
    protected static final String BUCKET = "files";
    protected static final String REQUEST_TOPIC = "file-conversion-requests";
    protected static final String RESULT_TOPIC = "file-conversion-results";

    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine")
            .withDatabaseName("file_converter")
            .withUsername("converter")
            .withPassword("converter_pass");

    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:latest");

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
        registry.add("eureka.client.enabled", () -> "false");
    }

    @Autowired
    protected KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    protected MinioClient minioClient;

    @Autowired
    protected FileStorageService fileStorageService;

    @Autowired
    protected InboxEventRepository inboxEventRepository;

    @Autowired
    protected OutboxEventRepository outboxEventRepository;

    @Autowired
    protected JsonMapper jsonMapper;

    @Autowired
    protected OutboxService outboxService;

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
}

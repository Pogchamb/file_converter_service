package pa.chan.file_converter_service.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    @Query(value = """
                SELECT * FROM outbox_events
                WHERE status = 'NEW'
                ORDER BY created_at
                LIMIT :batchSize
            """, nativeQuery = true)
    List<OutboxEventEntity> findNewBatch(@Param("batchSize") int batchSize);

    default OutboxEventEntity findEventByIdOrThrow(UUID outboxId) {
        return findById(outboxId)
                .orElseThrow(() -> new IllegalStateException("Запись Outbox не найдена: " + outboxId));
    }

}

package pa.chan.file_converter_service.inbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface InboxEventRepository extends JpaRepository<InboxEventEntity, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO inbox_events (event_id, payload, status, retry_count, created_at, updated_at)
            VALUES (:eventId, :payload, :status, 0, :now, :now)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("eventId") UUID eventId,
            @Param("payload") String payload,
            @Param("status") String status,
            @Param("now") Instant now
    );

    @Query(value = """
            SELECT * FROM inbox_events
            WHERE status = 'NEW'
            order by created_at
            LIMIT :batchSize
            """, nativeQuery = true)
    List<InboxEventEntity> findNewBatch(@Param("batchSize") int batchSize);


    @Query(value = """
                SELECT * FROM inbox_events
                WHERE status = 'PROCESSING' AND updated_at < :threshold
                ORDER BY updated_at
            """, nativeQuery = true)
    List<InboxEventEntity> findStuckProcessing(@Param("threshold") Instant threshold);


    default InboxEventEntity findEventByIdOrThrow(UUID eventId) {
        return findById(eventId)
                .orElseThrow(() -> new IllegalStateException("Запись Inbox не найдена: " + eventId));
    }
}

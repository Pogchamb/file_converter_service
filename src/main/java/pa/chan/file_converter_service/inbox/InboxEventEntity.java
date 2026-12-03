package pa.chan.file_converter_service.inbox;


import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inbox_events")
@Getter
@Setter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class InboxEventEntity {

    @Id
    @Column(name = "event_id", nullable = false, updatable = false)
    private UUID eventId;

    @Column(name = "payload", nullable = false, columnDefinition = "text")
    private String payload;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private InboxStatus status;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "error_message", columnDefinition = "text")
    private String errorMessage;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public void markProcessed(Instant now) {
        this.status = InboxStatus.PROCESSED;
        this.errorMessage = null;
        this.updatedAt = now;
    }

    public void markFailed(String errorMessage, Instant now) {
        this.status = InboxStatus.FAILED;
        this.errorMessage = errorMessage;
        this.updatedAt = now;
    }

    public void scheduleRetry(String errorMessage, Instant now) {
        this.retryCount++;
        this.status = InboxStatus.NEW;
        this.errorMessage = errorMessage;
        this.updatedAt = now;
    }

    public void markFailedAfterRetries(String errorMessage, Instant now) {
        this.retryCount++;
        this.status = InboxStatus.FAILED;
        this.errorMessage = errorMessage;
        this.updatedAt = now;
    }

    public void markProcessing(Instant now) {
        this.status = InboxStatus.PROCESSED;
        this.updatedAt = now;
    }
}

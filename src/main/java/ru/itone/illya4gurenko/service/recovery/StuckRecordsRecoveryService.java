package ru.itone.illya4gurenko.service.recovery;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import ru.itone.illya4gurenko.dao.GruVistaDao;

/**
 * Регламентный сервис восстановления зависших записей в статусе IN_PROCESS
 * после падений JVM, обрывов сети или нештатных сбоев продюсера.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class StuckRecordsRecoveryService {

    private final GruVistaDao gruVistaDao;

    /**
     * Периодически сбрасывает статус брошенных записей из IN_PROCESS обратно в WAIT
     * при отсутствии активной транзакции в APP_ADAPTER_TRANS.
     */
    @Scheduled(fixedDelayString = "${app-adapter.recovery.stuck-records.delay:60000}", initialDelay = 15000)
    public void recoverStuckRecords() {
        try {
            int resetCount = gruVistaDao.resetOrphanedStuckRecords();
            if (resetCount > 0) {
                log.warn("Reset orphaned IN_PROCESS records back to WAIT: count={}", resetCount);
            }
        } catch (Exception e) {
            log.error("Failed to recover orphaned IN_PROCESS records", e);
        }
    }
}

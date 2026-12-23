package ru.itone.illya4gurenko.dao;

import lombok.RequiredArgsConstructor;
import org.apache.ibatis.session.ExecutorType;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.itone.illya4gurenko.entity.GruVistaTab;
import ru.itone.illya4gurenko.entity.enums.FocStatus;
import ru.itone.illya4gurenko.repository.GruVistaTabRepository;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;

/**
 * Слой доступа к бизнес-записям для обработки балансов в таблице GRU_VISTA_TAB.
 */
@Component
@RequiredArgsConstructor
public class GruVistaDao {

    private final GruVistaTabRepository repository;
    private final SqlSessionFactory factory;

    /**
     * Выбирает порцию записей в статусе WAIT с блокировкой строк для конкурентной обработки.
     */
    public List<GruVistaTab> fetchBatchForUpdate(int limit) {
        return repository.fetchBatchForUpdate(limit);
    }

    /**
     * Ищет записи по идентификатору пакета svfeLoadId.
     */
    public List<GruVistaTab> findBySvfeLoadId(String svfeLoadId) {
        if (svfeLoadId == null || svfeLoadId.isBlank()) {
            return Collections.emptyList();
        }
        return repository.findBySvfeLoadId(svfeLoadId);
    }

    /**
     * Пакетно обновляет статус обработки и идентификатор пакета svfeLoadId для переданных записей.
     */
    public void updateBatchStatusAndSvfeLoadId(List<Long> ids, FocStatus newStatus, String svfeLoadId) {
        if (ids == null || ids.isEmpty()) {
            return;
        }
        repository.updateBatchStatusAndSvfeLoadId(ids, newStatus, svfeLoadId);
    }

    /**
     * Пакетно обновляет статус обработки для переданного списка идентификаторов записей.
     */
    public void updateStatusByIds(List<Long> ids, FocStatus newStatus) {
        if (ids == null || ids.isEmpty()) {
            return;
        }
        repository.updateStatusByIds(ids, newStatus);
    }

    /**
     * Обновляет остатки балансов и выставляет финальный статус для одной записи.
     */
    public void updateBalanceAndStatus(Long id, BigDecimal oldTBal, BigDecimal newTBal, FocStatus status) {
        repository.updateBalanceAndStatus(id, oldTBal, newTBal, status);
    }

    /**
     * Пакетно обновляет остатки балансов и финальные статусы списка записей за один JDBC-батч.
     */
    @Transactional
    public void finalUpdateGru(List<GruVistaTab> gruVistaTabs) {
        if (gruVistaTabs == null || gruVistaTabs.isEmpty()) {
            return;
        }
        try (SqlSession session = factory.openSession(ExecutorType.BATCH, false)) {
            try {
                GruVistaTabRepository mapper = session.getMapper(GruVistaTabRepository.class);
                for (GruVistaTab vistaTab : gruVistaTabs) {
                    mapper.updateBalanceAndStatus(
                            vistaTab.getId(),
                            vistaTab.getOldTBal(),
                            vistaTab.getNewTBal(),
                            vistaTab.getFocStatus()
                    );
                }
                session.flushStatements();
                session.commit();
            } catch (Exception e) {
                try {
                    session.rollback();
                } catch (Exception rollbackEx) {
                    e.addSuppressed(rollbackEx);
                }
                throw new IllegalStateException("Failed to batch update GRU_VISTA_TAB", e);
            }
        }
    }

    /**
     * Возвращает зависшие в статусе IN_PROCESS записи обратно в WAIT при отсутствии активной транзакции.
     */
    public int resetOrphanedStuckRecords() {
        return repository.resetOrphanedStuckRecords();
    }
}

package ru.itone.illya4gurenko.repository;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import ru.itone.illya4gurenko.entity.GruVistaTab;
import ru.itone.illya4gurenko.entity.enums.FocStatus;

import java.math.BigDecimal;
import java.util.List;

/**
 * MyBatis-репозиторий для работы с бизнес-записями балансов в таблице GRU_VISTA_TAB.
 */
@Mapper
public interface GruVistaTabRepository {

    /**
     * Сохраняет новую запись баланса.
     */
    void save(GruVistaTab vistaTab);

    /**
     * Возвращает список всех записей балансов.
     */
    List<GruVistaTab> findAll();

    /**
     * Блокирует и возвращает порцию записей со статусом WAIT с учетом регламента обработки.
     */
    List<GruVistaTab> fetchBatchForUpdate(@Param("limit") int limit);

    /**
     * Ищет записи по идентификатору пакета svfeLoadId.
     */
    List<GruVistaTab> findBySvfeLoadId(@Param("svfeLoadId") String svfeLoadId);

    /**
     * Массово обновляет статус и идентификатор пакета svfeLoadId для указанных записей.
     */
    void updateBatchStatusAndSvfeLoadId(@Param("ids") List<Long> ids,
                                        @Param("newStatus") FocStatus newStatus,
                                        @Param("svfeLoadId") String svfeLoadId);

    /**
     * Массово переводит записи по их идентификаторам в новый статус обработки.
     */
    void updateStatusByIds(@Param("ids") List<Long> ids, @Param("newStatus") FocStatus newStatus);

    /**
     * Обновляет остатки балансов и выставляет финальный статус для конкретной записи.
     */
    void updateBalanceAndStatus(@Param("id") Long id,
                                @Param("oldTBal") BigDecimal oldTBal,
                                @Param("newTBal") BigDecimal newTBal,
                                @Param("status") FocStatus status);

    /**
     * Возвращает зависшие в статусе IN_PROCESS записи обратно в WAIT при отсутствии активной транзакции.
     */
    int resetOrphanedStuckRecords();
}

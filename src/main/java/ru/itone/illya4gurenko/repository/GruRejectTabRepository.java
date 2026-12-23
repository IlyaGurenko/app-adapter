package ru.itone.illya4gurenko.repository;

import org.apache.ibatis.annotations.Mapper;
import ru.itone.illya4gurenko.entity.GruRejectTab;

import java.util.List;

/**
 * MyBatis-репозиторий для сохранения забракованных записей в таблице GRU_REJECT_TAB.
 */
@Mapper
public interface GruRejectTabRepository {

    /**
     * Сохраняет запись с описанием причины отбраковки.
     */
    void save(GruRejectTab rejectTab);

    /**
     * Выполняет пакетную вставку записи отбраковки без дополнительного запроса selectKey.
     */
    void saveBatchItem(GruRejectTab rejectTab);

    /**
     * Возвращает список всех забракованных записей.
     */
    List<GruRejectTab> findAll();
}

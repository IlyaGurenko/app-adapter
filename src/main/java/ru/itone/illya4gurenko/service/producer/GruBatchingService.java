package ru.itone.illya4gurenko.service.producer;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ru.itone.illya4gurenko.dao.GruVistaDao;
import ru.itone.illya4gurenko.dto.ProducerKafkaDto;
import ru.itone.illya4gurenko.entity.GruVistaTab;
import ru.itone.illya4gurenko.entity.enums.FocStatus;
import ru.itone.illya4gurenko.utils.AdapterEntityFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/**
 * Сервис выборки записей из БД, разбиения их на подпачки и перевода в статус IN_PROCESS.
 */
@Service
@RequiredArgsConstructor
public class GruBatchingService {

    private final GruVistaDao gruVistaDao;
    private final AdapterEntityFactory adapterEntityFactory;

    /**
     * Выбирает и блокирует порцию записей, нарезает их на подпачки с уникальным requestId и переводит в статус IN_PROCESS.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<ProducerKafkaDto> batchAndUpdate(int fetchLimit, int chunkSize) {
        List<GruVistaTab> allRows = gruVistaDao.fetchBatchForUpdate(fetchLimit);

        if (allRows == null || allRows.isEmpty()) {
            return Collections.emptyList();
        }

        List<ProducerKafkaDto> dtos = new ArrayList<>();

        for (int i = 0; i < allRows.size(); i += chunkSize) {
            List<GruVistaTab> chunk = allRows.subList(i, Math.min(i + chunkSize, allRows.size()));
            String requestId = UUID.randomUUID().toString();

            List<Long> chunkIds = chunk.stream()
                    .map(GruVistaTab::getId)
                    .toList();

            gruVistaDao.updateBatchStatusAndSvfeLoadId(chunkIds, FocStatus.IN_PROCESS, requestId);

            ProducerKafkaDto dto = adapterEntityFactory.createProducerKafkaDto(chunk, requestId);
            dtos.add(dto);
        }

        return dtos;
    }
}

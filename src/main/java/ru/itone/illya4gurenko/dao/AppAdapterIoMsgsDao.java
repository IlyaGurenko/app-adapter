package ru.itone.illya4gurenko.dao;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.itone.illya4gurenko.entity.AppAdapterIoMsgs;
import ru.itone.illya4gurenko.entity.enums.Dir;
import ru.itone.illya4gurenko.repository.AppAdapterIoMsgsRepository;

/**
 * Слой доступа к таблице аудита входящих и исходящих сообщений APP_ADAPTER_IO_MSGS.
 */
@Component
@RequiredArgsConstructor
public class AppAdapterIoMsgsDao {

    private final AppAdapterIoMsgsRepository repository;

    /**
     * Сохраняет запись входящего или исходящего JSON-сообщения в таблицу аудита.
     */
    public void save(AppAdapterIoMsgs ioMsgs) {
        repository.save(ioMsgs);
    }

    /**
     * Ищет запись аудита по идентификатору запроса и направлению сообщения.
     */
    public AppAdapterIoMsgs findByRequestIdAndDir(String requestId, Dir dir) {
        if (requestId == null || requestId.isBlank() || dir == null) {
            return null;
        }
        return repository.findByRequestIdAndDir(requestId, dir);
    }
}

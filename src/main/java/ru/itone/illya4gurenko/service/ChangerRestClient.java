package ru.itone.illya4gurenko.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import ru.itone.illya4gurenko.controller.dto.ChangerIoMsgDto;

/**
 * REST-клиент для обращения к сервису app-changer за записями таблицы APP_CHANGER_IO_MSGS.
 */
@Component
@Slf4j
public class ChangerRestClient {

    private final RestClient restClient;

    /**
     * Создает REST-клиент с базовым адресом сервиса app-changer и поддержкой трассировки.
     */
    public ChangerRestClient(RestClient.Builder restClientBuilder,
                             @Value("${app-adapter.changer.url:http://localhost:8080}") String changerUrl) {
        this.restClient = restClientBuilder
                .baseUrl(changerUrl)
                .build();
    }

    /**
     * Запрашивает последнюю запись из APP_CHANGER_IO_MSGS по указанному направлению сообщения.
     */
    public ChangerIoMsgDto getLatestIoMsg(String dir) {
        try {
            return restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/io-msgs/latest")
                            .queryParam("dir", dir)
                            .build())
                    .exchange((req, res) -> {
                        if (res.getStatusCode().is2xxSuccessful()) {
                            return res.bodyTo(ChangerIoMsgDto.class);
                        }
                        return null;
                    });
        } catch (Exception e) {
            log.error("Failed to fetch latest IO message from app-changer: dir={}", dir, e);
            return null;
        }
    }
}

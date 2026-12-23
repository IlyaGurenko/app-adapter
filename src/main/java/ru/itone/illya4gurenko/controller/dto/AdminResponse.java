package ru.itone.illya4gurenko.controller.dto;

/**
 * DTO ответа административного контроллера с информацией о текущем состоянии воркеров адаптера.
 */
public record AdminResponse(
        String message,
        boolean running,
        int producers,
        int consumers
) {
}

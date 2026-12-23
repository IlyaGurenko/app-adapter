package ru.itone.illya4gurenko.entity.enums;

/**
 * Направление движения сообщения при обмене с Kafka.
 */
public enum Dir {
    /** Исходящее сообщение в Kafka. */
    OUT,
    /** Входящее сообщение из Kafka. */
    IN
}

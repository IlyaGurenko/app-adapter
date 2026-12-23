package ru.itone.illya4gurenko.entity.enums;

/**
 * Тип регламента обработки записи по времени.
 */
public enum ProcType {
    /** Немедленная обработка при поступлении. */
    IMMEDIATE,
    /** Отложенная обработка к заданному времени. */
    INTIME
}

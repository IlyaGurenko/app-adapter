package ru.itone.illya4gurenko.utils;

/**
 * Утилитный класс для перевода единиц объема памяти в байты и интервалов времени в миллисекунды.
 */
public final class TimeAndSizeUtils {

    /**
     * Запрещает создание экземпляров утилитного класса.
     */
    private TimeAndSizeUtils() {
    }

    /**
     * Переводит значение из килобайт в байты.
     */
    public static long kb(long value) {
        return value * 1024L;
    }

    /**
     * Переводит значение из мегабайт в байты.
     */
    public static long mb(long value) {
        return kb(value) * 1024L;
    }

    /**
     * Переводит значение из гигабайт в байты.
     */
    public static long gb(long value) {
        return mb(value) * 1024L;
    }

    /**
     * Переводит секунды в миллисекунды.
     */
    public static long seconds(long value) {
        return value * 1_000L;
    }

    /**
     * Переводит минуты в миллисекунды.
     */
    public static long minutes(long value) {
        return seconds(value * 60L);
    }

    /**
     * Переводит часы в миллисекунды.
     */
    public static long hours(long value) {
        return minutes(value * 60L);
    }

    /**
     * Переводит дни в миллисекунды.
     */
    public static long days(long value) {
        return hours(value * 24L);
    }
}

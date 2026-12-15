package io.quarkiverse.flow.langchain4j.schedule;

import java.util.stream.Stream;

/**
 * The schedule of a generated schedulable workflow.
 *
 * @param cron a cron expression
 * @param on the {@code schedule.on} definition, serialized as JSON in the Serverless Workflow format
 * @param every an ISO 8601 duration
 */
public record Schedule(String cron, String on, String every) {

    public Schedule {
        long count = Stream.of(cron, on, every)
                .filter(Schedule::isPresent)
                .count();
        if (count != 1) {
            throw new IllegalStateException(
                    "Exactly one schedule strategy must be configured (event, on, cron, or every), but found: " + count);
        }
    }

    public ScheduleType scheduleType() {
        if (isPresent(cron))
            return ScheduleType.CRON;
        if (isPresent(every))
            return ScheduleType.EVERY;
        return ScheduleType.EVENT; // the constructor guarantees exactly one is set
    }

    public String value() {
        return switch (scheduleType()) {
            case CRON -> cron;
            case EVERY -> every;
            case EVENT -> on;
        };
    }

    private static boolean isPresent(String value) {
        return value != null && !value.isBlank();
    }
}

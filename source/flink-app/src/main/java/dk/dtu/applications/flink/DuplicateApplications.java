package dk.dtu.applications.flink;

import dk.dtu.applications.model.Application;
import dk.dtu.applications.model.QuarantinedApplication;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Locale;

/**
 * Spam & duplicate intake gatekeeper (runs upstream of RollingHour and Camunda):
 *  - 1st submission : accepted normally
 *  - 2nd submission : logged as possible duplicate and accepted once (accidental retry tolerance)
 *  - 3rd+ submission: auto-quarantined to QUARANTINED_SPAM side output and NEVER escalated to reviewers
 */
public class DuplicateApplications extends KeyedProcessFunction<Tuple2<String, String>, Application, Application> {
    private static final Logger log = LoggerFactory.getLogger(DuplicateApplications.class);
    public static final int SPAM_THRESHOLD = 3;
    public static final OutputTag<QuarantinedApplication> QUARANTINED_SPAM = new OutputTag<>("quarantined-spam") {};

    private transient ValueState<Long> submissions;

    public static Tuple2<String, String> extractNameAndPositionKey(Application application) {
        String normalizedName = application.name == null ? "" : application.name.strip().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
        String normalizedPosition = application.position == null ? "" : application.position.strip().replaceAll("\\s+", " ");
        return Tuple2.of(normalizedName, normalizedPosition);
    }

    @Override
    public void open(OpenContext context) {
        submissions = getRuntimeContext().getState(new ValueStateDescriptor<>("submission-count", Long.class));
    }

    @Override
    public void processElement(Application application, Context context, Collector<Application> out) throws Exception {
        Long previous = submissions.value();
        long count = previous == null ? 1 : previous + 1;
        submissions.update(count);

        if (count >= SPAM_THRESHOLD) {
            String reason = "Suspected spam: " + count + " submissions for same applicant and position";
            log.warn("Application auto-quarantined as spam (not escalated to reviewers) applicationId={} position={} submissions={}",
                application.applicationId, application.position, count);
            context.output(QUARANTINED_SPAM, new QuarantinedApplication(
                application.applicationId,
                application.name,
                application.position,
                count,
                reason,
                System.currentTimeMillis()));
            return;
        }
        if (count == 2) {
            log.warn("Possible duplicate application applicationId={} position={}", application.applicationId, application.position);
        }
        out.collect(application);
    }
}

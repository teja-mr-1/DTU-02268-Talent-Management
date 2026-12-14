package dk.dtu.applications;

import dk.dtu.applications.flink.FlinkRegistry;
import dk.dtu.applications.dcr.ScaleUpRequestedSink;
import dk.dtu.applications.dcr.DistributionSink;
import dk.dtu.applications.config.ActivityConfig;
import dk.dtu.applications.config.Settings;
import dk.dtu.applications.flink.ApplicationSource;
import dk.dtu.applications.flink.AssignmentWorkload;
import dk.dtu.applications.flink.DuplicateApplications;
import dk.dtu.applications.flink.SpamQuarantineStore;
import dk.dtu.applications.model.Application;
import dk.dtu.applications.model.HiringRequested;
import dk.dtu.applications.model.OfferResponse;
import dk.dtu.applications.model.OutgoingMessage;
import dk.dtu.applications.model.PublishMessage;
import dk.dtu.applications.model.TraceSubmission;
import dk.dtu.applications.model.Distribution;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.PendingApplicationsViewed;
import dk.dtu.applications.flink.QueueViewDelay;
import org.apache.flink.api.connector.sink2.Sink;
import dk.dtu.applications.model.ApplicationReceived;
import dk.dtu.applications.flink.RollingHour;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import java.time.Duration;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

public class ApplicationJob {
    static final String FULL_PROFESSOR = "Full professor";
    /** Applications are buffered briefly so none are lost while "Collect applications" loops. */
    static final long APPLICATION_TTL_MILLIS = Duration.ofMinutes(1).toMillis();

    public static StreamExecutionEnvironment create(String inboxId, Sink<ApplicationReceived> applicationSink,
            ScaleUpRequestedSink scaleUpSink, DistributionSink distributionSink, Sink<HiringRequested> hiringSink,
            Sink<PublishMessage> messageSink, Sink<OutgoingMessage> outgoingSink, Sink<TraceSubmission> conformanceSink) {
        Configuration config = new Configuration();
        config.set(CoreOptions.DEFAULT_PARALLELISM, 1);
        config.set(CoreOptions.CLASSLOADER_RESOLVE_ORDER, "parent-first");
        config.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(10));
        config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY,
            Settings.value("CHECKPOINT_DIRECTORY", Path.of("data/checkpoints").toAbsolutePath().toUri().toString()));
        config.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
            ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 100);
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(10));
        StreamExecutionEnvironment execution = StreamExecutionEnvironment.createLocalEnvironment(config);

        var deduped = execution.fromSource(new ApplicationSource<>(inboxId, EventType.APPLICATION, Application.class), WatermarkStrategy.noWatermarks(), "Application inbox")
            .uid("applications-source")
            .keyBy(DuplicateApplications::extractNameAndPositionKey)
            .process(new DuplicateApplications()).name("Application duplicate check").uid("application-duplicate-check");
        deduped.getSideOutput(DuplicateApplications.QUARANTINED_SPAM)
            .sinkTo(SpamQuarantineStore.sink(inboxId)).name("Quarantine spam application").uid("spam-quarantine");
        var outcomes = deduped
            .map(application -> {
                FlinkRegistry.getApplicationInbox(inboxId).recordPending(application);
                return application;
            }).returns(Application.class).name("Record pending application").uid("record-pending-application")
            .keyBy(value -> "all-applications")
            .process(new RollingHour(inboxId)).name("Rolling hour threshold").uid("rolling-hour");
        // Full professor applications feed the running hiring process; others start application-received.
        outcomes.filter(received -> !FULL_PROFESSOR.equals(received.application.position))
            .name("Other positions").uid("other-positions")
            .sinkTo(applicationSink).name("Start application process").uid("camunda-start");
        outcomes.filter(received -> FULL_PROFESSOR.equals(received.application.position))
            .name("Full professor applications").uid("full-professor-applications")
            .map(ApplicationJob::applicationMessage).name("To application message").uid("application-message")
            .sinkTo(messageSink).name("Publish application").uid("camunda-application-message");
        outcomes.getSideOutput(RollingHour.SCALE_UP)
            .sinkTo(scaleUpSink.forInbox(inboxId)).name("Start scale-up process").uid("camunda-scale-up");

        execution.fromSource(new ApplicationSource<>(inboxId, EventType.DISTRIBUTION, Distribution.class),
                WatermarkStrategy.noWatermarks(), "Distribution inbox")
            .uid("distribution-source")
            .keyBy(distribution -> "all-distributions")
            .process(new AssignmentWorkload()).name("Analyze assignment workload").uid("assignment-workload")
            .sinkTo(distributionSink.forInbox(inboxId)).name("Execute DCR distribution").uid("dcr-distribution");

        execution.fromSource(new ApplicationSource<>(inboxId, EventType.PENDING_APPLICATIONS_VIEWED, PendingApplicationsViewed.class),
                WatermarkStrategy.noWatermarks(), "Pending application views")
            .uid("pending-application-views")
            .keyBy(view -> view.simulationId)
            .process(new QueueViewDelay()).name("Log queue view delay").uid("queue-view-delay");

        execution.fromSource(new ApplicationSource<>(inboxId, EventType.HIRING_REQUESTED, HiringRequested.class),
                WatermarkStrategy.noWatermarks(), "Hiring requests")
            .uid("hiring-requests")
            .sinkTo(hiringSink).name("Start hiring process").uid("camunda-hiring-start");

        execution.fromSource(new ApplicationSource<>(inboxId, EventType.OFFER_RESPONSE, OfferResponse.class),
                WatermarkStrategy.noWatermarks(), "Offer responses")
            .uid("offer-responses")
            .map(ApplicationJob::offerMessage).name("To offer message").uid("offer-message")
            .sinkTo(messageSink).name("Publish offer response").uid("camunda-offer-message");

        execution.fromSource(new ApplicationSource<>(inboxId, EventType.OUTGOING_MESSAGE, OutgoingMessage.class),
                WatermarkStrategy.noWatermarks(), "Send task jobs")
            .uid("send-task-jobs")
            .sinkTo(outgoingSink).name("Deliver send task message").uid("camunda-send-task");

        // Each record carries one process instance's whole trace, so instances never share state.
        execution.fromSource(new ApplicationSource<>(inboxId, EventType.TRACE_SUBMITTED, TraceSubmission.class),
                WatermarkStrategy.noWatermarks(), "Trace submissions")
            .uid("trace-submissions")
            .sinkTo(conformanceSink).name("Check hiring trace conformance").uid("conformance-check");

        return execution;
    }

    // HashMap, not Map.of: Flink copies records with Kryo, which cannot rebuild immutable maps.
    static PublishMessage applicationMessage(ApplicationReceived received) {
        Application application = received.application;
        return new PublishMessage(ActivityConfig.camundaApplicationMessage(), FULL_PROFESSOR, application.applicationId,
            APPLICATION_TTL_MILLIS, new HashMap<>(Map.of("applicant", application.name, "applicationId", application.applicationId)));
    }

    /** TTL 0: a response only counts while the process is waiting for it. */
    static PublishMessage offerMessage(OfferResponse response) {
        return new PublishMessage(ActivityConfig.camundaOfferMessage(), response.hiringId, null, 0,
            new HashMap<>(Map.of("offer_accepted", response.accepted, "offer_respondent", response.candidate)));
    }

}

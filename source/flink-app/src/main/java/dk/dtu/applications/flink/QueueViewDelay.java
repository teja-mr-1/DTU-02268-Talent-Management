package dk.dtu.applications.flink;

import dk.dtu.applications.model.PendingApplicationsViewed;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class QueueViewDelay extends KeyedProcessFunction<String, PendingApplicationsViewed, Void> {
    private static final Logger log = LoggerFactory.getLogger(QueueViewDelay.class);
    private transient ValueState<Boolean> viewed;

    @Override public void open(OpenContext context) {
        viewed = getRuntimeContext().getState(new ValueStateDescriptor<>("queue-viewed", Boolean.class));
    }

    @Override public void processElement(PendingApplicationsViewed event, Context context, Collector<Void> out) throws Exception {
        if (Boolean.TRUE.equals(viewed.value())) return;
        viewed.update(true);
        long delay = event.viewedAt - event.startedAt;
        log.info("Pending application queue first opened simulationId={} delayMs={}", event.simulationId, delay);
    }
}

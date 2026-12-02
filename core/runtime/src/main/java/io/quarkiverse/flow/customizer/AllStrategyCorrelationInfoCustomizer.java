package io.quarkiverse.flow.customizer;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkiverse.flow.providers.DefinitionScopedAllStrategyCorrelationInfo;
import io.quarkiverse.flow.recorders.WorkflowApplicationBuilderCustomizer;
import io.quarkus.arc.Unremovable;
import io.serverlessworkflow.impl.WorkflowApplication;
import io.serverlessworkflow.impl.scheduler.AllStrategyCorrelationInfoFactory;

// TODO: remove together with AllStrategyCorrelationInfoCustomizer, DefinitionScopedAllStrategyCorrelationInfo
//  and DefinitionScopedAllStrategyCorrelationInfoTest once quarkus-flow moves to Serverless Workflow SDK 8.x,
//  which keeps one InMemoryAllStrategyCorrelationInfo per definition
//  (https://github.com/open-workflow-specification/sdk-java/pull/1872).
/**
 * Replaces the SDK's JVM-wide in-memory {@code schedule.on.all} aggregator with one aggregator per workflow
 * definition. Skipped when an {@link AllStrategyCorrelationInfoFactory} bean exists (e.g. provided by a
 * persistence module), which is then applied by that module.
 */
@ApplicationScoped
@Unremovable
public class AllStrategyCorrelationInfoCustomizer implements WorkflowApplicationBuilderCustomizer {

    @Inject
    Instance<AllStrategyCorrelationInfoFactory> allStrategyFactory;

    @Override
    public void customize(WorkflowApplication.Builder builder) {
        if (allStrategyFactory.isUnsatisfied()) {
            builder.withAllStrategyCorrelationInfoFactory(definition -> new DefinitionScopedAllStrategyCorrelationInfo());
        }
    }
}

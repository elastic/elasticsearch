/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.MappedActionFilter;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.NamedDiff;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.settings.SettingsModule;
import org.elasticsearch.common.util.LazyInitializable;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MetadataFieldMapper;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.inference.InferenceRequestMetadata.Field;
import org.elasticsearch.inference.InferenceServiceExtension;
import org.elasticsearch.inference.InferenceServiceRegistry;
import org.elasticsearch.inference.telemetry.InferenceStats;
import org.elasticsearch.inference.telemetry.NodeTelemetryAttributes;
import org.elasticsearch.license.License;
import org.elasticsearch.license.LicensedFeature;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.node.PluginComponentBinding;
import org.elasticsearch.persistent.PersistentTasksExecutor;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.CircuitBreakerPlugin;
import org.elasticsearch.plugins.ClusterPlugin;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.plugins.PersistentTaskPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.plugins.internal.InternalSearchPlugin;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.rest.RestHeaderDefinition;
import org.elasticsearch.search.fetch.subphase.highlight.Highlighter;
import org.elasticsearch.search.rank.RankBuilder;
import org.elasticsearch.search.rank.RankDoc;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureAction;
import org.elasticsearch.xpack.core.inference.InferenceContext;
import org.elasticsearch.xpack.core.inference.action.DecisionAction;
import org.elasticsearch.xpack.core.inference.action.DeleteCCMConfigurationAction;
import org.elasticsearch.xpack.core.inference.action.DeleteInferenceEndpointAction;
import org.elasticsearch.xpack.core.inference.action.DeleteRegionPolicyAction;
import org.elasticsearch.xpack.core.inference.action.DocumentExtractionAction;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.GetCCMConfigurationAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceDiagnosticsAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceServicesAction;
import org.elasticsearch.xpack.core.inference.action.GetRegionPolicyAction;
import org.elasticsearch.xpack.core.inference.action.GetRerankerWindowSizeAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.action.InferenceActionProxy;
import org.elasticsearch.xpack.core.inference.action.InternalDeleteInferenceEndpointsAction;
import org.elasticsearch.xpack.core.inference.action.PutCCMConfigurationAction;
import org.elasticsearch.xpack.core.inference.action.PutInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.PutRegionPolicyAction;
import org.elasticsearch.xpack.core.inference.action.RefreshAuthorizedEndpointsAction;
import org.elasticsearch.xpack.core.inference.action.RerankAction;
import org.elasticsearch.xpack.core.inference.action.StoreInferenceEndpointsAction;
import org.elasticsearch.xpack.core.inference.action.UnifiedCompletionAction;
import org.elasticsearch.xpack.core.inference.action.UpdateInferenceModelAction;
import org.elasticsearch.xpack.core.inference.chunking.RecursiveChunkingSettings;
import org.elasticsearch.xpack.core.ssl.SSLService;
import org.elasticsearch.xpack.inference.action.TransportDecisionAction;
import org.elasticsearch.xpack.inference.action.TransportDeleteCCMConfigurationAction;
import org.elasticsearch.xpack.inference.action.TransportDeleteInferenceEndpointAction;
import org.elasticsearch.xpack.inference.action.TransportDeleteRegionPolicyAction;
import org.elasticsearch.xpack.inference.action.TransportDocumentExtractionAction;
import org.elasticsearch.xpack.inference.action.TransportEmbeddingAction;
import org.elasticsearch.xpack.inference.action.TransportGetCCMConfigurationAction;
import org.elasticsearch.xpack.inference.action.TransportGetInferenceDiagnosticsAction;
import org.elasticsearch.xpack.inference.action.TransportGetInferenceFieldsInternalAction;
import org.elasticsearch.xpack.inference.action.TransportGetInferenceModelAction;
import org.elasticsearch.xpack.inference.action.TransportGetInferenceServicesAction;
import org.elasticsearch.xpack.inference.action.TransportGetRegionPolicyAction;
import org.elasticsearch.xpack.inference.action.TransportGetRerankerWindowSizeAction;
import org.elasticsearch.xpack.inference.action.TransportInferenceAction;
import org.elasticsearch.xpack.inference.action.TransportInferenceActionProxy;
import org.elasticsearch.xpack.inference.action.TransportInferenceUsageAction;
import org.elasticsearch.xpack.inference.action.TransportInternalDeleteEndpointsAction;
import org.elasticsearch.xpack.inference.action.TransportPutCCMConfigurationAction;
import org.elasticsearch.xpack.inference.action.TransportPutInferenceModelAction;
import org.elasticsearch.xpack.inference.action.TransportPutRegionPolicyAction;
import org.elasticsearch.xpack.inference.action.TransportRefreshAuthorizedEndpointsAction;
import org.elasticsearch.xpack.inference.action.TransportRerankAction;
import org.elasticsearch.xpack.inference.action.TransportStoreEndpointsAction;
import org.elasticsearch.xpack.inference.action.TransportUnifiedCompletionInferenceAction;
import org.elasticsearch.xpack.inference.action.TransportUpdateInferenceModelAction;
import org.elasticsearch.xpack.inference.action.filter.ShardBulkInferenceActionFilter;
import org.elasticsearch.xpack.inference.common.ClearInferencePreferencesCacheAction;
import org.elasticsearch.xpack.inference.common.InferencePreferencesCache;
import org.elasticsearch.xpack.inference.common.Truncator;
import org.elasticsearch.xpack.inference.common.oauth2.ClearOAuth2TokenCacheAction;
import org.elasticsearch.xpack.inference.common.oauth2.OAuth2ClusterSettings;
import org.elasticsearch.xpack.inference.common.oauth2.OAuth2TokenCache;
import org.elasticsearch.xpack.inference.common.oauth2.TokenCache;
import org.elasticsearch.xpack.inference.external.http.HttpClientManager;
import org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics;
import org.elasticsearch.xpack.inference.external.http.HttpSettings;
import org.elasticsearch.xpack.inference.external.http.retry.RetrySettings;
import org.elasticsearch.xpack.inference.external.http.sender.HttpRequestSender;
import org.elasticsearch.xpack.inference.external.http.sender.RequestExecutorServiceSettings;
import org.elasticsearch.xpack.inference.external.http.sender.Sender;
import org.elasticsearch.xpack.inference.features.InferenceFeatureService;
import org.elasticsearch.xpack.inference.highlight.SemanticTextHighlighter;
import org.elasticsearch.xpack.inference.logging.ThrottlerManager;
import org.elasticsearch.xpack.inference.mapper.OffsetSourceFieldMapper;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper;
import org.elasticsearch.xpack.inference.mapper.SemanticInferenceMetadataFieldsMapper;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceKnnVectorQueryBuilder;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceMatchQueryBuilder;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceSparseVectorQueryBuilder;
import org.elasticsearch.xpack.inference.queries.SemanticKnnVectorQueryRewriteInterceptor;
import org.elasticsearch.xpack.inference.queries.SemanticMatchQueryRewriteInterceptor;
import org.elasticsearch.xpack.inference.queries.SemanticQueryBuilder;
import org.elasticsearch.xpack.inference.queries.SemanticSparseVectorQueryRewriteInterceptor;
import org.elasticsearch.xpack.inference.rank.random.RandomRankBuilder;
import org.elasticsearch.xpack.inference.rank.random.RandomRankRetrieverBuilder;
import org.elasticsearch.xpack.inference.rank.textsimilarity.TextSimilarityRankBuilder;
import org.elasticsearch.xpack.inference.rank.textsimilarity.TextSimilarityRankDoc;
import org.elasticsearch.xpack.inference.rank.textsimilarity.TextSimilarityRankRetrieverBuilder;
import org.elasticsearch.xpack.inference.registry.ClearInferenceEndpointCacheAction;
import org.elasticsearch.xpack.inference.registry.InferenceEndpointRegistry;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;
import org.elasticsearch.xpack.inference.registry.ModelRegistryClusterStateMetadata;
import org.elasticsearch.xpack.inference.rest.RestDeleteCCMConfigurationAction;
import org.elasticsearch.xpack.inference.rest.RestDeleteInferenceEndpointAction;
import org.elasticsearch.xpack.inference.rest.RestDeleteRegionPolicyAction;
import org.elasticsearch.xpack.inference.rest.RestGetCCMConfigurationAction;
import org.elasticsearch.xpack.inference.rest.RestGetInferenceDiagnosticsAction;
import org.elasticsearch.xpack.inference.rest.RestGetInferenceModelAction;
import org.elasticsearch.xpack.inference.rest.RestGetInferenceServicesAction;
import org.elasticsearch.xpack.inference.rest.RestGetRegionPolicyAction;
import org.elasticsearch.xpack.inference.rest.RestInferenceAction;
import org.elasticsearch.xpack.inference.rest.RestPutCCMConfigurationAction;
import org.elasticsearch.xpack.inference.rest.RestPutInferenceModelAction;
import org.elasticsearch.xpack.inference.rest.RestPutRegionPolicyAction;
import org.elasticsearch.xpack.inference.rest.RestStreamInferenceAction;
import org.elasticsearch.xpack.inference.rest.RestUpdateInferenceModelAction;
import org.elasticsearch.xpack.inference.services.ServiceComponents;
import org.elasticsearch.xpack.inference.services.ai21.Ai21Service;
import org.elasticsearch.xpack.inference.services.alibabacloudsearch.AlibabaCloudSearchService;
import org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockService;
import org.elasticsearch.xpack.inference.services.amazonbedrock.client.AmazonBedrockRequestSender;
import org.elasticsearch.xpack.inference.services.anthropic.AnthropicService;
import org.elasticsearch.xpack.inference.services.azureaistudio.AzureAiStudioService;
import org.elasticsearch.xpack.inference.services.azureopenai.AzureOpenAiService;
import org.elasticsearch.xpack.inference.services.cohere.CohereService;
import org.elasticsearch.xpack.inference.services.contextualai.ContextualAiService;
import org.elasticsearch.xpack.inference.services.custom.CustomService;
import org.elasticsearch.xpack.inference.services.deepseek.DeepSeekService;
import org.elasticsearch.xpack.inference.services.elastic.ElasticInferenceService;
import org.elasticsearch.xpack.inference.services.elastic.ElasticInferenceServiceSettings;
import org.elasticsearch.xpack.inference.services.elastic.authorization.AuthorizationPoller;
import org.elasticsearch.xpack.inference.services.elastic.authorization.AuthorizationTaskExecutor;
import org.elasticsearch.xpack.inference.services.elastic.authorization.ElasticInferenceServiceAuthorizationRequestHandler;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMAuthenticationApplierFactory;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMCache;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMEnablementService;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMFeature;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMIndex;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMInformedSettings;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMPersistentStorageService;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMService;
import org.elasticsearch.xpack.inference.services.elastic.ccm.CCMSettings;
import org.elasticsearch.xpack.inference.services.elasticsearch.ElasticsearchInternalService;
import org.elasticsearch.xpack.inference.services.fireworksai.FireworksAiService;
import org.elasticsearch.xpack.inference.services.googleaistudio.GoogleAiStudioService;
import org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiService;
import org.elasticsearch.xpack.inference.services.groq.GroqService;
import org.elasticsearch.xpack.inference.services.huggingface.HuggingFaceService;
import org.elasticsearch.xpack.inference.services.huggingface.elser.HuggingFaceElserService;
import org.elasticsearch.xpack.inference.services.ibmwatsonx.IbmWatsonxService;
import org.elasticsearch.xpack.inference.services.jinaai.JinaAIService;
import org.elasticsearch.xpack.inference.services.llama.LlamaService;
import org.elasticsearch.xpack.inference.services.mistral.MistralService;
import org.elasticsearch.xpack.inference.services.nvidia.NvidiaService;
import org.elasticsearch.xpack.inference.services.ocigenai.OciGenAiService;
import org.elasticsearch.xpack.inference.services.openai.OpenAiService;
import org.elasticsearch.xpack.inference.services.openshiftai.OpenShiftAiService;
import org.elasticsearch.xpack.inference.services.sagemaker.SageMakerClient;
import org.elasticsearch.xpack.inference.services.sagemaker.SageMakerService;
import org.elasticsearch.xpack.inference.services.sagemaker.model.SageMakerConfiguration;
import org.elasticsearch.xpack.inference.services.sagemaker.model.SageMakerModelBuilder;
import org.elasticsearch.xpack.inference.services.sagemaker.schema.SageMakerSchemas;
import org.elasticsearch.xpack.inference.services.tencentcloud.TencentCloudService;
import org.elasticsearch.xpack.inference.services.voyageai.VoyageAIService;
import org.elasticsearch.xpack.inference.vectors.EmbeddingQueryVectorBuilder;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static java.util.Collections.singletonList;
import static org.elasticsearch.xpack.inference.action.filter.ShardBulkInferenceActionFilter.INDICES_INFERENCE_BATCH_SIZE;
import static org.elasticsearch.xpack.inference.action.filter.ShardBulkInferenceActionFilter.INDICES_INFERENCE_MAX_BINARY_INPUT_SIZE;

public class InferencePlugin extends Plugin
    implements
        ActionPlugin,
        ExtensiblePlugin,
        SystemIndexPlugin,
        MapperPlugin,
        SearchPlugin,
        InternalSearchPlugin,
        ClusterPlugin,
        PersistentTaskPlugin,
        CircuitBreakerPlugin {

    /**
     * When this setting is true the verification check that
     * connects to the external service will not be made at
     * model creation and ml node models will not be deployed.
     *
     * This setting exists for testing service configurations in
     * rolling upgrade test without connecting to those services,
     * it should not be enabled in production.
     */
    public static final Setting<Boolean> SKIP_VALIDATE_AND_START = Setting.boolSetting(
        "xpack.inference.skip_validate_and_start",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    public static final Setting<TimeValue> INFERENCE_QUERY_TIMEOUT = Setting.timeSetting(
        "xpack.inference.query_timeout",
        TimeValue.timeValueSeconds(10),
        TimeValue.timeValueMillis(1),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final LicensedFeature.Momentary INFERENCE_API_FEATURE = LicensedFeature.momentary(
        "inference",
        "api",
        License.OperationMode.ENTERPRISE
    );

    public static final LicensedFeature.Momentary EIS_INFERENCE_FEATURE = LicensedFeature.momentary(
        "inference",
        "Elastic Inference Service",
        License.OperationMode.ENTERPRISE
    );

    public static final String X_ELASTIC_ES_VERSION = "X-elastic-es-version";

    public static final String NAME = "inference";
    public static final String UTILITY_THREAD_POOL_NAME = "inference_utility";
    public static final String INFERENCE_RESPONSE_THREAD_POOL_NAME = "inference_response";
    public static final String INFERENCE_CIRCUIT_BREAKER_NAME = "inference";

    private static final String INFERENCE_INDEX_DESCRIPTION = "Contains inference service and model configuration";

    // 50% of the available heap will be the upper limit for the memory
    // the inference plugin can use for various tasks (in-flight requests to external providers for example)
    public static final long DEFAULT_INFERENCE_CIRCUIT_BREAKER_LIMIT = (long) ((0.50) * JvmInfo.jvmInfo().getMem().getHeapMax().getBytes());
    public static final double DEFAULT_INFERENCE_CIRCUIT_BREAKER_OVERHEAD = 1.0D;

    /**
     * TransportVersion indicating when Mixedbread features were added. The Mixedbread integration has been removed, but this transport
     * version definition cannot be deleted
     */
    @SuppressWarnings("unused")
    public static final TransportVersion INFERENCE_MIXEDBREAD_ADDED = TransportVersion.fromName("inference_mixedbread_added");

    private static final Logger logger = LogManager.getLogger(InferencePlugin.class);

    private final Settings settings;
    private final SetOnce<HttpRequestSender.Factory> httpFactory = new SetOnce<>();
    private final SetOnce<AmazonBedrockRequestSender.Factory> amazonBedrockFactory = new SetOnce<>();
    private final SetOnce<HttpRequestSender.Factory> elasticInferenceServiceFactory = new SetOnce<>();
    private final SetOnce<ServiceComponents> serviceComponents = new SetOnce<>();
    private final SetOnce<TokenCache> oauth2TokenCache = new SetOnce<>();
    private final SetOnce<ProjectResolver> projectResolver = new SetOnce<>();
    // This is mainly so that the rest handlers can access the ThreadPool in a way that avoids potential null pointers from it
    // not being initialized yet
    private final SetOnce<ThreadPool> threadPoolSetOnce = new SetOnce<>();
    private final SetOnce<InferenceServiceRegistry> inferenceServiceRegistry = new SetOnce<>();
    private final SetOnce<ShardBulkInferenceActionFilter> shardBulkInferenceActionFilter = new SetOnce<>();
    private final SetOnce<ModelRegistry> modelRegistry = new SetOnce<>();
    private final SetOnce<CCMFeature> ccmFeature = new SetOnce<>();
    private final SetOnce<InferenceIndexMappingManager> inferenceIndexManager = new SetOnce<>();
    private List<InferenceServiceExtension> inferenceServiceExtensions;
    private final SetOnce<AuthorizationTaskExecutor> authorizationTaskExecutorRef = new SetOnce<>();
    /**
      * Used to limit the amount of memory mainly in-flight request objects
     *  (e.g. {@link org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput} can allocate.
      */
    private final SetOnce<CircuitBreaker> inferenceCircuitBreaker = new SetOnce<>();
    private final SetOnce<HttpConnectionPoolMetrics> httpConnectionPoolMetrics = new SetOnce<>();

    public InferencePlugin(Settings settings) {
        this.settings = settings;
    }

    @Override
    public List<ActionHandler> getActions() {
        return List.of(
            new ActionHandler(InferenceAction.INSTANCE, TransportInferenceAction.class),
            new ActionHandler(InferenceActionProxy.INSTANCE, TransportInferenceActionProxy.class),
            new ActionHandler(GetInferenceModelAction.INSTANCE, TransportGetInferenceModelAction.class),
            new ActionHandler(PutInferenceModelAction.INSTANCE, TransportPutInferenceModelAction.class),
            new ActionHandler(UpdateInferenceModelAction.INSTANCE, TransportUpdateInferenceModelAction.class),
            new ActionHandler(DeleteInferenceEndpointAction.INSTANCE, TransportDeleteInferenceEndpointAction.class),
            new ActionHandler(XPackUsageFeatureAction.INFERENCE, TransportInferenceUsageAction.class),
            new ActionHandler(GetInferenceDiagnosticsAction.INSTANCE, TransportGetInferenceDiagnosticsAction.class),
            new ActionHandler(GetInferenceServicesAction.INSTANCE, TransportGetInferenceServicesAction.class),
            new ActionHandler(UnifiedCompletionAction.INSTANCE, TransportUnifiedCompletionInferenceAction.class),
            new ActionHandler(GetRerankerWindowSizeAction.INSTANCE, TransportGetRerankerWindowSizeAction.class),
            new ActionHandler(ClearInferenceEndpointCacheAction.INSTANCE, ClearInferenceEndpointCacheAction.class),
            new ActionHandler(StoreInferenceEndpointsAction.INSTANCE, TransportStoreEndpointsAction.class),
            new ActionHandler(InternalDeleteInferenceEndpointsAction.INSTANCE, TransportInternalDeleteEndpointsAction.class),
            new ActionHandler(GetCCMConfigurationAction.INSTANCE, TransportGetCCMConfigurationAction.class),
            new ActionHandler(PutCCMConfigurationAction.INSTANCE, TransportPutCCMConfigurationAction.class),
            new ActionHandler(DeleteCCMConfigurationAction.INSTANCE, TransportDeleteCCMConfigurationAction.class),
            new ActionHandler(CCMCache.ClearCCMCacheAction.INSTANCE, CCMCache.ClearCCMCacheAction.class),
            new ActionHandler(ClearOAuth2TokenCacheAction.INSTANCE, ClearOAuth2TokenCacheAction.class),
            new ActionHandler(ClearInferencePreferencesCacheAction.INSTANCE, ClearInferencePreferencesCacheAction.class),
            new ActionHandler(AuthorizationTaskExecutor.Action.INSTANCE, AuthorizationTaskExecutor.Action.class),
            new ActionHandler(GetInferenceFieldsInternalAction.INSTANCE, TransportGetInferenceFieldsInternalAction.class),
            new ActionHandler(EmbeddingAction.INSTANCE, TransportEmbeddingAction.class),
            new ActionHandler(RerankAction.INSTANCE, TransportRerankAction.class),
            new ActionHandler(DecisionAction.INSTANCE, TransportDecisionAction.class),
            new ActionHandler(DocumentExtractionAction.INSTANCE, TransportDocumentExtractionAction.class),
            new ActionHandler(RefreshAuthorizedEndpointsAction.INSTANCE, TransportRefreshAuthorizedEndpointsAction.class),
            new ActionHandler(GetRegionPolicyAction.INSTANCE, TransportGetRegionPolicyAction.class),
            new ActionHandler(PutRegionPolicyAction.INSTANCE, TransportPutRegionPolicyAction.class),
            new ActionHandler(DeleteRegionPolicyAction.INSTANCE, TransportDeleteRegionPolicyAction.class)
        );
    }

    @Override
    public List<RestHandler> getRestHandlers(
        RestHandlersServices restHandlersServices,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        return List.of(
            new RestInferenceAction(),
            new RestStreamInferenceAction(threadPoolSetOnce),
            new RestGetInferenceModelAction(),
            new RestPutInferenceModelAction(),
            new RestUpdateInferenceModelAction(),
            new RestDeleteInferenceEndpointAction(),
            new RestGetInferenceDiagnosticsAction(),
            new RestGetInferenceServicesAction(),
            new RestGetCCMConfigurationAction(ccmFeature.get()),
            new RestPutCCMConfigurationAction(ccmFeature.get()),
            new RestDeleteCCMConfigurationAction(ccmFeature.get()),
            new RestGetRegionPolicyAction(),
            new RestPutRegionPolicyAction(),
            new RestDeleteRegionPolicyAction()
        );
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        var components = new ArrayList<>();
        ccmFeature.set(new CCMFeature(settings));
        components.add(ccmFeature.get());

        var throttlerManager = new ThrottlerManager(settings, services.threadPool());
        throttlerManager.init(services.clusterService());

        var circuitBreaker = Objects.requireNonNullElseGet(inferenceCircuitBreaker.get(), () -> {
            assert false
                : "the inference circuit breaker was not registered, is InferencePlugin wrapped by a plugin that does not "
                    + "implement CircuitBreakerPlugin?";
            logger.warn(
                "No inference circuit breaker was registered, falling back to a noop breaker: "
                    + "memory used by in-flight inference requests will not be limited"
            );
            return new NoopCircuitBreaker(INFERENCE_CIRCUIT_BREAKER_NAME);
        });

        var truncator = new Truncator(settings, services.clusterService());
        serviceComponents.set(new ServiceComponents(services.threadPool(), throttlerManager, settings, truncator, circuitBreaker));
        threadPoolSetOnce.set(services.threadPool());

        var httpClientManager = HttpClientManager.create(
            settings,
            services.threadPool(),
            services.clusterService(),
            throttlerManager,
            circuitBreaker
        );
        var httpRequestSenderFactory = new HttpRequestSender.Factory(serviceComponents.get(), httpClientManager, services.clusterService());
        httpFactory.set(httpRequestSenderFactory);

        var amazonBedrockRequestSenderFactory = new AmazonBedrockRequestSender.Factory(serviceComponents.get(), services.clusterService());
        amazonBedrockFactory.set(amazonBedrockRequestSenderFactory);

        inferenceIndexManager.set(new InferenceIndexMappingManager(services.client(), createInferenceIndexDescriptor(getIndexSettings())));

        modelRegistry.set(new ModelRegistry(services.clusterService(), services.client(), inferenceIndexManager.get()));
        services.clusterService().addListener(modelRegistry.get());

        if (inferenceServiceExtensions == null) {
            inferenceServiceExtensions = new ArrayList<>();
        }
        var inferenceServices = new ArrayList<>(inferenceServiceExtensions);
        inferenceServices.add(this::getInferenceServiceFactories);

        var inferenceServiceSettings = new CCMInformedSettings(settings, ccmFeature.get());
        inferenceServiceSettings.init(services.clusterService());

        var eisRequestSenderFactoryComponents = createEisRequestSenderComponents(
            services,
            throttlerManager,
            inferenceServiceSettings,
            circuitBreaker
        );
        var elasticInferenceServiceHttpClientManager = eisRequestSenderFactoryComponents.httpClientManager();
        elasticInferenceServiceFactory.set(eisRequestSenderFactoryComponents.factory());

        var inferencePreferencesCache = new InferencePreferencesCache(
            services.projectResolver(),
            services.client(),
            services.clusterService(),
            services.featureService()
        );

        var sageMakerSchemas = new SageMakerSchemas();
        var sageMakerConfigurations = new LazyInitializable<>(new SageMakerConfiguration(sageMakerSchemas));

        var inferenceFeatureService = new InferenceFeatureService(services.clusterService(), services.featureService());
        var ccmRelatedComponents = createCCMDependentComponents(
            services,
            inferenceServiceSettings,
            serviceComponents.get(),
            elasticInferenceServiceFactory.get().createSender(),
            modelRegistry.get(),
            ccmFeature.get(),
            inferenceFeatureService,
            inferencePreferencesCache
        );
        components.addAll(ccmRelatedComponents.components());

        inferenceServices.add(() -> List.of(context -> {
            var eisService = ElasticInferenceService.create(
                elasticInferenceServiceFactory.get(),
                serviceComponents.get(),
                inferenceServiceSettings,
                context,
                ccmRelatedComponents.ccmAuthApplierFactory(),
                inferencePreferencesCache
            );
            eisService.init();
            return eisService;
        },
            context -> new SageMakerService(
                new SageMakerModelBuilder(sageMakerSchemas),
                new SageMakerClient(
                    new SageMakerClient.Factory(new HttpSettings(settings, services.clusterService())),
                    services.threadPool()
                ),
                sageMakerSchemas,
                services.threadPool(),
                sageMakerConfigurations::getOrCompute,
                context
            )
        ));

        var meterRegistry = services.telemetryProvider().getMeterRegistry();
        var nodeAttributes = NodeTelemetryAttributes.from(Build.current(), settings);
        var inferenceStats = InferenceStats.create(meterRegistry, nodeAttributes);
        var connectionPoolMetrics = new HttpConnectionPoolMetrics(meterRegistry, nodeAttributes.asMap());
        httpConnectionPoolMetrics.set(connectionPoolMetrics);
        httpClientManager.reportPoolMetrics(connectionPoolMetrics, HttpConnectionPoolMetrics.EXTERNAL_POOL);
        elasticInferenceServiceHttpClientManager.reportPoolMetrics(connectionPoolMetrics, HttpConnectionPoolMetrics.EIS_POOL);
        var inferenceStatsBinding = new PluginComponentBinding<>(InferenceStats.class, inferenceStats);

        var factoryContext = new InferenceServiceExtension.InferenceServiceFactoryContext(
            services.client(),
            services.threadPool(),
            services.clusterService(),
            settings,
            inferenceStats,
            services.featureService()
        );

        // Both oauth2TokenCache and projectResolver must be set before InferenceServiceRegistry is
        // constructed because the registry eagerly invokes all service factory lambdas (including
        // the OpenAI one), which calls oauth2TokenCache.get() and projectResolver.get().
        // If either is null at that point a NullPointerException results.
        projectResolver.set(services.projectResolver());
        var oAuth2TokenCache = new OAuth2TokenCache(
            services.clusterService(),
            settings,
            services.featureService(),
            services.projectResolver(),
            services.client()
        );
        oAuth2TokenCache.init();
        oauth2TokenCache.set(oAuth2TokenCache);

        // This must be done after the HttpRequestSenderFactory is created so that the services can get the
        // reference correctly
        var serviceRegistry = new InferenceServiceRegistry(inferenceServices, factoryContext);
        for (var service : serviceRegistry.getServices().values()) {
            service.defaultConfigIds().forEach(modelRegistry.get()::addDefaultIds);
        }
        inferenceServiceRegistry.set(serviceRegistry);

        var actionFilter = new ShardBulkInferenceActionFilter(
            services.clusterService(),
            serviceRegistry,
            modelRegistry.get(),
            getLicenseState(),
            services.indexingPressure(),
            inferenceStats
        );
        shardBulkInferenceActionFilter.set(actionFilter);

        components.add(serviceRegistry);
        components.add(modelRegistry.get());
        components.add(inferenceIndexManager.get());
        components.add(
            new TransportGetInferenceDiagnosticsAction.ClientManagers(httpClientManager, elasticInferenceServiceHttpClientManager)
        );
        components.add(inferenceStatsBinding);
        components.add(new PluginComponentBinding<>(Sender.class, elasticInferenceServiceFactory.get().createSender()));
        components.add(
            new InferenceEndpointRegistry(
                services.clusterService(),
                settings,
                modelRegistry.get(),
                serviceRegistry,
                services.projectResolver(),
                services.featureService()
            )
        );

        components.add(oAuth2TokenCache);
        components.add(inferencePreferencesCache);

        components.add(new PluginComponentBinding<>(ElasticInferenceServiceSettings.class, inferenceServiceSettings));

        return components;
    }

    private record CCMRelatedComponents(Collection<?> components, CCMAuthenticationApplierFactory ccmAuthApplierFactory) {}

    private CCMRelatedComponents createCCMDependentComponents(
        PluginServices services,
        ElasticInferenceServiceSettings inferenceServiceSettings,
        ServiceComponents serviceComponents,
        Sender sender,
        ModelRegistry modelRegistry,
        CCMFeature ccmFeature,
        InferenceFeatureService inferenceFeatureService,
        InferencePreferencesCache inferencePreferencesCache
    ) {
        var ccmEnablementService = new CCMEnablementService(services.clusterService(), services.featureService(), ccmFeature);
        var ccmPersistentStorageService = new CCMPersistentStorageService(services.client());
        var ccmCache = new CCMCache(
            ccmPersistentStorageService,
            services.clusterService(),
            settings,
            services.featureService(),
            services.projectResolver(),
            services.client()
        );
        var ccmService = new CCMService(
            ccmPersistentStorageService,
            ccmEnablementService,
            ccmCache,
            services.projectResolver(),
            services.client()
        );
        var ccmAuthApplierFactory = new CCMAuthenticationApplierFactory(ccmFeature, ccmService);

        var authorizationHandler = new ElasticInferenceServiceAuthorizationRequestHandler(
            inferenceServiceSettings.getElasticInferenceServiceUrl(),
            services.threadPool(),
            ccmAuthApplierFactory,
            ccmFeature,
            ccmService,
            services.clusterService(),
            services.featureService(),
            inferencePreferencesCache
        );

        var authTaskExecutor = AuthorizationTaskExecutor.create(
            services.clusterService(),
            services.featureService(),
            ccmEnablementService,
            ccmFeature,
            new AuthorizationPoller.Parameters(serviceComponents, inferenceServiceSettings, services.client(), ccmFeature, ccmService)
        );
        authorizationTaskExecutorRef.set(authTaskExecutor);
        authTaskExecutor.startAndLazilyCreateTask();

        return new CCMRelatedComponents(
            List.of(
                authorizationHandler,
                authTaskExecutor,
                ccmService,
                ccmPersistentStorageService,
                ccmCache,
                ccmEnablementService,
                inferenceFeatureService
            ),
            ccmAuthApplierFactory
        );
    }

    private record EisRequestSenderComponents(HttpRequestSender.Factory factory, HttpClientManager httpClientManager) {}

    private EisRequestSenderComponents createEisRequestSenderComponents(
        PluginServices services,
        ThrottlerManager throttlerManager,
        ElasticInferenceServiceSettings inferenceServiceSettings,
        CircuitBreaker circuitBreaker
    ) {
        // Always use the SSL service to respect SSL settings like verification_mode even in CCM mode.
        // This allows local development with self-signed certificates when verification_mode=none.
        var manager = HttpClientManager.create(
            settings,
            services.threadPool(),
            services.clusterService(),
            throttlerManager,
            getSslService(),
            inferenceServiceSettings.getConnectionTtl(),
            circuitBreaker
        );

        return new EisRequestSenderComponents(
            new HttpRequestSender.Factory(serviceComponents.get(), manager, services.clusterService()),
            manager
        );
    }

    @Override
    public List<PersistentTasksExecutor<?>> getPersistentTasksExecutor(
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        SettingsModule settingsModule,
        IndexNameExpressionResolver expressionResolver
    ) {
        return List.of(authorizationTaskExecutorRef.get());
    }

    @Override
    public void loadExtensions(ExtensionLoader loader) {
        inferenceServiceExtensions = loader.loadExtensions(InferenceServiceExtension.class);
    }

    @Override
    public BreakerSettings getCircuitBreaker(Settings settingsToUse) {
        return BreakerSettings.updateFromSettings(
            new BreakerSettings(
                INFERENCE_CIRCUIT_BREAKER_NAME,
                DEFAULT_INFERENCE_CIRCUIT_BREAKER_LIMIT,
                DEFAULT_INFERENCE_CIRCUIT_BREAKER_OVERHEAD,
                CircuitBreaker.Type.NOOP,
                CircuitBreaker.Durability.TRANSIENT
            ),
            settingsToUse
        );
    }

    @Override
    public void setCircuitBreaker(CircuitBreaker circuitBreaker) {
        // Ensures correct circuit breaker is set for the plugin
        assert circuitBreaker.getName().equals(INFERENCE_CIRCUIT_BREAKER_NAME);
        this.inferenceCircuitBreaker.set(circuitBreaker);
    }

    public List<InferenceServiceExtension.Factory> getInferenceServiceFactories() {
        var factories = new ArrayList<InferenceServiceExtension.Factory>();
        factories.add(context -> new HuggingFaceElserService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new HuggingFaceService(httpFactory.get(), serviceComponents.get(), context));
        // If more services end up needing the project resolver or token cache let's move them to ServiceComponents
        factories.add(
            context -> new OpenAiService(httpFactory.get(), serviceComponents.get(), context, oauth2TokenCache.get(), projectResolver.get())
        );
        factories.add(context -> new GroqService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new CohereService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new ContextualAiService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new FireworksAiService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new AzureOpenAiService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new AzureAiStudioService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new GoogleAiStudioService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new GoogleVertexAiService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new MistralService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new AnthropicService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new AmazonBedrockService(httpFactory.get(), amazonBedrockFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new AlibabaCloudSearchService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new IbmWatsonxService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new OciGenAiService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new JinaAIService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new VoyageAIService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new DeepSeekService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new TencentCloudService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new LlamaService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new Ai21Service(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new OpenShiftAiService(httpFactory.get(), serviceComponents.get(), context));
        factories.add(context -> new NvidiaService(httpFactory.get(), serviceComponents.get(), context));
        if (ElasticsearchInternalService.isSupported(settings)) {
            factories.add(ElasticsearchInternalService::new);
        }
        factories.add(context -> new CustomService(httpFactory.get(), serviceComponents.get(), context));
        return List.copyOf(factories);
    }

    @Override
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        return Stream.of(
            List.of(
                new NamedWriteableRegistry.Entry(RankBuilder.class, TextSimilarityRankBuilder.NAME, TextSimilarityRankBuilder::new),
                new NamedWriteableRegistry.Entry(RankBuilder.class, RandomRankBuilder.NAME, RandomRankBuilder::new),
                new NamedWriteableRegistry.Entry(RankDoc.class, TextSimilarityRankDoc.NAME, TextSimilarityRankDoc::new),
                new NamedWriteableRegistry.Entry(
                    Metadata.ProjectCustom.class,
                    ModelRegistryClusterStateMetadata.TYPE,
                    ModelRegistryClusterStateMetadata::new
                ),
                new NamedWriteableRegistry.Entry(
                    NamedDiff.class,
                    ModelRegistryClusterStateMetadata.TYPE,
                    ModelRegistryClusterStateMetadata::readDiffFrom
                ),
                new NamedWriteableRegistry.Entry(
                    QueryBuilder.class,
                    InterceptedInferenceMatchQueryBuilder.NAME,
                    InterceptedInferenceMatchQueryBuilder::new
                ),
                new NamedWriteableRegistry.Entry(
                    QueryBuilder.class,
                    InterceptedInferenceKnnVectorQueryBuilder.NAME,
                    InterceptedInferenceKnnVectorQueryBuilder::new
                ),
                new NamedWriteableRegistry.Entry(
                    QueryBuilder.class,
                    InterceptedInferenceSparseVectorQueryBuilder.NAME,
                    InterceptedInferenceSparseVectorQueryBuilder::new
                )
            ),
            InferenceNamedWriteablesProvider.getNamedWriteables(),
            AuthorizationTaskExecutor.getNamedWriteables(),
            CCMEnablementService.getNamedWriteables()
        ).flatMap(List::stream).toList();

    }

    @Override
    public List<NamedXContentRegistry.Entry> getNamedXContent() {
        return Stream.of(
            List.of(
                new NamedXContentRegistry.Entry(
                    Metadata.ProjectCustom.class,
                    new ParseField(ModelRegistryClusterStateMetadata.TYPE),
                    ModelRegistryClusterStateMetadata::fromXContent
                ),
                new NamedXContentRegistry.Entry(
                    Metadata.ProjectCustom.class,
                    new ParseField(ClearInferenceEndpointCacheAction.InvalidateCacheMetadata.NAME),
                    ClearInferenceEndpointCacheAction.InvalidateCacheMetadata::fromXContent
                )
            ),
            AuthorizationTaskExecutor.getNamedXContentParsers(),
            CCMEnablementService.getNamedXContentParsers()
        ).flatMap(List::stream).toList();
    }

    @Override
    public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
        return List.of(
            createInferenceIndexDescriptor(getIndexSettings()),
            createInferenceSecretsIndexDescriptor(),
            createCCMIndexDescriptor()
        );
    }

    /**
     * Creates the descriptor for the inference system index
     * @param indexSettings the index settings
     * @return the descriptor
     */
    public static SystemIndexDescriptor createInferenceIndexDescriptor(Settings indexSettings) {
        SystemIndexDescriptor.Builder builder = SystemIndexDescriptor.builder()
            .setType(SystemIndexDescriptor.Type.INTERNAL_MANAGED)
            .setIndexPattern(InferenceIndex.INDEX_PATTERN)
            .setAliasName(InferenceIndex.INDEX_ALIAS)
            .setPrimaryIndex(InferenceIndex.INDEX_NAME)
            .setDescription(INFERENCE_INDEX_DESCRIPTION)
            .setSettings(indexSettings)
            .setOrigin(ClientHelper.INFERENCE_ORIGIN);

        SystemIndexDescriptor v1 = builder.setMappings(InferenceIndex.mappingsV1()).build();
        SystemIndexDescriptor v2 = builder.setMappings(InferenceIndex.mappingsV2()).build();
        SystemIndexDescriptor v3 = builder.setMappings(InferenceIndex.mappingsV3()).build();
        return builder.setMappings(InferenceIndex.mappingsV4()).setPriorSystemIndexDescriptors(List.of(v1, v2, v3)).build();
    }

    private SystemIndexDescriptor createInferenceSecretsIndexDescriptor() {
        return SystemIndexDescriptor.builder()
            .setType(SystemIndexDescriptor.Type.INTERNAL_MANAGED)
            .setIndexPattern(InferenceSecretsIndex.INDEX_PATTERN)
            .setPrimaryIndex(InferenceSecretsIndex.INDEX_NAME)
            .setDescription("Contains inference service secrets")
            .setMappings(InferenceSecretsIndex.mappings())
            .setSettings(getSecretsIndexSettings())
            .setOrigin(ClientHelper.INFERENCE_ORIGIN)
            .setNetNew()
            .build();
    }

    private static SystemIndexDescriptor createCCMIndexDescriptor() {
        return SystemIndexDescriptor.builder()
            .setType(SystemIndexDescriptor.Type.INTERNAL_MANAGED)
            .setIndexPattern(CCMIndex.INDEX_PATTERN)
            .setPrimaryIndex(CCMIndex.INDEX_NAME)
            .setDescription("Contains Elastic Inference Service Cloud Connected Mode settings")
            .setMappings(CCMIndex.mappings())
            .setSettings(CCMIndex.settings())
            .setOrigin(ClientHelper.INFERENCE_ORIGIN)
            .setNetNew()
            .build();
    }

    // Overridable for tests
    protected Settings getIndexSettings() {
        return InferenceIndex.settings();
    }

    // Overridable for tests
    protected Settings getSecretsIndexSettings() {
        return InferenceSecretsIndex.settings();
    }

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settingsToUse) {
        return List.of(inferenceUtilityExecutor(), inferenceResponseExecutor());
    }

    private static ExecutorBuilder<?> inferenceUtilityExecutor() {
        return new ScalingExecutorBuilder(
            UTILITY_THREAD_POOL_NAME,
            0,
            10,
            TimeValue.timeValueMinutes(10),
            false,
            "xpack.inference.utility_thread_pool"
        );
    }

    private static ExecutorBuilder<?> inferenceResponseExecutor() {
        return new ScalingExecutorBuilder(
            INFERENCE_RESPONSE_THREAD_POOL_NAME,
            0,
            10,
            TimeValue.timeValueMinutes(10),
            false,
            "xpack.inference.inference_response_thread_pool"
        );
    }

    @Override
    public List<Setting<?>> getSettings() {
        List<Setting<?>> settings = new ArrayList<>(getClusterSettings());
        settings.add(SemanticTextFieldMapper.INDEX_SEMANTIC_TEXT_DEFAULT_INFERENCE_ID);
        return Collections.unmodifiableList(settings);
    }

    public static Set<Setting<?>> getClusterSettings() {
        Set<Setting<?>> settings = new HashSet<>();
        settings.addAll(HttpSettings.getSettingsDefinitions());
        settings.addAll(HttpClientManager.getSettingsDefinitions());
        settings.addAll(ThrottlerManager.getSettingsDefinitions());
        settings.addAll(RetrySettings.getSettingsDefinitions());
        settings.addAll(Truncator.getSettingsDefinitions());
        settings.addAll(RecursiveChunkingSettings.getSettingsDefinitions());
        settings.addAll(RequestExecutorServiceSettings.getSettingsDefinitions());
        settings.add(SKIP_VALIDATE_AND_START);
        settings.add(INDICES_INFERENCE_BATCH_SIZE);
        settings.add(INDICES_INFERENCE_MAX_BINARY_INPUT_SIZE);
        settings.add(INFERENCE_QUERY_TIMEOUT);
        settings.addAll(InferenceEndpointRegistry.getSettingsDefinitions());
        settings.addAll(ElasticInferenceServiceSettings.getSettingsDefinitions());
        settings.addAll(CCMSettings.getSettingsDefinitions());
        settings.addAll(CCMCache.getSettingsDefinitions());
        settings.addAll(OAuth2TokenCache.getSettingsDefinitions());
        settings.addAll(OAuth2ClusterSettings.getSettingsDefinitions());
        return Collections.unmodifiableSet(settings);
    }

    @Override
    public String getFeatureName() {
        return "inference_plugin";
    }

    @Override
    public String getFeatureDescription() {
        return "Inference plugin for managing inference services and inference";
    }

    @Override
    public void close() {
        var serviceComponentsRef = serviceComponents.get();
        var throttlerToClose = serviceComponentsRef != null ? serviceComponentsRef.throttlerManager() : null;

        // The services close the http client managers, which stops the connection pools from being reported. The pool metrics are
        // closed after them to remove the gauges from the meter registry.
        IOUtils.closeWhileHandlingException(inferenceServiceRegistry.get(), throttlerToClose, httpConnectionPoolMetrics.get());
    }

    @Override
    public Map<String, MetadataFieldMapper.TypeParser> getMetadataMappers() {
        return Map.of(SemanticInferenceMetadataFieldsMapper.NAME, SemanticInferenceMetadataFieldsMapper.PARSER);
    }

    // Overridable for tests
    protected Supplier<ModelRegistry> getModelRegistry() {
        return modelRegistry::get;
    }

    @Override
    public Map<String, Mapper.TypeParser> getMappers() {
        Map<String, Mapper.TypeParser> mappers = new HashMap<>();
        mappers.put(SemanticTextFieldMapper.CONTENT_TYPE, SemanticTextFieldMapper.parser(getModelRegistry()));
        mappers.put(OffsetSourceFieldMapper.CONTENT_TYPE, OffsetSourceFieldMapper.PARSER);
        mappers.put(SemanticFieldMapper.CONTENT_TYPE, SemanticFieldMapper.parser(getModelRegistry()));
        return Collections.unmodifiableMap(mappers);
    }

    @Override
    public Collection<MappedActionFilter> getMappedActionFilters() {
        return singletonList(shardBulkInferenceActionFilter.get());
    }

    @Override
    public List<QuerySpec<?>> getQueries() {
        return List.of(new QuerySpec<>(SemanticQueryBuilder.NAME, SemanticQueryBuilder::new, SemanticQueryBuilder::fromXContent));
    }

    @Override
    public List<QueryVectorBuilderSpec<?>> getQueryVectorBuilders() {
        return List.of(
            new QueryVectorBuilderSpec<>(
                EmbeddingQueryVectorBuilder.NAME,
                EmbeddingQueryVectorBuilder::new,
                EmbeddingQueryVectorBuilder.PARSER
            )
        );
    }

    @Override
    public List<QueryRewriteInterceptor> getQueryRewriteInterceptors() {
        return List.of(
            new SemanticKnnVectorQueryRewriteInterceptor(),
            new SemanticMatchQueryRewriteInterceptor(),
            new SemanticSparseVectorQueryRewriteInterceptor()
        );
    }

    @Override
    public List<RetrieverSpec<?>> getRetrievers() {
        return List.of(
            new RetrieverSpec<>(
                new ParseField(TextSimilarityRankBuilder.NAME),
                (parser, context) -> TextSimilarityRankRetrieverBuilder.fromXContent(parser, context, getLicenseState())
            ),
            new RetrieverSpec<>(new ParseField(RandomRankBuilder.NAME), RandomRankRetrieverBuilder::fromXContent)
        );
    }

    @Override
    public Map<String, Highlighter> getHighlighters() {
        return Map.of(SemanticTextHighlighter.NAME, new SemanticTextHighlighter());
    }

    @Override
    public void onNodeStarted() {
        var registry = inferenceServiceRegistry.get();

        if (registry != null) {
            registry.onNodeStarted();
        }
    }

    @Override
    public Collection<RestHeaderDefinition> getRestHeaders() {
        return InferenceContext.WIRE_LAYOUT.stream()
            .map(field -> new RestHeaderDefinition(field.httpHeader(), field.allowsMultipleRestValues()))
            .toList();
    }

    @Override
    public Collection<String> getTaskHeaders() {
        // Task headers are exposed through the tasks API. The trace, user, and space ids are left out on purpose.
        return Stream.of(Field.PRODUCT_USE_CASE, Field.PRODUCT_SOLUTION, Field.PRODUCT_FEATURE, Field.INTERACTION_ID)
            .map(Field::httpHeader)
            .toList();
    }

    protected SSLService getSslService() {
        return XPackPlugin.getSharedSslService();
    }

    protected XPackLicenseState getLicenseState() {
        return XPackPlugin.getSharedLicenseState();
    }
}

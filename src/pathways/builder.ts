import { type AnyZodObject, z } from "zod"
import type { WebhookBuilder as WebhookBuilderType, WebhookSendOptions } from "@flowcore/sdk-transformer-core"
import { fileTypeFromBuffer } from "file-type"
import { Subject } from "rxjs"
import { WebhookBuilder } from "../compatibility/flowcore-transformer-core.sdk.ts"
import type { FlowcoreEvent } from "../contracts/event.ts"
import { InternalPathwayState } from "./internal-pathway.state.ts"
import type { Logger } from "./logger.ts"
import { NoopLogger } from "./logger.ts"
import { readRedeliveryEvents, redeliveryConfig, type RedeliveryOutcome } from "./redelivery.ts"
import { CommandPoller, type PendingCommand } from "./command-poller.ts"
import type {
  EventMetadata,
  PathwayContract,
  PathwayDeliveryStore,
  PathwayKey,
  PathwayState,
  PathwayWriteOptions,
  SendFilehook,
  SendWebhook,
  SendWebhookBatch,
  WritablePathway,
} from "./types.ts"
import type { PathwayClusterOptions } from "./cluster/types.ts"
import { ClusterManager } from "./cluster/cluster-manager.ts"
import type { AutoProvisionConfig, PathwayPumpOptions, PumpState } from "./pump/types.ts"
import { parsePumpTarget, PathwayPump, pumpFilterFromTargets } from "./pump/pathway-pump.ts"
import {
  PathwayProvisioner,
  type ProvisionerRegistration,
  type ProvisionFailureConfig,
  type ProvisionFailureMode,
} from "./provisioner.ts"
import {
  getProvisionErrorStatus,
  type ProvisionRetryConfig,
  type ResolvedProvisionRetryConfig,
  resolveProvisionConcurrency,
  resolveProvisionRetryConfig,
  retryProvisionOperation,
} from "./provisioning-execution.ts"

export type { AutoProvisionConfig } from "./pump/types.ts"

/**
 * Defaults for each auto-provisioning stage — resources on, pathway registration off.
 *
 * These defaults deliberately skip the by-name pathway upsert so most deployments don't
 * accidentally hit the control plane at startup; opt in via `autoProvision.pathway: true`.
 */
const DEFAULT_AUTO_PROVISION: Required<AutoProvisionConfig> = {
  dataCore: true,
  flowType: true,
  eventType: true,
  pathway: false,
}

/**
 * Resolve a user-supplied `autoProvision` / `defaultAutoProvision` value into a fully
 * populated `Required<AutoProvisionConfig>`.
 *
 * Resolution rules (first match wins):
 *  1. `autoProvision` object   → merge with `DEFAULT_AUTO_PROVISION`
 *  2. `autoProvision` boolean  → `true` → defaults; `false` → all-false
 *  3. `defaultAutoProvision === false` → all-false
 *  4. otherwise → `DEFAULT_AUTO_PROVISION`
 */
function resolveAutoProvision(
  autoProvision: boolean | AutoProvisionConfig | undefined,
  defaultAutoProvision?: boolean,
): Required<AutoProvisionConfig> {
  if (typeof autoProvision === "object" && autoProvision !== null) {
    return { ...DEFAULT_AUTO_PROVISION, ...autoProvision }
  }
  if (autoProvision === true) {
    return { ...DEFAULT_AUTO_PROVISION }
  }
  if (autoProvision === false) {
    return { dataCore: false, flowType: false, eventType: false, pathway: false }
  }
  if (defaultAutoProvision === false) {
    return { dataCore: false, flowType: false, eventType: false, pathway: false }
  }
  return { ...DEFAULT_AUTO_PROVISION }
}
import {
  AUDIT_ENTITY_ID,
  AUDIT_ENTITY_TYPE,
  AUDIT_MODE,
  AUDIT_ON_BEHALF_OF_ID,
  AUDIT_ON_BEHALF_OF_TYPE,
  AUDIT_SESSION_ID,
  AUDIT_SYSTEM_MODE,
  AUDIT_USER_MODE,
} from "./constants.ts"
import { FileEventSchema, FileInputSchema, InMemoryPathwayDeliveryStore } from "./types.ts"
import type { Buffer } from "node:buffer"
import process from "node:process"
import {
  createPathwayEncryptionProvider,
  decryptPayloadEnvelope,
  encryptPayloadEnvelope,
  getPathwayEncryptionKeyId,
  PATHWAY_ENCRYPTED_METADATA_KEY,
  PATHWAY_ENCRYPTION_KEY_ID_METADATA_KEY,
  PATHWAY_ENCRYPTION_SCHEME,
  PATHWAY_ENCRYPTION_SCHEME_METADATA_KEY,
  type PathwayEncryptionConfig,
  type PathwayEncryptionProvider,
  stripPathwayEncryptionMetadata,
} from "./encryption.ts"
import {
  buildChunkParts,
  type ChunkEnvelope,
  DEFAULT_MAX_EVENT_BYTES,
  DEFAULT_PART_BUDGET_BYTES,
  hasChunkedMetadata,
  joinChunkParts,
  MAX_WEBHOOK_SPLIT_BYTES,
  parseChunkEnvelope,
  PATHWAY_ALLOW_SPLITTING_METADATA_KEY,
  PATHWAY_CHUNKED_METADATA_KEY,
  type PathwayChunkingConfig,
  type ResolvedPathwayChunkingConfig,
  resolvePathwayChunkingConfig,
  serializedByteLength,
  stripPathwayChunkMetadata,
} from "./chunking.ts"
import type { PathwayChunkStore } from "./types.ts"

/**
 * Default timeout for pathway processing in milliseconds (10 seconds)
 */
const DEFAULT_PATHWAY_TIMEOUT_MS = 10000

/**
 * Default maximum number of retry attempts for failed pathway processing
 */
const DEFAULT_MAX_RETRIES = 3

/**
 * Default delay between retry attempts in milliseconds
 */
const DEFAULT_RETRY_DELAY_MS = 500

/**
 * Default TTL for session-specific user resolvers in milliseconds (10seconds)
 */
const DEFAULT_SESSION_USER_RESOLVER_TTL_MS = 10 * 1000

function normalizeRuntimeEnv(runtimeEnv?: string): PathwayRuntimeEnv {
  switch (runtimeEnv) {
    case "development":
    case "production":
    case "test":
      return runtimeEnv
    default:
      return "development"
  }
}

/**
 * Defines the mode for auditing pathway operations
 * - "user": Normal user-initiated operations
 * - "system": System-initiated operations on behalf of a user
 */
export type AuditMode = "user" | "system"

/**
 * Handler function for auditing pathway events
 * @param path The pathway path being audited
 * @param event The event data being processed
 */
export type AuditHandler = (path: string, event: FlowcoreEvent) => void

/**
 * Represents an entity that can be used for audit purposes
 * @property entityId The unique identifier for the entity
 * @property entityType The type of entity (e.g., "user" or "key")
 */
export type UserResolverEntity = {
  entityId: string
  entityType: "user" | "key"
}

/**
 * Async function that resolves to the current user ID
 * Used for audit functionality to track which user initiated an action
 */
export type UserIdResolver = () => Promise<UserResolverEntity> | UserResolverEntity

/**
 * Extended webhook send options with additional audit-specific options
 */
export interface AuditWebhookSendOptions extends WebhookSendOptions {
  /**
   * Custom HTTP headers to include with the webhook request
   */
  headers?: Record<string, string>
}

/**
 * Represents the set log level for different internal log messages
 * @property debug Log level for debug messages
 * @property info Log level for info messages
 * @property warn Log level for warn messages
 * @property error Log level for error messages
 */
export type LogLevel = keyof Pick<Logger, "debug" | "info" | "warn" | "error">

/**
 * Configuration for log levels used by PathwaysBuilder for various operations.
 *
 * @property writeSuccess Log level used when a write operation is successful. Defaults to 'info'.
 * @property pulseSuccess Log level used when a pulse is successfully sent. Defaults to 'debug'.
 * @property pulseFailure Log level used when a pulse emission fails. Defaults to 'warn'.
 * @property provisionSuccess Log level used when virtual pathway provisioning succeeds. Defaults to 'info'.
 * @property provisionFailure Log level used when virtual pathway provisioning fails. Defaults to 'error'.
 */
export type LogLevelConfig = {
  writeSuccess?: LogLevel
  pulseSuccess?: LogLevel
  pulseFailure?: LogLevel
  provisionSuccess?: LogLevel
  provisionFailure?: LogLevel
}

/**
 * Internal log level configuration that ensures all properties are defined
 */
type InternalLogLevelConfig = Required<LogLevelConfig>

export type PathwayRuntimeEnv = "development" | "production" | "test"

export type PathwayMode = "virtual" | "managed"

export interface ManagedPathwayConfig {
  endpointUrl: string
  authHeaders?: Record<string, string>
  sizeClass?: "small" | "medium" | "high"
}

export interface PathwaysBuilderConfig {
  baseUrl: string
  /** Pump read URL: omit to reuse baseUrl, null for SDK service hosts, or a separate proxy URL. */
  pumpBaseUrl?: string | null
  tenant: string
  dataCore: string
  apiKey: string
  pathwayTimeoutMs?: number
  logger?: Logger
  enableSessionUserResolvers?: boolean
  overrideSessionUserResolvers?: SessionUserResolver
  logLevel?: LogLevelConfig
  dataCoreDescription?: string
  dataCoreAccessControl?: string
  dataCoreDeleteProtection?: boolean
  /** Stable tenant-scoped name used to register and look up the pathway. */
  pathwayName?: string
  /** Initial display metadata can be supplied as the name and description labels. */
  pathwayLabels?: Record<string, string>
  /** @deprecated No longer used — virtual pathway commands are now poll-based */
  advertisedUrl?: string
  /** @deprecated No longer used — virtual pathway commands are now poll-based */
  resetSecret?: string
  /** @deprecated No longer used — virtual pathway commands are now poll-based */
  resetPath?: string
  pulseUrl?: string
  pulseIntervalMs?: number
  commandPollingIntervalMs?: number
  runtimeEnv?: PathwayRuntimeEnv
  pathwayMode?: PathwayMode
  /**
   * Escape hatch for local control-plane work. When `runtimeEnv` is `"development"` the
   * by-name pathway upsert is skipped even with `autoProvision.pathway: true`, because a
   * pathway instance is a shared control-plane resource that every developer boot would
   * create, pulse, and receive restart commands for. Set this to `true` to register anyway.
   *
   * Registering from development logs a warning on every boot. Default: `false`.
   */
  allowDevelopmentPathwayRegistration?: boolean
  /**
   * Granular auto-provisioning toggles. Omitted fields fall back to resources-on,
   * pathway-off defaults — see `AutoProvisionConfig`.
   */
  autoProvision?: AutoProvisionConfig
  /**
   * @deprecated Prefer `autoProvision`. Mapping:
   *  - `true`  → `{ dataCore: true,  flowType: true,  eventType: true,  pathway: false }`
   *  - `false` → `{ dataCore: false, flowType: false, eventType: false, pathway: false }`
   */
  defaultAutoProvision?: boolean
  /**
   * Controls whether provisioning failures throw or are only logged.
   *
   * Defaults:
   * - check failures: log and continue, treated as possible Flowcore outages
   * - apply failures: throw, so real provisioning failures fail loud
   *
   * Passing `"throw"` or `"continue"` applies that mode to both categories.
   */
  provisionFailure?: ProvisionFailureMode | ProvisionFailureConfig
  /** Maximum number of sibling resource operations run at once. Default: 4. */
  provisionConcurrency?: number
  /** Retry policy for transient provisioning requests. */
  provisionRetry?: ProvisionRetryConfig
  managedConfig?: ManagedPathwayConfig
  /**
   * Optional symmetric encryption for pathways marked with `encrypted`.
   *
   * When omitted, `mode: "none"`, or `mode: "symmetric"` without a key, encrypted
   * pathway payloads are left unchanged. When a symmetric key is supplied, the
   * full payload is AES-256-GCM encrypted on write and decrypted before
   * process-time schema validation and handlers.
   */
  encryption?: PathwayEncryptionConfig
  /**
   * Byte budgets for automatic splitting of oversized events.
   *
   * Flowcore rejects an event whose payload exceeds 64 000 bytes. Chunking is
   * off until a chunk store is configured with `withPathwayChunkStore()`. With
   * a store, `write()` splits such a payload into part events and `process()`
   * reassembles them through the store before validation, cluster routing and
   * handlers. Set `enabled: false` to keep chunking off even with a store.
   */
  chunking?: PathwayChunkingConfig
}

/**
 * SessionUserResolver is a key-value store for storing and retrieving UserIdResolver functions
 * with a TTL (time to live).
 *
 * This allows for session-specific user resolvers to be stored and reused across different
 * sessions or operations.
 */

export interface SessionUserResolver {
  /**
   * Retrieves a UserIdResolver from the session user resolver store
   * @param key The key to retrieve the UserIdResolver for
   * @returns The UserIdResolver or undefined if it doesn't exist
   */
  get(key: string): Promise<UserIdResolver | undefined> | UserIdResolver | undefined

  /**
   * Stores a UserIdResolver in the session user resolver store
   * @param key The key to store the UserIdResolver under
   * @param value The UserIdResolver to store
   * @param ttlMs The time to live for the UserIdResolver in milliseconds
   */
  set(key: string, value: UserIdResolver, ttlMs: number): Promise<void> | void
}

/**
 * SessionUserResolver implementation that uses a Map to store UserIdResolver functions
 * with a TTL (time to live).
 */
export class SessionUser implements SessionUserResolver {
  /**
   * The underlying Map that stores UserIdResolver functions and their timeouts
   * Using unknown for timeout to support both Node.js and Deno timer types
   */
  private store: Map<string, { value: UserIdResolver; timeout: unknown }>

  /**
   * Creates a new SessionUser instance
   */
  constructor() {
    this.store = new Map()
  }

  /**
   * Retrieves a UserIdResolver from the session user resolver store
   * @param key The key to retrieve the UserIdResolver for
   * @returns The UserIdResolver or undefined if it doesn't exist
   */
  get(key: string): UserIdResolver | undefined {
    const entry = this.store.get(key)
    if (!entry) {
      return undefined
    }
    return entry.value as UserIdResolver
  }

  /**
   * Stores a UserIdResolver in the session user resolver store
   * @param key The key to store the UserIdResolver under
   * @param value The UserIdResolver to store
   * @param ttlMs The time to live for the UserIdResolver in milliseconds
   * @default 5 minutes
   */
  set(key: string, value: UserIdResolver, ttlMs = 1000 * 60 * 5): void {
    // Clear any existing timeout for this key
    const existingEntry = this.store.get(key)
    if (existingEntry) {
      clearTimeout(existingEntry.timeout as number)
    }

    // Set up new timeout
    const timeout = setTimeout(() => {
      this.store.delete(key)
    }, ttlMs)

    // Store the new value and its timeout
    this.store.set(key, { value, timeout })
  }
}

/**
 * Main builder class for creating and managing Flowcore pathways
 *
 * The PathwaysBuilder provides an interface for:
 * - Registering pathways with type-safe schemas
 * - Handling events sent to pathways
 * - Writing data to pathways
 * - Managing event processing and retries
 * - Observing event lifecycle (before/after/error)
 * - Audit logging of pathway operations
 *
 * @template TPathway Record type that maps pathway keys to their payload types
 * @template TWritablePaths Union type of pathway keys that can be written to
 */
export class PathwaysBuilder<
  // deno-lint-ignore ban-types
  TPathway extends Record<string, { input: unknown; output: unknown }> = {},
  TWritablePaths extends keyof TPathway = never,
> {
  private readonly pathways: TPathway = {} as TPathway
  private readonly handlers: Record<keyof TPathway, (event: FlowcoreEvent) => Promise<void> | void> = {} as Record<
    keyof TPathway,
    (event: FlowcoreEvent) => Promise<void> | void
  >
  private readonly beforeObservable: Record<keyof TPathway, Subject<FlowcoreEvent>> = {} as Record<
    keyof TPathway,
    Subject<FlowcoreEvent>
  >
  private readonly afterObservers: Record<keyof TPathway, Subject<FlowcoreEvent>> = {} as Record<
    keyof TPathway,
    Subject<FlowcoreEvent>
  >
  private readonly errorObservers: Record<keyof TPathway, Subject<{ event: FlowcoreEvent; error: Error }>> =
    {} as Record<
      keyof TPathway,
      Subject<{ event: FlowcoreEvent; error: Error }>
    >
  private readonly globalErrorSubject = new Subject<{ pathway: string; event: FlowcoreEvent; error: Error }>()
  private readonly writers: Record<TWritablePaths, (SendWebhook<TPathway[TWritablePaths]["output"]> | SendFilehook)> =
    {} as Record<
      TWritablePaths,
      (SendWebhook<TPathway[TWritablePaths]["output"]> | SendFilehook)
    >
  private readonly batchWriters: Record<TWritablePaths, SendWebhookBatch<TPathway[TWritablePaths]["output"]>> =
    {} as Record<
      TWritablePaths,
      SendWebhookBatch<TPathway[TWritablePaths]["output"]>
    >
  private readonly fileWriters: Record<TWritablePaths, SendFilehook> = {} as Record<
    TWritablePaths,
    SendFilehook
  >
  private readonly schemas: Record<keyof TPathway, AnyZodObject> = {} as Record<keyof TPathway, AnyZodObject>
  private readonly inputSchemas: Record<keyof TPathway, AnyZodObject> = {} as Record<keyof TPathway, AnyZodObject>
  private readonly writable: Record<keyof TPathway, boolean> = {} as Record<keyof TPathway, boolean>
  private readonly subscribed: Record<keyof TPathway, boolean> = {} as Record<keyof TPathway, boolean>
  private readonly pumpGroups: Record<keyof TPathway, string> = {} as Record<keyof TPathway, string>
  private readonly encryptedPathways: Record<keyof TPathway, boolean> = {} as Record<keyof TPathway, boolean>
  private readonly timeouts: Record<keyof TPathway, number> = {} as Record<keyof TPathway, number>
  private readonly maxRetries: Record<keyof TPathway, number> = {} as Record<keyof TPathway, number>
  private readonly retryDelays: Record<keyof TPathway, number> = {} as Record<keyof TPathway, number>
  private readonly filePathways: Set<keyof TPathway> = new Set()
  private readonly webhookBuilderFactory: () => WebhookBuilderType
  private pathwayState: PathwayState = new InternalPathwayState()
  private chunkStore: PathwayChunkStore | null = null
  private deliveryStore: PathwayDeliveryStore = new InMemoryPathwayDeliveryStore()
  private readonly chunking: ResolvedPathwayChunkingConfig
  private pathwayTimeoutMs: number = DEFAULT_PATHWAY_TIMEOUT_MS

  // Audit-related properties
  private auditHandler?: AuditHandler
  private userIdResolver?: UserIdResolver

  // Session-specific user resolvers
  private readonly sessionUserResolvers: SessionUserResolver | null = null

  // Logger instance (but not using it yet due to TypeScript errors)
  private readonly logger: Logger
  private readonly encryptionProvider: PathwayEncryptionProvider | null

  // Configuration values needed for cloning
  private readonly baseUrl: string
  private readonly pumpBaseUrl?: string | null
  private readonly tenant: string
  private readonly dataCore: string
  private readonly apiKey: string
  private readonly logLevel: InternalLogLevelConfig

  // Provisioning descriptions
  private readonly flowTypeDescriptions: Map<string, string> = new Map()
  private readonly eventTypeDescriptions: Map<string, string> = new Map()
  private readonly dataCoreDescription?: string
  private readonly dataCoreAccessControl: string
  private readonly dataCoreDeleteProtection: boolean
  private readonly provisionFailure?: ProvisionFailureMode | ProvisionFailureConfig
  private readonly provisionConcurrency: number
  private readonly provisionRetry: ResolvedProvisionRetryConfig

  // Virtual pathway auto-provisioning
  private readonly pathwayName?: string
  private readonly pathwayLabels?: Record<string, string>
  private readonly pulseUrl: string
  private readonly pulseIntervalMs: number
  private readonly commandPollingIntervalMs: number
  private readonly runtimeEnv: PathwayRuntimeEnv
  private readonly pathwayMode: PathwayMode
  private readonly allowDevelopmentPathwayRegistration: boolean
  private readonly autoProvision: Required<AutoProvisionConfig>
  private readonly managedConfig?: ManagedPathwayConfig
  private pathwayId?: string

  // Cluster + pump + command poller
  private clusterManager: ClusterManager | null = null
  private pathwayPump: PathwayPump | null = null
  private commandPoller: CommandPoller | null = null
  private clusterBypassProcess = false
  private currentPumpProvisionsPathway = false
  private currentPumpUsesExplicitPulse = false
  private currentPumpUsesAutoPulse = false
  // Bumped on every leadership change so a stale bootstrap retry loop stops.
  private leadershipGeneration = 0
  // Backoff between leader bootstrap attempts; the last delay repeats.
  private leaderBootstrapRetryDelaysMs = [1_000, 2_000, 5_000, 10_000, 30_000]

  /**
   * Creates a new PathwaysBuilder instance
   * @param options Configuration options for the PathwaysBuilder
   * @param options.baseUrl The base URL for the Flowcore API
   * @param options.tenant The tenant name
   * @param options.dataCore The data core name
   * @param options.apiKey The API key for authentication
   * @param options.pathwayTimeoutMs Optional timeout for pathway processing in milliseconds
   * @param options.logger Optional logger instance
   * @param options.enableSessionUserResolvers Whether to enable session user resolvers
   * @param options.overrideSessionUserResolvers Optional SessionUserResolver instance to override the default
   * @param options.logLevel Optional configuration for log levels
   * @param options.logLevel.writeSuccess Log level for write success messages ('info' or 'debug'). Defaults to 'info'.
   */
  constructor({
    baseUrl,
    pumpBaseUrl,
    tenant,
    dataCore,
    apiKey,
    pathwayTimeoutMs,
    logger,
    enableSessionUserResolvers,
    overrideSessionUserResolvers,
    logLevel,
    dataCoreDescription,
    dataCoreAccessControl,
    dataCoreDeleteProtection,
    pathwayName,
    pathwayLabels,
    advertisedUrl: _advertisedUrl,
    resetSecret: _resetSecret,
    resetPath: _resetPath,
    pulseUrl,
    pulseIntervalMs,
    commandPollingIntervalMs,
    runtimeEnv,
    pathwayMode,
    allowDevelopmentPathwayRegistration,
    autoProvision,
    defaultAutoProvision,
    provisionFailure,
    provisionConcurrency,
    provisionRetry,
    managedConfig,
    encryption,
    chunking,
  }: PathwaysBuilderConfig) {
    // Initialize logger (use NoopLogger if none provided)
    this.logger = logger ?? new NoopLogger()

    // Initialize log levels with defaults
    this.logLevel = {
      writeSuccess: logLevel?.writeSuccess ?? "info",
      pulseSuccess: logLevel?.pulseSuccess ?? "debug",
      pulseFailure: logLevel?.pulseFailure ?? "warn",
      provisionSuccess: logLevel?.provisionSuccess ?? "info",
      provisionFailure: logLevel?.provisionFailure ?? "error",
    }

    // Store configuration values for cloning
    this.baseUrl = baseUrl
    this.pumpBaseUrl = pumpBaseUrl
    this.tenant = tenant
    this.dataCore = dataCore
    this.apiKey = apiKey

    // Store provisioning config
    this.dataCoreDescription = dataCoreDescription
    this.dataCoreAccessControl = dataCoreAccessControl ?? "private"
    this.dataCoreDeleteProtection = dataCoreDeleteProtection ?? false
    this.provisionFailure = provisionFailure
    this.provisionConcurrency = resolveProvisionConcurrency(provisionConcurrency)
    this.provisionRetry = resolveProvisionRetryConfig(provisionRetry)
    this.encryptionProvider = createPathwayEncryptionProvider(encryption)
    this.chunking = resolvePathwayChunkingConfig(chunking)

    // Store virtual pathway auto-provisioning config
    this.pathwayName = pathwayName
    this.pathwayLabels = pathwayLabels
    this.pulseUrl = pulseUrl ?? "https://data-pathways.api.flowcore.io"
    this.pulseIntervalMs = pulseIntervalMs ?? 30_000
    this.commandPollingIntervalMs = commandPollingIntervalMs ?? 5_000
    this.runtimeEnv = normalizeRuntimeEnv(runtimeEnv ?? process.env.NODE_ENV)
    // Env-aware default: production → "managed" (control-plane delivery, serverless-safe),
    // development/test → "virtual" (single-instance local pump).
    this.pathwayMode = pathwayMode ?? (this.runtimeEnv === "production" ? "managed" : "virtual")
    this.allowDevelopmentPathwayRegistration = allowDevelopmentPathwayRegistration ?? false
    this.autoProvision = resolveAutoProvision(autoProvision, defaultAutoProvision)
    this.managedConfig = managedConfig

    if (enableSessionUserResolvers) {
      this.sessionUserResolvers = overrideSessionUserResolvers ?? new SessionUser()
    }

    this.logger.debug("Initializing PathwaysBuilder", {
      baseUrl,
      tenant,
      dataCore,
      pathwayTimeoutMs,
      runtimeEnv: this.runtimeEnv,
      pathwayMode: this.pathwayMode,
      autoProvision: this.autoProvision,
    })

    this.webhookBuilderFactory = new WebhookBuilder({
      baseUrl,
      tenant,
      dataCore,
      apiKey,
    })
      .withRetry({
        maxAttempts: 5,
        attemptDelayMs: 250,
      })
      .factory()

    if (pathwayTimeoutMs) {
      this.pathwayTimeoutMs = pathwayTimeoutMs
    }
  }

  /**
   * Configures the PathwaysBuilder to use a custom pathway state implementation
   * @param state The PathwayState implementation to use
   * @returns The PathwaysBuilder instance with custom state configured
   */
  withPathwayState(state: PathwayState): PathwaysBuilder<TPathway, TWritablePaths> {
    this.logger.debug("Setting custom pathway state")
    this.pathwayState = state
    return this as PathwaysBuilder<TPathway, TWritablePaths>
  }

  /**
   * Enables automatic chunking of oversized events by configuring the store that collects
   * parts until they can be reassembled.
   *
   * Without a store, chunking is off: an oversized write fails with the Flowcore size error,
   * and a received part event throws. Use `createPostgresPathwayChunkStore()` whenever more
   * than one instance consumes the same pathways. `InternalPathwayChunkStore` is in-memory and
   * only suitable for a single process.
   * @param store The PathwayChunkStore implementation to use
   * @returns The PathwaysBuilder instance with the chunk store configured
   */
  /**
   * Configure where a delivery pause is stored.
   *
   * A pause issued by the control plane must outlive the process. The default store is
   * IN MEMORY, so a redeploy or a leader change brings the pathway back delivering with
   * no operator action. Pass a durable implementation before relying on a pause in
   * production — for example {@link PostgresPathwayDeliveryStore}.
   */
  withPathwayDeliveryStore(store: PathwayDeliveryStore): PathwaysBuilder<TPathway, TWritablePaths> {
    this.deliveryStore = store
    return this
  }

  withPathwayChunkStore(store: PathwayChunkStore): PathwaysBuilder<TPathway, TWritablePaths> {
    this.logger.debug("Setting custom pathway chunk store")
    this.chunkStore = store
    return this as PathwaysBuilder<TPathway, TWritablePaths>
  }

  /**
   * Configures the PathwaysBuilder to use audit functionality
   * @param handler The handler function that receives pathway and event information
   * @returns The PathwaysBuilder instance with audit configured
   */
  withAudit(handler: AuditHandler): PathwaysBuilder<TPathway, TWritablePaths> {
    this.logger.debug("Configuring audit functionality")
    this.auditHandler = handler
    return this as PathwaysBuilder<TPathway, TWritablePaths>
  }

  /**
   * Configures the PathwaysBuilder to use a custom user ID resolver
   * @param resolver The resolver function that resolves to the current user ID
   * @returns The PathwaysBuilder instance with custom user ID resolver configured
   */
  withUserResolver(resolver: UserIdResolver): PathwaysBuilder<TPathway, TWritablePaths> {
    this.logger.debug("Configuring user resolver")
    this.userIdResolver = resolver
    return this as PathwaysBuilder<TPathway, TWritablePaths>
  }

  /**
   * Registers a user resolver for a specific session
   *
   * Session-specific user resolvers allow you to associate different user IDs with different
   * sessions, which is useful in multi-user applications or when tracking user actions across
   * different sessions.
   *
   * The resolver is stored in a key-value store with a TTL (time to live), and will be used
   * to resolve the user ID when operations are performed with the given session ID. If the resolver
   * expires, it will need to be registered again.
   *
   * This feature works in conjunction with the SessionPathwayBuilder to provide a complete
   * session management solution.
   *
   * @param sessionId The session ID to associate with this resolver
   * @param resolver The resolver function that resolves to the user ID for this session
   * @returns The PathwaysBuilder instance for chaining
   *
   * @throws Error if session user resolvers are not configured (sessionUserResolvers not provided in constructor)
   *
   * @example
   * ```typescript
   * // Register a resolver for a specific session
   * pathwaysBuilder.withSessionUserResolver("session-123", async () => {
   *   return "user-456"; // Return the user ID for this session
   * });
   *
   * // Use with SessionPathwayBuilder
   * const session = new SessionPathwayBuilder(pathwaysBuilder, "session-123");
   * await session.write("user/action", actionData);
   * // The user ID will be automatically included in the metadata
   * ```
   */
  withSessionUserResolver(
    sessionId: string,
    resolver: UserIdResolver,
  ): PathwaysBuilder<TPathway, TWritablePaths> {
    if (!this.sessionUserResolvers) {
      throw new Error("Session user resolvers not configured")
    }

    this.logger.debug("Configuring session-specific user resolver", { sessionId })
    this.sessionUserResolvers.set(sessionId, resolver, DEFAULT_SESSION_USER_RESOLVER_TTL_MS)
    return this as PathwaysBuilder<TPathway, TWritablePaths>
  }

  /**
   * Gets a user resolver for a specific session ID
   * @param sessionId The session ID to get the resolver for
   * @returns The resolver function for the session, or undefined if none exists
   */
  getSessionUserResolver(sessionId: string): UserIdResolver | undefined {
    if (!this.sessionUserResolvers) {
      return undefined
    }
    const resolver = this.sessionUserResolvers.get(sessionId)
    return resolver as UserIdResolver | undefined
  }

  /**
   * Process a pathway event with error handling and retries
   * @param pathway The pathway to process
   * @param data The event data to process
   * @returns Promise that resolves when processing is complete
   */
  public async process(pathway: keyof TPathway, data: FlowcoreEvent) {
    const pathwayStr = String(pathway)

    this.logger.debug(`Processing pathway event`, {
      pathway: pathwayStr,
      eventId: data.eventId,
    })

    if (!this.pathways[pathway]) {
      const error = `Pathway ${pathwayStr} not found`
      this.logger.error(error)
      throw new Error(error)
    }

    // Oversized events arrive as part events. Collect them; only the call that completes the
    // chunk (or retries its retained complete parts) continues with the logical event.
    // Reassembly happens before cluster routing, so a worker receives a plain event.
    if (hasChunkedMetadata(data.metadata)) {
      const envelope = parseChunkEnvelope(data.payload)
      if (envelope) {
        const completed = await this.collectChunkPart(pathway, data, envelope)
        if (!completed) {
          return
        }
        const processChunk = async () => {
          // Check under the lock: another delivery may have completed while this
          // consumer waited. Keep ordinary, non-chunked processing semantics unchanged.
          if (!await this.pathwayState.isProcessed(data.eventId)) {
            await this.processResolvedEvent(pathway, data)
          }
        }
        if (this.chunkStore?.withChunkLock) {
          await this.chunkStore.withChunkLock(completed.chunkId, processChunk)
        } else {
          await processChunk()
        }
        // Never acknowledge the completing part or delete retained parts on failure.
        // Cleanup runs outside the store lock to also support a one-connection pool.
        await this.finishChunk(completed.chunkId, completed.partEventIds)
        return
      }
    }

    await this.processResolvedEvent(pathway, data)
  }

  /**
   * Records one part of an oversized event.
   *
   * @returns `null` when the chunk is still incomplete (the part is stored and, unless it is
   * part 1, marked processed). When this part completes the chunk, `data` is mutated into the
   * reassembled logical event and the chunk id plus every part event id are returned.
   */
  private async collectChunkPart(
    pathway: keyof TPathway,
    data: FlowcoreEvent,
    envelope: { header: ChunkEnvelope["pathwaysChunk"]; data: string },
  ): Promise<{ chunkId: string; partEventIds: string[] } | null> {
    const pathwayStr = String(pathway)
    const { header } = envelope

    let slice = envelope.data
    if (this.shouldDecryptPathwayPayload(pathway, data.metadata)) {
      slice = this.decryptChunkSlice(pathway, slice, data.metadata)
    }

    this.logger.debug(`Collecting pathway chunk part`, {
      pathway: pathwayStr,
      eventId: data.eventId,
      chunkId: header.id,
      part: header.part,
      totalParts: header.totalParts,
    })

    if (!this.chunkStore) {
      throw new Error(
        `Pathway ${pathwayStr} received a chunked event but no chunk store is configured; ` +
          `call withPathwayChunkStore() on the consumer`,
      )
    }

    const result = await this.chunkStore.storePart({
      chunkId: header.id,
      part: header.part,
      totalParts: header.totalParts,
      digest: header.digest,
      data: slice,
      eventId: data.eventId,
    })

    const retainedComplete = result.status === "duplicate" &&
      result.parts?.length === header.totalParts && result.partEventIds?.length === header.totalParts
    if (result.status !== "complete" && !retainedComplete) {
      if (await this.pathwayState.isProcessed(data.eventId)) {
        // This may be ordinary replay of an incomplete/completed chunk, or loss of
        // retained parts after TTL. Do not claim expiry without a durable tombstone.
        this.logger.warn("Acknowledged pathway chunk replay is incomplete; remaining parts may need history replay", {
          pathway: pathwayStr,
          eventId: data.eventId,
          chunkId: header.id,
          part: header.part,
          totalParts: header.totalParts,
          storeStatus: result.status,
        })
      }
      // Part 1 carries the logical event id that writers wait on. It stays unprocessed until the
      // whole chunk has been handled, so a `write()` without fireAndForget blocks correctly.
      if (header.part !== 1) {
        await this.pathwayState.setProcessed(data.eventId)
      }
      return null
    }

    data.payload = joinChunkParts(result.parts ?? [], header.digest)
    data.eventId = result.partEventIds?.[0] ?? data.eventId
    // Both markers described the wire form. Drop them so the cluster re-entry into process()
    // neither tries to reassemble nor to decrypt again.
    data.metadata = stripPathwayEncryptionMetadata(stripPathwayChunkMetadata(data.metadata)) as typeof data.metadata

    this.logger.debug(`Reassembled pathway chunk`, {
      pathway: pathwayStr,
      chunkId: header.id,
      totalParts: header.totalParts,
      eventId: data.eventId,
    })

    return { chunkId: header.id, partEventIds: result.partEventIds ?? [] }
  }

  /**
   * Marks the remaining part events processed and removes the chunk from the store.
   * Part 1 is handled by the regular processing path (it is the logical event id).
   */
  private async finishChunk(chunkId: string, partEventIds: string[]): Promise<void> {
    await Promise.all(partEventIds.slice(1).map((eventId) => this.pathwayState.setProcessed(eventId)))
    try {
      await this.chunkStore?.deleteChunk(chunkId)
    } catch (error) {
      this.logger.warn(`Failed to delete reassembled pathway chunk; it will expire`, {
        chunkId,
        error: error instanceof Error ? error.message : String(error),
      })
    }
  }

  private decryptChunkSlice(pathway: keyof TPathway, slice: string, metadata: unknown): string {
    if (!this.encryptionProvider) {
      throw new Error(
        `Pathway ${String(pathway)} received encrypted chunk part but no symmetric encryption key is configured`,
      )
    }
    return this.encryptionProvider.decrypt(slice, getPathwayEncryptionKeyId(metadata))
  }

  /**
   * Runs the regular processing path for an event whose payload is in its final wire form
   * (decryption still pending, reassembly done).
   */
  private async processResolvedEvent(
    pathway: keyof TPathway,
    data: FlowcoreEvent,
    singleAttempt = false,
    onHandler?: () => void,
  ): Promise<void> {
    const pathwayStr = String(pathway)

    if (this.shouldDecryptPathwayPayload(pathway, data.metadata)) {
      data.payload = this.decryptPathwayPayload(pathway, data.payload, data.metadata)
      // Drop the encryption markers once the payload is plaintext. Cluster mode hands this same
      // event back to process() through the cluster event handler; a stale marker would make the
      // second pass try to decrypt an already-decrypted payload and throw.
      data.metadata = stripPathwayEncryptionMetadata(data.metadata) as typeof data.metadata
    }

    // Validate event payload against schema if available
    if (this.schemas[pathway]) {
      const parsedPayload = this.schemas[pathway].safeParse(data.payload)
      try {
        if (!parsedPayload.success) {
          const validationMessage = this.validationErrorToString(parsedPayload.error)
          const error = `Event payload does not match schema for pathway ${pathwayStr}. ${validationMessage}`
          this.logger.error(error, {
            pathway: pathwayStr,
            schema: this.schemas[pathway].toString(),
            validationErrors: parsedPayload.error.errors, // Keep all errors in the logs for debugging
          })
          throw new Error(error)
        }
      } catch (err) {
        const error = `Error validating event payload against schema for pathway ${pathwayStr}: ${
          err instanceof Error ? err.message : String(err)
        }`
        this.logger.error(error)
        throw new Error(error)
      }
      data.payload = parsedPayload.data
    }

    // Call audit handler if configured
    if (this.auditHandler) {
      this.logger.debug(`Calling audit handler for pathway`, {
        pathway: pathwayStr,
        eventId: data.eventId,
      })
      this.auditHandler(pathwayStr, data)
    }

    // Route through cluster if active and not bypassed (bypass = worker processing locally)
    if (this.clusterManager && !this.clusterBypassProcess && !singleAttempt) {
      await this.clusterManager.processEvent(pathwayStr, data)
      return
    }

    if (this.handlers[pathway]) {
      let retryCount = 0
      const maxRetries = singleAttempt ? 0 : this.maxRetries[pathway] ?? DEFAULT_MAX_RETRIES
      const retryDelayMs = this.retryDelays[pathway] ?? DEFAULT_RETRY_DELAY_MS

      this.logger.debug(`Emitting 'before' event`, {
        pathway: pathwayStr,
        eventId: data.eventId,
      })
      this.beforeObservable[pathway].next(data)

      while (true) {
        try {
          this.logger.debug(`Executing handler for pathway`, {
            pathway: pathwayStr,
            eventId: data.eventId,
            attempt: retryCount + 1,
          })

          // Execute the handler
          onHandler?.()
          const handle = this.handlers[pathway](data)
          await handle

          // If successful, emit success event and mark as processed
          this.logger.debug(`Handler executed successfully, emitting 'after' event`, {
            pathway: pathwayStr,
            eventId: data.eventId,
          })

          this.afterObservers[pathway].next(data)
          await this.pathwayState.setProcessed(data.eventId)

          this.logger.debug(`Successfully processed pathway event`, {
            pathway: pathwayStr,
            eventId: data.eventId,
          })

          return
        } catch (error) {
          // Create error object if needed
          const errorObj = error instanceof Error ? error : new Error(String(error))

          this.logger.error(`Error processing pathway event`, errorObj, {
            pathway: pathwayStr,
            eventId: data.eventId,
            retryCount,
            maxRetries,
          })

          // Emit error event with both error and event data
          this.errorObservers[pathway].next({ event: data, error: errorObj })

          // Also emit to global error subject
          this.globalErrorSubject.next({
            pathway: pathwayStr,
            event: data,
            error: errorObj,
          })

          // Check if we should retry
          if (retryCount < maxRetries) {
            retryCount++
            const nextDelay = retryDelayMs * retryCount

            this.logger.debug(`Retrying pathway event processing`, {
              pathway: pathwayStr,
              eventId: data.eventId,
              attempt: retryCount,
              maxRetries,
              nextDelay,
            })

            // Wait for delay before retrying
            await new Promise((resolve) => setTimeout(resolve, nextDelay))
            continue
          }

          // Keep the event unprocessed after terminal handler failure. Marking it processed here
          // lets a local write() waiter report success even though the projection failed, and it
          // prevents the delivery layer from retrying the retained event.
          this.logger.warn(`Max retries exceeded for pathway event; leaving it unprocessed for retry`, {
            pathway: pathwayStr,
            eventId: data.eventId,
            retryCount,
            maxRetries,
          })

          throw error
        }
      }
    } else {
      // No handler, just emit events and mark as processed
      this.logger.debug(`No handler for pathway, emitting events and marking as processed`, {
        pathway: pathwayStr,
        eventId: data.eventId,
      })

      this.beforeObservable[pathway].next(data)
      this.afterObservers[pathway].next(data)
      await this.pathwayState.setProcessed(data.eventId)
    }
  }

  /**
   * Registers a new pathway with the given contract
   * @template F The flow type string
   * @template E The event type string
   * @template S The schema type extending ZodTypeAny
   * @template W Boolean indicating if the pathway is writable (defaults to true)
   * @param contract The pathway contract describing the pathway
   * @returns The PathwaysBuilder instance with the new pathway registered
   */
  register<
    F extends string,
    E extends string,
    S extends AnyZodObject = AnyZodObject,
    W extends boolean = true,
    FP extends boolean = false,
  >(
    contract: PathwayContract<F, E, S> & {
      writable?: W
      /**
       * Whether the in-process pump should subscribe to and consume events for
       * this pathway. Defaults to `true`. Set to `false` for analytical /
       * write-only pathways: `.write()` still works, but the pump does not pull
       * events from flowcore and `.handle()` will never fire. Useful when
       * events are written for history/analytics but no in-service consumer
       * exists, avoiding back-pressure on the shared pump queue.
       */
      subscribe?: boolean
      /**
       * Optional pump group. Event types sharing a `(flowType, pumpGroup)` pair
       * land on the same data pump; different `pumpGroup` values within one
       * `flowType` run on independent pumps with isolated state cursors and
       * processor concurrency. Omit (or pass `"default"`) for the legacy
       * single-pump-per-flowType behavior.
       *
       * NOTE: the WebSocket notifier is `flowType`-scoped, so two groups on the
       * same `flowType` receive identical notifications and each pulls; isolation
       * is at processor + state, not bandwidth.
       */
      pumpGroup?: string
      maxRetries?: number
      retryDelayMs?: number
      isFilePathway?: FP
      encrypted?: boolean
    },
  ): PathwaysBuilder<
    & TPathway
    & Record<PathwayKey<F, E>, {
      output: FP extends true ? z.infer<typeof FileEventSchema> & z.infer<S> : z.infer<S>
      input: FP extends true ? z.input<typeof FileInputSchema> & z.input<S> : z.input<S>
    }>,
    TWritablePaths | WritablePathway<PathwayKey<F, E>, W>
  > {
    const path = `${contract.flowType}/${contract.eventType}` as PathwayKey<F, E>
    const writable = contract.writable ?? true
    const subscribe = contract.subscribe ?? true
    const encrypted = contract.encrypted === true
    if (contract.isFilePathway && encrypted) {
      throw new Error(`Pathway ${path} is a file pathway and cannot be encrypted`)
    }
    if (contract.pumpGroup !== undefined && contract.pumpGroup.trim() === "") {
      throw new Error(
        `Pathway ${path} has an empty pumpGroup — pumpGroup must be a non-empty string when set`,
      )
    }
    const pumpGroup = contract.pumpGroup?.trim() ?? "default"

    this.logger.debug(`Registering pathway`, {
      pathway: path,
      flowType: contract.flowType,
      eventType: contract.eventType,
      writable,
      subscribe,
      pumpGroup,
      encrypted,
      isFilePathway: contract.isFilePathway,
      timeoutMs: contract.timeoutMs,
      maxRetries: contract.maxRetries,
      retryDelayMs: contract.retryDelayMs,
    }) // deno-lint-ignore no-explicit-any
    ;(this.pathways as any)[path] = true
    this.beforeObservable[path] = new Subject<FlowcoreEvent>()
    this.afterObservers[path] = new Subject<FlowcoreEvent>()
    this.errorObservers[path] = new Subject<{ event: FlowcoreEvent; error: Error }>()

    if (writable) {
      if (contract.isFilePathway) {
        this.filePathways.add(path)
        this.fileWriters[path as TWritablePaths] = this.webhookBuilderFactory()
          .buildFileWebhook(contract.flowType, contract.eventType).send as SendFilehook
      } else {
        this.writers[path as TWritablePaths] = this.webhookBuilderFactory()
          .buildWebhook<TPathway[keyof TPathway]["output"]>(contract.flowType, contract.eventType).send as SendWebhook<
            TPathway[keyof TPathway]["output"]
          >
        this.batchWriters[path as TWritablePaths] = this.webhookBuilderFactory()
          .buildWebhook<TPathway[keyof TPathway]["output"]>(contract.flowType, contract.eventType)
          .sendBatch as SendWebhookBatch<
            TPathway[keyof TPathway]["output"]
          >
      }
    }

    if (contract.timeoutMs) {
      this.timeouts[path] = contract.timeoutMs
    }

    if (contract.maxRetries !== undefined) {
      this.maxRetries[path] = contract.maxRetries
    }

    if (contract.retryDelayMs !== undefined) {
      this.retryDelays[path] = contract.retryDelayMs
    }

    if (contract.isFilePathway) {
      this.schemas[path] = (contract.schema ?? z.object({})).merge(FileEventSchema)
      this.inputSchemas[path] = (contract.schema ?? z.object({})).merge(FileInputSchema)
    } else {
      this.schemas[path] = contract.schema ?? z.object({})
      this.inputSchemas[path] = contract.schema ?? z.object({})
    }
    this.writable[path] = writable
    this.subscribed[path] = subscribe
    this.pumpGroups[path] = pumpGroup
    this.encryptedPathways[path] = encrypted

    // Store provisioning descriptions
    if (contract.description !== undefined) {
      this.eventTypeDescriptions.set(path, contract.description)
    }
    if (contract.flowTypeDescription !== undefined) {
      this.flowTypeDescriptions.set(contract.flowType, contract.flowTypeDescription)
    }

    this.logger.info(`Pathway registered successfully`, {
      pathway: path,
      flowType: contract.flowType,
      eventType: contract.eventType,
      writable,
      subscribe,
      pumpGroup,
      encrypted,
      isFilePathway: contract.isFilePathway,
    })

    return this as PathwaysBuilder<
      & TPathway
      & Record<PathwayKey<F, E>, {
        output: FP extends true ? z.infer<typeof FileEventSchema> & z.infer<S> : z.infer<S>
        input: FP extends true ? z.input<typeof FileInputSchema> & z.input<S> : z.input<S>
      }>,
      TWritablePaths | WritablePathway<PathwayKey<F, E>, W>
    >
  }

  /**
   * Gets a pathway instance by its path
   *
   * @template TPath The specific pathway key to retrieve
   * @param path The pathway key to get
   * @returns The pathway instance
   */
  get<TPath extends keyof TPathway>(path: TPath): TPathway[TPath]["output"] {
    this.logger.debug(`Getting pathway`, { pathway: String(path) })
    return this.pathways[path]
  }

  /**
   * Sets a handler function for a pathway
   *
   * This handler will be called whenever an event is received for the specified pathway.
   * Only one handler can be registered per pathway in a given PathwaysBuilder instance.
   *
   * @template TPath The specific pathway key to handle
   * @param path The pathway key to handle
   * @param handler The function that will process events for this pathway
   * @throws Error if the pathway doesn't exist or already has a handler
   */
  handle<TPath extends keyof TPathway>(
    path: TPath,
    handler: (event: FlowcoreEvent<TPathway[TPath]["output"]>) => Promise<void> | void,
  ): PathwaysBuilder<TPathway, TWritablePaths> {
    const pathStr = String(path)
    this.logger.debug(`Setting handler for pathway`, { pathway: pathStr })

    const pathway = this.pathways[path]
    if (!pathway) {
      const error = `Pathway ${pathStr} not found`
      this.logger.error(error)
      throw new Error(error)
    }

    if (this.handlers[path]) {
      const error = `Someone is already handling pathway ${pathStr} in this instance`
      this.logger.error(error)
      throw new Error(error)
    }

    this.handlers[path] = handler as (event: FlowcoreEvent) => Promise<void> | void
    this.logger.info(`Handler set for pathway`, { pathway: pathStr })
    return this
  }

  /**
   * Subscribe to pathway events (before or after processing)
   * @param path The pathway to subscribe to
   * @param handler The handler function for the events
   * @param type The event type to subscribe to (before, after, or all)
   */
  subscribe<TPath extends keyof TPathway>(
    path: TPath,
    handler: (event: FlowcoreEvent<TPathway[TPath]["output"]>) => void,
    type: "before" | "after" | "all" = "before",
  ): PathwaysBuilder<TPathway, TWritablePaths> {
    const pathStr = String(path)

    const pathway = this.pathways[path]
    if (!pathway) {
      const error = `Pathway ${pathStr} not found`
      this.logger.error(error)
      throw new Error(error)
    }

    const typedHandler = handler as (event: FlowcoreEvent) => void

    if (type === "before" || type === "all") {
      this.beforeObservable[path].subscribe(typedHandler)
      this.logger.debug(`Subscribed to 'before' events for pathway`, { pathway: pathStr })
    }

    if (type === "after" || type === "all") {
      this.afterObservers[path].subscribe(typedHandler)
      this.logger.debug(`Subscribed to 'after' events for pathway`, { pathway: pathStr })
    }

    this.logger.info(`Subscription to pathway events set up`, {
      pathway: pathStr,
      type,
    })

    return this
  }

  /**
   * Subscribe to errors for a specific pathway
   * @param path The pathway to subscribe to errors for
   * @param handler The handler function that receives the error and event
   */
  onError<TPath extends keyof TPathway>(
    path: TPath,
    handler: (error: Error, event: FlowcoreEvent<TPathway[TPath]["output"]>) => void,
  ): PathwaysBuilder<TPathway, TWritablePaths> {
    const pathStr = String(path)
    this.logger.debug(`Setting error handler for pathway`, { pathway: pathStr })

    const pathway = this.pathways[path]
    if (!pathway) {
      const error = `Pathway ${pathStr} not found`
      this.logger.error(error)
      throw new Error(error)
    }

    // Type cast to maintain internal consistency while preserving external type safety
    const typedHandler = (payload: { event: FlowcoreEvent; error: Error }) =>
      handler(payload.error, payload.event as FlowcoreEvent<TPathway[TPath]["output"]>)

    this.errorObservers[path].subscribe(typedHandler)
    this.logger.info(`Error handler set for pathway`, { pathway: pathStr })

    return this
  }

  /**
   * Subscribe to errors for all pathways
   * @param handler The handler function that receives the error, event, and pathway name
   */
  onAnyError(
    handler: (error: Error, event: FlowcoreEvent, pathway: string) => void,
  ): PathwaysBuilder<TPathway, TWritablePaths> {
    this.logger.debug(`Subscribing to all pathway errors`)
    this.globalErrorSubject.subscribe(({ pathway, event, error }) => handler(error, event, pathway))
    this.logger.debug(`Subscribed to all pathway errors`)

    return this
  }

  /**
   * Writes data to a pathway with optional audit metadata
   * @param path The pathway to write to
   * @param data The data to write
   * @param metadata Optional metadata to include with the event
   * @param options Optional write options
   * @returns A promise that resolves to the event ID(s)
   */
  async write<TPath extends TWritablePaths, B extends boolean = false>(
    path: TPath,
    input: {
      batch?: B
      data: B extends true ? TPathway[TPath]["input"][] : TPathway[TPath]["input"]
      metadata?: EventMetadata
      options?: PathwayWriteOptions
    },
  ): Promise<string | string[]> {
    const pathStr = String(path)
    const { data: inputData, metadata, options, batch } = input

    if (batch && this.filePathways.has(path)) {
      const error = `Batch is not possible for file pathways. Pathway ${pathStr} is a file pathway`
      this.logger.error(error)
      throw new Error(error)
    }

    this.logger.debug(`Writing to pathway`, {
      pathway: pathStr,
      metadata,
      options: {
        fireAndForget: options?.fireAndForget,
        sessionId: options?.sessionId,
      },
    })

    if (!this.pathways[path]) {
      const error = `Pathway ${pathStr} not found`
      this.logger.error(error)
      throw new Error(error)
    }

    if (!this.writable[path]) {
      const error = `Pathway ${pathStr} is not writable`
      this.logger.error(error)
      throw new Error(error)
    }

    const schema = batch ? z.array(this.inputSchemas[path]) : this.inputSchemas[path]
    const parsedData = schema.safeParse(inputData)
    if (!parsedData.success) {
      const validationMessage = this.validationErrorToString(parsedData.error)
      const errorMessage = `Invalid data for pathway ${pathStr}. ${validationMessage}`
      this.logger.error(errorMessage, {
        pathway: pathStr,
        schema: schema.toString(),
        validationErrors: parsedData.error.errors, // Keep all errors in the logs for debugging
      })
      throw new Error(errorMessage)
    }
    const data = parsedData.data

    // Create a copy of the metadata to avoid modifying the original
    const finalMetadata: EventMetadata = metadata ? { ...metadata } : {}

    // Check for session-specific user resolver
    let userId: UserResolverEntity | undefined
    if (options?.sessionId) {
      const sessionUserResolver = this.getSessionUserResolver(options.sessionId)
      if (sessionUserResolver) {
        try {
          userId = await sessionUserResolver()

          this.logger.debug(`Using session-specific user resolver`, {
            pathway: pathStr,
            sessionId: options.sessionId,
            userId,
          })
        } catch (error) {
          this.logger.error(
            `Error resolving session user ID`,
            error instanceof Error ? error : new Error(String(error)),
            {
              pathway: pathStr,
              sessionId: options.sessionId,
            },
          )
        }
      }
    }

    // Process audit metadata if audit is configured
    if (this.userIdResolver) {
      // Only use global resolver if we don't already have a user ID from a session resolver
      if (!userId) {
        this.logger.debug(`Resolving user ID for audit metadata`, { pathway: pathStr })
        userId = await this.userIdResolver()
      }
    }

    // Determine the audit mode: default is "user" unless explicitly specified as "system"
    const auditMode = options?.auditMode ?? "user"

    this.logger.debug(`Adding audit metadata`, {
      pathway: pathStr,
      auditMode,
      userId,
    })

    if (userId) {
      // Add appropriate audit metadata based on mode
      if (auditMode === AUDIT_SYSTEM_MODE) {
        finalMetadata[AUDIT_MODE] = AUDIT_SYSTEM_MODE
        finalMetadata[AUDIT_ENTITY_TYPE] = "system"
        finalMetadata[AUDIT_ENTITY_ID] = "system"
        finalMetadata[AUDIT_ON_BEHALF_OF_TYPE] = userId.entityType
        finalMetadata[AUDIT_ON_BEHALF_OF_ID] = userId.entityId
      } else {
        finalMetadata[AUDIT_MODE] = AUDIT_USER_MODE
        finalMetadata[AUDIT_ENTITY_TYPE] = userId.entityType
        finalMetadata[AUDIT_ENTITY_ID] = userId.entityId
      }
    }

    if (options?.sessionId) {
      finalMetadata[AUDIT_SESSION_ID] = options.sessionId
    }

    const { data: eventData, encrypted } = this.encryptPathwayPayload(path, data, Boolean(batch))
    if (encrypted) {
      finalMetadata[PATHWAY_ENCRYPTED_METADATA_KEY] = "true"
      finalMetadata[PATHWAY_ENCRYPTION_SCHEME_METADATA_KEY] = PATHWAY_ENCRYPTION_SCHEME
      const keyId = this.encryptionProvider?.activeKeyId
      if (keyId) finalMetadata[PATHWAY_ENCRYPTION_KEY_ID_METADATA_KEY] = keyId
    }

    // The writer owns this transport permission even when callers supply metadata.
    delete finalMetadata[PATHWAY_ALLOW_SPLITTING_METADATA_KEY]
    const plan = this.planChunkedWrite(path, data, eventData, Boolean(batch), encrypted)
    const chunkPlan = plan === "webhook" ? null : plan
    if (plan === "webhook") {
      finalMetadata[PATHWAY_ALLOW_SPLITTING_METADATA_KEY] = "true"
    } else if (chunkPlan) {
      finalMetadata[PATHWAY_CHUNKED_METADATA_KEY] = "true"
    }

    let eventIds: string | string[] = []
    let rawEventIds: string[] | null = null
    this.logger.debug(`Writing webhook data to pathway`, { pathway: pathStr, batch, chunked: Boolean(plan) })
    if (chunkPlan) {
      rawEventIds = await (this.batchWriters[path] as SendWebhookBatch<TPathway[TPath]["output"]>)(
        chunkPlan.items as unknown as TPathway[TPath]["output"][],
        finalMetadata,
        options,
      ).catch((error) => {
        this.logger.error(`Error writing chunked event(s) to pathway`, {
          pathway: pathStr,
          error,
        })
        throw error
      })
      const logicalIds = chunkPlan.logicalIds(rawEventIds)
      eventIds = batch ? logicalIds : logicalIds[0]
    } else if (batch) {
      eventIds = await (this.batchWriters[path] as SendWebhookBatch<TPathway[TPath]["output"]>)(
        eventData as unknown as TPathway[TPath]["output"][],
        finalMetadata,
        options,
      ).catch((error) => {
        this.logger.error(`Error writing batch to pathway`, {
          pathway: pathStr,
          error,
        })
        throw error
      })
    } else if (this.filePathways.has(path)) {
      const { fileId, fileName, fileContent, ...additionalProperties } = eventData as z.infer<typeof FileInputSchema>
      const fileType = await fileTypeFromBuffer(fileContent as Buffer)
      process.env.DEBUG?.includes("pathways") && console.log("additionalProperties", additionalProperties)
      eventIds = await (this.fileWriters[path] as SendFilehook)(
        {
          fileId,
          fileName,
          fileType: fileType?.mime ?? "application/octet-stream",
          fileContent: new Blob([new Uint8Array(fileContent as Buffer)]),
          additionalProperties,
        },
        finalMetadata,
        options,
      ).catch((error) => {
        this.logger.error(`Error writing file to pathway`, {
          pathway: pathStr,
          fileId,
          fileName,
          error,
        })
        throw error
      })
    } else {
      eventIds = await (this.writers[path] as SendWebhook<TPathway[TPath]["output"]>)(eventData, finalMetadata, options)
        .catch((error) => {
          this.logger.error(`Error writing webhook to pathway`, {
            pathway: pathStr,
            error,
          })
          throw error
        })
    }

    const idsToAwait = rawEventIds ?? (Array.isArray(eventIds) ? eventIds : [eventIds])

    this.logger[this.logLevel.writeSuccess](`Successfully wrote to pathway`, {
      pathway: pathStr,
      eventIds: idsToAwait,
      fireAndForget: options?.fireAndForget,
    })

    if (!options?.fireAndForget) {
      this.logger.debug(`Waiting for pathway to be processed`, {
        pathway: pathStr,
        eventIds: idsToAwait,
      })

      await Promise.all(idsToAwait.map((id) => this.waitForPathwayToBeProcessed(id)))
    }

    return eventIds
  }

  /**
   * Decides whether any item of a write exceeds the event size cap and, if so, expands it into
   * part envelopes.
   *
   * @param path The pathway being written
   * @param plaintext The validated plaintext payload (array when `batch`)
   * @param wire The payload as it would be sent (encrypted envelope when applicable)
   * @param batch Whether this is a batch write
   * @param encrypted Whether `wire` is encrypted
   * @returns `null` for an ordinary write, `"webhook"` for server splitting, or client-side parts and a mapper
   *   from the returned raw event ids to one logical id per input item (the id of part 1)
   */
  private planChunkedWrite<TPath extends keyof TPathway>(
    path: TPath,
    plaintext: unknown,
    wire: unknown,
    batch: boolean,
    encrypted: boolean,
  ): "webhook" | { items: unknown[]; logicalIds: (rawIds: string[]) => string[] } | null {
    if (!this.chunkStore || !this.chunking.enabled || this.filePathways.has(path)) {
      return null
    }

    const plaintextItems = batch ? plaintext as unknown[] : [plaintext]
    const wireItems = batch ? wire as unknown[] : [wire]
    const items: unknown[] = []
    const counts: number[] = []
    let chunked = false

    for (let index = 0; index < wireItems.length; index++) {
      const wireItem = wireItems[index]
      const size = serializedByteLength(wireItem)
      if (size <= this.chunking.maxEventBytes) {
        items.push(wireItem)
        counts.push(1)
        continue
      }

      // The single-object endpoint uses fixed budgets. Keep custom budgets and
      // per-slice encryption on the producer, where those settings are available.
      if (
        !batch && !encrypted && wireItem !== null && typeof wireItem === "object" && !Array.isArray(wireItem) &&
        this.chunking.maxEventBytes === DEFAULT_MAX_EVENT_BYTES &&
        this.chunking.partBudgetBytes === DEFAULT_PART_BUDGET_BYTES && size <= MAX_WEBHOOK_SPLIT_BYTES
      ) {
        return "webhook"
      }

      const transform = encrypted && this.encryptionProvider
        ? (slice: string) => this.encryptionProvider!.encrypt(slice)
        : undefined
      const parts = buildChunkParts(plaintextItems[index], this.chunking.partBudgetBytes, transform)
      this.logger.debug(`Splitting oversized event into parts`, {
        pathway: String(path),
        bytes: size,
        maxEventBytes: this.chunking.maxEventBytes,
        totalParts: parts.length,
        chunkId: parts[0].pathwaysChunk.id,
      })
      items.push(...parts)
      counts.push(parts.length)
      chunked = true
    }

    if (!chunked) {
      return null
    }

    return {
      items,
      logicalIds: (rawIds: string[]) => {
        if (rawIds.length !== items.length) {
          throw new Error(
            `Webhook returned ${rawIds.length} event ids for ${items.length} chunked items`,
          )
        }
        const logical: string[] = []
        let cursor = 0
        for (const count of counts) {
          logical.push(rawIds[cursor])
          cursor += count
        }
        return logical
      },
    }
  }

  private encryptPathwayPayload<TPath extends keyof TPathway>(
    path: TPath,
    data: unknown,
    batch: boolean,
  ): { data: unknown; encrypted: boolean } {
    if (!this.encryptedPathways[path] || !this.encryptionProvider) {
      return { data, encrypted: false }
    }

    if (batch) {
      if (!Array.isArray(data)) {
        return { data, encrypted: false }
      }
      return {
        data: data.map((item) => encryptPayloadEnvelope(item, this.encryptionProvider!)),
        encrypted: true,
      }
    }

    return {
      data: encryptPayloadEnvelope(data, this.encryptionProvider),
      encrypted: true,
    }
  }

  /**
   * Whether an incoming event still carries an encrypted payload that this pathway must decrypt.
   * Pathways that are not registered with `encrypted: true` are left alone even when the marker is
   * present — those carry an application-level envelope the handler owns.
   */
  private shouldDecryptPathwayPayload<TPath extends keyof TPathway>(
    path: TPath,
    metadata: unknown,
  ): boolean {
    return Boolean(this.encryptedPathways[path]) && this.hasEncryptedPayloadMetadata(metadata)
  }

  private decryptPathwayPayload<TPath extends keyof TPathway>(
    path: TPath,
    payload: unknown,
    metadata: unknown,
  ): unknown {
    if (!this.encryptionProvider) {
      throw new Error(
        `Pathway ${String(path)} received encrypted payload but no symmetric encryption key is configured`,
      )
    }

    return decryptPayloadEnvelope(payload, this.encryptionProvider, getPathwayEncryptionKeyId(metadata))
  }

  private hasEncryptedPayloadMetadata(metadata: unknown): boolean {
    if (!metadata || typeof metadata !== "object") {
      return false
    }

    const value = (metadata as Record<string, unknown>)[PATHWAY_ENCRYPTED_METADATA_KEY]
    return value === true || value === "true"
  }

  /**
   * Waits for a specific event to be processed
   *
   * This method polls the pathway state to check if an event has been processed,
   * with a configurable timeout. It will throw an error if the timeout is exceeded.
   *
   * @private
   * @param eventId The ID of the event to wait for
   * @returns Promise that resolves when the event is processed
   * @throws Error if the timeout is exceeded
   */
  private async waitForPathwayToBeProcessed(eventId: string): Promise<void> {
    const startTime = Date.now()
    const timeoutMs = this.timeouts[eventId] ?? this.pathwayTimeoutMs

    this.logger.debug(`Waiting for event to be processed`, {
      eventId,
      timeoutMs,
    })

    let attempts = 0

    while (!(await this.pathwayState.isProcessed(eventId))) {
      attempts++
      const elapsedTime = Date.now() - startTime

      if (elapsedTime > timeoutMs) {
        // The write itself succeeded — this timeout only means the local pump has not
        // observed the event yet. Say so, because the obvious reading ("the write failed")
        // leads callers to retry and duplicate a durable event.
        const errorMessage = `Pathway processing timed out after ${timeoutMs}ms for event ${eventId}. ` +
          `The event was written successfully and is durable; it will still be processed. ` +
          `Do not retry the write — it would duplicate the event. ` +
          `Use fireAndForget on request paths that must not block on processing.`
        this.logger.error(errorMessage, new Error(errorMessage), {
          eventId,
          timeoutMs,
          elapsedTime,
          attempts,
        })
        throw new Error(errorMessage)
      }

      if (attempts % 10 === 0) { // Log every 10 attempts (1 second)
        this.logger.debug(`Still waiting for event to be processed`, {
          eventId,
          elapsedTime,
          attempts,
          timeoutMs,
        })
      }

      await new Promise((resolve) => setTimeout(resolve, 100))
    }

    this.logger.debug(`Event has been processed`, {
      eventId,
      elapsedTime: Date.now() - startTime,
      attempts,
    })
  }

  /**
   * Start cluster mode for distributed event processing.
   * This instance joins the cluster and either becomes a leader (distributes events)
   * or a worker (receives and processes events).
   */
  async startCluster(options: PathwayClusterOptions): Promise<ClusterManager> {
    if (this.clusterManager) {
      throw new Error("Cluster already started")
    }

    this.clusterManager = new ClusterManager(options, this.logger)

    // Set handler: when cluster needs to process locally, call process() with bypass
    this.clusterManager.setEventHandler(async (pathway: string, event: FlowcoreEvent) => {
      this.clusterBypassProcess = true
      try {
        await this.process(pathway as keyof TPathway, event)
      } finally {
        this.clusterBypassProcess = false
      }
    })

    // Listen for leadership changes to auto-start/stop the pump
    this.clusterManager.onLeadershipChange((isLeader: boolean) => {
      this.handleLeadershipChange(isLeader).catch((err) => {
        this.logger.error(
          isLeader
            ? "Failed to bootstrap leader runtime after becoming leader"
            : "Failed to stop leader runtime after losing leadership",
          err instanceof Error ? err : new Error(String(err)),
        )
      })
    })

    // Wire reset handler: leader receives reset requests and delegates to pump
    this.clusterManager.onReset(async (position?: PumpState) => {
      if (!this.pathwayPump) {
        throw new Error("Pump not running on this leader")
      }
      await this.pathwayPump.reset(position)
    })

    await this.clusterManager.start()

    this.logger.info("Cluster started", {
      advertisedAddress: options.advertisedAddress,
      port: options.port,
    })

    return this.clusterManager
  }

  /**
   * Stop cluster mode
   */
  async stopCluster(): Promise<void> {
    if (!this.clusterManager) return
    await this.clusterManager.stop()
    this.clusterManager = null
    this.logger.info("Cluster stopped")
  }

  /**
   * The local data pump, when one is running.
   *
   * Use it to pause, resume or inspect delivery in code. Returns `null` before
   * `startPump()` and on a cluster follower, which runs no pump.
   */
  get pump(): PathwayPump | null {
    return this.pathwayPump
  }

  /**
   * Whether cluster mode is currently active
   */
  get isClusterActive(): boolean {
    return this.clusterManager !== null && this.clusterManager.isRunning
  }

  private buildAutoPulseConfig(): NonNullable<PathwayPumpOptions["pulse"]> | null {
    if (this.pathwayMode !== "virtual" || !this.pathwayId) {
      return null
    }

    return {
      url: this.pulseUrl,
      intervalMs: this.pulseIntervalMs,
      pathwayId: this.pathwayId,
      successLogLevel: this.logLevel.pulseSuccess,
      failureLogLevel: this.logLevel.pulseFailure,
    }
  }

  private async applyAutoPulseConfig(): Promise<void> {
    if (!this.pathwayPump || this.currentPumpUsesExplicitPulse || this.currentPumpUsesAutoPulse) {
      return
    }

    const pulse = this.buildAutoPulseConfig()
    if (!pulse) {
      return
    }

    await this.pathwayPump.setPulseConfig(pulse)
    this.currentPumpUsesAutoPulse = true
    this.logger.info("Auto-configured pulse", { pathwayId: this.pathwayId, url: this.pulseUrl })
  }

  private startCommandPollerIfNeeded(): void {
    if (
      this.pathwayMode !== "virtual" || !this.pathwayId || !this.pathwayPump?.isRunning ||
      this.commandPoller
    ) {
      return
    }

    this.commandPoller = new CommandPoller({
      cpBaseUrl: this.pulseUrl,
      pathwayId: this.pathwayId,
      apiKey: this.apiKey,
      intervalMs: this.commandPollingIntervalMs,
      logger: this.logger,
      onCommand: (cmd) => this.executePathwayCommand(cmd),
      logLevel: {
        pollSuccess: this.logLevel.pulseSuccess,
        pollFailure: this.logLevel.pulseFailure,
      },
    })
    this.commandPoller.start()
    this.logger.info("Command poller started", {
      pathwayId: this.pathwayId,
      intervalMs: this.commandPollingIntervalMs,
    })
  }

  /**
   * Execute one control-plane command against the local pump.
   *
   * Every command shares one target filter, built from `sourceFlowTypes`. Entries are
   * either a bare flow type (`"orders.0"`, every pump group on it) or a composite
   * `"orders.0::hot"` naming exactly one pump. An empty or missing list targets every pump.
   *
   * THROWS on an unknown command type, and on a filter that matches no pump. Both cases
   * mean the command did nothing, and the poller must report `failed` rather than let the
   * control plane record a success that never happened.
   */
  private async executePathwayCommand(cmd: PendingCommand): Promise<void | RedeliveryOutcome> {
    const pump = this.pathwayPump
    if (!pump) {
      throw new Error(`Cannot execute command ${cmd.id}: no pump is running`)
    }

    const filter = pumpFilterFromTargets(cmd.sourceFlowTypes)

    switch (cmd.type) {
      case "redeliverEvents": {
        const config = redeliveryConfig.parse(cmd.config)
        const { flowType, eventType } = config
        const key = `${flowType}/${eventType}` as keyof TPathway
        const registration = this.buildPumpRegistrations().find((r) =>
          r.flowType === flowType && r.eventType === eventType
        )
        if (config.tenant !== this.tenant || !registration || !this.handlers[key]) {
          throw new Error("Redelivery requires a matching active subscription and handler")
        }
        const generation = this.leadershipGeneration
        const checkActive = () => {
          if (
            !cmd.deadline || Date.now() >= cmd.deadline || this.pathwayPump !== pump || !pump.isRunning ||
            this.leadershipGeneration !== generation || (this.clusterManager && !this.clusterManager.isLeader) ||
            pump.isPaused(flowType, registration.pumpGroup)
          ) throw new Error("Redelivery expired, paused or lost leadership")
        }
        const outcome: RedeliveryOutcome = {
          results: config.eventIds.map((eventId) => ({
            eventId,
            status: "failed",
            reason: "inactive",
          })),
        }
        try {
          checkActive()
        } catch {
          return outcome
        }
        let events
        try {
          events = await readRedeliveryEvents(config, this.dataCore, this.apiKey, checkActive, cmd.deadline!)
        } catch {
          outcome.results.forEach((result) => {
            result.reason = "source"
          })
          return outcome
        }
        for (const [index, event] of events.entries()) {
          const result = outcome.results[index]
          try {
            checkActive()
          } catch {
            continue
          }
          if (!event) {
            result.reason = "source"
            continue
          }
          let timer: ReturnType<typeof setTimeout> | undefined
          let expired = false
          let invoked = false
          try {
            // One local attempt only. Ordinary pump retry and cluster routing must
            // not turn an uncertain selected delivery into duplicate side effects.
            await Promise.race([
              this.processResolvedEvent(key, event, true, () => {
                checkActive()
                invoked = true
              }),
              new Promise<never>((_, reject) => {
                timer = setTimeout(() => {
                  expired = true
                  reject(new Error("Redelivery handler expired"))
                }, Math.max(0, cmd.deadline! - Date.now()))
              }),
            ])
            result.status = "delivered"
            delete result.reason
          } catch {
            result.status = invoked ? "unknown" : "failed"
            result.reason = expired ? "interrupted" : "receiver"
          } finally {
            clearTimeout(timer)
          }
        }
        return outcome
      }
      case "datapumpRestart": {
        const position = cmd.position
          ? {
            timeBucket: (cmd.position as Record<string, string>).timeBucket ?? "",
            eventId: (cmd.position as Record<string, string>).eventId,
          }
          : undefined
        const stopAt = cmd.stopAt ? new Date(cmd.stopAt) : undefined
        const affected = await pump.reset(position, filter, stopAt)
        this.assertCommandMatched(cmd, affected, "restart")
        return
      }
      case "datapumpPause": {
        const affected = pump.pause(filter)
        this.assertCommandMatched(cmd, affected, "pause")
        await this.persistDeliveryState(pump)
        return
      }
      case "datapumpResume": {
        const affected = pump.resume(filter)
        this.assertCommandMatched(cmd, affected, "resume")
        await this.persistDeliveryState(pump)
        return
      }
      default:
        throw new Error(`Unknown command type "${cmd.type}" (command ${cmd.id})`)
    }
  }

  /**
   * A command whose filter matched no pump did nothing. Reporting success there lets an
   * operator believe a pathway is paused when it is still delivering, so fail loudly.
   */
  private assertCommandMatched(cmd: PendingCommand, affected: string[], action: string): void {
    if (affected.length) {
      this.logger.info(`Command applied: ${action}`, {
        commandId: cmd.id,
        pumps: affected,
      })
      return
    }
    throw new Error(
      `Command ${cmd.id} (${cmd.type}) matched no pump. Targets: ${
        cmd.sourceFlowTypes?.join(", ") ?? "<all>"
      }. Registered pumps: ${this.pathwayPump?.registeredPumpKeys.join(", ") ?? "<none>"}`,
    )
  }

  /**
   * Key under which this deployable's delivery state is stored. Store implementations own
   * their own table naming and prefixing, exactly as the pump state store does.
   */
  private get deliveryStateKey(): string {
    return this.pathwayName ?? this.dataCore
  }

  /** Write the current set of paused pumps so it survives a restart. */
  private async persistDeliveryState(pump: PathwayPump): Promise<void> {
    try {
      await this.deliveryStore.setPausedPumps(this.deliveryStateKey, pump.pausedGroups)
    } catch (err) {
      // A pause that is applied but not persisted would silently lift on the next
      // restart, so surface it instead of swallowing it.
      throw new Error(
        `Delivery state could not be persisted: ${err instanceof Error ? err.message : String(err)}`,
      )
    }
  }

  /**
   * Re-apply a persisted pause before the pump starts delivering.
   *
   * Runs on every leader bootstrap, so a redeploy, a pod restart and a cluster leader
   * change all come back paused at the same position rather than quietly resuming.
   */
  /**
   * Read the desired delivery state from the control plane.
   *
   * The CP is the source of truth: an operator pauses there, and this instance may never
   * have seen the command. Returns null when the CP cannot answer, so the caller can fall
   * back to the local cache rather than resume a paused pathway during a network blip.
   */
  private async fetchDeliveryStateFromControlPlane(): Promise<string[] | null> {
    // Same gate as pathway registration. A development boot must not reach the control
    // plane: that is the regression fixed in 2.5.5, where every developer's machine
    // touched a shared control-plane resource.
    if (this.pathwayMode != "virtual" || !this.canRegisterPathwayInstance() || !this.pathwayName) {
      return null
    }

    const url = `${this.pulseUrl}/api/v1/pathways/by-name/${encodeURIComponent(this.pathwayName)}?tenant=${
      encodeURIComponent(this.tenant)
    }`

    try {
      const response = await fetch(url, {
        method: "GET",
        headers: { Authorization: this.getPathwayProvisionAuthHeader() },
      })

      if (!response.ok) {
        this.logger.warn("Could not read delivery state from the control plane", {
          pathwayName: this.pathwayName,
          status: response.status,
        })
        return null
      }

      const body = await response.json() as {
        deliveryState?: string
        deliveryPauseTargets?: string[] | null
      }

      // A control plane older than the pause feature omits the field. Treat that as "no
      // opinion" and defer to the local cache rather than assuming active.
      if (body.deliveryState === undefined) {
        return null
      }

      if (body.deliveryState !== "paused") {
        return []
      }

      // Paused with no targets means every pump.
      const targets = body.deliveryPauseTargets ?? []
      return targets.length ? this.expandDeliveryTargets(targets) : this.buildAllPumpKeys()
    } catch (err) {
      this.logger.warn("Could not read delivery state from the control plane", {
        pathwayName: this.pathwayName,
        error: err instanceof Error ? err.message : String(err),
      })
      return null
    }
  }

  /** Every `${flowType}::${pumpGroup}` key this builder will run. */
  private buildAllPumpKeys(): string[] {
    return this.buildPumpRegistrations().map((r) => `${r.flowType}::${r.pumpGroup}`)
  }

  /**
   * Turn control-plane targets into concrete pump keys. A bare flow type expands to every
   * pump group registered on it; a composite key is already exact.
   */
  private expandDeliveryTargets(targets: string[]): string[] {
    const registrations = this.buildPumpRegistrations()
    const keys = new Set<string>()

    for (const target of targets) {
      const parsed = parsePumpTarget(target)
      for (const registration of registrations) {
        if (registration.flowType !== parsed.flowType) continue
        if (parsed.pumpGroup !== undefined && registration.pumpGroup !== parsed.pumpGroup) continue
        keys.add(`${registration.flowType}::${registration.pumpGroup}`)
      }
    }

    return [...keys]
  }

  private async restoreDeliveryState(pump: PathwayPump): Promise<void> {
    // The control plane is the source of truth. The local store is a cache for the case
    // where the CP cannot be reached, or does not know about the pause feature yet.
    const fromControlPlane = await this.fetchDeliveryStateFromControlPlane()

    let pausedKeys: string[]
    if (fromControlPlane !== null) {
      pausedKeys = fromControlPlane
      // Refresh the cache so a later boot without the CP still restores correctly.
      await this.deliveryStore.setPausedPumps(this.deliveryStateKey, pausedKeys).catch((err) => {
        this.logger.warn("Could not cache the delivery state locally", {
          error: err instanceof Error ? err.message : String(err),
        })
      })
    } else {
      try {
        pausedKeys = await this.deliveryStore.getPausedPumps(this.deliveryStateKey)
      } catch (err) {
        // Failing open here would resume a paused pathway during a database blip, which is
        // the exact surprise this feature exists to prevent.
        throw new Error(
          `Delivery state could not be read: ${err instanceof Error ? err.message : String(err)}`,
        )
      }
    }

    if (!pausedKeys.length) {
      return
    }

    // Seeded BEFORE the pumps start, so each one is built already paused and no event is
    // delivered in the gap between start and a post-start pause call.
    pump.setInitialPausedPumps(pausedKeys)
    this.logger.info("Restoring delivery pause", {
      pathwayId: this.pathwayId,
      pumps: pausedKeys,
    })
  }

  /** Drop stored pause keys that match no current registration, after the pumps started. */
  private async pruneDeliveryState(pump: PathwayPump): Promise<void> {
    const stored = await this.deliveryStore.getPausedPumps(this.deliveryStateKey)
    if (!stored.length) {
      return
    }
    const live = pump.prunePausedPumps()
    if (live.length !== stored.length) {
      await this.deliveryStore.setPausedPumps(this.deliveryStateKey, live)
    }
  }

  private stopCommandPoller(): void {
    if (!this.commandPoller) {
      return
    }

    this.commandPoller.stop()
    this.commandPoller = null
  }

  private async startCurrentPump(): Promise<void> {
    if (!this.pathwayPump || this.pathwayPump.isRunning) {
      return
    }

    const registrations = this.buildPumpRegistrations()
    await this.pathwayPump.start(registrations)

    this.logger.info("Pump started", {
      pathways: registrations.length,
    })
  }

  /**
   * Returns the subset of registrations the in-process pump should subscribe to,
   * enriched with the resolved `pumpGroup` for each pathway. Only used by the
   * pump — provisioning still uses {@link buildRegistrations} (no pumpGroup).
   */
  private buildPumpRegistrations(): Array<{ flowType: string; eventType: string; pumpGroup: string }> {
    return Object.keys(this.pathways)
      .filter((key) => this.subscribed[key as keyof TPathway] !== false)
      .map((key) => {
        const [flowType, eventType] = key.split("/")
        return {
          flowType,
          eventType,
          pumpGroup: this.pumpGroups[key as keyof TPathway] ?? "default",
        }
      })
  }

  private async stopLeaderRuntime(): Promise<void> {
    this.stopCommandPoller()

    if (!this.pathwayPump?.isRunning) {
      return
    }

    await this.pathwayPump.stop()
    this.logger.info("Pump stopped")
  }

  private async bootstrapLeaderPump(): Promise<void> {
    if (!this.pathwayPump) {
      return
    }

    await this.applyAutoPulseConfig()
    // Re-apply a persisted pause BEFORE the pumps start delivering.
    await this.restoreDeliveryState(this.pathwayPump)
    await this.startCurrentPump()
    await this.pruneDeliveryState(this.pathwayPump)

    if (this.runtimeEnv !== "production" || this.pathwayMode !== "virtual") {
      this.startCommandPollerIfNeeded()
      return
    }

    if (this.currentPumpProvisionsPathway && !this.pathwayId) {
      try {
        await this.registerPathwayInstance(this.buildRegistrations())
        await this.applyAutoPulseConfig()
      } catch (err) {
        await this.stopLeaderRuntime()
        throw err
      }
    }

    this.startCommandPollerIfNeeded()
  }

  private async handleLeadershipChange(isLeader: boolean): Promise<void> {
    const generation = ++this.leadershipGeneration

    if (isLeader) {
      if (!this.pathwayPump) {
        return
      }

      this.logger.info("Became leader, bootstrapping pump")
      await this.bootstrapLeaderPumpUntilReady(generation)
      return
    }

    this.logger.info("Lost leadership, stopping leader runtime")
    await this.stopLeaderRuntime()
  }

  /**
   * Keeps retrying the leader bootstrap while this instance still holds the
   * lease. Giving up would leave the lease held with no pump running, so no
   * instance in the cluster would deliver events until a restart.
   */
  private async bootstrapLeaderPumpUntilReady(generation: number): Promise<void> {
    const isCurrentLeader = () => generation === this.leadershipGeneration && this.clusterManager?.isLeader === true

    for (let attempt = 1;; attempt++) {
      try {
        await this.bootstrapLeaderPump()
        return
      } catch (err) {
        if (!isCurrentLeader()) return

        const delays = this.leaderBootstrapRetryDelaysMs
        const delayMs = delays[Math.min(attempt, delays.length) - 1]
        this.logger.warn("Leader bootstrap failed, retrying", {
          attempt,
          delayMs,
          error: err instanceof Error ? err.message : String(err),
        })
        await new Promise((resolve) => setTimeout(resolve, delayMs))
        if (!isCurrentLeader()) return
      }
    }
  }

  private buildRegistrations(): ProvisionerRegistration[] {
    return Object.keys(this.pathways).map((key) => {
      const [flowType, eventType] = key.split("/")
      return {
        flowType,
        eventType,
        flowTypeDescription: this.flowTypeDescriptions.get(flowType),
        eventTypeDescription: this.eventTypeDescriptions.get(key),
      }
    })
  }

  /**
   * Returns the subset of registrations the in-process pump should subscribe to.
   * Pathways registered with `subscribe: false` are excluded — they are
   * write-only / analytical-only and the pump must not pull their events.
   * Provisioning still uses {@link buildRegistrations} so the flow type and
   * event type are created in flowcore for every registered pathway.
   */
  private buildSubscribedRegistrations(): ProvisionerRegistration[] {
    return Object.keys(this.pathways)
      .filter((key) => this.subscribed[key as keyof TPathway] !== false)
      .map((key) => {
        const [flowType, eventType] = key.split("/")
        return {
          flowType,
          eventType,
          flowTypeDescription: this.flowTypeDescriptions.get(flowType),
          eventTypeDescription: this.eventTypeDescriptions.get(key),
        }
      })
  }

  private async provisionSharedResources(
    skipFlags: { skipDataCore?: boolean; skipFlowTypes?: boolean; skipEventTypes?: boolean } = {},
  ): Promise<ProvisionerRegistration[]> {
    const registrations = this.buildRegistrations()

    const provisioner = new PathwayProvisioner({
      tenant: this.tenant,
      dataCore: this.dataCore,
      apiKey: this.apiKey,
      dataCoreDescription: this.dataCoreDescription,
      dataCoreAccessControl: this.dataCoreAccessControl,
      dataCoreDeleteProtection: this.dataCoreDeleteProtection,
      registrations,
      logger: this.logger,
      skipDataCore: skipFlags.skipDataCore,
      skipFlowTypes: skipFlags.skipFlowTypes,
      skipEventTypes: skipFlags.skipEventTypes,
      provisionFailure: this.provisionFailure,
      provisionConcurrency: this.provisionConcurrency,
      provisionRetry: this.provisionRetry,
    })

    await provisioner.provision()
    return registrations
  }

  private getPathwayProvisionAuthHeader(): string {
    const apiKey = this.apiKey.startsWith("fc_") ? `${this.apiKey.split("_")[1]}:${this.apiKey}` : this.apiKey

    return `ApiKey ${apiKey}`
  }

  private ensurePathwayName(reason: string): string {
    if (!this.pathwayName) {
      throw new Error(reason)
    }
    return this.pathwayName
  }

  private shouldContinueProvisionApplyFailure(): boolean {
    return this.provisionFailure === "continue" ||
      (typeof this.provisionFailure === "object" && this.provisionFailure.apply === "continue")
  }

  private buildManagedPathwayConfig(registrations: ProvisionerRegistration[]): {
    sizeClass: "small" | "medium" | "high"
    config: {
      sources: Array<{
        flowType: string
        eventTypes: string[]
        endpoints: Array<{
          url: string
          authHeaders: Record<string, string>
        }>
      }>
    }
  } {
    if (!this.managedConfig?.endpointUrl) {
      throw new Error(
        "managedConfig.endpointUrl is required when provisioning a managed pathway",
      )
    }

    const grouped = new Map<string, Set<string>>()
    for (const registration of registrations) {
      const eventTypes = grouped.get(registration.flowType) ?? new Set<string>()
      eventTypes.add(registration.eventType)
      grouped.set(registration.flowType, eventTypes)
    }

    return {
      sizeClass: this.managedConfig.sizeClass ?? "small",
      config: {
        sources: [...grouped.entries()].map(([flowType, eventTypes]) => ({
          flowType,
          eventTypes: [...eventTypes],
          endpoints: [{
            url: this.managedConfig!.endpointUrl,
            authHeaders: this.managedConfig!.authHeaders ?? {},
          }],
        })),
      },
    }
  }

  private async upsertPathwayByName(
    type: PathwayMode,
    body: Record<string, unknown>,
    logMeta: Record<string, unknown>,
  ): Promise<void> {
    const pathwayName = this.ensurePathwayName(
      `pathwayName is required when provisioning a ${type} pathway`,
    )
    const url = `${this.pulseUrl}/api/v1/pathways/by-name/${encodeURIComponent(pathwayName)}`

    try {
      const result = await retryProvisionOperation(
        async () => {
          const response = await fetch(url, {
            method: "PUT",
            headers: {
              "Content-Type": "application/json",
              Authorization: this.getPathwayProvisionAuthHeader(),
            },
            body: JSON.stringify(body),
          })

          if (!response.ok) {
            const responseBody = await response.text().catch(() => "")
            const error = new Error(
              `Failed to register ${type} pathway "${pathwayName}": ${response.status} ${responseBody}`,
            ) as Error & { response: { status: number; headers: Headers }; responseBody: string }
            error.response = { status: response.status, headers: response.headers }
            error.responseBody = responseBody
            throw error
          }

          return await response.json() as { pathwayId: string; status: string }
        },
        this.provisionRetry,
        (notice) => {
          this.logger.warn("Retrying transient pathway registration request", {
            pathwayName,
            type,
            url,
            ...notice,
          })
        },
      )

      this.pathwayId = result.pathwayId
      this.logger[this.logLevel.provisionSuccess](`${type} pathway registered`, {
        pathwayName,
        pathwayId: this.pathwayId,
        status: result.status,
        ...logMeta,
      })
    } catch (err) {
      const status = getProvisionErrorStatus(err)
      const responseBody = typeof err === "object" && err !== null && "responseBody" in err
        ? String((err as { responseBody: unknown }).responseBody)
        : undefined
      const msg = err instanceof Error ? err.message : String(err)
      this.logger[this.logLevel.provisionFailure](`${type} pathway registration failed`, {
        pathwayName,
        url,
        error: msg,
        status,
        body: responseBody,
        phase: status === undefined ? "network" : "response",
      })
      if (this.shouldContinueProvisionApplyFailure()) {
        return
      }
      if (status === undefined) {
        const wrapped = new Error(`Failed to register ${type} pathway "${pathwayName}": ${msg}`) as Error & {
          cause?: unknown
        }
        wrapped.cause = err
        throw wrapped
      }
      throw err
    }
  }

  /**
   * A pathway instance is a shared control-plane resource. Development boots must never create
   * one — every developer laptop would otherwise leave a stray pathway, pulse it, and poll for
   * restart commands aimed at a real deployment. Opt in explicitly with
   * `allowDevelopmentPathwayRegistration` when doing local control-plane work.
   */
  private canRegisterPathwayInstance(): boolean {
    return this.runtimeEnv !== "development" || this.allowDevelopmentPathwayRegistration
  }

  private async registerPathwayInstance(registrations: ProvisionerRegistration[]): Promise<void> {
    if (!this.canRegisterPathwayInstance()) {
      this.logger.info("Skipping pathway-instance registration in development runtime", {
        runtimeEnv: this.runtimeEnv,
        pathwayMode: this.pathwayMode,
      })
      return
    }

    if (this.runtimeEnv === "development") {
      this.logger.warn(
        "Registering a pathway instance from a development runtime — this creates a shared control-plane resource",
        { pathwayName: this.pathwayName, pathwayMode: this.pathwayMode },
      )
    }

    this.logger.info("Registering pathway instance", {
      runtimeEnv: this.runtimeEnv,
      pathwayMode: this.pathwayMode,
    })

    if (this.pathwayMode === "managed") {
      const { sizeClass, config } = this.buildManagedPathwayConfig(registrations)
      await this.upsertPathwayByName("managed", {
        tenant: this.tenant,
        dataCore: this.dataCore,
        labels: this.pathwayLabels,
        sizeClass,
        enabled: true,
        type: "managed",
        config,
      }, {
        sizeClass,
        sourceCount: config.sources.length,
      })
      return
    }

    if (!this.pathwayName) {
      return
    }

    const flowTypes = [...new Set(registrations.map((registration) => registration.flowType))]
    await this.upsertPathwayByName("virtual", {
      tenant: this.tenant,
      dataCore: this.dataCore,
      labels: this.pathwayLabels,
      type: "virtual",
      virtualConfig: {
        flowTypes,
      },
    }, {
      flowTypes,
    })
  }

  /**
   * Provision Flowcore infrastructure honoring `autoProvision`.
   *
   * By default this only provisions shared resources (data core, flow types, event types)
   * because `DEFAULT_AUTO_PROVISION.pathway` is `false`. To also upsert the pathway
   * instance (managed or virtual by-name), opt in via builder-level
   * `autoProvision: { pathway: true }` or pass an override here.
   *
   * `runtimeEnv: "development"` never upserts a pathway instance, whatever `autoProvision.pathway`
   * says — see `allowDevelopmentPathwayRegistration` for the explicit escape hatch.
   *
   * Additive only — never deletes.
   */
  async provision(autoProvisionOverride?: boolean | AutoProvisionConfig): Promise<void> {
    const ap = autoProvisionOverride != null ? resolveAutoProvision(autoProvisionOverride) : this.autoProvision

    const shouldProvisionResources = ap.dataCore || ap.flowType || ap.eventType
    let registrations: ProvisionerRegistration[] | null = null
    if (shouldProvisionResources) {
      registrations = await this.provisionSharedResources({
        skipDataCore: !ap.dataCore,
        skipFlowTypes: !ap.flowType,
        skipEventTypes: !ap.eventType,
      })
    }

    if (ap.pathway) {
      await this.registerPathwayInstance(registrations ?? this.buildRegistrations())
    }
  }

  /**
   * Start the data pump to auto-fetch events from Flowcore.
   * If cluster is active, pump only runs on the leader instance.
   */
  async startPump(options: PathwayPumpOptions): Promise<PathwayPump> {
    if (this.pathwayPump) {
      throw new Error("Pump already started")
    }

    // Resolve effective auto-provision config: per-call override wins over builder-level setting.
    const ap = options.autoProvision != null ? resolveAutoProvision(options.autoProvision) : this.autoProvision
    // Track pathway-registration intent separately so bootstrapLeaderPump can pick it up on leadership gain.
    this.currentPumpProvisionsPathway = ap.pathway && this.canRegisterPathwayInstance()
    this.currentPumpUsesExplicitPulse = Boolean(options.pulse)
    this.currentPumpUsesAutoPulse = false

    if (this.runtimeEnv === "test") {
      this.logger.info("Skipping remote auto-provisioning in test runtime")
    } else {
      if (this.runtimeEnv === "production" && this.pathwayMode === "virtual" && !this.isClusterActive) {
        throw new Error("Cluster mode must be started before production virtual pump startup")
      }

      const shouldProvisionResources = ap.dataCore || ap.flowType || ap.eventType
      let registrations: ProvisionerRegistration[] | null = null
      if (shouldProvisionResources) {
        this.logger.info("Auto-provisioning Flowcore resources", {
          runtimeEnv: this.runtimeEnv,
          pathwayMode: this.pathwayMode,
          autoProvision: ap,
        })
        registrations = await this.provisionSharedResources({
          skipDataCore: !ap.dataCore,
          skipFlowTypes: !ap.flowType,
          skipEventTypes: !ap.eventType,
        })
      }

      if (ap.pathway) {
        // In production+virtual, pathway registration must be deferred until the leader is ready
        // (bootstrapLeaderPump performs it after pump start). Everywhere else it happens upfront.
        const deferToLeaderBootstrap = this.runtimeEnv === "production" && this.pathwayMode === "virtual"
        if (!deferToLeaderBootstrap) {
          await this.registerPathwayInstance(registrations ?? this.buildRegistrations())
        }
      }
    }

    if (options.pulse) {
      options = {
        ...options,
        pulse: {
          ...options.pulse,
          successLogLevel: options.pulse.successLogLevel ?? this.logLevel.pulseSuccess,
          failureLogLevel: options.pulse.failureLogLevel ?? this.logLevel.pulseFailure,
        },
      }
    } else {
      const autoPulse = this.buildAutoPulseConfig()
      if (autoPulse) {
        this.currentPumpUsesAutoPulse = true
        this.logger.info("Auto-configured pulse", { pathwayId: this.pathwayId, url: this.pulseUrl })
        options = {
          ...options,
          pulse: autoPulse,
        }
      }
    }

    // If cluster active and not leader, don't start pump
    if (this.clusterManager && !this.clusterManager.isLeader) {
      this.logger.info("Not starting pump — this instance is not the cluster leader")
      // Still create the pump but don't start it — it can be started if we become leader
      this.pathwayPump = new PathwayPump(options, this.logger)
      this.pathwayPump.configure({
        tenant: this.tenant,
        dataCore: this.dataCore,
        apiKey: this.apiKey,
        baseUrl: this.pumpBaseUrl === null ? "" : this.pumpBaseUrl ?? this.baseUrl,
        processEvent: async (pathway: string, event: FlowcoreEvent) => {
          await this.process(pathway as keyof TPathway, event)
        },
      })
      return this.pathwayPump
    }

    this.pathwayPump = new PathwayPump(options, this.logger)
    this.pathwayPump.configure({
      tenant: this.tenant,
      dataCore: this.dataCore,
      apiKey: this.apiKey,
      baseUrl: this.pumpBaseUrl === null ? "" : this.pumpBaseUrl ?? this.baseUrl,
      processEvent: async (pathway: string, event: FlowcoreEvent) => {
        await this.process(pathway as keyof TPathway, event)
      },
    })

    if (this.runtimeEnv === "production" && this.pathwayMode === "managed") {
      this.logger.info("Not starting local pump — production managed pathways rely on control-plane delivery")
      return this.pathwayPump
    }

    try {
      await this.bootstrapLeaderPump()
    } catch (err) {
      await this.stopPump()
      throw err
    }

    return this.pathwayPump
  }

  /**
   * Stop the data pump
   */
  async stopPump(): Promise<void> {
    this.stopCommandPoller()
    if (!this.pathwayPump) {
      this.currentPumpProvisionsPathway = false
      this.currentPumpUsesExplicitPulse = false
      this.currentPumpUsesAutoPulse = false
      return
    }
    await this.pathwayPump.stop()
    this.pathwayPump = null
    this.currentPumpProvisionsPathway = false
    this.currentPumpUsesExplicitPulse = false
    this.currentPumpUsesAutoPulse = false
    this.logger.info("Pump stopped")
  }

  /**
   * Reset the data pump to a specific position or clear state and restart.
   * In cluster mode, the request is routed to the leader automatically.
   *
   * @param position - Target position { timeBucket, eventId? }. If omitted, clears persisted state
   *                   and restarts from the live position. To replay from the very beginning,
   *                   pass the first time bucket explicitly.
   * @param filter   - Optional filter narrowing which pumps to reset. Accepts:
   *                   - `string[]` (legacy): treated as `flowTypes`.
   *                   - `{ flowTypes?, pumpGroups? }`: matches pumps that satisfy every supplied
   *                     criterion (intersection).
   *                   Cluster mode does not yet propagate the filter — it is logged and
   *                   the leader resets all pumps.
   */
  async resetPump(
    position?: PumpState,
    filter?: string[] | { flowTypes?: string[]; pumpGroups?: string[] },
  ): Promise<string[]> {
    if (!this.pathwayPump) {
      throw new Error("Pump not started — call startPump() first")
    }

    const normalized = Array.isArray(filter) ? { flowTypes: filter } : filter

    if (this.clusterManager) {
      if (normalized?.flowTypes?.length || normalized?.pumpGroups?.length) {
        this.logger.warn(
          "Reset filter is not supported in cluster mode — resetting all pumps",
          { filter: normalized },
        )
      }
      await this.clusterManager.requestReset(position)
      return [...this.pathwayPump.registeredFlowTypes]
    }

    return await this.pathwayPump.reset(position, normalized)
  }

  /**
   * Converts a Zod validation error to a human-readable string
   * @param error The Zod validation error to convert
   * @returns A formatted error message string
   */
  private validationErrorToString<Input, Output>(error: z.SafeParseReturnType<Input, Output>["error"]): string {
    const primaryError = error?.errors[0]

    if (!primaryError) {
      return "Unknown validation error"
    }

    const path = primaryError.path.join(".")
    const pathOutput = path ? `${path}: ` : ""

    return `${pathOutput}${primaryError.message}`
  }
}

/**
 * Compatibility layer for the Flowcore Transformer Core SDK
 *
 * This module re-exports components from the @flowcore/sdk-transformer-core package
 * to provide backwards compatibility with existing transformer implementations.
 *
 * @module
 */
import transformerCore, * as transformerModule from "@flowcore/sdk-transformer-core"

/**
 * Node ESM exposes the CommonJS exports as the default. In the compiled
 * require entry the SDK sets __esModule but has no default export.
 */
export const { WebhookBuilder } = transformerCore ?? transformerModule

/**
 * Options for configuring webhook send operations
 *
 * These options control how webhook requests are sent, including timestamps and headers.
 */
export type { WebhookSendOptions } from "@flowcore/sdk-transformer-core"

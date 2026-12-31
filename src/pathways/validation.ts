import { Buffer } from "node:buffer"
import { z as installed } from "zod"
import { z as v3 } from "zod/v3"
import * as core from "zod/v4/core"
import * as mini from "zod/v4/mini"
import { FileEventSchema, FileInputSchema, type PathwayObject } from "./types.ts"

type Validator = v3.AnyZodObject | core.$ZodType

export interface ValidationError {
  issues: { path: PropertyKey[]; message: string }[]
}

type Result = { success: true; data: unknown } | { success: false; error: ValidationError }

export interface PathwayValidators {
  input: Validator
  event: Validator
}

// A single builder may have contracts from both generations. Always construct
// wrappers in the same generation as the supplied object (including Zod Mini).
export function parsePayload(schema: Validator, value: unknown, batch = false): Result {
  if ("_zod" in schema) {
    return core.safeParse(batch ? mini.array(schema) : schema, value)
  }
  return (batch ? v3.array(schema) : schema).safeParse(value)
}

function fileObject(schema: core.$ZodObject, fields: Record<string, core.$ZodType>) {
  // A file field replaces any field of the same name, just as in the v3 merge.
  // Preserve lazy and recursive shape getters without reading them at registration.
  return mini.lazy(() =>
    mini.object(Object.defineProperties({}, {
      ...Object.getOwnPropertyDescriptors(schema._zod.def.shape),
      ...Object.getOwnPropertyDescriptors(fields),
    }))
  )
}

export function validators(schema: PathwayObject = installed.object({}), file = false): PathwayValidators {
  if (!file) return { input: schema, event: schema }
  if (!("_zod" in schema)) {
    return { input: schema.merge(FileInputSchema), event: schema.merge(FileEventSchema) }
  }
  // Overwriting fields would invalidate object-level refinements. Do this check
  // before the builder records any paths or creates webhook writers.
  if (schema._zod.def.checks?.length) {
    throw new Error("File pathways cannot merge a refined Zod 4 object. Refine individual fields instead.")
  }
  const common = { fileId: mini.string(), fileName: mini.string() }
  return {
    input: fileObject(schema, { ...common, fileContent: mini.instanceof(Buffer) }),
    event: fileObject(schema, {
      ...common,
      fileType: mini.string(),
      fileSize: mini.number(),
      data: mini.string(),
      part: mini.number(),
      totalParts: mini.number(),
      checksum: mini.string(),
      hashType: mini.string(),
    }),
  }
}

import { assertEquals } from "https://deno.land/std@0.224.0/assert/mod.ts"
import { stub } from "https://deno.land/std@0.224.0/testing/mock.ts"
import { z } from "zod"
import { PathwaysBuilder, type PathwaysBuilderConfig } from "../src/pathways/builder.ts"
import { PathwayProvisioner } from "../src/pathways/provisioner.ts"

const baseOpts = {
  baseUrl: "https://api.flowcore.io",
  tenant: "test-tenant",
  dataCore: "test-dc",
  apiKey: "fc_testid_testsecret",
  dataCoreDescription: "Test data core",
}

function createBuilder(overrides: Partial<PathwaysBuilderConfig> = {}) {
  return new PathwaysBuilder({
    ...baseOpts,
    ...overrides,
  }).register({
    flowType: "user.0",
    eventType: "created.0",
    schema: z.object({ id: z.string() }),
    flowTypeDescription: "User events",
    description: "User created",
  })
}

Deno.test({
  name: "PathwaysBuilder.provision honors autoProvision",
  sanitizeResources: false,
  sanitizeOps: false,
  fn: async (t) => {
    await t.step(
      "managed prod default — provisions shared resources, skips pathway upsert (no endpointUrl needed)",
      async () => {
        let provisionCalls = 0
        let fetchCalls = 0
        const provisionStub = stub(PathwayProvisioner.prototype, "provision", async () => {
          provisionCalls++
        })
        const fetchStub = stub(globalThis, "fetch", async () => {
          fetchCalls++
          return new Response("{}", { status: 200 })
        })

        try {
          const builder = createBuilder({
            runtimeEnv: "production",
            // pathwayMode defaults to "managed" in production; intentionally NO managedConfig
          })

          await builder.provision()

          assertEquals(provisionCalls, 1, "shared resources should be provisioned once")
          assertEquals(fetchCalls, 0, "no pathway upsert HTTP call when pathway autoProvision is off")
        } finally {
          provisionStub.restore()
          fetchStub.restore()
        }
      },
    )

    await t.step(
      "autoProvision.pathway=true upserts the managed pathway (requires managedConfig)",
      async () => {
        let provisionCalls = 0
        const fetchBodies: Array<Record<string, unknown>> = []
        const provisionStub = stub(PathwayProvisioner.prototype, "provision", async () => {
          provisionCalls++
        })
        const fetchStub = stub(globalThis, "fetch", async (_input, init) => {
          fetchBodies.push(JSON.parse(String((init as RequestInit | undefined)?.body ?? "{}")))
          return new Response(JSON.stringify({ pathwayId: crypto.randomUUID(), status: "created" }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          })
        })

        try {
          const builder = createBuilder({
            runtimeEnv: "production",
            pathwayName: "managed-service",
            autoProvision: { pathway: true },
            managedConfig: {
              endpointUrl: "https://example.com/api/transformer",
              authHeaders: { "x-test": "1" },
            },
          })

          await builder.provision()

          assertEquals(provisionCalls, 1)
          assertEquals(fetchBodies.length, 1)
          assertEquals(fetchBodies[0].type, "managed")
        } finally {
          provisionStub.restore()
          fetchStub.restore()
        }
      },
    )

    await t.step(
      "virtual pathway default — provisions shared resources, skips by-name pathway upsert",
      async () => {
        let provisionCalls = 0
        let fetchCalls = 0
        const provisionStub = stub(PathwayProvisioner.prototype, "provision", async () => {
          provisionCalls++
        })
        const fetchStub = stub(globalThis, "fetch", async () => {
          fetchCalls++
          return new Response("{}", { status: 200 })
        })

        try {
          const builder = createBuilder({
            runtimeEnv: "production",
            pathwayMode: "virtual",
            pathwayName: "virtual-service",
          })

          await builder.provision()

          assertEquals(provisionCalls, 1)
          assertEquals(fetchCalls, 0, "by-name virtual upsert should be skipped when pathway autoProvision is off")
        } finally {
          provisionStub.restore()
          fetchStub.restore()
        }
      },
    )

    await t.step("virtual registration sends only configured display metadata", async () => {
      const requests: Array<{ url: string; body: Record<string, unknown> }> = []
      const provisionStub = stub(PathwayProvisioner.prototype, "provision", () => Promise.resolve())
      const fetchStub = stub(globalThis, "fetch", (input, init) => {
        requests.push({ url: String(input), body: JSON.parse(String(init?.body)) })
        return Promise.resolve(Response.json({ pathwayId: "test-id", status: "updated" }))
      })

      try {
        const options = {
          runtimeEnv: "production",
          pathwayMode: "virtual",
          pathwayName: "orders-service",
          autoProvision: { pathway: true },
        } as const
        const labels = { name: "Order processing", description: "Handles order events" }
        await createBuilder({ ...options, pathwayLabels: labels }).provision()
        await createBuilder(options).provision()

        assertEquals(requests.length, 2)
        assertEquals(requests[0].url.endsWith("/by-name/orders-service"), true)
        assertEquals(requests[1].url, requests[0].url)
        assertEquals(requests[0].body.labels, labels)
        assertEquals("labels" in requests[1].body, false)
      } finally {
        fetchStub.restore()
        provisionStub.restore()
      }
    })

    await t.step("autoProvision=false skips everything", async () => {
      let provisionCalls = 0
      let fetchCalls = 0
      const provisionStub = stub(PathwayProvisioner.prototype, "provision", async () => {
        provisionCalls++
      })
      const fetchStub = stub(globalThis, "fetch", async () => {
        fetchCalls++
        return new Response("{}", { status: 200 })
      })

      try {
        const builder = createBuilder({
          runtimeEnv: "production",
          defaultAutoProvision: false,
        })

        await builder.provision()

        assertEquals(provisionCalls, 0)
        assertEquals(fetchCalls, 0)
      } finally {
        provisionStub.restore()
        fetchStub.restore()
      }
    })

    await t.step("per-call override wins over builder-level autoProvision", async () => {
      let provisionCalls = 0
      const fetchBodies: Array<Record<string, unknown>> = []
      const provisionStub = stub(PathwayProvisioner.prototype, "provision", async () => {
        provisionCalls++
      })
      const fetchStub = stub(globalThis, "fetch", async (_input, init) => {
        fetchBodies.push(JSON.parse(String((init as RequestInit | undefined)?.body ?? "{}")))
        return new Response(JSON.stringify({ pathwayId: crypto.randomUUID(), status: "created" }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        })
      })

      try {
        // Builder says pathway: false (default), per-call override flips it on.
        const builder = createBuilder({
          runtimeEnv: "production",
          pathwayName: "managed-service",
          managedConfig: { endpointUrl: "https://example.com/api/transformer" },
        })

        await builder.provision({ pathway: true })

        assertEquals(provisionCalls, 1)
        assertEquals(fetchBodies.length, 1)
        assertEquals(fetchBodies[0].type, "managed")
      } finally {
        provisionStub.restore()
        fetchStub.restore()
      }
    })

    await t.step("pathway upsert retries transient 500 responses", async () => {
      let fetchCalls = 0
      const provisionStub = stub(PathwayProvisioner.prototype, "provision", () => Promise.resolve())
      const fetchStub = stub(globalThis, "fetch", () => {
        fetchCalls++
        if (fetchCalls < 3) {
          return Promise.resolve(new Response("temporarily unavailable", { status: 500 }))
        }
        return Promise.resolve(
          new Response(JSON.stringify({ pathwayId: "pathway-id", status: "created" }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          }),
        )
      })

      try {
        const builder = createBuilder({
          runtimeEnv: "production",
          pathwayName: "managed-service",
          autoProvision: { pathway: true },
          managedConfig: { endpointUrl: "https://example.com/api/transformer" },
          provisionRetry: { maxAttempts: 3, baseDelayMs: 0, maxDelayMs: 0 },
        })

        await builder.provision()
        assertEquals(fetchCalls, 3)
      } finally {
        provisionStub.restore()
        fetchStub.restore()
      }
    })
  },
})

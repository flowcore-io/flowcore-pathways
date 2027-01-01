// Exercise the packed require entry in a fresh process, including construction
// of the webhook writer. No credentials or network requests are needed.
const { PathwaysBuilder } = require("@flowcore/pathways")
const { z } = require("zod")

new PathwaysBuilder({
  baseUrl: "http://localhost",
  tenant: "test",
  dataCore: "test",
  apiKey: "test",
  autoProvision: { dataCore: false, flowType: false, eventType: false, pathway: false },
}).register({ flowType: "book", eventType: "seats", schema: z.object({ count: z.number() }) })

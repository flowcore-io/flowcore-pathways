// Exercise the entire suite with one physical copy of the specified Zod peer.
// Keep both the Deno import map and checked-in lock untouched.
const [version, ...tests] = Deno.args
if (!/^\d+\.\d+\.\d+$/.test(version)) throw new Error("Pass a Zod version, e.g. 4.6.7")
const { imports } = JSON.parse(await Deno.readTextFile("deno.json"))
for (const name of Object.keys(imports)) {
  if (name === "zod" || name.startsWith("zod/")) imports[name] = "npm:zod@" + version + name.slice(3)
}

const dir = await Deno.makeTempDir()
try {
  await Deno.writeTextFile(dir + "/imports.json", JSON.stringify({ imports }))
  await Deno.copyFile("deno.lock", dir + "/deno.lock")
  const command = new Deno.Command(Deno.execPath(), {
    args: ["test", "-A", "--import-map=" + dir + "/imports.json", "--lock=" + dir + "/deno.lock", ...tests],
    stdout: "inherit",
    stderr: "inherit",
  })
  Deno.exitCode = (await command.spawn().status).code
} finally {
  await Deno.remove(dir, { recursive: true })
}

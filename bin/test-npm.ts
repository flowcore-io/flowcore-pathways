// Run after build:npm. Install a real tarball outside the repo so no imports
// can resolve through this checkout or the build's own node_modules.
async function run(cwd: string, program: string, ...args: string[]) {
  const command = new Deno.Command(program, { cwd, args, stdout: "inherit", stderr: "inherit" })
  if (!(await command.spawn().status).success) throw new Error(program + " failed in " + cwd)
}

const root = await Deno.makeTempDir()
try {
  await run("npm", "npm", "pack", "--silent", "--ignore-scripts", "--pack-destination", root)
  const { version } = JSON.parse(await Deno.readTextFile("npm/package.json"))
  const tarball = root + "/flowcore-pathways-" + version + ".tgz"
  for (const peer of ["3.25.63", "3.25.76", "4.6.6", "4.6.7"]) {
    const dir = root + "/" + peer
    await Deno.mkdir(dir)
    await Deno.writeTextFile(dir + "/package.json", JSON.stringify({ private: true, type: "module" }))
    await Deno.copyFile("tests/fixtures/npm-consumer.ts", dir + "/consumer.ts")
    await Deno.copyFile("tests/fixtures/npm-consumer.cjs", dir + "/consumer.cjs")
    console.log("Checking packed Pathways with Zod " + peer)
    await run(
      dir,
      "npm",
      "install",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      tarball,
      "zod@" + peer,
      "typescript@5.9.3",
      "@types/node@22.18.0",
    )
    await run(
      dir,
      "node",
      "node_modules/typescript/bin/tsc",
      "--strict",
      "--noEmit",
      "--target",
      "es2024",
      "--module",
      "nodenext",
      "consumer.ts",
    )
    await run(dir, "node", "consumer.ts")
    await run(dir, "node", "consumer.cjs")
  }
} finally {
  await Deno.remove(root, { recursive: true })
}

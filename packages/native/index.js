// Multi-platform prebuilt native addon loader with local dev fallback.
const fs = require("node:fs");
const path = require("node:path");

const PLATFORM_MAP = {
  "darwin-arm64": "@forkstep/native-darwin-arm64",
  "darwin-x64": "@forkstep/native-darwin-x64",
  "linux-x64": "@forkstep/native-linux-x64-gnu",
  "linux-arm64": "@forkstep/native-linux-arm64-gnu",
  "win32-x64": "@forkstep/native-win32-x64-msvc",
};

const key = `${process.platform}-${process.arch}`;
const pkgName = PLATFORM_MAP[key];
const localNode = path.join(__dirname, "index.node");

let binding;
if (fs.existsSync(localNode)) {
  binding = require(localNode);
} else if (pkgName) {
  try {
    binding = require(pkgName);
  } catch (err) {
    throw new Error(
      `Could not load prebuilt @forkstep/native binary for ${key} (${pkgName}). ` +
        `Reinstall optional dependencies or build locally via \`pnpm --filter @forkstep/native build\`. ` +
        `Original error: ${err instanceof Error ? err.message : String(err)}`
    );
  }
} else {
  throw new Error(
    `Unsupported platform ${key} for @forkstep/native. Build from source with \`pnpm --filter @forkstep/native build\`.`
  );
}

module.exports = binding;

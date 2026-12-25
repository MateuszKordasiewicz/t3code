#!/usr/bin/env node
"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { prereleaseVersion } = require("../.github/scripts/release-version.cjs");

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    if (token === "--github-output") {
      args.githubOutput = true;
    } else if (token.startsWith("--") && i + 1 < argv.length) {
      args[token.slice(2)] = argv[++i];
    } else {
      throw new Error(`Unexpected argument: ${token}`);
    }
  }
  return args;
}

const args = parseArgs(process.argv.slice(2));
const rawDate = args.date;
const runNumber = args["run-number"];
const sha = args.sha;
if (!rawDate || !runNumber || !sha) {
  throw new Error(
    "Usage: resolve-nightly-release.cjs --date YYYYMMDD --run-number N --sha SHA [--github-output]",
  );
}

const isoDate = /^\d{8}$/.test(rawDate)
  ? `${rawDate.slice(0, 4)}-${rawDate.slice(4, 6)}-${rawDate.slice(6, 8)}T00:00:00Z`
  : rawDate;
const desktopPackage = JSON.parse(
  fs.readFileSync(path.resolve(__dirname, "../apps/desktop/package.json"), "utf8"),
);
const result = prereleaseVersion({
  channel: "nightly",
  desktopVersion: desktopPackage.version,
  date: isoDate,
  runNumber,
  sha,
});

const lines = Object.entries(result).map(([key, value]) => `${key}=${value}`);
const output = `${lines.join("\n")}\n`;
if (args.githubOutput) {
  const target = process.env.GITHUB_OUTPUT;
  if (!target) throw new Error("GITHUB_OUTPUT is not set.");
  fs.appendFileSync(target, output);
} else {
  process.stdout.write(output);
}

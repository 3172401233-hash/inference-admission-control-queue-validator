#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { runScenario } from './simulator.js';

async function main() {
  const files = process.argv.slice(2);
  if (files.length === 0) {
    console.error('用法: node src/cli.js <scenario.json> [more-scenario.json ...]');
    process.exit(1);
  }

  const reports = [];
  for (const file of files) {
    const raw = await readFile(file, 'utf8');
    const scenario = JSON.parse(raw);
    reports.push({ file, report: runScenario(scenario) });
  }
  console.log(JSON.stringify(reports.length === 1 ? reports[0].report : reports, null, 2));
}

main().catch((error) => {
  console.error(error.message);
  process.exit(1);
});

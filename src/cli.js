#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { analyzeScenario } from './analyze.js';
import { renderTextReport } from './report.js';

const args = process.argv.slice(2);
const jsonMode = args.includes('--json');
const strictMode = args.includes('--strict');
const fileArgument = args.find((argument) => !argument.startsWith('--'));
const scriptDirectory = path.dirname(fileURLToPath(import.meta.url));
const scenarioPath = fileArgument
  ? path.resolve(process.cwd(), fileArgument)
  : path.resolve(scriptDirectory, '../scenarios/timeout-reconnect.json');

const input = JSON.parse(await readFile(scenarioPath, 'utf8'));
const report = analyzeScenario(input);

if (jsonMode) {
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
} else {
  process.stdout.write(`${renderTextReport(report, path.relative(process.cwd(), scenarioPath))}\n`);
}

if (
  strictMode &&
  (!report.invariants.recoveredSorted ||
    !report.invariants.recoveredUnique ||
    !report.invariants.recoveredComplete)
) {
  process.exitCode = 1;
}

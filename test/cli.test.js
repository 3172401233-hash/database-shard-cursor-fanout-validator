import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const cliPath = path.join(root, 'src', 'cli.js');
const readmePath = path.join(root, 'README.md');

function runCli(args = []) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], { cwd: root });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    child.on('error', reject);
    child.on('close', (code) => resolve({ code, stdout, stderr }));
  });
}

test('cli emits JSON report for the timeout scenario', async () => {
  const result = await runCli(['scenarios/timeout-reconnect.json', '--json']);
  assert.equal(result.code, 0, result.stderr);
  const report = JSON.parse(result.stdout);
  assert.equal(report.name, 'cursor-timeout-stale-reconnect');
  assert.deepEqual(report.mergeOrder, [
    'a0', 'b0', 'a1', 'a2', 'b1', 'a3', 'a4', 'b2', 'a5', 'b3',
  ]);
  assert.ok(report.recoveryActions.length >= 3);
});

test('cli default run renders the Chinese text report and exits 0', async () => {
  const result = await runCli();
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /分片游标扇出验证报告/);
  assert.match(result.stdout, /每个分片应继续的位置/);
  assert.match(result.stdout, /恢复动作/);
  assert.match(result.stdout, /重复行/);
  assert.match(result.stdout, /漏行/);
});

test('README documents that the validator does not connect to a database', async () => {
  const readme = await readFile(readmePath, 'utf8');
  assert.match(readme, /不连接(任何)?数据库|无需数据库|no database/i);
  assert.match(readme, /node --test/);
  assert.match(readme, /24\.16\.0/);
});

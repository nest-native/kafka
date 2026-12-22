import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { describe, it } from 'node:test';

/**
 * `@platformatic/kafka` is an optional peer, loaded only when
 * `createPlatformaticDriver` runs, so an application that never installed it
 * loads every entrypoint, the `@nest-native/kafka/platformatic` one included.
 * Each case runs in a fresh Node process in which the peer cannot be resolved:
 * this process has it installed, and `test:cov` runs every spec in one process.
 */
const packageDir = path.resolve(__dirname, '..');
const repoRoot = path.resolve(packageDir, '..', '..');

const LOAD_WITHOUT_PLATFORMATIC = `
const Module = require('node:module');
const resolve = Module._resolveFilename;
Module._resolveFilename = function (request, ...rest) {
  if (request === '@platformatic/kafka' || request.startsWith('@platformatic/kafka/')) {
    const error = new Error("Cannot find module '" + request + "'");
    error.code = 'MODULE_NOT_FOUND';
    throw error;
  }
  return resolve.call(this, request, ...rest);
};
let result;
try {
  const entrypoint = require(process.env.KAFKA_ENTRYPOINT);
  result = { loaded: true };
  if (process.env.CREATE_DRIVER) {
    try {
      entrypoint.createPlatformaticDriver({ brokers: [] }, {});
      result.created = true;
    } catch (error) {
      result.created = false;
      result.error = String(error && error.message);
    }
  }
} catch (error) {
  result = { loaded: false, error: String(error && error.message) };
}
process.stdout.write('\\n' + JSON.stringify(result) + '\\n');
`;

interface LoadResult {
  loaded: boolean;
  created?: boolean;
  error?: string;
}

function loadWithoutPlatformatic(entrypoint: string, createDriver = false): LoadResult {
  const { NODE_TEST_CONTEXT: _, ...env } = process.env;
  const output = execFileSync(
    process.execPath,
    [
      '--require',
      'ts-node/register',
      '--require',
      'reflect-metadata',
      '-e',
      LOAD_WITHOUT_PLATFORMATIC,
    ],
    {
      cwd: repoRoot,
      encoding: 'utf8',
      env: {
        ...env,
        // Not a coverage source; see kafka-outbox.entrypoint.spec.ts.
        NODE_V8_COVERAGE: '',
        KAFKA_ENTRYPOINT: path.join(packageDir, entrypoint),
        CREATE_DRIVER: createDriver ? '1' : '',
        TS_NODE_PROJECT: 'tsconfig.spec.json',
        TS_NODE_TRANSPILE_ONLY: 'true',
        TS_NODE_COMPILER_OPTIONS: JSON.stringify({ rootDir: repoRoot }),
      },
    },
  );
  const lines = output.trim().split('\n');
  return JSON.parse(lines[lines.length - 1]);
}

describe('the @platformatic/kafka optional peer', () => {
  it('is not needed to load the package root', () => {
    assert.deepEqual(loadWithoutPlatformatic('index.ts'), { loaded: true });
  });

  it('is not needed to load the testing entrypoint', () => {
    assert.deepEqual(loadWithoutPlatformatic('testing/index.ts'), { loaded: true });
  });

  it('is not needed to load the platformatic entrypoint, only to create its driver', () => {
    const result = loadWithoutPlatformatic('platformatic/index.ts', true);

    // The driver failing for want of the peer shows the cases above really
    // ran without it.
    assert.equal(result.loaded, true);
    assert.equal(result.created, false);
    assert.match(
      String(result.error),
      /^The optional peer "@platformatic\/kafka" is not installed\./,
    );
  });
});

#!/usr/bin/env node
// CLI entry point for the @wecode/bridge-runtime-sdk sidecar process.
// Communicates with the Java Channel L1 adapter via NDJSON over stdin/stdout.

import { createSidecarCore } from './lib/sidecar-core.mjs';

const core = createSidecarCore({
  input: process.stdin,
  output: process.stdout,
  onShutdown: () => {
    process.exit(0);
  },
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => {
    core.shutdown().catch(() => process.exit(1));
  });
}

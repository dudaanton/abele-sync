import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    include: ['scripts/bigfile-cost.bench.ts'],
    testTimeout: 1800000,
    fileParallelism: false,
  },
})

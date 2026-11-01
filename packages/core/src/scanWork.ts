import { checkCancellation } from './cancellation.js'

export interface ScanScheduling {
  /** Yield a host task (not merely a resolved promise). Defaults to a posted message. */
  yieldTask?: () => Promise<void>
  signal?: AbortSignal
}

const scheduling = new WeakMap<object, () => ScanScheduling>()
export function bindScanScheduling(target: object, options: () => ScanScheduling): void {
  scheduling.set(target, options)
}
export function scanScheduling(target: object): ScanScheduling {
  return scheduling.get(target)?.() ?? {}
}

/** Message tasks avoid the browser's nested-timer clamp. Close both ports after
 * delivery: an idle SDK must not keep a renderer/Node process alive. */
function hostTask(): Promise<void> {
  if (typeof MessageChannel === 'undefined') return new Promise((resolve) => setTimeout(resolve, 0))
  return new Promise((resolve) => {
    const channel = new MessageChannel()
    channel.port1.onmessage = () => {
      channel.port1.close()
      channel.port2.close()
      resolve()
    }
    channel.port2.postMessage(null)
  })
}

/** Macrotask checkpoints: resolved promises alone never let a renderer paint. */
export class ScanWork {
  private count = 0
  private started = performance.now()
  constructor(private readonly opts: ScanScheduling = {}) {}
  step(): Promise<void> | undefined {
    checkCancellation(this.opts.signal)
    if (++this.count < 256 && performance.now() - this.started < 8) return
    return this.yield()
  }
  private async yield() {
    await (this.opts.yieldTask?.() ?? hostTask())
    checkCancellation(this.opts.signal)
    this.count = 0
    this.started = performance.now()
  }

  async collect<T>(items: Iterable<T>, keep: (item: T) => boolean = () => true): Promise<T[]> {
    const out: T[] = []
    for (const item of items) {
      const checkpoint = this.step()
      if (checkpoint) await checkpoint
      if (keep(item)) out.push(item)
    }
    return out
  }

  async map<T, U>(items: Iterable<T>, project: (item: T) => U): Promise<U[]> {
    const out: U[] = []
    for (const item of items) {
      const checkpoint = this.step()
      if (checkpoint) await checkpoint
      out.push(project(item))
    }
    return out
  }

  async set<T>(items: Iterable<T>): Promise<Set<T>> {
    const out = new Set<T>()
    for (const item of items) {
      const checkpoint = this.step()
      if (checkpoint) await checkpoint
      out.add(item)
    }
    return out
  }

  /** Stable merge sort: native sort cannot yield inside its comparison callback. */
  async sort<T>(items: T[], compare: (a: T, b: T) => number): Promise<void> {
    if (items.length < 2) return
    let ordered = true
    for (let at = 1; at < items.length; at++) {
      const checkpoint = this.step()
      if (checkpoint) await checkpoint
      if (compare(items[at - 1]!, items[at]!) > 0) {
        ordered = false
        break
      }
    }
    if (ordered) return
    let source = items,
      target = new Array<T>(items.length)
    for (let width = 1; width < items.length; width *= 2) {
      for (let start = 0; start < items.length; start += 2 * width) {
        const middle = Math.min(start + width, items.length)
        const end = Math.min(start + 2 * width, items.length)
        let left = start,
          right = middle
        for (let at = start; at < end; at++) {
          const checkpoint = this.step()
          if (checkpoint) await checkpoint
          target[at] =
            right === end || (left < middle && compare(source[left]!, source[right]!) <= 0)
              ? source[left++]!
              : source[right++]!
        }
      }
      ;[source, target] = [target, source]
    }
    if (source !== items)
      for (let at = 0; at < items.length; at++) {
        const checkpoint = this.step()
        if (checkpoint) await checkpoint
        items[at] = source[at]!
      }
  }
}

/** One visit per ancestor (linear in the number of path components). */
export function* parents(path: string): Generator<string> {
  for (let end = path.lastIndexOf('/'); end >= 0; end = path.lastIndexOf('/', end - 1)) {
    yield path.slice(0, end)
    if (end === 0) break
  }
}

/** Iterate several inputs without first copying a vault-sized spread. */
export function* chain<T>(...inputs: Iterable<T>[]): Generator<T> {
  for (const input of inputs) yield* input
}

/** Preserve synchronous helpers while the engine drains their steps cooperatively. */
export function runSteps<T>(steps: Generator<void, T>, work: ScanWork): Promise<T>
export function runSteps<T>(steps: Generator<void, T>): T
export function runSteps<T>(steps: Generator<void, T>, work?: ScanWork): T | Promise<T> {
  if (work)
    return (async () => {
      for (;;) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        const next = steps.next()
        if (next.done) return next.value
      }
    })()
  for (;;) {
    const next = steps.next()
    if (next.done) return next.value
  }
}

import {
  MemoryStateStore,
  POINT_SETTLEMENT,
  type PointSettlement,
  type PointSettlementPlan,
  type StateStore,
  type StateEntry,
  type Journal,
} from '../../src/state.js'
import { SimScheduler } from './scheduler.js'

class EpochMemoryStateStore extends MemoryStateStore {
  constructor(
    private readonly scheduler: SimScheduler,
    pointSettlement: boolean
  ) {
    super(pointSettlement)
  }
  protected publicationFence(): () => void {
    const epoch = this.scheduler.epoch
    return () => this.scheduler.fence(epoch)
  }
}

/** Durable process image plus revocable private patches. A cursor commit must not
 * clone the whole inventory: that makes the simulator itself quadratic. */
export class DurableStateStore implements StateStore {
  readonly transactionScoped = true
  private active = true
  private readonly epoch: number
  private readonly disk: { state: EpochMemoryStateStore }
  private readonly view: StateStore
  readonly [POINT_SETTLEMENT]?: PointSettlement
  constructor(
    private readonly scheduler: SimScheduler,
    disk?: { state: EpochMemoryStateStore },
    view?: StateStore,
    pointSettlement = false
  ) {
    this.epoch = scheduler.epoch
    this.disk = disk ?? { state: new EpochMemoryStateStore(scheduler, pointSettlement) }
    this.view = view ?? this.disk.state
    const point = this.view[POINT_SETTLEMENT]
    if (point) {
      this[POINT_SETTLEMENT] = async <T>(
        plan: PointSettlementPlan,
        publish: (tx: StateStore) => Promise<T>
      ) => {
        await this.scheduler.point('state.point.beforeSnapshot', this.epoch)
        const result = await point.bind(this.view)<T>(plan, async (scope) => {
          const tx = new DurableStateStore(this.scheduler, this.disk, scope)
          try {
            await this.scheduler.point('state.point.afterSnapshot', this.epoch)
            const value = await publish(tx)
            await this.scheduler.point('state.point.beforeFlush', this.epoch)
            return value
          } finally {
            tx.active = false
          }
        })
        await this.scheduler.point('state.point.afterFlush', this.epoch)
        return result
      }
    }
  }
  reopen(): DurableStateStore {
    return new DurableStateStore(this.scheduler, this.disk)
  }
  private async access<T>(label: string, fn: (state: StateStore) => T | Promise<T>): Promise<T> {
    if (!this.active) throw new Error('expired transaction epoch')
    await this.scheduler.point(`state.${label}`, this.epoch)
    this.scheduler.fence(this.epoch)
    const result = await fn(this.view)
    this.scheduler.fence(this.epoch)
    return result
  }
  get(path: string) {
    return this.access('get', (s) => s.get(path))
  }
  afterCommit(acknowledge: () => void): void {
    if (!this.active) throw new Error('expired transaction epoch')
    this.scheduler.fence(this.epoch)
    this.view.afterCommit?.(acknowledge)
  }
  byFileId(id: string) {
    return this.access('byFileId', (s) => s.byFileId(id))
  }
  async *all() {
    const entries = await this.access('all', async (s) => {
      const entries: StateEntry[] = []
      for await (const entry of s.all()) entries.push(entry)
      return entries
    })
    yield* entries
  }
  put(entry: StateEntry) {
    return this.access('put', (s) => s.put(entry))
  }
  delete(path: string) {
    return this.access('delete', (s) => s.delete(path))
  }
  getCursor() {
    return this.access('getCursor', (s) => s.getCursor())
  }
  setCursor(seq: number) {
    return this.access('setCursor', (s) => s.setCursor(seq))
  }
  getJournal() {
    return this.access('getJournal', async (s) => structuredClone(await s.getJournal()))
  }
  setJournal(journal: Journal | null) {
    return this.access('setJournal', (s) => s.setJournal(structuredClone(journal)))
  }
  getMeta(key: string) {
    return this.access('getMeta', (s) => s.getMeta!(key))
  }
  setMeta(key: string, value: string | null) {
    return this.access('setMeta', (s) => s.setMeta!(key, value))
  }
  metadataKeys(prefix: string) {
    return this.access('metadataKeys', (s) => s.metadataKeys!(prefix))
  }
  async transaction<T>(fn: (tx: StateStore) => Promise<T>): Promise<T> {
    await this.scheduler.point('state.begin', this.epoch)
    if (!this.active) throw new Error('expired transaction epoch')
    this.scheduler.fence(this.epoch)
    return this.view.transaction(async (view) => {
      const tx = new DurableStateStore(this.scheduler, this.disk, view)
      try {
        const result = await fn(tx)
        await this.scheduler.point('state.commit', this.epoch)
        return result
      } finally {
        tx.active = false
      }
    })
  }
}

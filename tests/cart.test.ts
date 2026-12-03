import {
  NEVER, Observable, ReplaySubject, Subject, map, timer, throwError
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { describe, expect, it, vi } from 'vitest'
import {
  cartCount, createCartActions, createCartWorkflow, emptyCart, reduceCart,
  toView, type Cart, type CartAction, type CartView, type ProductId
} from '../src/cart.js'

const clock = () => new TestScheduler((actual, expected) =>
  expect(actual).toEqual(expected)
)

const inputs = () => ({
  actions$: new Subject<CartAction>(),
  checkoutRequested$: new Subject<void>(),
  stop$: new ReplaySubject<void>(1)
})

const addCoffee: CartAction = { kind: 'add', id: 'coffee' }

describe('Purpose: pure domain invariants', () => {
  it('derives totals, retains previous snapshots and ignores invalid quantities', () => {
    const first = reduceCart(emptyCart, addCoffee)
    const second = reduceCart(first, { kind: 'setQuantity', id: 'coffee', quantity: 3 })
    const third = reduceCart(second, { kind: 'add', id: 'tea' })
    expect(emptyCart).toEqual({})
    expect(first).toEqual({ coffee: 1 })
    expect(second).toEqual({ coffee: 3 })
    expect(toView(third, { kind: 'idle' })).toMatchObject({
      count: 4, totalCents: 4400
    })
    for (const quantity of [-1, 100, 1.5, NaN, Infinity]) {
      expect(reduceCart(third, { kind: 'setQuantity', id: 'coffee', quantity })).toBe(third)
    }
    const full = reduceCart(third, { kind: 'setQuantity', id: 'coffee', quantity: 99 })
    expect(reduceCart(full, addCoffee)).toBe(full)
    expect(reduceCart(third, { kind: 'setQuantity', id: 'coffee', quantity: 0 }))
      .toEqual({ tea: 1 })
    expect(cartCount(reduceCart(third, { kind: 'clear' }))).toBe(0)
  })
})

describe('Architecture: static composition', () => {
  it('merges live edit intents into one ordered action flow', () => {
    const add$ = new Subject<ProductId>()
    const quantity$ = new Subject<{ id: ProductId; quantity: number }>()
    const remove$ = new Subject<ProductId>()
    const clear$ = new Subject<void>()
    const received: CartAction[] = []
    const actions$ = createCartActions({ add$, quantity$, remove$, clear$ })
    const connection = actions$.subscribe(action => received.push(action))
    add$.next('coffee')
    quantity$.next({ id: 'tea', quantity: 2 })
    remove$.next('coffee')
    clear$.next()
    connection.unsubscribe()
    add$.next('tea')
    expect(received).toEqual([
      addCoffee, { kind: 'setQuantity', id: 'tea', quantity: 2 },
      { kind: 'remove', id: 'coffee' }, { kind: 'clear' }
    ])
  })
})

describe('Execution: reactive workflow obligations', () => {
  it('is lazy, shares the execution, ignores empty and overlapping requests, and captures a snapshot', () => {
    const scheduler = clock()
    scheduler.run(() => {
      const ports = inputs()
      const submitOrder = vi.fn((_cart: Cart) =>
        timer(10, scheduler).pipe(map(() => ({ id: 'R1' })))
      )
      const onView = vi.fn()
      const onClose = vi.fn()
      const views: Array<{ time: number; view: CartView }> = []
      const second: CartView[] = []
      const view$ = createCartWorkflow({
        ...ports, submitOrder, scheduler, onView, onClose
      })
      expect(submitOrder).not.toHaveBeenCalled()
      expect(onView).not.toHaveBeenCalled()
      view$.subscribe(view => views.push({ time: scheduler.now(), view }))
      scheduler.schedule(() => ports.checkoutRequested$.next(), 1) // empty
      scheduler.schedule(() => ports.actions$.next(addCoffee), 2)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 3)
      scheduler.schedule(() => ports.actions$.next(addCoffee), 4)
      scheduler.schedule(() => view$.subscribe(view => second.push(view)), 5)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 6) // busy
      scheduler.schedule(() => ports.stop$.next(), 20)
      scheduler.flush()

      expect(views.map(({ time, view }) => [time, view.count, view.checkout.kind])).toEqual([
        [0, 0, 'idle'], [2, 1, 'idle'], [3, 1, 'busy'],
        [4, 2, 'busy'], [13, 2, 'success']
      ])
      expect(second[0]).toMatchObject({ count: 2, checkout: { kind: 'busy' } })
      expect(submitOrder).toHaveBeenCalledTimes(1)
      expect(submitOrder).toHaveBeenCalledWith({ coffee: 1 })
      expect(views.at(-1)?.view.checkout).toEqual({
        kind: 'success', cart: { coffee: 1 }, receipt: { id: 'R1' }
      })
      expect(onView).toHaveBeenCalledTimes(views.length)
      expect(onClose).toHaveBeenCalledTimes(1)
    })
  })

  it('contains an order error and permits a subsequent request', () => {
    const scheduler = clock()
    scheduler.run(() => {
      const ports = inputs()
      const failure = new Error('simulated failure')
      const submitOrder = vi.fn((_cart: Cart) =>
        timer(4, scheduler).pipe(map(() => ({ id: 'R2' })))
      ).mockImplementationOnce(() => throwError(() => failure))
      const views: CartView[] = []
      const errors: unknown[] = []
      createCartWorkflow({ ...ports, submitOrder, scheduler }).subscribe({
        next: view => views.push(view), error: error => errors.push(error)
      })
      scheduler.schedule(() => ports.actions$.next(addCoffee), 1)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 2)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 3)
      scheduler.schedule(() => ports.stop$.next(), 10)
      scheduler.flush()
      expect(errors).toEqual([])
      expect(views.some(view => view.checkout.kind === 'failure' &&
        view.checkout.error === failure)).toBe(true)
      expect(views.at(-1)?.checkout.kind).toBe('success')
      expect(submitOrder).toHaveBeenCalledTimes(2)
    })
  })

  it('times out a silent inner order and accepts a new request afterwards', () => {
    const scheduler = clock()
    scheduler.run(() => {
      const ports = inputs()
      const submitOrder = vi.fn((_cart: Cart) =>
        timer(2, scheduler).pipe(map(() => ({ id: 'R2' })))
      ).mockImplementationOnce(() => NEVER)
      const statuses: Array<[number, string]> = []
      createCartWorkflow({
        ...ports, submitOrder, scheduler, timeoutMs: 10
      }).subscribe(view => statuses.push([scheduler.now(), view.checkout.kind]))
      scheduler.schedule(() => ports.actions$.next(addCoffee), 1)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 2)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 13)
      scheduler.schedule(() => ports.stop$.next(), 20)
      scheduler.flush()
      expect(statuses).toContainEqual([12, 'failure'])
      expect(statuses).toContainEqual([15, 'success'])
      expect(submitOrder).toHaveBeenCalledTimes(2)
    })
  })

  it('closes the active inner order on application shutdown', () => {
    const scheduler = clock()
    scheduler.run(() => {
      const ports = inputs()
      const teardowns: number[] = []
      const submitOrder = vi.fn((_cart: Cart) => new Observable<{ id: string }>(
        subscriber => {
          const work = scheduler.schedule(() => {
            subscriber.next({ id: 'late' })
            subscriber.complete()
          }, 20)
          return () => { teardowns.push(scheduler.now()); work.unsubscribe() }
        }
      ))
      const received: CartView[] = []
      const onClose = vi.fn()
      const complete = vi.fn()
      const view$ = createCartWorkflow({ ...ports, submitOrder, scheduler, onClose })
      view$.subscribe({ next: view => received.push(view), complete })
      scheduler.schedule(() => ports.actions$.next(addCoffee), 1)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 2)
      scheduler.schedule(() => { ports.stop$.next(); ports.stop$.complete() }, 5)
      scheduler.schedule(() => ports.checkoutRequested$.next(), 6)
      scheduler.schedule(() => view$.subscribe(), 7)
      scheduler.flush()
      expect(received.map(view => view.checkout.kind)).toEqual(['idle', 'idle', 'busy'])
      expect(teardowns).toEqual([5])
      expect(complete).toHaveBeenCalledTimes(1)
      expect(onClose).toHaveBeenCalledTimes(1)
      expect(submitOrder).toHaveBeenCalledTimes(1)
    })
  })

  it('disconnects at zero consumers, restarts fresh before close, and never restarts after close', () => {
    const ports = inputs()
    const onClose = vi.fn()
    const submitOrder = vi.fn((_cart: Cart) => NEVER)
    const view$ = createCartWorkflow({ ...ports, submitOrder, onClose })
    const first: CartView[] = []
    const connection = view$.subscribe(view => first.push(view))
    ports.actions$.next(addCoffee)
    ports.checkoutRequested$.next()
    connection.unsubscribe()
    expect(onClose).toHaveBeenCalledTimes(1)
    const next: CartView[] = []
    const reconnected = view$.subscribe(view => next.push(view))
    expect(next[0]?.cart).toEqual({})
    reconnected.unsubscribe()
    ports.stop$.next()
    ports.stop$.complete()
    const afterClose = vi.fn()
    const complete = vi.fn()
    view$.subscribe({ next: afterClose, complete })
    expect(afterClose).not.toHaveBeenCalled()
    expect(complete).toHaveBeenCalledTimes(1)
    expect(submitOrder).toHaveBeenCalledTimes(1)
  })
})

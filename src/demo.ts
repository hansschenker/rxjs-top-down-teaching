import {
  distinctUntilChanged, map, mergeMap, of, ReplaySubject, Subject,
  throwError, timer
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  createCartActions, createCartWorkflow, toView,
  type Cart, type ProductId
} from './cart.js'

// A virtual-time teaching harness; no network requests or actual orders.
const scheduler = new TestScheduler(() => {})

scheduler.run(() => {
  const add$ = new Subject<ProductId>()
  const quantity$ = new Subject<{ id: ProductId; quantity: number }>()
  const remove$ = new Subject<ProductId>()
  const clear$ = new Subject<void>()
  const checkoutRequested$ = new Subject<void>()
  const stop$ = new ReplaySubject<void>(1)

  const actions$ = createCartActions({ add$, quantity$, remove$, clear$ })
  const log = (message: string) => console.log(
    String(scheduler.now()).padStart(4, ' ') + ' ms | ' + message
  )
  const money = (cents: number) => 'CHF ' + (cents / 100).toFixed(2)

  let attempts = 0
  const submitOrder = (cart: Cart) => {
    const attempt = ++attempts
    log('Connect mock order ' + attempt + ' for ' +
      money(toView(cart, { kind: 'idle' }).totalCents))
    return timer(600, scheduler).pipe(
      mergeMap(() => attempt === 1
        ? throwError(() => new Error('Simulated order failure'))
        : of({ id: 'MOCK-' + attempt }))
    )
  }

  const view$ = createCartWorkflow({
    actions$, checkoutRequested$, stop$, submitOrder, scheduler,
    onClose: () => log('Shared workflow closed')
  })

  // CONNECT: one upstream execution, two consumers.
  view$.subscribe({
    next: view => log(
      'Cart: ' + view.count + ' item(s), ' + money(view.totalCents) +
      ' | Checkout: ' + view.checkout.kind +
      (view.checkout.kind === 'success' ? ' ' + view.checkout.receipt.id : '')
    ),
    complete: () => log('Display completed')
  })
  view$.pipe(map(view => view.count), distinctUntilChanged()).subscribe(
    count => log('Badge: ' + count)
  )

  const at = (time: number, action: () => void) =>
    scheduler.schedule(action, time)

  at(10, () => add$.next('coffee'))
  at(20, () => add$.next('tea'))
  at(100, () => checkoutRequested$.next())
  at(150, () => {
    log('Duplicate checkout requested')
    checkoutRequested$.next()
  })
  at(300, () => add$.next('coffee'))
  at(800, () => checkoutRequested$.next())
  at(1500, () => checkoutRequested$.next())
  at(1600, () => {
    log('Application closed')
    stop$.next()
    stop$.complete()
  })
  at(1700, () => {
    log('Post-close request: no new order')
    checkoutRequested$.next()
  })
})

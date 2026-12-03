import {
  asyncScheduler, catchError, combineLatest, defer, distinctUntilChanged,
  exhaustMap, filter, finalize, first, map, merge, of, scan, shareReplay,
  startWith, takeUntil, tap, timeout, withLatestFrom,
  type Observable, type SchedulerLike
} from 'rxjs'

export const productIds = ['coffee', 'tea'] as const
export type ProductId = typeof productIds[number]

export const catalog: Readonly<Record<ProductId, { readonly title: string; readonly unitCents: number }>> = {
  coffee: { title: 'Coffee', unitCents: 1200 },
  tea: { title: 'Tea', unitCents: 800 }
}

export type Cart = Readonly<Partial<Record<ProductId, number>>>
export const emptyCart: Cart = Object.freeze({})

export type CartAction =
  | { readonly kind: 'add'; readonly id: ProductId }
  | { readonly kind: 'setQuantity'; readonly id: ProductId; readonly quantity: number }
  | { readonly kind: 'remove'; readonly id: ProductId }
  | { readonly kind: 'clear' }

export type CartLine = {
  readonly id: ProductId
  readonly title: string
  readonly quantity: number
  readonly unitCents: number
  readonly totalCents: number
}

export type Receipt = { readonly id: string }

export type CheckoutState =
  | { readonly kind: 'idle' }
  | { readonly kind: 'busy'; readonly cart: Cart }
  | { readonly kind: 'success'; readonly cart: Cart; readonly receipt: Receipt }
  | { readonly kind: 'failure'; readonly cart: Cart; readonly error: unknown }

export type CartView = {
  readonly cart: Cart
  readonly lines: readonly CartLine[]
  readonly count: number
  readonly totalCents: number
  readonly checkout: CheckoutState
}

const setQuantity = (cart: Cart, id: ProductId, quantity: number): Cart => {
  if (!Number.isInteger(quantity) || quantity < 0 || quantity > 99) return cart
  if ((cart[id] ?? 0) === quantity) return cart
  if (quantity === 0) {
    const { [id]: removed, ...remaining } = cart
    return remaining
  }
  return { ...cart, [id]: quantity }
}

// Pure domain logic. Invalid quantities and unchanged actions are no-ops.
export const reduceCart = (cart: Cart, action: CartAction): Cart => {
  switch (action.kind) {
    case 'add':
      return setQuantity(cart, action.id, (cart[action.id] ?? 0) + 1)
    case 'setQuantity':
      return setQuantity(cart, action.id, action.quantity)
    case 'remove':
      return setQuantity(cart, action.id, 0)
    case 'clear':
      return cartCount(cart) === 0 ? cart : emptyCart
  }
}

export const cartCount = (cart: Cart): number =>
  productIds.reduce((count, id) => count + (cart[id] ?? 0), 0)

export const cartLines = (cart: Cart): readonly CartLine[] =>
  productIds.flatMap(id => {
    const quantity = cart[id] ?? 0
    const { title, unitCents } = catalog[id]
    return quantity === 0 ? [] : [
      { id, title, quantity, unitCents, totalCents: unitCents * quantity }
    ]
  })

export const toView = (cart: Cart, checkout: CheckoutState): CartView => {
  const lines = cartLines(cart)
  return {
    cart, lines, checkout,
    count: cartCount(cart),
    totalCents: lines.reduce((total, line) => total + line.totalCents, 0)
  }
}

export type EditSources = {
  add$: Observable<ProductId>
  quantity$: Observable<{ id: ProductId; quantity: number }>
  remove$: Observable<ProductId>
  clear$: Observable<void>
}

// STRUCTURE + CONTENT: static composition of business intents.
export const createCartActions = ({
  add$, quantity$, remove$, clear$
}: EditSources): Observable<CartAction> =>
  merge(
    add$.pipe(map(id => ({ kind: 'add', id } as const))),
    quantity$.pipe(map(({ id, quantity }) =>
      ({ kind: 'setQuantity', id, quantity } as const))),
    remove$.pipe(map(id => ({ kind: 'remove', id } as const))),
    clear$.pipe(map(() => ({ kind: 'clear' } as const)))
  )

export type CartWorkflowInputs = {
  actions$: Observable<CartAction>
  checkoutRequested$: Observable<void>
  // The application owner should supply a replaying one-time stop signal.
  stop$: Observable<unknown>
  submitOrder: (cart: Cart) => Observable<Receipt>
  scheduler?: SchedulerLike
  timeoutMs?: number
  onView?: (view: CartView) => void
  onClose?: () => void
}

const idle: CheckoutState = { kind: 'idle' }

// Construct a description; no subscription or order execution occurs here.
export const createCartWorkflow = ({
  actions$, checkoutRequested$, stop$, submitOrder,
  scheduler = asyncScheduler, timeoutMs = 2000,
  onView = () => {}, onClose = () => {}
}: CartWorkflowInputs): Observable<CartView> => {
  // CONTENT + DISTRIBUTION: one remembered cart for both internal consumers.
  const cart$ = actions$.pipe(
    scan(reduceCart, emptyCart),
    startWith(emptyCart),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true })
  )

  const checkoutState$: Observable<CheckoutState> = checkoutRequested$.pipe(
    // STRUCTURE: only the request triggers capture of the latest cart.
    withLatestFrom(cart$),
    filter(([, cart]) => cartCount(cart) > 0),
    // DYNAMIC COMPOSITION + CONCURRENCY: ignore requests while busy.
    exhaustMap(([, cart]) => defer(() => submitOrder(cart)).pipe(
      // TIME + LIFETIME: one receipt within a finite deadline.
      timeout({ first: timeoutMs, scheduler }),
      first(),
      map(receipt => ({ kind: 'success', cart, receipt } as const)),
      // RECOVERY: keep the outer checkout workflow alive.
      catchError(error => of({ kind: 'failure', cart, error } as const)),
      startWith({ kind: 'busy', cart } as const)
    )),
    startWith(idle)
  )

  return combineLatest({ cart: cart$, checkout: checkoutState$ }).pipe(
    map(({ cart, checkout }) => toView(cart, checkout)),
    // OBSERVATION: once per shared view emission.
    tap(onView),
    // LIFETIME: downstream of dynamic composition, cancels inner work.
    takeUntil(stop$),
    finalize(onClose),
    // DISTRIBUTION: one upstream execution; latest view for late consumers.
    shareReplay({ bufferSize: 1, refCount: true })
  )
}

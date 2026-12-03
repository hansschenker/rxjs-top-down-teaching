# Business Case 01 — Shopping Cart

[Course overview](../README.md) · [Implementation](../src/cart.ts) · [Execution demo](../src/demo.ts) · [Tests](../tests/cart.test.ts)

*RxJS — From Top to Bottom. Created with the help of OpenAI GPT-6.2 (ChatGPT).*

The objective is to design a reactive shopping workflow without beginning with an operator catalogue. At every level, the student answers a different question. Only at level 5 do we assemble the RxJS implementation.

## Level 1 — Purpose

**Question: What business workflow do we want to realize?**

The shopper selects products, changes their quantities, sees the current cart and total, and requests checkout. The business needs consistent cart state, a responsive user interface, protection from overlapping checkout requests, and a clearly defined application lifetime.

### Business vocabulary

| Event | Business meaning |
| --- | --- |
| AddProduct | Add one unit of a product |
| SetQuantity | Replace a product's quantity; zero removes it |
| RemoveProduct | Remove the product |
| ClearCart | Remove all products |
| CheckoutRequested | Request an order for the current cart |
| OrderAccepted | The simulated order operation returns a receipt |
| OrderFailed | The order operation fails or exceeds its response deadline |
| ApplicationClosed | End the workflow |

### Business rules and invariants

- The catalogue has Coffee (CHF 12.00) and Tea (CHF 8.00). Prices are fixed for this lesson.
- The cart starts empty. Quantities are integers between 1 and 99 for stored lines; zero means absence. Invalid quantities are ignored, and adding to a line already at 99 does nothing.
- Totals are derived, never independently updated: sum of unit price in cents multiplied by quantity. Every edit produces an immutable new snapshot or returns the existing snapshot for a no-op.
- An empty cart cannot be checked out. The implementation ignores such a request.
- An accepted checkout captures the current cart snapshot. While its order request is active, further checkout requests are ignored, not queued or used to cancel the current order.
- The shopper can continue editing while checkout runs. An order result refers to its captured snapshot, not the cart's later state.
- A failed or timed-out order becomes a failure state; the shopper can request another checkout. There is no automatic order retry.
- A successful order does not automatically clear the current cart in this lesson. A production workflow would explicitly reconcile purchased items with subsequent edits and use server-side idempotency and inventory validation.
- Closing the application cancels its active subscriptions and pending simulated work. No further orders are initiated by the closed workflow.

These rules are deliberately chosen teaching policies, not universal e-commerce requirements.

```mermaid
flowchart LR
  Shopper["Shopper"] --> Edit["Edit cart"]
  Edit --> Cart["Current cart"]
  Cart --> Display["See items and total"]
  Shopper --> Checkout["Request checkout"]
  Cart --> Checkout
  Checkout --> Order["Process order snapshot"]
  Order --> Status["Show receipt or failure"]
```

**Learning outcome:** Explain the workflow and its invariants without mentioning an RxJS operator.

## Level 2 — Architecture

**Question: Where does each responsibility belong in the reactive machine?**

Identify producers, the core workflow, distributors, consumers, and lifecycle boundaries before selecting mechanisms.

```mermaid
flowchart TB
  subgraph Life["Lifetime control — application connection boundary"]
    direction TB
    subgraph Core["Core workflow — structure and content"]
      direction TB
      Add["Add product"] -->|product ID| Static["Static Combinator: cart actions"]
      Qty["Set quantity"] -->|ID and quantity| Static
      Remove["Remove product"] -->|product ID| Static
      Clear["Clear cart"] -->|clear signal| Static
      Static -->|Action| State["State accumulator"]
      State -->|Cart snapshot| CartDist["Cart Distributor"]
      CartDist -->|latest Cart| Snapshot["Capture current cart"]
      Request["Checkout request"] -->|trigger| Snapshot
      Snapshot -->|nonempty snapshot| Dynamic["Dynamic Combinator"]
      subgraph Recovery["Error and recovery — per order"]
        Order["Order execution"]
        Result["Busy / success / failure"]
        Order --> Result
      end
      Dynamic -->|create order flow| Order
      Result -->|Checkout state| Join["Static Combinator: view model"]
      CartDist -->|Cart snapshot| Join
      Join -->|View model| ViewDist["View Distributor"]
    end
    Time["Timing + concurrency: deadline, ignore while busy"] -.-> Dynamic
    Time -.-> Order
    Observe["Observation: trace, teardown"] -.-> ViewDist
  end
  Stop["Application closed"] -.-> Life
  ViewDist -->|shared view| CartView["Cart display"]
  ViewDist -->|shared view| Badge["Item count"]
  ViewDist -->|shared view| Status["Checkout status"]
```

The boxes describe architectural roles. They are not fixed stages that every RxJS pipeline must contain. In particular, sharing and error recovery are local policies at chosen points in the workflow.

| Responsibility | Application to shopping cart |
| --- | --- |
| Structure | Merge independent edit intents, capture current state on checkout, establish a dynamic order flow, combine view state |
| Content | Translate events to typed actions; reduce them to immutable state; calculate totals |
| Timing + Concurrency | Simulated asynchronous latency, bounded response deadline, ignore overlapping order requests |
| Distribution | Share one cart accumulator internally and one view execution externally |
| Lifetime Control | Application owns the connection; close signal tears down the entire workflow including its inner order |
| Error and Recovery | Convert individual order failure into a checkout state without terminating the cart |
| Observation | Observe view emissions and record connection teardown |

### First-order and higher-order flows

The first-order flow carries cart actions, cart snapshots and checkout states. The higher-order flow arises when an accepted checkout snapshot determines an order Observable. The dynamic combinator subscribes to it and forwards its signals according to its execution policy.

Distribution is different: it does not create a new order flow for each consumer; it shares an existing upstream execution. A cart display and item-count badge therefore see the same state rather than independently processing each edit.

**Learning outcome:** Point to where every responsibility belongs before naming its operator.

## Level 3 — Vocabulary

**Question: Which RxJS building blocks implement those responsibilities?**

| Architectural responsibility | Operator or mechanism | Why it belongs here |
| --- | --- | --- |
| Source Producer | Subject | Live input boundary for explicit simulated UI events |
| Static Composition | merge | Combine the separate edit-action flows |
| Content | map | Translate an event or calculate a view model |
| Content / state | scan | Apply the reducer to remember the cart |
| Content | startWith | Supply initial empty cart and idle checkout |
| Content | distinctUntilChanged | Suppress identical cart snapshots |
| Static Composition | withLatestFrom | Checkout trigger captures the latest cart |
| Content / gate | filter | Disallow empty-cart checkout |
| Dynamic Composition | exhaustMap | Admit one inner order at a time; ignore new triggers while busy |
| Timing | timer | Mock latency using a supplied scheduler |
| Timing / recovery | timeout | Enforce first-response deadline |
| Lifetime | first | Take one receipt; missing receipt becomes an error |
| Error / Recovery | catchError + of | Represent individual request failure as a domain state |
| Structure | combineLatest | Compose the current cart and checkout state into a view |
| Distribution | shareReplay | Share a single upstream execution and replay its latest snapshot |
| Lifetime | takeUntil | End the composed view and cancel pending inner work |
| Observation | tap, finalize | Trace shared execution and teardown |
| Consumer / Connection | subscribe, unsubscribe | Start and release the workflow connection |

### Why exhaustMap rather than the other dynamic combinators?

| Policy | Consequence for checkout |
| --- | --- |
| mergeMap | Overlapping order attempts are admitted |
| concatMap | Additional attempts are queued and may submit later |
| switchMap | The previous local order subscription is cancelled when a new request arrives |
| exhaustMap | Additional requests while one order is active are ignored |

The business policy selects exhaustMap. Cancellation is not the same as rolling back a server-side order. In production, idempotency and server-side order guarantees remain necessary.

**Learning outcome:** Recognize each operator as an implementation of a familiar architectural responsibility.

## Level 4 — Grammar

**Question: How can the building blocks be composed?**

Use the shorthand T* for an Observable carrying values of type T, with its notification and connection lifecycle. A pipeable operator transforms one Observable description into another.

```text
Operator<A,B> = A* → B*

map              :: (A → B) → A* → B*
scan             :: ((S × A) → S, S) → A* → S*
filter           :: (A → Boolean) → A* → A*
withLatestFrom   :: B* → A* → (A × B)*
exhaustMap       :: (A → B*) → A* → B*
takeUntil        :: N* → A* → A*
shareReplay      :: ShareReplayPolicy → A* → A*
```

These are teaching signatures, not exhaustive TypeScript overloads. For scan the reducer also receives an index in RxJS; for exhaustMap the projection can receive an index and return ObservableInput. The signatures emphasize the main value relationship. T* alone does not encode temporal, lifecycle or sharing behavior.

### Compose type-compatible descriptions

```text
EditEvent* → Action* → Cart*
                            ↘
CheckoutRequested* ────────→ (Trigger × Cart)* → CheckoutState*
                            ↘                         ↓
                              Cart* ───────────→ (Cart × CheckoutState)*
                                                      ↓
                                                    View*
```

The grammar of composition is not just the value type. There are behavioral rules:

- scan emits an updated state for each action; startWith supplies an initial state before the first action.
- withLatestFrom is triggered by the checkout request, not by changes in the cart.
- exhaustMap is conceptually map-to-inner plus exhaustAll, provided projection evaluation and side effects are not assumed equivalent. In RxJS, exhaustMap does not call its projection for ignored source values.
- combineLatest waits for both inputs to have a value, then updates when either emits.
- shareReplay changes the connection/distribution policy without changing the type of its values.
- takeUntil after the dynamic flow ends the active inner execution. Placing takeUntil only before exhaustMap would complete the outer source but can allow the active inner to finish.
- catchError inside the dynamic flow contains an individual order failure. Outside it, replacement of the entire checkout flow can prevent further checkout requests.

The algebra provides rules for constructing and composing descriptions. The execution policies determine the time-value and lifecycle behavior of those descriptions. Algebraic equivalences require explicit assumptions about purity, timing, errors and subscriptions.

**Learning outcome:** Derive the pipeline from type compatibility and behavioral obligations rather than trial and error.

## Level 5 — Composition

**Question: How do all the architectural responsibilities cooperate?**

We can now construct the description. See [src/cart.ts](../src/cart.ts) for the complete implementation.

### Step 1: Build a stream of business actions

```ts
const actions$ = merge(
  add$.pipe(map(id => ({ kind: 'add', id } as const))),
  quantity$.pipe(map(({ id, quantity }) =>
    ({ kind: 'setQuantity', id, quantity } as const))),
  remove$.pipe(map(id => ({ kind: 'remove', id } as const))),
  clear$.pipe(map(() => ({ kind: 'clear' } as const)))
)
```

The domain-specific functions know what the packages mean. merge knows how to compose their flows.

### Step 2: Build state as a remembering stream

```ts
const cart$ = actions$.pipe(
  scan(reduceCart, emptyCart),
  startWith(emptyCart),
  distinctUntilChanged(),
  shareReplay({ bufferSize: 1, refCount: true })
)
```

The reducer is pure and class-free. The source actions are live; the pipeline is subscribed on demand. Sharing the cart is important because both checkout and view composition need it. The state belongs to an active shared execution, not to an independently persistent database.

### Step 3: Define the order execution policy

```ts
const checkoutState$ = checkoutRequested$.pipe(
  withLatestFrom(cart$),
  filter(([, cart]) => cartCount(cart) > 0),
  exhaustMap(([, cart]) => defer(() => submitOrder(cart)).pipe(
    timeout({ first: timeoutMs, scheduler }),
    first(),
    map(receipt => ({ kind: 'success', cart, receipt } as const)),
    catchError(error => of({ kind: 'failure', cart, error } as const)),
    startWith({ kind: 'busy', cart } as const)
  )),
  startWith({ kind: 'idle' } as const)
)
```

defer ensures the mock order factory is invoked only when an admitted inner flow is connected, and factory exceptions are delivered as error signals. The deadline is measured from the inner subscription; first accepts one receipt or reports empty completion as failure. No new request is started for an ignored click.

### Step 4: Compose and distribute the view

```ts
const view$ = combineLatest({ cart: cart$, checkout: checkoutState$ }).pipe(
  map(({ cart, checkout }) => toView(cart, checkout)),
  tap(onView),
  takeUntil(stop$),
  finalize(onClose),
  shareReplay({ bufferSize: 1, refCount: true })
)
```

The whole workflow is now described, not running. tap and finalize are upstream of sharing so they observe the shared execution rather than each consumer separately. The stop signal is subscribed to before the upstream workflow by takeUntil. Teardown propagates through the composed graph and closes the active order subscription.

This arrangement assumes observation hooks do not throw or mutate shared snapshots. TypeScript readonly types protect normal typed callers but do not deeply freeze runtime objects.

**Learning outcome:** Read the pipeline as a sequence of architectural decisions.

## Level 6 — Execution

**Question: What happens when observers connect?**

The demo uses a virtual clock and explicit live Subjects for UI intents. It is deliberately not a web-shop UI. The first consumer starts the shared workflow and receives an empty cart and idle checkout state. Additional consumers join that execution and receive the latest view. The order mock uses 600 ms latency and a 2,000 ms first-response deadline.

```ts
const display = view$.subscribe(renderCart)
const badge = view$.pipe(
  map(view => view.count),
  distinctUntilChanged()
).subscribe(renderBadge)

// UI events occur here; connections are already established.

// Application shutdown: replay the one-time stop signal.
stop$.next()
stop$.complete()
```

### An execution trace

The console demo schedules these events on a virtual clock (milliseconds):

| Time | Business event | Reactive result |
| ---: | --- | --- |
| 0 | Display and badge connect | One shared workflow; empty cart, idle |
| 10 | Add Coffee | 1 item, CHF 12.00 |
| 20 | Add Tea | 2 items, CHF 20.00 |
| 100 | Checkout | Busy; order 1 captures Coffee ×1 and Tea ×1 |
| 150 | Checkout again | Ignored; no second order execution |
| 300 | Add Coffee | 3 items, CHF 32.00; order 1 still has its original snapshot |
| 700 | Order 1 fails | Failure state; cart remains live |
| 800 | Checkout | Busy; order 2 captures Coffee ×2 and Tea ×1 |
| 1400 | Order 2 succeeds | Receipt for CHF 32.00 snapshot |
| 1500 | Checkout | Busy; order 3 begins |
| 1600 | Close application | Complete shared view; cancel order 3 before its planned receipt |

```mermaid
sequenceDiagram
  participant U as Shopper
  participant C as Cart state
  participant X as Checkout policy
  participant O as Order execution
  participant V as Shared view
  U->>C: Add Coffee, then Tea
  C->>V: 2 items / CHF 20
  U->>X: Checkout (100 ms)
  X->>C: Capture snapshot
  X->>V: Busy
  X->>O: Connect order 1
  U->>X: Checkout (150 ms)
  Note over X: Ignore while busy
  U->>C: Add Coffee (300 ms)
  C->>V: 3 items / CHF 32
  O-->>X: Failure (700 ms)
  X->>V: Failure
  U->>X: Checkout (800 ms)
  X->>O: Connect order 2
  O-->>X: Receipt (1400 ms)
  X->>V: Success
  U->>X: Checkout (1500 ms)
  X->>O: Connect order 3
  U->>V: Close application (1600 ms)
  V-->>X: Teardown
  X-->>O: Unsubscribe
```

Unsubscribing the last view consumer before application close also tears down active work because sharing uses refCount. A later connection before shutdown creates fresh empty state. The owner should maintain a connection for the desired application lifetime. After explicit close, the completed shared view can replay its final snapshot to a late observer, but it cannot start another order; a replaying stop signal prevents a previously disconnected workflow from restarting after shutdown. Do not treat that terminal cached snapshot as an active session.

### Verification

The [tests](../tests/cart.test.ts) use Vitest and RxJS TestScheduler to verify reducer invariants, initial state, merged action inputs, sharing, checkout snapshot isolation, ignore-while-busy, error containment, timeout, cancellation, and ref-count teardown. Assertions express the business rules and lifecycle obligations established in level 1.

```sh
npm install
npm run typecheck
npm test
npm run demo
```

### Exercises

1. Add a coupon input. First describe its business purpose and validity rules, then locate it in the architecture and choose operators.
2. Add a live stock check whose previous local request should be cancelled on a new quantity. Contrast its switchMap policy with checkout's exhaustMap policy.
3. Change the checkout failure policy to disable further checkout until the user acknowledges the error. Specify the state transition before choosing the implementation.
4. Verify the invariant that order snapshots are independent of subsequent cart changes and that no checkout receipt is delivered after explicit shutdown.

## Recapitulation

| Level | What we discovered |
| --- | --- |
| Purpose | The shopper needs a consistent, responsive and resilient cart workflow |
| Architecture | Seven responsibilities cooperate to realize that workflow |
| Vocabulary | Operators implement those responsibilities |
| Grammar | Types, composition and execution policies constrain valid descriptions |
| Composition | A reactive workflow is constructed, not yet executed |
| Execution | Connection brings it to life; values and lifecycle can be verified |

**We started with a shopping cart, not with scan, merge or exhaustMap. At the end, each operator has a reason to exist and a place in the machine.**

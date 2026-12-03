# RxJS — From Top to Bottom

*From business intention to reactive execution.*

**Created with the help of OpenAI GPT-6.2 (ChatGPT).**

## A different way to teach RxJS

RxJS is a compositional reactive workflow engine. Learning its operators individually can feel like examining the scattered components of a machine without knowing what the machine does.

This course reverses the usual dependency: understand the whole before the parts, and the responsibility before the implementation. Begin with a business workflow, establish its architecture, then select and compose operators that implement the required behavior.

> The business workflow gives RxJS its **purpose**.  
> The architecture provides its **mental model**.  
> The operators provide its **vocabulary**.  
> The algebra provides its **grammar**.  
> Composition describes the **reactive workflow**.  
> Connection brings that description into **execution**.

## The six teaching levels

| Level | Question | What the learner understands |
| --- | --- | --- |
| 1. Purpose | Why? | Business intention, events, outcomes and rules |
| 2. Architecture | Where? | Sources, consumers, workflow topology and responsibilities |
| 3. Vocabulary | What? | Operators that implement each responsibility |
| 4. Grammar | How? | Type-compatible composition and execution policies |
| 5. Composition | How do the pieces cooperate? | A declarative, executable workflow description |
| 6. Execution | What actually happens? | Connection, values over time, sharing, cancellation and teardown |

```mermaid
flowchart TD
  P["1. Purpose — Business workflow"] --> A["2. Architecture — Mental model"]
  A --> V["3. Vocabulary — Operators"]
  V --> G["4. Grammar — Composition rules"]
  G --> C["5. Composition — Workflow description"]
  C --> E["6. Execution — Connect and observe"]
```

### The reactive architecture taxonomy

The course uses seven architectural responsibilities, not mutually exclusive operator buckets.

| Responsibility | Placement | Guiding question |
| --- | --- | --- |
| Structure (Flow Composition) | Horizontal workflow axis | Where do values flow? |
| Content (Values) | Horizontal workflow axis | What happens to values? |
| Timing + Concurrency | Orthogonal modulation axis | When and with what overlap? |
| Distribution Routing (Sharing) | Orthogonal modulation axis | Who participates in execution? |
| Lifetime Control (Lifecycle) | Surrounding workflow | When does execution begin and end? |
| Error and Recovery | Protective layer | How do we contain and recover from failures? |
| Observation | External monitoring layer | How do we inspect execution and its effects? |

An operator can serve several responsibilities. The architectural placements describe a mental model, not a fixed order of operators. An Observable is a description; connecting an Observer initiates its subscription. Live event producers may already exist independently. Sharing must be explicit, and time is supplied by sources and schedulers.

## Business case 01 — Shopping Cart

A shopper adds and removes products, changes quantities, sees totals update, and submits a cart for checkout. A checkout uses the cart snapshot at the time of the request. While one checkout is active, another is ignored. A simulated asynchronous order operation can succeed, fail or time out. The workflow remains available after a failed request, and all active work is torn down when the application closes.

The same business case is taught at each of the six levels.

- [Complete six-level lesson](lessons/01-shopping-cart.md)
- [Class-free TypeScript workflow](src/cart.ts)
- [Executable console example](src/demo.ts)
- [Deterministic behavior tests](tests/cart.test.ts)
- [Contributors](CONTRIBUTORS.md)

### Run the example

Use Node.js 20 or later and npm.

```sh
npm install
npm run typecheck
npm test
npm run demo
```

The example uses RxJS 7.8.2, TypeScript, Vitest and a mock order operation. It makes no network requests and does not process payments. Amounts use integer cents, and the two-product catalogue is intentionally fixed to keep the focus on reactive architecture. This is a teaching example, not a production commerce or payment system.

## Course principle

**Understand the whole. Identify the responsibilities. Choose the vocabulary. Apply the grammar. Compose the description. Connect and execute.**

The architecture explains where the pieces belong. The algebra explains how they fit together. The business workflow explains why we put them together.

## Contributors

- Hans Schenker — course direction, architectural taxonomy and teaching concept.
- OpenAI GPT-6.2 (ChatGPT) — AI-assisted instructional design, technical explanation, examples and verification design.

See [CONTRIBUTORS.md](CONTRIBUTORS.md) for attribution details.

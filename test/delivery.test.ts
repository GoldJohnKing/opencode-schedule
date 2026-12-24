import { describe, expect, test } from "bun:test"
import { Session } from "@opencode/schema/session"
import { Duration, Effect } from "effect"
import { TestClock } from "effect/testing"
import * as Delivery from "../src/server/delivery.ts"
import type { Resolved } from "../src/server/options.ts"
import type { Wait } from "../src/shared/domain.ts"

const wait: Wait = {
  id: "w1",
  sessionID: Session.ID.create(),
  prompt: "ping",
  duration: Duration.minutes(1),
  createdAt: 0,
  firesAt: 60_000,
  attempts: 0,
}

const options: Resolved = { delivery: "queue" }

describe("Delivery", () => {
  test("reports true when the prompt was accepted", async () => {
    const session: Delivery.SessionPort = {
      prompt: () => Effect.succeed({ id: "msg_1" }),
    }

    const ok = await Effect.runPromise(
      Effect.gen(function* () {
        const delivery = yield* Delivery.Service
        return yield* delivery.deliver(wait)
      }).pipe(Effect.provide(Delivery.layer(session, options, "/test"))),
    )

    expect(ok).toBe(true)
  })

  test("reports false when the prompt fails", async () => {
    const session: Delivery.SessionPort = {
      prompt: () => Effect.fail(new Error("session is gone")),
    }

    const ok = await Effect.runPromise(
      Effect.gen(function* () {
        const delivery = yield* Delivery.Service
        return yield* delivery.deliver(wait)
      }).pipe(Effect.provide(Delivery.layer(session, options, "/test"))),
    )

    expect(ok).toBe(false)
  })

  test("reads the session again a few seconds after the prompt was accepted, not before", async () => {
    const reads: Array<Session.ID> = []
    const session: Delivery.SessionPort = {
      prompt: () => Effect.succeed({ id: "msg_1" }),
      state: (sessionID) =>
        Effect.sync(() => {
          reads.push(sessionID)
          return { outcome: "failed" }
        }),
    }

    await Effect.runPromise(
      Effect.gen(function* () {
        const delivery = yield* Delivery.Service
        yield* delivery.deliver(wait)
        yield* TestClock.adjust(Duration.millis(0))
        expect(reads).toHaveLength(0)

        yield* TestClock.adjust(Duration.seconds(3))
        yield* TestClock.adjust(Duration.millis(0))
      }).pipe(
        Effect.provide(Delivery.layer(session, options, "/test")),
        Effect.provide(TestClock.layer()),
      ),
    )

    expect(reads).toEqual([wait.sessionID])
  })

  test("a failing read of the session after delivery changes nothing", async () => {
    const session: Delivery.SessionPort = {
      prompt: () => Effect.succeed({ id: "msg_1" }),
      state: () => Effect.fail(new Error("not found")),
    }

    const ok = await Effect.runPromise(
      Effect.gen(function* () {
        const delivery = yield* Delivery.Service
        const ok = yield* delivery.deliver(wait)
        yield* TestClock.adjust(Duration.seconds(3))
        yield* TestClock.adjust(Duration.millis(0))
        return ok
      }).pipe(
        Effect.provide(Delivery.layer(session, options, "/test")),
        Effect.provide(TestClock.layer()),
      ),
    )

    expect(ok).toBe(true)
  })
})

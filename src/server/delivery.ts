import type { Session } from "@opencode/schema/session"
import { Context, Duration, Effect, Layer, Option } from "effect"
import type { Wait } from "../shared/domain.ts"
import type { Delivery as Mode, Resolved } from "./options.ts"

/**
 * Sends a matured wait back into its session.
 *
 * Split out from the supervisor so tests can observe deliveries without an
 * OpenCode server.
 */
export interface Interface {
  /** `false` when the prompt could not be submitted, which re-arms the wait. */
  readonly deliver: (wait: Wait) => Effect.Effect<boolean>
}

export class Service extends Context.Service<Service, Interface>()("opencode2-waits/Delivery") {}

/**
 * The slice of the OpenCode session API this plugin needs.
 *
 * Narrow on purpose so the server plugin context and a plain client can both
 * satisfy it.
 */
export interface SessionPort {
  readonly prompt: (input: {
    readonly sessionID: Session.ID
    readonly text: string
    readonly delivery: Mode
  }) => Effect.Effect<unknown, unknown>
  /**
   * Session details. Read once more some time after a prompt is accepted,
   * so the log shows whether the session took the prompt. Twice a scheduled
   * prompt was accepted and never appeared in its session, and nothing was
   * logged; this line is what was missing.
   */
  readonly state?: ((sessionID: Session.ID) => Effect.Effect<unknown, unknown>) | undefined
}

/** How long after an accepted prompt the session is read again. */
export const checkDelay = Duration.seconds(3)

/** A session read: only the fields that tell whether it took the prompt. */
const outcomeOf = (info: unknown): unknown =>
  info !== null && typeof info === "object" && "time" in info
    ? { outcome: (info as { outcome?: unknown }).outcome, time: (info as { time?: unknown }).time }
    : info

const describe = (value: unknown): string => {
  try {
    const text = JSON.stringify(value) ?? String(value)
    return text.length > 300 ? `${text.slice(0, 300)}…` : text
  } catch {
    return String(value)
  }
}

/** `from` names the location of this plugin instance, so the log tells the instances apart. */
export const layer = (
  session: SessionPort,
  options: Resolved,
  from: string,
): Layer.Layer<Service> =>
  Layer.succeed(
    Service,
    Service.of({
      deliver: Effect.fn("Delivery.deliver")(function* (wait: Wait) {
        const accepted = yield* session
          .prompt({
            sessionID: wait.sessionID,
            text: wait.prompt,
            delivery: options.delivery,
          })
          .pipe(
            Effect.map(Option.some),
            // Reported rather than propagated: the caller decides whether to
            // re-arm, and nothing upstream of it can retry.
            Effect.catchCause((cause) =>
              Effect.logError(`opencode-schedule: failed to deliver wait ${wait.id}`, cause).pipe(
                Effect.as(Option.none()),
              ),
            ),
          )
        if (Option.isNone(accepted)) return false

        yield* Effect.logInfo(
          `opencode-schedule: delivered ${wait.id} to session ${wait.sessionID} from ${from} as ${describe(accepted.value)}`,
        )
        const state = session.state
        if (state !== undefined) {
          // Detached: it must outlive this delivery, and it only logs.
          yield* Effect.forkDetach(
            Effect.gen(function* () {
              yield* Effect.sleep(checkDelay)
              const info = yield* state(wait.sessionID).pipe(
                Effect.catchCause((cause) =>
                  Effect.succeed(`could not read the session: ${describe(cause)}`),
                ),
              )
              yield* Effect.logInfo(
                `opencode-schedule: session ${wait.sessionID} three seconds after delivery of ${wait.id} from ${from}: ${describe(outcomeOf(info))}`,
              )
            }),
          )
        }
        return true
      }),
    }),
  )

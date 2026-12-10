package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors

/** Manages the set of suspended passengers barred from requesting rides. */
object PassengerBlacklist:
    final case class EligibilityResult(passengerId: String, isEligible: Boolean)

    enum Command:
        case BanPassenger(passengerId: String)
        case UnbanPassenger(passengerId: String)
        case CheckEligibility(passengerId: String, replyTo: ActorRef[EligibilityResult])

    import Command.*

    def apply(initialBanned: Set[String] = Set.empty): Behavior[Command] =
        active(initialBanned)

    private def active(banned: Set[String]): Behavior[Command] =
        Behaviors.receiveMessage {
            case BanPassenger(id) =>
                active(banned + id)

            case UnbanPassenger(id) =>
                active(banned - id)

            case CheckEligibility(id, replyTo) =>
                replyTo ! EligibilityResult(id, !banned.contains(id))
                Behaviors.same
        }
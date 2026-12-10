package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.Location

/** Stateless service actor responsible for calculating ride fares from trip distances. */
object PricingService:
    final case class FareCalculated(rideId: String, fare: Double)

    enum Command:
        case CalculateFare(rideId: String, pickup: Location, dropoff: Location, replyTo: ActorRef[FareCalculated])

    import Command.*

    // Fare: 3$ (base fare) + 1.5$ per distance unit
    def apply(baseFare: Double = 3.0, ratePerUnit: Double = 1.5): Behavior[Command] =
        Behaviors.receiveMessage {
            case CalculateFare(rideId, pickup, dropoff, replyTo) =>
                val fare = baseFare + (pickup.distance(dropoff) * ratePerUnit)
                replyTo ! FareCalculated(rideId, fare)
                Behaviors.same
        }
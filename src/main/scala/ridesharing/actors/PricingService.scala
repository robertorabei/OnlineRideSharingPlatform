package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.Location

object PricingService:

    final case class FareCalculated(rideId: String, fare: Double)

    enum Command:
        case CalculateFare(rideId: String, pickup: Location, dropoff: Location, replyTo: ActorRef[FareCalculated])

    import Command.*

    def apply(baseFare: Double = 3.0, ratePerUnit: Double = 1.5): Behavior[Command] =
        Behaviors.receiveMessage {
            case CalculateFare(rideId, pickup, dropoff, replyTo) =>
                val rawFare = baseFare + (pickup.distance(dropoff) * ratePerUnit)
                val fare = BigDecimal(rawFare).setScale(2, BigDecimal.RoundingMode.HALF_UP).toDouble
                replyTo ! FareCalculated(rideId, fare)
                Behaviors.same
        }
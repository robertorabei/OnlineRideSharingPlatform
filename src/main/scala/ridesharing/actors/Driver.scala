package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.Location

/** Domain Object actor representing an individual driver with an explicit state machine
 * transitioning between `available` and `busy` behaviors.
 */
object Driver:
    enum OfferResponse:
        case Accepted(rideId: String, driverId: String)
        case Rejected(rideId: String, driverId: String)

    enum Command:
        case RideOffer(rideId: String, pickup: Location, dropoff: Location, replyTo: ActorRef[OfferResponse])
        case RideCompleted(rideId: String, dropoff: Location)

    import Command.*

    def apply(
        driverId: String,
        initialLocation: Location,
        acceptPolicy: (Location, Location) => Boolean = (_, _) => true
    ): Behavior[Command] =
        available(driverId, initialLocation, acceptPolicy)

    private def available(
        driverId: String,
        location: Location,
        acceptPolicy: (Location, Location) => Boolean
    ): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case RideOffer(rideId, pickup, dropoff, replyTo) =>
                    if acceptPolicy(pickup, dropoff) then
                        context.log.info(s"[$driverId] Accepted ride $rideId ($pickup -> $dropoff)")
                        replyTo ! OfferResponse.Accepted(rideId, driverId)
                        busy(driverId, rideId, acceptPolicy)
                    else
                        context.log.info(s"[$driverId] Rejected ride $rideId ($pickup -> $dropoff)")
                        replyTo ! OfferResponse.Rejected(rideId, driverId)
                        Behaviors.same

                case RideCompleted(rideId, _) =>
                    context.log.warn(s"[$driverId] Ignored RideCompleted($rideId) while available")
                    Behaviors.same
        }

    private def busy(
        driverId: String,
        currentRideId: String,
        acceptPolicy: (Location, Location) => Boolean
    ): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case RideOffer(rideId, _, _, replyTo) =>
                    context.log.info(s"[$driverId] Busy on $currentRideId, rejected ride $rideId")
                    replyTo ! OfferResponse.Rejected(rideId, driverId)
                    Behaviors.same

                case RideCompleted(rideId, dropoff) =>
                    context.log.info(s"[$driverId] Completed ride $rideId, now available at $dropoff")
                    available(driverId, dropoff, acceptPolicy)
        }
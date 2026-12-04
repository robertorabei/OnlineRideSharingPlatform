package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.stream.ActorAttributes.Dispatcher
import ridesharing.model.Location

object Driver:
    enum OfferResponse:
        case Accepted(rideID: String, driverID: String)
        case Rejected(rideID: String, driverID: String)

    enum Command:
        case RideOffer(rideID: String, pickup: Location, dropoff: Location, replyTo: ActorRef[OfferResponse])
        case RideCompleted(rideID: String, dropoff: Location)

    import OfferResponse.*
    import Command.*

    def apply(driverID: String, initialLocation: Location, rejectNext: Int = 0): Behavior[Command]=
        available(driverID, initialLocation, rejectNext)

    private def available(driverID: String, location: Location, rejectNext: Int): Behavior[Command]=
        Behaviors.receive { (context, message) =>
            message match {
                case RideOffer(rideID, pickup, dropoff, replyTo) =>
                    if rejectNext > 0 then
                        context.log.info(s"[$driverID] Accepted ride $rideID ($pickup -> $dropoff)")
                        replyTo ! Rejected(rideID, driverID)
                        available(driverID, location, rejectNext - 1)
                    else
                        context.log.info(s"[$driverID] Rejected ride $rideID")
                        replyTo ! Accepted(rideID, driverID)
                        onRide(driverID, location, rideID)

                case RideCompleted(rideID, _) =>
                    context.log.warn(s"[ERROR] Driver: $driverID received a Ride Completed Notification while not on ride")
                    Behavior.same
            }
        }

    private def onRide(driverID: String, location: Location, activeRideID: Int, rejectNext: Int): Behavior[Command]=
        Behaviors.receive { (context, message) =>
            message match {
                case RideOffer(rideID, _, _, replyTo) =>
                    context.log.info(s"[$driverID] Busy with ride: $activeRideID")
                    replyTo ! Rejected(rideID, driverID)
                    Behavior.same

                case RideCompleted(rideID, _) if (rideID eq activeRideID) =>
                    context.log.info(s"[$driverID] Completed ride: $rideID")
                    available(driverID, location, rejectNext = 0)

                case RideCompleted(otherRideID, _) =>
                    context.log.warn(s"[ERROR] Driver: $driverID received mismatched ride completion notification")
                    Behavior.same
            }
        }
package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.stream.ActorAttributes.Dispatcher
import ridesharing.model.Location

object Passenger:

    enum Command:
        case RequestRide(pickup: Location, dropoff: Location)
        case RideAccepted(rideID: String, driverID: String)
        case RideRejected(reason: String)
        case RideCompleted(rideID: String)

    import Command.*

    def apply(passengerID: String, dispatcher: ActorRef[Dispatcher.Command]): Behavior[Command]= {
        idle(passengerID, dispatcher)
    }

    private def idle(passengerID: String, dispatcher: ActorRef[Dispatcher.Command]): Behavior[Command]= {
        Behaviors.receive { (context, message) =>
            message match
                case RequestRide(pickup, dropoff) =>
                    context.log.info(s"[$passengerID] Ride request ($pickup -> $dropoff)")

                    dispatcher ! Dispatcher.RequestRide(
                        passengerID = passengerID,
                        pickup = pickup,
                        dropoff = dropoff,
                        replyTo = context.self
                    )

                    busy(passengerID, dispatcher)

                case other =>
                    context.log.warn(s"[$passengerID] $other")
                    Behaviors.same
        }
    }

    private def busy(passengerID: String, dispatcher: ActorRef[Dispatcher.Command]): Behavior[Command]= {
        Behaviors.receive { (context, message) =>
            message match {
                case RequestRide(_, _) =>
                    context.log.warn(s"[$passengerID] Busy, request was rejected")
                    Behaviors.same

                case RideAccepted(rideID, driverID) =>
                    context.log.info(s"[$passengerID] Ride: $rideID was accepted by $driverID")
                    Behaviors.same

                case RideRejected(reason) =>
                    context.log.info(s"[$passengerID] Ride was rejected for reason: $reason")
                    idle(passengerID, dispatcher)

                case RideCompleted(rideID) =>
                    context.log.info(s"[$passengerID] Ride was completed")
                    idle(passengerID, dispatcher)

            }
        }
    }
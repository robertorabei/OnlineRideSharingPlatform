package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.Location

/** Domain Object actor representing a passenger, modeled as a finite state machine
 * across `idle`, `waiting`, and `inRide` states.
 */
object Passenger:
    enum Command:
        case RequestRide(pickup: Location, dropoff: Location)
        case RideAccepted(rideId: String, driverId: String)
        case RideRejected(reason: String)
        case RideCompleted(rideId: String, paymentSucceeded: Boolean)

    import Command.*

    def apply(
        passengerId: String,
        dispatcher: ActorRef[Dispatcher.Command]
    ): Behavior[Command] =
        idle(passengerId, dispatcher)

    private def idle(
        passengerId: String,
        dispatcher: ActorRef[Dispatcher.Command]
    ): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case RequestRide(pickup, dropoff) =>
                    context.log.info(s"[$passengerId] Requesting ride ($pickup -> $dropoff)")
                    dispatcher ! Dispatcher.Command.RequestRide(passengerId, pickup, dropoff, context.self)
                    waiting(passengerId, dispatcher)

                case other =>
                    context.log.warn(s"[$passengerId] Ignored $other while idle")
                    Behaviors.same
        }

    private def waiting(
        passengerId: String,
        dispatcher: ActorRef[Dispatcher.Command]
    ): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case RideAccepted(rideId, driverId) =>
                    context.log.info(s"[$passengerId] Ride $rideId accepted by driver $driverId")
                    inRide(passengerId, rideId, dispatcher)

                case RideRejected(reason) =>
                    context.log.info(s"[$passengerId] Ride rejected: $reason")
                    idle(passengerId, dispatcher)

                case RequestRide(_, _) =>
                    context.log.warn(s"[$passengerId] Cannot request a new ride while waiting")
                    Behaviors.same

                case RideCompleted(rideId, _) =>
                    context.log.warn(s"[$passengerId] Ignored RideCompleted($rideId) while waiting")
                    Behaviors.same
        }

    private def inRide(
        passengerId: String,
        currentRideId: String,
        dispatcher: ActorRef[Dispatcher.Command]
    ): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case RideCompleted(rideId, paymentSucceeded) =>
                    context.log.info(s"[$passengerId] Ride $rideId completed Payement Succeeded = $paymentSucceeded")
                    idle(passengerId, dispatcher)

                case RequestRide(_, _) =>
                    context.log.warn(s"[$passengerId] Cannot request a new ride while in ride $currentRideId")
                    Behaviors.same

                case other =>
                    context.log.warn(s"[$passengerId] Ignored $other while in ride $currentRideId")
                    Behaviors.same
        }
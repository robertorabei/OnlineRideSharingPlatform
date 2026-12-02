package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.stream.ActorAttributes.Dispatcher
import ridesharing.model.Location

object Passenger {

    enum Command:
        case RequestRide(pickup: Location, dropoff: Location)
        case RideAccepted(rideID: Int, driverID: Int)
        case RideRejected(reason: String)
        case RideCompleted(rideID: Int)

    import Command.*

    def apply(passengerID: Int, dispatcher: ActorRef[Dispatcher.Command]): Behavior[Command]= {
        idle(passengerID, dispatcher)
    }
    
    private def idle(passengerID, Int, dispatcher: ActorRef[Dispatcher.Command]): Behavior[Command]= {
        Behaviors.receive { (context, message) =>
            message match
                case RequestRide(pickup, dropoff) =>
                    // logger l'action

                    dispatcher ! Dispatcher.RequestRide(
                        passengerID = passengerID,
                        pickup = pickup,
                        dropoff = dropoff,
                        replyTo = context.self
                    )

                    busy(passengerID, dispatcher)

                case other =>
                    // logger l'action
                    Behaviors.same
        }
    }
    
    private def busy(passengerID: Int, dispatcher: ActorRef[Dispatcher.Command]): Behavior[Command]= {
        Behaviors.receive { (context, message) =>
            message match {
                case RideAccepted(rideID, driverID) =>
                    
            }
        } 
    }


}



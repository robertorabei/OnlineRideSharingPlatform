package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.{CompletedRide, Location}

object RideMonitor:

    final case class Analytics(totalCompletedRides: Int, totalRevenue: Double)

    enum Command:
        case RecordCompletedRide(
            ride: CompletedRide,
            dropoff: Location,
            passengerRef: ActorRef[Passenger.Command],
            dispatcherRef: ActorRef[Dispatcher.Command]
        )
        case GetAnalytics(replyTo: ActorRef[Analytics])

    import Command.*

    def apply(): Behavior[Command] =
        active(List.empty)

    private def active(rides: List[CompletedRide]): Behavior[Command] =
        Behaviors.receiveMessage {
            case RecordCompletedRide(ride, dropoff, passengerRef, dispatcherRef) =>
                passengerRef ! Passenger.Command.RideCompleted(ride.rideId, ride.paymentSucceeded)
                dispatcherRef ! Dispatcher.Command.RideFinalized(ride.rideId, ride.driverId, dropoff)
                active(ride :: rides)

            case GetAnalytics(replyTo) =>
                val totalRides = rides.size
                val revenue = BigDecimal(rides.filter(_.paymentSucceeded).map(_.fare).sum)
                    .setScale(2, BigDecimal.RoundingMode.HALF_UP)
                    .toDouble
                replyTo ! Analytics(totalRides, revenue)
                Behaviors.same
        }
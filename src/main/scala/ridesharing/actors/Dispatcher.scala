package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.Location

object Dispatcher:
    enum Command:
        case RegisterDriver(
            driverId: String,
            location: Location,
            ref: ActorRef[Driver.Command]
        )

        case RequestRide(
            passengerId: String,
            pickup: Location,
            dropoff: Location,
            replyTo: ActorRef[Passenger.Command]
        )

        case WrappedOfferResponse(response: Driver.OfferResponse)
        case CompleteRide(rideId: String)

    import Command.*

    private enum DriverStatus:
        case Available, Reserved, Busy

    private case class DriverEntry(
        id: String,
        location: Location,
        status: DriverStatus,
        ref: ActorRef[Driver.Command]
    )

    private case class RideContext(
        rideId: String,
        passengerId: String,
        pickup: Location,
        dropoff: Location,
        passengerRef: ActorRef[Passenger.Command],
        triedDrivers: Set[String] = Set.empty,
        assignedDriverId: Option[String] = None
    )

    private case class State(
        drivers: Map[String, DriverEntry] = Map.empty,
        rides: Map[String, RideContext] = Map.empty,
        nextRideNum: Int = 1
    )

    def apply(): Behavior[Command] =
        Behaviors.setup { context =>
            val offerAdapter: ActorRef[Driver.OfferResponse] =
                context.messageAdapter(WrappedOfferResponse.apply)

            running(State(), offerAdapter)
        }

    private def running(state: State, offerAdapter: ActorRef[Driver.OfferResponse]): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case RegisterDriver(id, loc, ref) =>
                    val entry = DriverEntry(id, loc, DriverStatus.Available, ref)
                    running(state.copy(drivers = state.drivers + (id -> entry)), offerAdapter)

                case RequestRide(passengerID, pickup, dropoff, replyTo) =>
                    // Check passengerBlackList
                    val rideID = s"RIDE-${state.nextRideNum}"
                    val ride = RideContext(rideID, passengerID, pickup, dropoff, replyTo)
                    val updatedState = state.copy(
                        rides = state.rides + (rideID -> ride),
                        nextRideNum = state.nextRideNum + 1
                    )
                    tryAssignDriver(rideID, updatedState, offerAdapter, context)

                case WrappedOfferResponse(Driver.OfferResponse.Accepted(rideID, driverID)) =>
                    val ride = state.rides(rideID).copy(assignedDriverId = Some(driverID))
                    val driver = state.drivers(driverID).copy(status = DriverStatus.Busy)

                    ride.passengerRef ! Passenger.Command.RideAccepted(rideID, driverID)

                    running(
                        state.copy(
                            drivers = state.drivers + (driverID -> driver),
                            rides = state.rides + (rideID -> ride)
                        ),
                        offerAdapter
                    )

                case WrappedOfferResponse(Driver.OfferResponse.Rejected(rideID,driverID)) =>
                    val driver = state.drivers(driverID).copy(status = DriverStatus.Available)
                    val ride = state.rides(rideID)
                    val updatedRide = ride.copy(triedDrivers = ride.triedDrivers + driverID)
                    val updatedState = state.copy(
                        drivers = state.drivers + (driverID -> driver),
                        rides = state.rides + (rideID -> updatedRide)
                    )

                    tryAssignDriver(rideID, updatedState, offerAdapter, context)

                case CompleteRide(rideID) =>
                    // Bank, RideMonitor, notify Driver and Passenger
                    // Change Driver Status back to available
                    Behaviors.same
        }

    private def tryAssignDriver(
        rideID: String,
        state: State,
        offerAdapter: ActorRef[Driver.OfferResponse]
    ): Behavior[Command] =
        val ride = state.rides(rideID)

        val candidates = state.drivers.values.filter { d =>
            d.status == DriverStatus.Available && !ride.triedDrivers.contains(d.id)
        }

        val bestDriver = candidates.minByOption(d => (d.location.distance(ride.pickup), d.id))

        bestDriver match
            case Some(driver) =>
                driver.ref ! Driver.Command.RideOffer(rideID, ride.pickup, ride.dropoff, offerAdapter)
                val reserved = driver.copy(status =  DriverStatus.Reserved)
                running(state.copy(drivers = state.drivers + (driver.id -> reserved)), offerAdapter)

            case None =>
                ride.passengerRef ! Passenger.Command.RideRejected("No Driver Available")
                running(state.copy(rides = state.rides - rideID), offerAdapter)
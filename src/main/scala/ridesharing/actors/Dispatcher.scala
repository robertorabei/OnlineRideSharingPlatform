package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.{Behaviors, TimerScheduler}
import ridesharing.model.Location
import scala.concurrent.duration.*

/** Central orchestrator coordinating ride validation, fare calculation, driver matching,
 * simulated trip timers, and initiation of the post-ride payment Forward Flow.
 */
object Dispatcher:
    enum Command:
        case RequestRide(passengerId: String, pickup: Location, dropoff: Location, replyTo: ActorRef[Passenger.Command])
        case IsEligible(response: PassengerBlacklist.EligibilityResult)
        case FareAmount(response: PricingService.FareCalculated)
        case DriverOfferResponse(response: Driver.OfferResponse)
        case CompleteRide(rideId: String)
        case RideFinalized(rideId: String, driverId: String, dropoff: Location)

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
        fare: Double = 0.0,
        triedDrivers: Set[String] = Set.empty,
        assignedDriverId: Option[String] = None
    )

    private case class State(
        drivers: Map[String, DriverEntry] = Map.empty,
        rides: Map[String, RideContext] = Map.empty,
        nextRideNum: Int = 1
    )

    private case class Deps(
        self: ActorRef[Command],
        blacklist: ActorRef[PassengerBlacklist.Command],
        pricing: ActorRef[PricingService.Command],
        bank: ActorRef[Bank.Command],
        eligibility: ActorRef[PassengerBlacklist.EligibilityResult],
        fare: ActorRef[PricingService.FareCalculated],
        offer: ActorRef[Driver.OfferResponse],
        timers: TimerScheduler[Command]
    )

    def apply(
        blacklist: ActorRef[PassengerBlacklist.Command],
        initialDrivers: List[(String, Location, ActorRef[Driver.Command])],
        pricing: ActorRef[PricingService.Command],
        bank: ActorRef[Bank.Command]
    ): Behavior[Command] =
        Behaviors.withTimers { timers =>
            Behaviors.setup { context =>
                val deps = Deps(
                    self = context.self,
                    blacklist = blacklist,
                    pricing = pricing,
                    bank = bank,
                    eligibility = context.messageAdapter(IsEligible.apply),
                    fare = context.messageAdapter(FareAmount.apply),
                    offer = context.messageAdapter(DriverOfferResponse.apply),
                    timers = timers
                )
                
                val driversMap = initialDrivers.map { case (id, loc, ref) =>
                    id -> DriverEntry(id, loc, DriverStatus.Available, ref)
                }.toMap
                
                running(State(drivers = driversMap), deps)
            }
        }

    private def running(state: State, deps: Deps): Behavior[Command] =
        Behaviors.receiveMessage {
            case RequestRide(passengerId, pickup, dropoff, replyTo) =>
                if state.rides.values.exists(_.passengerId == passengerId) then
                    replyTo ! Passenger.Command.RideRejected("Passenger already has an active or pending ride")
                    Behaviors.same
                else
                    val rideId = s"RIDE-${state.nextRideNum}"
                    val ride = RideContext(rideId, passengerId, pickup, dropoff, replyTo)
                    deps.blacklist ! PassengerBlacklist.Command.CheckEligibility(passengerId, deps.eligibility)
                    running(
                        state.copy(
                            rides = state.rides + (rideId -> ride),
                            nextRideNum = state.nextRideNum + 1
                        ),
                        deps
                    )

            case IsEligible(PassengerBlacklist.EligibilityResult(passengerId, isEligible)) =>
                state.rides.values.find(_.passengerId == passengerId) match
                    case None => Behaviors.same
                    case Some(ride) =>
                        if !isEligible then
                            ride.passengerRef ! Passenger.Command.RideRejected("Passenger is blacklisted")
                            running(state.copy(rides = state.rides - ride.rideId), deps)
                        else
                            deps.pricing ! PricingService.Command.CalculateFare(
                                ride.rideId,
                                ride.pickup,
                                ride.dropoff,
                                deps.fare
                            )
                            Behaviors.same

            case FareAmount(PricingService.FareCalculated(rideId, fare)) =>
                state.rides.get(rideId) match
                    case None => Behaviors.same
                    case Some(ride) =>
                        val updatedState = state.copy(rides = state.rides + (rideId -> ride.copy(fare = fare)))
                        tryAssignDriver(rideId, updatedState, deps)

            case DriverOfferResponse(Driver.OfferResponse.Accepted(rideId, driverId)) =>
                val ride = state.rides(rideId).copy(assignedDriverId = Some(driverId))
                val driver = state.drivers(driverId).copy(status = DriverStatus.Busy)

                ride.passengerRef ! Passenger.Command.RideAccepted(rideId, driverId)

                val durationMs = math.max(200L, (ride.pickup.distance(ride.dropoff) * 100).toLong)
                deps.timers.startSingleTimer(rideId, CompleteRide(rideId), durationMs.millis)

                running(
                    state.copy(
                        drivers = state.drivers + (driverId -> driver),
                        rides = state.rides + (rideId -> ride)
                    ),
                    deps
                )

            case DriverOfferResponse(Driver.OfferResponse.Rejected(rideId, driverId)) =>
                val driver = state.drivers(driverId).copy(status = DriverStatus.Available)
                val ride = state.rides(rideId)
                val updatedRide = ride.copy(triedDrivers = ride.triedDrivers + driverId)
                val updatedState = state.copy(
                    drivers = state.drivers + (driverId -> driver),
                    rides = state.rides + (rideId -> updatedRide)
                )
                tryAssignDriver(rideId, updatedState, deps)

            case CompleteRide(rideId) =>
                state.rides.get(rideId).foreach { ride =>
                    ride.assignedDriverId.foreach { driverId =>
                        deps.bank ! Bank.Command.ProcessPayment(
                            rideId = rideId,
                            passengerId = ride.passengerId,
                            driverId = driverId,
                            amount = ride.fare,
                            dropoff = ride.dropoff,
                            passengerRef = ride.passengerRef,
                            dispatcherRef = deps.self
                        )
                    }
                }
                Behaviors.same

            case RideFinalized(rideId, driverId, dropoff) =>
                val updatedDrivers = state.drivers.get(driverId) match
                    case Some(driver) =>
                        driver.ref ! Driver.Command.RideCompleted(rideId, dropoff)
                        state.drivers + (driverId -> driver.copy(status = DriverStatus.Available, location = dropoff))
                    case None =>
                        state.drivers

                running(state.copy(drivers = updatedDrivers, rides = state.rides - rideId), deps)
        }

    private def tryAssignDriver(
        rideId: String,
        state: State,
        deps: Deps
    ): Behavior[Command] =
        val ride = state.rides(rideId)

        val candidates = state.drivers.values.filter { d =>
            d.status == DriverStatus.Available && !ride.triedDrivers.contains(d.id)
        }

        val bestDriver = candidates.minByOption(d => (d.location.distance(ride.pickup), d.id))

        bestDriver match
            case Some(driver) =>
                driver.ref ! Driver.Command.RideOffer(rideId, ride.pickup, ride.dropoff, deps.offer)
                val reserved = driver.copy(status = DriverStatus.Reserved)
                running(state.copy(drivers = state.drivers + (driver.id -> reserved)), deps)

            case None =>
                ride.passengerRef ! Passenger.Command.RideRejected("No Driver Available")
                running(state.copy(rides = state.rides - rideId), deps)
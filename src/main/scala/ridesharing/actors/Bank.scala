package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.model.{CompletedRide, Location}

/** Manages passenger and driver account balances and processes ride payments */
object Bank:
    final case class BalanceResponse(accountId: String, balance: Option[Double])

    enum Command:
        case CreateAccount(accountId: String, initialBalance: Double)
        case GetBalance(accountId: String, replyTo: ActorRef[BalanceResponse])
        case ProcessPayment(
            rideId: String,
            passengerId: String,
            driverId: String,
            amount: Double,
            dropoff: Location,
            passengerRef: ActorRef[Passenger.Command],
            dispatcherRef: ActorRef[Dispatcher.Command]
        )

    import Command.*

    private case class State(
        accounts: Map[String, Double] = Map.empty,
        chargedRides: Set[String] = Set.empty
    )

    def apply(
        rideMonitor: ActorRef[RideMonitor.Command],
        blacklist: ActorRef[PassengerBlacklist.Command],
        initialAccounts: Map[String, Double] = Map.empty
    ): Behavior[Command] =
        active(rideMonitor, blacklist, State(accounts = initialAccounts))

    private def active(
        rideMonitor: ActorRef[RideMonitor.Command],
        blacklist: ActorRef[PassengerBlacklist.Command],
        state: State
    ): Behavior[Command] =
        Behaviors.receiveMessage {
            case CreateAccount(accountId, initialBalance) =>
                active(rideMonitor, blacklist, state.copy(accounts = state.accounts + (accountId -> initialBalance)))

            case GetBalance(accountId, replyTo) =>
                replyTo ! BalanceResponse(accountId, state.accounts.get(accountId))
                Behaviors.same

            case ProcessPayment(rideId, passengerId, driverId, amount, dropoff, passengerRef, dispatcherRef) =>
                if state.chargedRides.contains(rideId) then
                    Behaviors.same
                else
                    val (succeeded, nextState) =
                        (state.accounts.get(passengerId), state.accounts.get(driverId)) match
                            case (Some(pBal), Some(dBal)) if pBal >= amount && amount >= 0.0 =>
                                val updatedAccounts = state.accounts
                                    .updated(passengerId, pBal - amount)
                                    .updated(driverId, dBal + amount)
                                (true, state.copy(accounts = updatedAccounts, chargedRides = state.chargedRides + rideId))
                            case _ =>
                                blacklist ! PassengerBlacklist.Command.BanPassenger(passengerId)
                                (false, state)

                    // Forward Flow: pass completed ride directly to RideMonitor
                    val completedRide = CompletedRide(rideId, passengerId, driverId, amount, succeeded)
                    rideMonitor ! RideMonitor.Command.RecordCompletedRide(
                        ride = completedRide,
                        dropoff = dropoff,
                        passengerRef = passengerRef,
                        dispatcherRef = dispatcherRef
                    )
                    active(rideMonitor, blacklist, nextState)
        }
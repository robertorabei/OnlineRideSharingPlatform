package ridesharing.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors

object Bank:
    final case class PaymentResult(rideId: String, succeeded: Boolean, reason: String)
    final case class BalanceResponse(accountId: String, balance: Option[Double])

    enum Command:
        case CreateAccount(accountId: String, initialBalance: Double)
        case GetBalance(accountId: String, replyTo: ActorRef[BalanceResponse])
        case ProcessPayment(
            rideId: String,
            passengerId: String,
            driverId: String,
            amount: Double,
            replyTo: ActorRef[PaymentResult]
        )

    import Command.*

    private case class State(
        accounts: Map[String, Double] = Map.empty,
        chargedRides: Set[String] = Set.empty
    )

    def apply(initialAccounts: Map[String, Double] = Map.empty): Behavior[Command] =
        active(State(accounts = initialAccounts))

    private def active(state: State): Behavior[Command] =
        Behaviors.receive { (context, message) =>
            message match
                case CreateAccount(accountId, initialBalance) =>
                    active(state.copy(accounts = state.accounts + (accountId -> initialBalance)))

                case GetBalance(accountId, replyTo) =>
                    replyTo ! BalanceResponse(accountId, state.accounts.get(accountId))
                    Behaviors.same

                case ProcessPayment(rideId, passengerId, driverId, amount, replyTo) =>
                    if state.chargedRides.contains(rideId) then
                        replyTo ! PaymentResult(rideId, succeeded = false, reason = "Ride already charged")
                        Behaviors.same
                    else
                        (state.accounts.get(passengerId), state.accounts.get(driverId)) match
                            case (Some(pBal), Some(dBal)) if pBal >= amount && amount >= 0.0 =>
                                val updatedAccounts = state.accounts
                                    .updated(passengerId, pBal - amount)
                                    .updated(driverId, dBal + amount)
                                val updatedState = state.copy(
                                    accounts = updatedAccounts,
                                    chargedRides = state.chargedRides + rideId
                                )
                                replyTo ! PaymentResult(rideId, succeeded = true, reason = "Payment succeeded")
                                active(updatedState)

                            case (Some(pBal), Some(_)) =>
                                replyTo ! PaymentResult(rideId, succeeded = false, reason = "Insufficient funds")
                                Behaviors.same

                            case _ =>
                                replyTo ! PaymentResult(rideId, succeeded = false, reason = "Account not found")
                                Behaviors.same
        }
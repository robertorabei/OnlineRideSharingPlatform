package ridesharing

import akka.actor.typed.{ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import ridesharing.actors.*
import ridesharing.model.Location
import scala.concurrent.Await
import scala.concurrent.duration.*

object Simulation:
    enum Command:
        case RetryBannedPassenger
        case CollectReport
        case WrappedAnalytics(analytics: RideMonitor.Analytics)
        case WrappedBalance(balance: Bank.BalanceResponse)
        case Shutdown

    import Command.*

    def apply(): Behavior[Command] =
        Behaviors.withTimers { timers =>
            Behaviors.setup { context =>
                
                // Infrastructure Actors
                val rideMonitor = context.spawn(RideMonitor(), "ride-monitor")
                val blacklist   = context.spawn(PassengerBlacklist(Set("P4")), "blacklist")
                val pricing     = context.spawn(PricingService(baseFare = 3.0, ratePerUnit = 1.5), "pricing")
                val bank = context.spawn(
                    Bank(
                        rideMonitor = rideMonitor,
                        blacklist = blacklist,
                        initialAccounts = Map(
                            "P1" -> 50.0,
                            "P2" -> 50.0,
                            "P3" -> 2.0,
                            "P4" -> 50.0,
                            "D1" -> 0.0,
                            "D2" -> 0.0,
                            "D3" -> 0.0
                        )
                    ),
                    "bank"
                )

                // Drivers
                val d1 = context.spawn(Driver("D1", Location(0, 0)), "driver-D1")
                val d2 = context.spawn(
                    Driver("D2", Location(1, 0), (pickup, dropoff) => pickup.distance(dropoff) <= 5.0),
                    "driver-D2"
                )
                val d3 = context.spawn(Driver("D3", Location(5, 5)), "driver-D3")

                // Dispatcher
                val dispatcher = context.spawn(
                    Dispatcher(
                        blacklist = blacklist,
                        pricing = pricing,
                        bank = bank,
                        initialDrivers = List(
                            ("D1", Location(0, 0), d1),
                            ("D2", Location(1, 0), d2),
                            ("D3", Location(5, 5), d3)
                        )
                    ),
                    "dispatcher"
                )

                // Passengers
                val p1 = context.spawn(Passenger("P1", dispatcher), "passenger-P1")
                val p2 = context.spawn(Passenger("P2", dispatcher), "passenger-P2")
                val p3 = context.spawn(Passenger("P3", dispatcher), "passenger-P3")
                val p4 = context.spawn(Passenger("P4", dispatcher), "passenger-P4")

                val analyticsAdapter = context.messageAdapter(WrappedAnalytics.apply)
                val balanceAdapter   = context.messageAdapter(WrappedBalance.apply)

                // Start of concurrent ride requests
                p1 ! Passenger.Command.RequestRide(Location(0, 1), Location(0, 4))
                p2 ! Passenger.Command.RequestRide(Location(1, 0), Location(1, 10))
                p3 ! Passenger.Command.RequestRide(Location(5, 4), Location(5, 8))
                p4 ! Passenger.Command.RequestRide(Location(2, 2), Location(4, 4))

                timers.startSingleTimer(CollectReport, 3.seconds)

                Behaviors.receiveMessage {
                    case RetryBannedPassenger =>
                        p3 ! Passenger.Command.RequestRide(Location(5, 4), Location(5, 6))
                        Behaviors.same

                    case CollectReport =>
                        println("\n=== Simulation Report ===")
                        rideMonitor ! RideMonitor.Command.GetAnalytics(analyticsAdapter)
                        List("P1", "P2", "P3", "D1", "D2", "D3").foreach { id =>
                            bank ! Bank.Command.GetBalance(id, balanceAdapter)
                        }
                        timers.startSingleTimer(Shutdown, 500.millis)
                        Behaviors.same

                    case WrappedAnalytics(analytics) =>
                        println(
                            f"[RideMonitor] Completed Rides : ${analytics.totalCompletedRides} | Total revenue : ${analytics.totalRevenue}%.2f"
                        )
                        Behaviors.same

                    case WrappedBalance(Bank.BalanceResponse(accountId, balance)) =>
                        val amountStr = balance.map(b => f"$b%.2f").getOrElse("N/A")
                        println(s"[Bank] Balance $accountId : $amountStr")
                        Behaviors.same

                    case Shutdown =>
                        println("=== End of simulator ===\n")
                        Behaviors.stopped
                }
            }
        }

@main def run(): Unit =
    val system = ActorSystem(Simulation(), "RideSharingSystem")
    Await.result(system.whenTerminated, Duration.Inf)